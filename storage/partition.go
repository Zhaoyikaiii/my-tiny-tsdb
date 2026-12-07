package storage

import (
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"my-tiny-tsdb/fsutil"
)

const (
	dataPartsManifestFilename = "parts.json"
	defaultMaxRawRows         = 65536
	defaultDataFlushInterval  = 500 * time.Millisecond
	defaultMaxInmemoryDataPts = 4
	defaultMaxDataPartsMerge  = 15
	defaultMaxDiskDataParts   = 16
	dataMergeSizeRatio        = 1.7
)

type partitionOptions struct {
	FlushInterval time.Duration
	MaxRawRows    int
	PrecisionBits uint8
}

type partitionStats struct {
	RawRowsCount      int
	InmemoryParts     int
	DiskParts         int
	TotalRowsCount    uint64
	TotalBytes        uint64
	MergedPartsTotal  uint64
	FlushedPartsTotal uint64
}

// partition 管理单个自然月目录（YYYY_MM）内的列式时间序列分片、后台落盘与 LSM 合并。
type partition struct {
	name string
	path string
	tr   TimeRange
	opts partitionOptions

	manifestMu sync.Mutex

	mu            sync.Mutex
	rawRows       []rawRow
	inmemoryParts []*dataPartWrapper
	diskParts     []*dataPartWrapper
	nextPartID    atomic.Uint64
	closed        bool

	mergeNotifyCh chan struct{}
	stopCh        chan struct{}
	workersWG     sync.WaitGroup

	mergedPartsTotal  atomic.Uint64
	flushedPartsTotal atomic.Uint64
}

func openPartition(name, path string, tr TimeRange, opts partitionOptions) (*partition, error) {
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = defaultDataFlushInterval
	}
	if opts.MaxRawRows <= 0 {
		opts.MaxRawRows = defaultMaxRawRows
	}
	if opts.PrecisionBits == 0 {
		opts.PrecisionBits = defaultPrecisionBits
	}
	if err := os.MkdirAll(path, 0755); err != nil {
		return nil, fmt.Errorf("create partition dir %q: %w", path, err)
	}

	ptn := &partition{
		name:          name,
		path:          path,
		tr:            tr,
		opts:          opts,
		mergeNotifyCh: make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
	}
	if err := ptn.loadExistingDiskParts(); err != nil {
		return nil, err
	}

	ptn.workersWG.Add(1)
	go ptn.backgroundWorker()
	return ptn, nil
}

func (ptn *partition) loadExistingDiskParts() error {
	manifestPath := filepath.Join(ptn.path, dataPartsManifestFilename)
	var partNames []string
	if fsutil.IsPathExist(manifestPath) {
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			return fmt.Errorf("read %q: %w", manifestPath, err)
		}
		if err := json.Unmarshal(data, &partNames); err != nil {
			return fmt.Errorf("decode %q: %w", manifestPath, err)
		}
	} else {
		if err := fsutil.WriteFileAtomically(manifestPath, []byte("[]")); err != nil {
			return err
		}
	}

	activeNames := make(map[string]struct{}, len(partNames))
	for _, name := range partNames {
		activeNames[name] = struct{}{}
		pt, err := openDiskDataPart(filepath.Join(ptn.path, name))
		if err != nil {
			ptn.releaseDiskParts()
			return err
		}
		ptn.diskParts = append(ptn.diskParts, newDataPartWrapper(pt))
	}

	// 清理上次异常退出遗留、未登记到 parts.json 的孤立分片目录。
	entries, err := os.ReadDir(ptn.path)
	if err == nil {
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			name := entry.Name()
			if _, ok := activeNames[name]; !ok {
				_ = fsutil.RemoveDirAtomically(filepath.Join(ptn.path, name))
			}
		}
	}
	return nil
}

func (ptn *partition) releaseDiskParts() {
	for _, pw := range ptn.diskParts {
		pw.decRef()
	}
	ptn.diskParts = nil
}

func (ptn *partition) addRows(rows []rawRow) error {
	if len(rows) == 0 {
		return nil
	}
	ptn.mu.Lock()
	if ptn.closed {
		ptn.mu.Unlock()
		return fmt.Errorf("partition %q is closed", ptn.name)
	}
	ptn.rawRows = append(ptn.rawRows, rows...)
	shouldNotify := len(ptn.rawRows) >= ptn.opts.MaxRawRows
	ptn.mu.Unlock()

	if shouldNotify {
		ptn.notifyMerge()
	}
	return nil
}

func (ptn *partition) notifyMerge() {
	select {
	case ptn.mergeNotifyCh <- struct{}{}:
	default:
	}
}

func (ptn *partition) flushRawRowsLocked() {
	if len(ptn.rawRows) == 0 {
		return
	}
	pt := buildInmemoryDataPart(ptn.rawRows, ptn.opts.PrecisionBits)
	ptn.rawRows = nil
	if pt.meta.RowsCount > 0 {
		ptn.inmemoryParts = append(ptn.inmemoryParts, newDataPartWrapper(pt))
	}
}

func (ptn *partition) getPartsSnapshot() ([]*dataPartWrapper, error) {
	ptn.mu.Lock()
	defer ptn.mu.Unlock()
	if ptn.closed {
		return nil, fmt.Errorf("partition %q is closed", ptn.name)
	}
	ptn.flushRawRowsLocked()
	snapshot := make([]*dataPartWrapper, 0, len(ptn.diskParts)+len(ptn.inmemoryParts))
	for _, pw := range ptn.diskParts {
		pw.incRef()
		snapshot = append(snapshot, pw)
	}
	for _, pw := range ptn.inmemoryParts {
		pw.incRef()
		snapshot = append(snapshot, pw)
	}
	return snapshot, nil
}

func (ptn *partition) backgroundWorker() {
	defer ptn.workersWG.Done()
	ticker := time.NewTicker(ptn.opts.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ptn.stopCh:
			return
		case <-ticker.C:
			_ = ptn.flushInmemoryPartsToDisk(false)
			_ = ptn.mergeOnce()
		case <-ptn.mergeNotifyCh:
			_ = ptn.flushInmemoryPartsToDisk(false)
			_ = ptn.mergeOnce()
		}
	}
}

func (ptn *partition) flush() error {
	if err := ptn.flushInmemoryPartsToDisk(true); err != nil {
		return err
	}
	return ptn.mergeOnce()
}

func (ptn *partition) flushInmemoryPartsToDisk(force bool) error {
	ptn.manifestMu.Lock()
	defer ptn.manifestMu.Unlock()

	ptn.mu.Lock()
	ptn.flushRawRowsLocked()
	var targets []*dataPartWrapper
	if force || len(ptn.inmemoryParts) >= defaultMaxInmemoryDataPts || len(ptn.inmemoryParts) > 0 {
		for _, pw := range ptn.inmemoryParts {
			if !pw.isInMerge {
				pw.isInMerge = true
				pw.incRef()
				targets = append(targets, pw)
			}
		}
	}
	ptn.mu.Unlock()

	if len(targets) == 0 {
		return nil
	}

	releaseTargets := func(committed bool) {
		if !committed {
			ptn.mu.Lock()
			for _, pw := range targets {
				pw.isInMerge = false
			}
			ptn.mu.Unlock()
		}
		for _, pw := range targets {
			pw.decRef()
		}
	}

	partName := ptn.nextPartDirName()
	partPath := filepath.Join(ptn.path, partName)
	var diskPt *dataPart
	var err error
	if len(targets) == 1 {
		diskPt, err = persistInmemoryDataPart(targets[0].pt, partPath)
	} else {
		diskPt, err = mergeDataPartsToDisk(targets, partPath, ptn.opts.PrecisionBits)
	}
	if err != nil {
		releaseTargets(false)
		return err
	}

	newPW := newDataPartWrapper(diskPt)
	ptn.mu.Lock()
	targetSet := make(map[*dataPartWrapper]struct{}, len(targets))
	for _, pw := range targets {
		targetSet[pw] = struct{}{}
	}
	remaining := ptn.inmemoryParts[:0]
	for _, pw := range ptn.inmemoryParts {
		if _, removed := targetSet[pw]; !removed {
			remaining = append(remaining, pw)
		}
	}
	ptn.inmemoryParts = remaining
	ptn.diskParts = append(ptn.diskParts, newPW)
	partNames := ptn.diskPartNamesLocked()
	ptn.mu.Unlock()

	if err := ptn.writeManifest(partNames); err != nil {
		for _, pw := range targets {
			pw.decRef()
		}
		releaseTargets(true)
		return err
	}
	for _, pw := range targets {
		pw.decRef()
	}
	releaseTargets(true)
	ptn.flushedPartsTotal.Add(1)
	return nil
}

func (ptn *partition) mergeOnce() error {
	ptn.manifestMu.Lock()
	defer ptn.manifestMu.Unlock()

	ptn.mu.Lock()
	candidates := selectDataPartsToMerge(ptn.diskParts)
	for _, pw := range candidates {
		pw.isInMerge = true
		pw.incRef()
	}
	ptn.mu.Unlock()

	if len(candidates) < 2 {
		return nil
	}

	partName := ptn.nextPartDirName()
	partPath := filepath.Join(ptn.path, partName)
	mergedPt, err := mergeDataPartsToDisk(candidates, partPath, ptn.opts.PrecisionBits)
	if err != nil {
		ptn.mu.Lock()
		for _, pw := range candidates {
			pw.isInMerge = false
		}
		ptn.mu.Unlock()
		for _, pw := range candidates {
			pw.decRef()
		}
		return err
	}

	newPW := newDataPartWrapper(mergedPt)
	ptn.mu.Lock()
	candidateSet := make(map[*dataPartWrapper]struct{}, len(candidates))
	for _, pw := range candidates {
		candidateSet[pw] = struct{}{}
	}
	// 原地替换连续合并区间，保证 diskParts 始终严格维持从旧到新的时间顺序。
	updated := make([]*dataPartWrapper, 0, len(ptn.diskParts)-len(candidates)+1)
	inserted := false
	for _, pw := range ptn.diskParts {
		if _, removed := candidateSet[pw]; removed {
			if !inserted {
				updated = append(updated, newPW)
				inserted = true
			}
			continue
		}
		updated = append(updated, pw)
	}
	if !inserted {
		updated = append(updated, newPW)
	}
	ptn.diskParts = updated
	partNames := ptn.diskPartNamesLocked()
	ptn.mu.Unlock()

	if err := ptn.writeManifest(partNames); err != nil {
		for _, pw := range candidates {
			pw.decRef()
			pw.decRef()
		}
		return err
	}
	for _, pw := range candidates {
		pw.mustBeDeleted.Store(true)
		pw.decRef()
		pw.decRef()
	}
	ptn.mergedPartsTotal.Add(1)
	return nil
}

func (ptn *partition) nextPartDirName() string {
	id := ptn.nextPartID.Add(1)
	return fmt.Sprintf("part_%020d_%06d", time.Now().UTC().UnixNano(), id)
}

func (ptn *partition) diskPartNamesLocked() []string {
	names := make([]string, 0, len(ptn.diskParts))
	for _, pw := range ptn.diskParts {
		names = append(names, filepath.Base(pw.pt.path))
	}
	return names
}

func (ptn *partition) writeManifest(partNames []string) error {
	data, err := json.Marshal(partNames)
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomically(filepath.Join(ptn.path, dataPartsManifestFilename), data)
}

// selectDataPartsToMerge 在保持时间先后连续性的前提下，按 1.7 大小比例启发式选取需要合并的磁盘分片。
func selectDataPartsToMerge(allParts []*dataPartWrapper) []*dataPartWrapper {
	if len(allParts) < 2 {
		return nil
	}
	maxWindow := defaultMaxDataPartsMerge
	if len(allParts) < maxWindow {
		maxWindow = len(allParts)
	}
	for window := maxWindow; window >= 2; window-- {
		for start := 0; start+window <= len(allParts); start++ {
			slice := allParts[start : start+window]
			valid := true
			var totalSize uint64
			var maxSize uint64
			for _, pw := range slice {
				if pw.isInMerge {
					valid = false
					break
				}
				totalSize += pw.pt.size
				if pw.pt.size > maxSize {
					maxSize = pw.pt.size
				}
			}
			if !valid {
				continue
			}
			if maxSize == 0 || float64(totalSize)/float64(maxSize) >= dataMergeSizeRatio {
				return append([]*dataPartWrapper(nil), slice...)
			}
		}
	}
	if len(allParts) > defaultMaxDiskDataParts {
		bestStart := -1
		var bestSize uint64
		for idx := 0; idx+1 < len(allParts); idx++ {
			if allParts[idx].isInMerge || allParts[idx+1].isInMerge {
				continue
			}
			pairSize := allParts[idx].pt.size + allParts[idx+1].pt.size
			if bestStart == -1 || pairSize < bestSize {
				bestStart = idx
				bestSize = pairSize
			}
		}
		if bestStart >= 0 {
			return []*dataPartWrapper{allParts[bestStart], allParts[bestStart+1]}
		}
	}
	return nil
}

type dataCursorHeap []*dataPartCursor

func (dh dataCursorHeap) Len() int { return len(dh) }

func (dh dataCursorHeap) Less(left, right int) bool {
	cmp := compareRawRow(dh[left].currRow, dh[right].currRow)
	if cmp != 0 {
		return cmp < 0
	}
	// 相同 (TSID, Timestamp) 时新分片优先出堆，旧分片随后被去重跳过。
	return dh[left].partOrder > dh[right].partOrder
}

func (dh dataCursorHeap) Swap(left, right int) {
	dh[left], dh[right] = dh[right], dh[left]
}

func (dh *dataCursorHeap) Push(elem any) {
	*dh = append(*dh, elem.(*dataPartCursor))
}

func (dh *dataCursorHeap) Pop() any {
	old := *dh
	length := len(old)
	item := old[length-1]
	old[length-1] = nil
	*dh = old[:length-1]
	return item
}

// mergeDataPartsToDisk 使用最小堆流式归并多个列式数据分片，按最新写入优先去重后写入新分片目录。
func mergeDataPartsToDisk(parts []*dataPartWrapper, targetDir string, precisionBits uint8) (*dataPart, error) {
	if err := fsutil.MkdirAllFailIfExist(targetDir); err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = fsutil.RemoveDirAtomically(targetDir)
		}
	}()

	indexFile, err := os.OpenFile(filepath.Join(targetDir, dataIndexFilename), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return nil, err
	}
	timestampsFile, err := os.OpenFile(filepath.Join(targetDir, dataTimestampsFilename), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		_ = indexFile.Close()
		return nil, err
	}
	valuesFile, err := os.OpenFile(filepath.Join(targetDir, dataValuesFilename), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		_ = indexFile.Close()
		_ = timestampsFile.Close()
		return nil, err
	}

	closeFiles := func() error {
		return errors.Join(indexFile.Close(), timestampsFile.Close(), valuesFile.Close())
	}

	writer := newDataPartStreamWriter(indexFile, timestampsFile, valuesFile, precisionBits)
	var dh dataCursorHeap
	for order, pw := range parts {
		cursor := newDataPartCursor(pw.pt, order)
		if cursor.nextRow() {
			dh = append(dh, cursor)
		} else if cursor.err != nil {
			_ = closeFiles()
			return nil, cursor.err
		}
	}
	heap.Init(&dh)

	for len(dh) > 0 {
		top := heap.Pop(&dh).(*dataPartCursor)
		if err := writer.writeRow(top.currRow); err != nil {
			_ = closeFiles()
			return nil, err
		}
		if top.nextRow() {
			heap.Push(&dh, top)
		} else if top.err != nil {
			_ = closeFiles()
			return nil, top.err
		}
	}

	meta, metaindex, err := writer.finalize()
	if err != nil {
		_ = closeFiles()
		return nil, err
	}
	if err := errors.Join(indexFile.Sync(), timestampsFile.Sync(), valuesFile.Sync()); err != nil {
		_ = closeFiles()
		return nil, err
	}
	if err := closeFiles(); err != nil {
		return nil, err
	}

	metaindexBytes := marshalDataMetaindex(nil, metaindex)
	if err := writeFileSynced(filepath.Join(targetDir, dataMetaindexFilename), metaindexBytes); err != nil {
		return nil, err
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, dataMetadataFilename), metaBytes); err != nil {
		return nil, err
	}
	if err := fsutil.SyncPath(targetDir); err != nil {
		return nil, err
	}
	cleanup = false
	return openDiskDataPart(targetDir)
}

func (ptn *partition) searchTSIDs(tsids []TSID, tr TimeRange) (map[TSID][]Sample, error) {
	parts, err := ptn.getPartsSnapshot()
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, pw := range parts {
			pw.decRef()
		}
	}()

	if len(parts) == 0 || len(tsids) == 0 {
		return nil, nil
	}

	searchers := make([]*dataPartSearcher, len(parts))
	for idx, pw := range parts {
		searchers[idx] = newDataPartSearcher(pw.pt)
	}

	results := make(map[TSID][]Sample)
	for _, tsid := range tsids {
		var partSlices [][]Sample
		var partOrders []int
		for order, searcher := range searchers {
			samples, searchErr := searcher.searchTSID(tsid, tr, nil)
			if searchErr != nil {
				return nil, searchErr
			}
			if len(samples) > 0 {
				partSlices = append(partSlices, samples)
				partOrders = append(partOrders, order)
			}
		}
		if len(partSlices) == 0 {
			continue
		}
		if len(partSlices) == 1 {
			results[tsid] = partSlices[0]
			continue
		}
		results[tsid] = mergeSampleSlices(partSlices, partOrders)
	}
	return results, nil
}

type sampleSliceCursor struct {
	samples   []Sample
	idx       int
	partOrder int
}

type sampleMergeHeap []*sampleSliceCursor

func (sh sampleMergeHeap) Len() int { return len(sh) }

func (sh sampleMergeHeap) Less(left, right int) bool {
	leftTs := sh[left].samples[sh[left].idx].Timestamp
	rightTs := sh[right].samples[sh[right].idx].Timestamp
	if leftTs != rightTs {
		return leftTs < rightTs
	}
	return sh[left].partOrder > sh[right].partOrder
}

func (sh sampleMergeHeap) Swap(left, right int) {
	sh[left], sh[right] = sh[right], sh[left]
}

func (sh *sampleMergeHeap) Push(elem any) {
	*sh = append(*sh, elem.(*sampleSliceCursor))
}

func (sh *sampleMergeHeap) Pop() any {
	old := *sh
	length := len(old)
	item := old[length-1]
	old[length-1] = nil
	*sh = old[:length-1]
	return item
}

func mergeSampleSlices(slices [][]Sample, partOrders []int) []Sample {
	totalLen := 0
	var sh sampleMergeHeap
	for idx, slice := range slices {
		if len(slice) == 0 {
			continue
		}
		totalLen += len(slice)
		sh = append(sh, &sampleSliceCursor{
			samples:   slice,
			idx:       0,
			partOrder: partOrders[idx],
		})
	}
	heap.Init(&sh)

	merged := make([]Sample, 0, totalLen)
	for len(sh) > 0 {
		top := heap.Pop(&sh).(*sampleSliceCursor)
		sample := top.samples[top.idx]
		top.idx++
		if top.idx < len(top.samples) {
			heap.Push(&sh, top)
		}
		if len(merged) > 0 && merged[len(merged)-1].Timestamp == sample.Timestamp {
			continue
		}
		merged = append(merged, sample)
	}
	return merged
}

func (ptn *partition) stats() partitionStats {
	ptn.mu.Lock()
	defer ptn.mu.Unlock()
	st := partitionStats{
		RawRowsCount:      len(ptn.rawRows),
		InmemoryParts:     len(ptn.inmemoryParts),
		DiskParts:         len(ptn.diskParts),
		TotalRowsCount:    uint64(len(ptn.rawRows)),
		MergedPartsTotal:  ptn.mergedPartsTotal.Load(),
		FlushedPartsTotal: ptn.flushedPartsTotal.Load(),
	}
	for _, pw := range ptn.inmemoryParts {
		st.TotalRowsCount += pw.pt.meta.RowsCount
		st.TotalBytes += pw.pt.size
	}
	for _, pw := range ptn.diskParts {
		st.TotalRowsCount += pw.pt.meta.RowsCount
		st.TotalBytes += pw.pt.size
	}
	return st
}

func (ptn *partition) close() error {
	ptn.mu.Lock()
	if ptn.closed {
		ptn.mu.Unlock()
		return nil
	}
	ptn.closed = true
	ptn.mu.Unlock()

	close(ptn.stopCh)
	ptn.workersWG.Wait()

	flushErr := ptn.flushInmemoryPartsToDisk(true)

	ptn.mu.Lock()
	inmem := ptn.inmemoryParts
	disk := ptn.diskParts
	ptn.inmemoryParts = nil
	ptn.diskParts = nil
	ptn.mu.Unlock()

	for _, pw := range inmem {
		pw.decRef()
	}
	for _, pw := range disk {
		pw.decRef()
	}
	return flushErr
}
