package mergeset

import (
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"my-tiny-tsdb/fsutil"
)

const (
	partsFilename            = "parts.json"
	defaultMaxRawItemsBytes  = 512 * 1024
	defaultFlushInterval     = 500 * time.Millisecond
	defaultMaxInmemoryParts  = 4
	defaultMaxPartsToMerge   = 15
	defaultMaxDiskPartsCount = 16
	mergeSizeRatio           = 1.7
)

// TableOptions 配置 mergeset 表的高级参数，零值字段会使用安全默认值。
type TableOptions struct {
	FlushInterval    time.Duration
	MaxRawItemsBytes int
}

// Table 是仿照 VictoriaMetrics mergeset 实现的有序字节集合 LSM-Tree 存储引擎。
type Table struct {
	path string
	opts TableOptions

	dirLock    *fsutil.DirLock
	manifestMu sync.Mutex

	mu            sync.Mutex
	rawItems      [][]byte
	rawItemsBytes int
	inmemoryParts []*partWrapper
	diskParts     []*partWrapper
	nextPartID    atomic.Uint64
	closed        bool

	mergeNotifyCh chan struct{}
	stopCh        chan struct{}
	workersWG     sync.WaitGroup

	// 供可观测性指标读取的内部计数器。
	mergedPartsTotal  atomic.Uint64
	flushedPartsTotal atomic.Uint64
}

// OpenTable 打开或初始化指定目录的 mergeset Table，并清理上次异常退出遗留的孤立 part 目录。
func OpenTable(path string, opts *TableOptions) (*Table, error) {
	resolvedOpts := TableOptions{
		FlushInterval:    defaultFlushInterval,
		MaxRawItemsBytes: defaultMaxRawItemsBytes,
	}
	if opts != nil {
		if opts.FlushInterval > 0 {
			resolvedOpts.FlushInterval = opts.FlushInterval
		}
		if opts.MaxRawItemsBytes > 0 {
			resolvedOpts.MaxRawItemsBytes = opts.MaxRawItemsBytes
		}
	}

	dirLock, err := fsutil.LockDir(path)
	if err != nil {
		return nil, err
	}

	tb := &Table{
		path:          path,
		opts:          resolvedOpts,
		dirLock:       dirLock,
		mergeNotifyCh: make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
	}

	if err := tb.loadExistingDiskParts(); err != nil {
		_ = dirLock.Unlock()
		return nil, err
	}

	tb.workersWG.Add(1)
	go tb.backgroundWorker()
	return tb, nil
}

func (tb *Table) loadExistingDiskParts() error {
	manifestPath := filepath.Join(tb.path, partsFilename)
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
		pt, err := openDiskPart(filepath.Join(tb.path, name))
		if err != nil {
			tb.closeDiskParts()
			return err
		}
		tb.diskParts = append(tb.diskParts, newPartWrapper(pt))
	}

	// 清理不在 parts.json 清单中的孤立目录（如崩溃前尚未原子提交的临时合并结果）。
	entries, err := os.ReadDir(tb.path)
	if err == nil {
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			name := entry.Name()
			if _, ok := activeNames[name]; !ok {
				_ = fsutil.RemoveDirAtomically(filepath.Join(tb.path, name))
			}
		}
	}
	return nil
}

func (tb *Table) closeDiskParts() {
	for _, pw := range tb.diskParts {
		pw.decRef()
	}
	tb.diskParts = nil
}

// AddItems 将一批字节条目写入内存缓冲区，必要时唤醒后台刷盘与合并协程。
func (tb *Table) AddItems(items [][]byte) error {
	if len(items) == 0 {
		return nil
	}
	copied := make([][]byte, 0, len(items))
	addedBytes := 0
	for _, item := range items {
		dup := append([]byte(nil), item...)
		copied = append(copied, dup)
		addedBytes += len(dup)
	}

	tb.mu.Lock()
	if tb.closed {
		tb.mu.Unlock()
		return fmt.Errorf("mergeset table %q is closed", tb.path)
	}
	tb.rawItems = append(tb.rawItems, copied...)
	tb.rawItemsBytes += addedBytes
	shouldNotify := tb.rawItemsBytes >= tb.opts.MaxRawItemsBytes
	tb.mu.Unlock()

	if shouldNotify {
		tb.notifyMerge()
	}
	return nil
}

func (tb *Table) notifyMerge() {
	select {
	case tb.mergeNotifyCh <- struct{}{}:
	default:
	}
}

// getPartsSnapshot 将待整理原始条目转为内存 part，并返回所有活跃 part 的引用计数快照（保证写后立即可读）。
func (tb *Table) getPartsSnapshot() ([]*partWrapper, error) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.closed {
		return nil, fmt.Errorf("mergeset table %q is closed", tb.path)
	}
	tb.flushRawItemsLocked()
	snapshot := make([]*partWrapper, 0, len(tb.inmemoryParts)+len(tb.diskParts))
	for _, pw := range tb.inmemoryParts {
		pw.incRef()
		snapshot = append(snapshot, pw)
	}
	for _, pw := range tb.diskParts {
		pw.incRef()
		snapshot = append(snapshot, pw)
	}
	return snapshot, nil
}

func (tb *Table) flushRawItemsLocked() {
	if len(tb.rawItems) == 0 {
		return
	}
	pt := buildInmemoryPart(tb.rawItems)
	tb.rawItems = nil
	tb.rawItemsBytes = 0
	if pt.meta.ItemsCount > 0 {
		tb.inmemoryParts = append(tb.inmemoryParts, newPartWrapper(pt))
	}
}

func (tb *Table) backgroundWorker() {
	defer tb.workersWG.Done()
	ticker := time.NewTicker(tb.opts.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-tb.stopCh:
			return
		case <-ticker.C:
			_ = tb.flushInmemoryPartsToDisk(false)
			_ = tb.mergeOnce()
		case <-tb.mergeNotifyCh:
			_ = tb.flushInmemoryPartsToDisk(false)
			_ = tb.mergeOnce()
		}
	}
}

// Flush 强制将内存中的原始条目与内存分片持久化到磁盘并更新 parts.json。
func (tb *Table) Flush() error {
	if err := tb.flushInmemoryPartsToDisk(true); err != nil {
		return err
	}
	return tb.mergeOnce()
}

func (tb *Table) flushInmemoryPartsToDisk(force bool) error {
	tb.manifestMu.Lock()
	defer tb.manifestMu.Unlock()

	tb.mu.Lock()
	tb.flushRawItemsLocked()
	var targets []*partWrapper
	if force || len(tb.inmemoryParts) >= defaultMaxInmemoryParts || len(tb.inmemoryParts) > 0 {
		for _, pw := range tb.inmemoryParts {
			if !pw.isInMerge {
				pw.isInMerge = true
				pw.incRef()
				targets = append(targets, pw)
			}
		}
	}
	tb.mu.Unlock()

	if len(targets) == 0 {
		return nil
	}

	cleanupTargets := func(committed bool) {
		if !committed {
			tb.mu.Lock()
			for _, pw := range targets {
				pw.isInMerge = false
			}
			tb.mu.Unlock()
		}
		for _, pw := range targets {
			pw.decRef()
		}
	}

	partName := tb.nextPartDirName()
	partPath := filepath.Join(tb.path, partName)
	var diskPt *part
	var err error
	if len(targets) == 1 {
		diskPt, err = persistInmemoryPart(targets[0].pt, partPath)
	} else {
		diskPt, err = mergePartsToDisk(targets, partPath)
	}
	if err != nil {
		cleanupTargets(false)
		return err
	}

	newPW := newPartWrapper(diskPt)
	tb.mu.Lock()
	targetSet := make(map[*partWrapper]struct{}, len(targets))
	for _, pw := range targets {
		targetSet[pw] = struct{}{}
	}
	remaining := tb.inmemoryParts[:0]
	for _, pw := range tb.inmemoryParts {
		if _, removed := targetSet[pw]; !removed {
			remaining = append(remaining, pw)
		}
	}
	tb.inmemoryParts = remaining
	tb.diskParts = append(tb.diskParts, newPW)
	partNames := tb.diskPartNamesLocked()
	tb.mu.Unlock()

	if err := tb.writeManifest(partNames); err != nil {
		cleanupTargets(true)
		return err
	}
	for _, pw := range targets {
		pw.decRef()
	}
	cleanupTargets(true)
	tb.flushedPartsTotal.Add(1)
	return nil
}

func (tb *Table) mergeOnce() error {
	tb.manifestMu.Lock()
	defer tb.manifestMu.Unlock()

	tb.mu.Lock()
	candidates := selectPartsToMerge(tb.diskParts)
	for _, pw := range candidates {
		pw.isInMerge = true
		pw.incRef()
	}
	tb.mu.Unlock()

	if len(candidates) < 2 {
		return nil
	}

	partName := tb.nextPartDirName()
	partPath := filepath.Join(tb.path, partName)
	mergedPt, err := mergePartsToDisk(candidates, partPath)
	if err != nil {
		tb.mu.Lock()
		for _, pw := range candidates {
			pw.isInMerge = false
		}
		tb.mu.Unlock()
		for _, pw := range candidates {
			pw.decRef()
		}
		return err
	}

	newPW := newPartWrapper(mergedPt)
	tb.mu.Lock()
	candidateSet := make(map[*partWrapper]struct{}, len(candidates))
	for _, pw := range candidates {
		candidateSet[pw] = struct{}{}
	}
	remaining := tb.diskParts[:0]
	for _, pw := range tb.diskParts {
		if _, removed := candidateSet[pw]; !removed {
			remaining = append(remaining, pw)
		}
	}
	tb.diskParts = append(remaining, newPW)
	partNames := tb.diskPartNamesLocked()
	tb.mu.Unlock()

	if err := tb.writeManifest(partNames); err != nil {
		for _, pw := range candidates {
			pw.decRef()
		}
		return err
	}
	for _, pw := range candidates {
		pw.mustBeDeleted.Store(true)
		pw.decRef()
		pw.decRef()
	}
	tb.mergedPartsTotal.Add(1)
	return nil
}

func (tb *Table) nextPartDirName() string {
	id := tb.nextPartID.Add(1)
	return fmt.Sprintf("part_%d_%06d", time.Now().UTC().UnixNano(), id)
}

func (tb *Table) diskPartNamesLocked() []string {
	names := make([]string, 0, len(tb.diskParts))
	for _, pw := range tb.diskParts {
		names = append(names, filepath.Base(pw.pt.path))
	}
	sort.Strings(names)
	return names
}

func (tb *Table) writeManifest(partNames []string) error {
	data, err := json.Marshal(partNames)
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomically(filepath.Join(tb.path, partsFilename), data)
}

// selectPartsToMerge 按大小比例启发式选取需要 LSM 合并的磁盘 part（与 VictoriaMetrics mergeset 一致）。
func selectPartsToMerge(allParts []*partWrapper) []*partWrapper {
	var eligible []*partWrapper
	for _, pw := range allParts {
		if !pw.isInMerge {
			eligible = append(eligible, pw)
		}
	}
	if len(eligible) < 2 {
		return nil
	}
	sort.Slice(eligible, func(left, right int) bool {
		return eligible[left].pt.size < eligible[right].pt.size
	})

	maxMerge := defaultMaxPartsToMerge
	if len(eligible) < maxMerge {
		maxMerge = len(eligible)
	}
	for window := maxMerge; window >= 2; window-- {
		for start := 0; start+window <= len(eligible); start++ {
			slice := eligible[start : start+window]
			maxSize := slice[len(slice)-1].pt.size
			if maxSize == 0 {
				return slice
			}
			var totalSize uint64
			for _, pw := range slice {
				totalSize += pw.pt.size
			}
			if float64(totalSize)/float64(maxSize) >= mergeSizeRatio {
				return slice
			}
		}
	}
	if len(eligible) > defaultMaxDiskPartsCount {
		return eligible[:2]
	}
	return nil
}

// mergePartsToDisk 使用最小堆流式归并多个有序 part 并去重写入新的磁盘 part 目录。
func mergePartsToDisk(parts []*partWrapper, targetDir string) (*part, error) {
	if err := fsutil.MkdirAllFailIfExist(targetDir); err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = fsutil.RemoveDirAtomically(targetDir)
		}
	}()

	indexFile, err := os.OpenFile(filepath.Join(targetDir, indexFilename), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return nil, err
	}
	itemsFile, err := os.OpenFile(filepath.Join(targetDir, itemsFilename), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		_ = indexFile.Close()
		return nil, err
	}
	lensFile, err := os.OpenFile(filepath.Join(targetDir, lensFilename), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		_ = indexFile.Close()
		_ = itemsFile.Close()
		return nil, err
	}

	closeFiles := func() error {
		return errors.Join(indexFile.Close(), itemsFile.Close(), lensFile.Close())
	}

	writer := newPartStreamWriter(indexFile, itemsFile, lensFile)
	var sh searchHeap
	for _, pw := range parts {
		cursor := &partSearch{}
		cursor.reset(pw.pt)
		if cursor.NextItem() {
			sh = append(sh, cursor)
		} else if cursor.err != nil {
			_ = closeFiles()
			return nil, cursor.err
		}
	}
	heap.Init(&sh)

	for len(sh) > 0 {
		top := heap.Pop(&sh).(*partSearch)
		if err := writer.writeItem(top.CurrItem); err != nil {
			_ = closeFiles()
			return nil, err
		}
		if top.NextItem() {
			heap.Push(&sh, top)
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
	if err := errors.Join(indexFile.Sync(), itemsFile.Sync(), lensFile.Sync()); err != nil {
		_ = closeFiles()
		return nil, err
	}
	if err := closeFiles(); err != nil {
		return nil, err
	}

	metaindexBytes := marshalMetaindexRows(nil, metaindex)
	if err := writeFileSynced(filepath.Join(targetDir, metaindexFilename), metaindexBytes); err != nil {
		return nil, err
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, metadataFilename), metaBytes); err != nil {
		return nil, err
	}
	if err := fsutil.SyncPath(targetDir); err != nil {
		return nil, err
	}
	cleanup = false
	return openDiskPart(targetDir)
}

// Stats 返回当前表内内存/磁盘分片与合并统计信息。
type TableStats struct {
	RawItemsCount     int
	InmemoryParts     int
	DiskParts         int
	TotalItemsCount   uint64
	TotalBytes        uint64
	MergedPartsTotal  uint64
	FlushedPartsTotal uint64
}

// Stats 获取表当前状态快照。
func (tb *Table) Stats() TableStats {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	stats := TableStats{
		RawItemsCount:     len(tb.rawItems),
		InmemoryParts:     len(tb.inmemoryParts),
		DiskParts:         len(tb.diskParts),
		MergedPartsTotal:  tb.mergedPartsTotal.Load(),
		FlushedPartsTotal: tb.flushedPartsTotal.Load(),
	}
	for _, pw := range tb.inmemoryParts {
		stats.TotalItemsCount += pw.pt.meta.ItemsCount
		stats.TotalBytes += pw.pt.size
	}
	for _, pw := range tb.diskParts {
		stats.TotalItemsCount += pw.pt.meta.ItemsCount
		stats.TotalBytes += pw.pt.size
	}
	return stats
}

// Close 停止后台任务、将所有未落盘数据刷新至磁盘并释放目录文件锁。
func (tb *Table) Close() error {
	tb.mu.Lock()
	if tb.closed {
		tb.mu.Unlock()
		return nil
	}
	tb.closed = true
	tb.mu.Unlock()

	close(tb.stopCh)
	tb.workersWG.Wait()

	flushErr := tb.flushInmemoryPartsToDisk(true)

	tb.mu.Lock()
	inmem := tb.inmemoryParts
	disk := tb.diskParts
	tb.inmemoryParts = nil
	tb.diskParts = nil
	tb.mu.Unlock()

	for _, pw := range inmem {
		pw.decRef()
	}
	for _, pw := range disk {
		pw.decRef()
	}
	unlockErr := tb.dirLock.Unlock()
	return errors.Join(flushErr, unlockErr)
}
