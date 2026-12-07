package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"my-tiny-tsdb/fsutil"
)

const defaultRetentionCheckInterval = time.Minute

type partitionKey struct {
	year  int
	month time.Month
}

type partitionWrapper struct {
	ptn           *partition
	refCount      atomic.Int32
	mustBeDeleted atomic.Bool
}

func newPartitionWrapper(ptn *partition) *partitionWrapper {
	pw := &partitionWrapper{ptn: ptn}
	pw.refCount.Store(1)
	return pw
}

func (pw *partitionWrapper) incRef() {
	pw.refCount.Add(1)
}

func (pw *partitionWrapper) decRef() {
	if pw.refCount.Add(-1) != 0 {
		return
	}
	_ = pw.ptn.close()
	if pw.mustBeDeleted.Load() {
		_ = fsutil.RemoveDirAtomically(pw.ptn.path)
	}
}

type dataTableOptions struct {
	RetentionPeriod        time.Duration
	RetentionCheckInterval time.Duration
	FlushInterval          time.Duration
	MaxRawRows             int
	PrecisionBits          uint8
}

type dataTableStats struct {
	ActivePartitions  int
	InmemoryParts     int
	DiskParts         int
	TotalRowsCount    uint64
	TotalBytes        uint64
	MergedPartsTotal  uint64
	FlushedPartsTotal uint64
}

// dataTable 仿照 VictoriaMetrics storage.table 管理多个按自然月划分的 partition，负责写入路由、跨月查询与保留期过期清理。
type dataTable struct {
	path string
	opts dataTableOptions

	mu         sync.RWMutex
	partitions map[partitionKey]*partitionWrapper
	closed     bool

	stopCh    chan struct{}
	workersWG sync.WaitGroup
}

func openDataTable(path string, opts dataTableOptions) (*dataTable, error) {
	if err := os.MkdirAll(path, 0755); err != nil {
		return nil, fmt.Errorf("create data table dir %q: %w", path, err)
	}
	if opts.RetentionCheckInterval <= 0 {
		opts.RetentionCheckInterval = defaultRetentionCheckInterval
	}
	tb := &dataTable{
		path:       path,
		opts:       opts,
		partitions: make(map[partitionKey]*partitionWrapper),
		stopCh:     make(chan struct{}),
	}
	if err := tb.loadExistingPartitions(); err != nil {
		return nil, err
	}
	if opts.RetentionPeriod > 0 {
		tb.workersWG.Add(1)
		go tb.retentionWorker()
	}
	return tb, nil
}

func (tb *dataTable) loadExistingPartitions() error {
	entries, err := os.ReadDir(tb.path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		year, month, ok := parsePartitionDirName(name)
		if !ok {
			continue
		}
		key := partitionKey{year: year, month: month}
		tr := partitionTimeRange(year, month)
		ptn, openErr := openPartition(name, filepath.Join(tb.path, name), tr, partitionOptions{
			FlushInterval: tb.opts.FlushInterval,
			MaxRawRows:    tb.opts.MaxRawRows,
			PrecisionBits: tb.opts.PrecisionBits,
		})
		if openErr != nil {
			_ = tb.close()
			return openErr
		}
		tb.partitions[key] = newPartitionWrapper(ptn)
	}
	return nil
}

func (tb *dataTable) retentionWorker() {
	defer tb.workersWG.Done()
	ticker := time.NewTicker(tb.opts.RetentionCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-tb.stopCh:
			return
		case now := <-ticker.C:
			_, _ = tb.dropExpiredPartitions(now)
		}
	}
}

func (tb *dataTable) addRows(rows []rawRow) error {
	if len(rows) == 0 {
		return nil
	}
	firstKey := partitionKeyFromTimestamp(rows[0].Timestamp)
	allSameMonth := true
	for idx := 1; idx < len(rows); idx++ {
		if partitionKeyFromTimestamp(rows[idx].Timestamp) != firstKey {
			allSameMonth = false
			break
		}
	}
	if allSameMonth {
		return tb.addRowsToPartition(firstKey, rows)
	}

	grouped := make(map[partitionKey][]rawRow)
	for _, row := range rows {
		key := partitionKeyFromTimestamp(row.Timestamp)
		grouped[key] = append(grouped[key], row)
	}
	for key, batch := range grouped {
		if err := tb.addRowsToPartition(key, batch); err != nil {
			return err
		}
	}
	return nil
}

func (tb *dataTable) addRowsToPartition(key partitionKey, rows []rawRow) error {
	pw, err := tb.getOrCreatePartition(key)
	if err != nil {
		return err
	}
	defer pw.decRef()
	return pw.ptn.addRows(rows)
}

func (tb *dataTable) getOrCreatePartition(key partitionKey) (*partitionWrapper, error) {
	tb.mu.RLock()
	if tb.closed {
		tb.mu.RUnlock()
		return nil, fmt.Errorf("data table %q is closed", tb.path)
	}
	if pw, ok := tb.partitions[key]; ok {
		pw.incRef()
		tb.mu.RUnlock()
		return pw, nil
	}
	tb.mu.RUnlock()

	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.closed {
		return nil, fmt.Errorf("data table %q is closed", tb.path)
	}
	if pw, ok := tb.partitions[key]; ok {
		pw.incRef()
		return pw, nil
	}
	name := partitionDirName(key.year, key.month)
	tr := partitionTimeRange(key.year, key.month)
	ptn, err := openPartition(name, filepath.Join(tb.path, name), tr, partitionOptions{
		FlushInterval: tb.opts.FlushInterval,
		MaxRawRows:    tb.opts.MaxRawRows,
		PrecisionBits: tb.opts.PrecisionBits,
	})
	if err != nil {
		return nil, err
	}
	pw := newPartitionWrapper(ptn)
	tb.partitions[key] = pw
	pw.incRef()
	return pw, nil
}

func (tb *dataTable) search(tsids []TSID, tr TimeRange) (map[TSID][]Sample, error) {
	if len(tsids) == 0 || tr.MinTimestamp > tr.MaxTimestamp {
		return nil, nil
	}
	matching := tb.getOverlappingPartitions(tr)
	if len(matching) == 0 {
		return nil, nil
	}
	defer func() {
		for _, pw := range matching {
			pw.decRef()
		}
	}()

	// 各自然月分区的时间范围严格互不相交，按月升序拼接即可保持时间有序。
	combined := make(map[TSID][]Sample)
	for _, pw := range matching {
		partResults, err := pw.ptn.searchTSIDs(tsids, tr)
		if err != nil {
			return nil, err
		}
		for tsid, samples := range partResults {
			combined[tsid] = append(combined[tsid], samples...)
		}
	}
	return combined, nil
}

func (tb *dataTable) getOverlappingPartitions(tr TimeRange) []*partitionWrapper {
	tb.mu.RLock()
	defer tb.mu.RUnlock()
	if tb.closed {
		return nil
	}
	var matching []*partitionWrapper
	for _, pw := range tb.partitions {
		if pw.ptn.tr.Overlaps(tr) {
			pw.incRef()
			matching = append(matching, pw)
		}
	}
	sort.Slice(matching, func(left, right int) bool {
		return matching[left].ptn.tr.MinTimestamp < matching[right].ptn.tr.MinTimestamp
	})
	return matching
}

func (tb *dataTable) dropExpiredPartitions(now time.Time) (int, error) {
	if tb.opts.RetentionPeriod <= 0 {
		return 0, nil
	}
	cutoffMs := now.UTC().Add(-tb.opts.RetentionPeriod).UnixMilli()

	var expired []*partitionWrapper
	tb.mu.Lock()
	if tb.closed {
		tb.mu.Unlock()
		return 0, nil
	}
	for key, pw := range tb.partitions {
		if pw.ptn.tr.MaxTimestamp < cutoffMs {
			delete(tb.partitions, key)
			expired = append(expired, pw)
		}
	}
	tb.mu.Unlock()

	for _, pw := range expired {
		pw.mustBeDeleted.Store(true)
		pw.decRef()
	}
	return len(expired), nil
}

func (tb *dataTable) flush() error {
	tb.mu.RLock()
	wrappers := make([]*partitionWrapper, 0, len(tb.partitions))
	for _, pw := range tb.partitions {
		pw.incRef()
		wrappers = append(wrappers, pw)
	}
	tb.mu.RUnlock()

	var errs []error
	for _, pw := range wrappers {
		if err := pw.ptn.flush(); err != nil {
			errs = append(errs, err)
		}
		pw.decRef()
	}
	return errors.Join(errs...)
}

func (tb *dataTable) stats() dataTableStats {
	tb.mu.RLock()
	wrappers := make([]*partitionWrapper, 0, len(tb.partitions))
	for _, pw := range tb.partitions {
		pw.incRef()
		wrappers = append(wrappers, pw)
	}
	tb.mu.RUnlock()

	st := dataTableStats{ActivePartitions: len(wrappers)}
	for _, pw := range wrappers {
		ps := pw.ptn.stats()
		st.InmemoryParts += ps.InmemoryParts
		st.DiskParts += ps.DiskParts
		st.TotalRowsCount += ps.TotalRowsCount
		st.TotalBytes += ps.TotalBytes
		st.MergedPartsTotal += ps.MergedPartsTotal
		st.FlushedPartsTotal += ps.FlushedPartsTotal
		pw.decRef()
	}
	return st
}

func (tb *dataTable) close() error {
	tb.mu.Lock()
	if tb.closed {
		tb.mu.Unlock()
		return nil
	}
	tb.closed = true
	wrappers := make([]*partitionWrapper, 0, len(tb.partitions))
	for _, pw := range tb.partitions {
		wrappers = append(wrappers, pw)
	}
	tb.partitions = nil
	tb.mu.Unlock()

	close(tb.stopCh)
	tb.workersWG.Wait()

	var errs []error
	for _, pw := range wrappers {
		if err := pw.ptn.close(); err != nil {
			errs = append(errs, err)
		}
		pw.decRef()
	}
	return errors.Join(errs...)
}

func partitionKeyFromTimestamp(ts int64) partitionKey {
	utcTime := time.UnixMilli(ts).UTC()
	return partitionKey{year: utcTime.Year(), month: utcTime.Month()}
}

func partitionDirName(year int, month time.Month) string {
	return fmt.Sprintf("%04d_%02d", year, int(month))
}

func parsePartitionDirName(name string) (int, time.Month, bool) {
	if len(name) != 7 || name[4] != '_' {
		return 0, 0, false
	}
	year, err := strconv.Atoi(name[:4])
	if err != nil || year < 1 {
		return 0, 0, false
	}
	monthNum, err := strconv.Atoi(name[5:])
	if err != nil || monthNum < 1 || monthNum > 12 {
		return 0, 0, false
	}
	return year, time.Month(monthNum), true
}

func partitionTimeRange(year int, month time.Month) TimeRange {
	start := time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 1, 0).UnixMilli() - 1
	return TimeRange{
		MinTimestamp: start.UnixMilli(),
		MaxTimestamp: end,
	}
}
