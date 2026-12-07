package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"my-tiny-tsdb/fsutil"
	"my-tiny-tsdb/mergeset"
)

// StorageOptions 配置时序存储引擎的数据保留期、刷盘频率与压缩精度。
type StorageOptions struct {
	// RetentionPeriod 数据保留时长；0 表示永久保留。
	RetentionPeriod        time.Duration
	RetentionCheckInterval time.Duration
	FlushInterval          time.Duration
	MaxRawRows             int
	MaxIndexRawBytes       int
	PrecisionBits          uint8
}

// StorageStats 汇总 TSDB 存储层与索引层的运行时可观测指标。
type StorageStats struct {
	RowsAddedTotal        uint64
	RowsStored            uint64
	ActivePartitions      int
	DataInmemoryParts     int
	DataDiskParts         int
	DataTotalBytes        uint64
	DataMergedPartsTotal  uint64
	DataFlushedPartsTotal uint64
	IndexStats            mergeset.TableStats
}

// Storage 是仿照 VictoriaMetrics storage.Storage 构建的单机时序数据库存储引擎。
// 目录结构：<path>/flock.lock、<path>/indexdb/（倒排索引）、<path>/data/<YYYY_MM>/（按月列式数据分片）。
type Storage struct {
	path    string
	opts    StorageOptions
	dirLock *fsutil.DirLock
	indexDB *IndexDB
	table   *dataTable

	closeMu        sync.RWMutex
	closed         bool
	rowsAddedTotal atomic.Uint64
}

// OpenStorage 打开或初始化指定目录的时序数据库存储引擎。
func OpenStorage(path string, opts *StorageOptions) (*Storage, error) {
	resolved := StorageOptions{
		FlushInterval: defaultDataFlushInterval,
		MaxRawRows:    defaultMaxRawRows,
		PrecisionBits: defaultPrecisionBits,
	}
	if opts != nil {
		if opts.RetentionPeriod > 0 {
			resolved.RetentionPeriod = opts.RetentionPeriod
		}
		if opts.RetentionCheckInterval > 0 {
			resolved.RetentionCheckInterval = opts.RetentionCheckInterval
		}
		if opts.FlushInterval > 0 {
			resolved.FlushInterval = opts.FlushInterval
		}
		if opts.MaxRawRows > 0 {
			resolved.MaxRawRows = opts.MaxRawRows
		}
		if opts.MaxIndexRawBytes > 0 {
			resolved.MaxIndexRawBytes = opts.MaxIndexRawBytes
		}
		if opts.PrecisionBits > 0 {
			resolved.PrecisionBits = opts.PrecisionBits
		}
	}

	dirLock, err := fsutil.LockDir(path)
	if err != nil {
		return nil, err
	}

	indexDB, err := OpenIndexDB(filepath.Join(path, "indexdb"), &mergeset.TableOptions{
		FlushInterval:    resolved.FlushInterval,
		MaxRawItemsBytes: resolved.MaxIndexRawBytes,
	})
	if err != nil {
		_ = dirLock.Unlock()
		return nil, err
	}

	table, err := openDataTable(filepath.Join(path, "data"), dataTableOptions{
		RetentionPeriod:        resolved.RetentionPeriod,
		RetentionCheckInterval: resolved.RetentionCheckInterval,
		FlushInterval:          resolved.FlushInterval,
		MaxRawRows:             resolved.MaxRawRows,
		PrecisionBits:          resolved.PrecisionBits,
	})
	if err != nil {
		_ = indexDB.Close()
		_ = dirLock.Unlock()
		return nil, err
	}

	return &Storage{
		path:    path,
		opts:    resolved,
		dirLock: dirLock,
		indexDB: indexDB,
		table:   table,
	}, nil
}

// AddRows 批量写入时间序列采样点，自动完成指标规范化、倒排索引注册与按月路由存储。
func (st *Storage) AddRows(rows []MetricRow) error {
	if len(rows) == 0 {
		return nil
	}
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return fmt.Errorf("storage %q is closed", st.path)
	}

	var minAllowedTs int64
	hasRetention := st.opts.RetentionPeriod > 0
	if hasRetention {
		minAllowedTs = time.Now().UTC().Add(-st.opts.RetentionPeriod).UnixMilli()
	}

	rawBatch := make([]rawRow, 0, len(rows))
	for idx := range rows {
		row := &rows[idx]
		if hasRetention && row.Timestamp < minAllowedTs {
			continue
		}
		tsid, err := st.indexDB.GetOrCreateTSID(row.MetricName, row.Timestamp)
		if err != nil {
			return err
		}
		rawBatch = append(rawBatch, rawRow{
			TSID:      tsid,
			Timestamp: row.Timestamp,
			Value:     row.Value,
		})
	}
	if len(rawBatch) == 0 {
		return nil
	}
	if err := st.table.addRows(rawBatch); err != nil {
		return err
	}
	st.rowsAddedTotal.Add(uint64(len(rawBatch)))
	return nil
}

// Search 在指定时间范围 tr 内按标签过滤器检索所有匹配时间线及其有序采样序列。
func (st *Storage) Search(tr TimeRange, filters []TagFilter) ([]TimeSeries, error) {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return nil, fmt.Errorf("storage %q is closed", st.path)
	}
	if tr.MinTimestamp > tr.MaxTimestamp {
		return nil, nil
	}

	tsids, err := st.indexDB.SearchTSIDs(tr, filters)
	if err != nil {
		return nil, err
	}
	if len(tsids) == 0 {
		return nil, nil
	}

	samplesByTSID, err := st.table.search(tsids, tr)
	if err != nil {
		return nil, err
	}
	if len(samplesByTSID) == 0 {
		return nil, nil
	}

	seriesList := make([]TimeSeries, 0, len(samplesByTSID))
	for _, tsid := range tsids {
		samples := samplesByTSID[tsid]
		if len(samples) == 0 {
			continue
		}
		mn, found, lookupErr := st.indexDB.SearchMetricName(tsid.MetricID)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if !found {
			continue
		}
		seriesList = append(seriesList, TimeSeries{
			MetricName: mn,
			Samples:    samples,
		})
	}
	sort.Slice(seriesList, func(left, right int) bool {
		return seriesList[left].MetricName.String() < seriesList[right].MetricName.String()
	})
	return seriesList, nil
}

// SearchMetricNames 查询满足条件的活跃时间线元数据。
func (st *Storage) SearchMetricNames(tr TimeRange, filters []TagFilter) ([]MetricName, error) {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return nil, fmt.Errorf("storage %q is closed", st.path)
	}
	names, err := st.indexDB.SearchMetricNames(tr, filters)
	if err != nil {
		return nil, err
	}
	sort.Slice(names, func(left, right int) bool {
		return names[left].String() < names[right].String()
	})
	return names, nil
}

// SearchLabelNames 查询满足条件的全部标签名。
func (st *Storage) SearchLabelNames(tr TimeRange, filters []TagFilter) ([]string, error) {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return nil, fmt.Errorf("storage %q is closed", st.path)
	}
	return st.indexDB.SearchLabelNames(tr, filters)
}

// SearchLabelValues 查询指定标签名的全部去重标签值。
func (st *Storage) SearchLabelValues(labelName string, tr TimeRange, filters []TagFilter) ([]string, error) {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return nil, fmt.Errorf("storage %q is closed", st.path)
	}
	return st.indexDB.SearchLabelValues(labelName, tr, filters)
}

// DeleteSeries 逻辑删除匹配过滤条件的时间线，后续查询不再可见。
func (st *Storage) DeleteSeries(filters []TagFilter) (int, error) {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return 0, fmt.Errorf("storage %q is closed", st.path)
	}
	return st.indexDB.DeleteSeries(filters)
}

// DropExpiredPartitions 主动触发一次基于 now 的过期月份分区清理，返回被删除的分区数。
func (st *Storage) DropExpiredPartitions(now time.Time) (int, error) {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return 0, fmt.Errorf("storage %q is closed", st.path)
	}
	return st.table.dropExpiredPartitions(now)
}

// Flush 强制刷新倒排索引与所有数据分区的内存数据到磁盘。
func (st *Storage) Flush() error {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return fmt.Errorf("storage %q is closed", st.path)
	}
	return errors.Join(st.indexDB.Flush(), st.table.flush())
}

// Stats 返回存储引擎与索引库的实时运行指标。
func (st *Storage) Stats() StorageStats {
	st.closeMu.RLock()
	defer st.closeMu.RUnlock()
	if st.closed {
		return StorageStats{RowsAddedTotal: st.rowsAddedTotal.Load()}
	}
	dtStats := st.table.stats()
	return StorageStats{
		RowsAddedTotal:        st.rowsAddedTotal.Load(),
		RowsStored:            dtStats.TotalRowsCount,
		ActivePartitions:      dtStats.ActivePartitions,
		DataInmemoryParts:     dtStats.InmemoryParts,
		DataDiskParts:         dtStats.DiskParts,
		DataTotalBytes:        dtStats.TotalBytes,
		DataMergedPartsTotal:  dtStats.MergedPartsTotal,
		DataFlushedPartsTotal: dtStats.FlushedPartsTotal,
		IndexStats:            st.indexDB.Stats(),
	}
}

// Close 优雅关闭所有后台协程、刷盘持久化并释放目录锁。
func (st *Storage) Close() error {
	st.closeMu.Lock()
	if st.closed {
		st.closeMu.Unlock()
		return nil
	}
	st.closed = true
	st.closeMu.Unlock()

	tableErr := st.table.close()
	indexErr := st.indexDB.Close()
	lockErr := st.dirLock.Unlock()
	return errors.Join(tableErr, indexErr, lockErr)
}
