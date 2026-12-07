package storage

import (
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestStorageWriteQueryDedupAndReopen(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "tsdb")
	st, err := OpenStorage(dir, &StorageOptions{
		FlushInterval: 30 * time.Millisecond,
		MaxRawRows:    1024,
	})
	if err != nil {
		tb.Fatalf("OpenStorage failed: %v", err)
	}

	baseTs := time.Date(2026, 11, 30, 23, 59, 0, 0, time.UTC).UnixMilli()
	cpuA := MetricName{MetricGroup: "cpu_usage", Tags: []Tag{{Key: "host", Value: "srv-a"}, {Key: "env", Value: "prod"}}}
	cpuB := MetricName{MetricGroup: "cpu_usage", Tags: []Tag{{Key: "host", Value: "srv-b"}, {Key: "env", Value: "prod"}}}

	// 跨越 2026_11 与 2026_12 两个自然月分区，且故意乱序写入并对同一时间戳覆盖更新。
	batch1 := []MetricRow{
		{MetricName: cpuA, Timestamp: baseTs + 120_000, Value: 30.5},
		{MetricName: cpuA, Timestamp: baseTs, Value: 10.25},
		{MetricName: cpuA, Timestamp: baseTs + 60_000, Value: 20.0},
		{MetricName: cpuB, Timestamp: baseTs + 60_000, Value: 55.5},
	}
	if err := st.AddRows(batch1); err != nil {
		tb.Fatalf("AddRows batch1 failed: %v", err)
	}
	if err := st.Flush(); err != nil {
		tb.Fatalf("Flush batch1 failed: %v", err)
	}

	// 覆盖 baseTs + 60_000 的旧值 20.0 -> 25.75，验证跨分片按新覆盖旧语义。
	batch2 := []MetricRow{
		{MetricName: cpuA, Timestamp: baseTs + 60_000, Value: 25.75},
		{MetricName: cpuA, Timestamp: baseTs + 180_000, Value: 40.125},
	}
	if err := st.AddRows(batch2); err != nil {
		tb.Fatalf("AddRows batch2 failed: %v", err)
	}

	checkResults := func(engine *Storage, stage string) {
		tb.Helper()
		series, searchErr := engine.Search(
			TimeRange{MinTimestamp: baseTs, MaxTimestamp: baseTs + 180_000},
			[]TagFilter{{Key: "__name__", Value: "cpu_usage"}, {Key: "host", Value: "srv-a"}},
		)
		if searchErr != nil {
			tb.Fatalf("%s Search failed: %v", stage, searchErr)
		}
		if len(series) != 1 {
			tb.Fatalf("%s expected 1 series, got %d", stage, len(series))
		}
		want := []Sample{
			{Timestamp: baseTs, Value: 10.25},
			{Timestamp: baseTs + 60_000, Value: 25.75},
			{Timestamp: baseTs + 120_000, Value: 30.5},
			{Timestamp: baseTs + 180_000, Value: 40.125},
		}
		got := series[0].Samples
		if len(got) != len(want) {
			tb.Fatalf("%s sample count mismatch: got=%+v want=%+v", stage, got, want)
		}
		for idx := range want {
			if got[idx].Timestamp != want[idx].Timestamp || math.Abs(got[idx].Value-want[idx].Value) > 1e-12 {
				tb.Fatalf("%s sample[%d] mismatch: got=%+v want=%+v", stage, idx, got[idx], want[idx])
			}
		}
	}

	checkResults(st, "before-close")

	stats := st.Stats()
	if stats.ActivePartitions != 2 {
		tb.Fatalf("expected 2 monthly partitions (2026_11 & 2026_12), got %d", stats.ActivePartitions)
	}

	if err := st.Close(); err != nil {
		tb.Fatalf("Close failed: %v", err)
	}

	reopened, err := OpenStorage(dir, nil)
	if err != nil {
		tb.Fatalf("reopen OpenStorage failed: %v", err)
	}
	defer reopened.Close()

	checkResults(reopened, "after-reopen")
}

func TestStorageMultiBlockLSMMergeAndCompression(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "merge_tsdb")
	st, err := OpenStorage(dir, &StorageOptions{
		FlushInterval: 20 * time.Millisecond,
		MaxRawRows:    2000,
	})
	if err != nil {
		tb.Fatalf("OpenStorage failed: %v", err)
	}
	defer st.Close()

	baseTs := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC).UnixMilli()
	metric := MetricName{MetricGroup: "high_freq_counter", Tags: []Tag{{Key: "instance", Value: "node-1"}}}

	// 单条时间线写入 20000 个点（超过 8192/块，强制切分多个 data block 并触发多次后台 LSM 合并）。
	const totalPoints = 20000
	const batchSize = 2000
	for batch := 0; batch < totalPoints/batchSize; batch++ {
		rows := make([]MetricRow, 0, batchSize)
		for idx := 0; idx < batchSize; idx++ {
			seq := batch*batchSize + idx
			rows = append(rows, MetricRow{
				MetricName: metric,
				Timestamp:  baseTs + int64(seq)*1000,
				Value:      float64(seq) * 0.5,
			})
		}
		if err := st.AddRows(rows); err != nil {
			tb.Fatalf("AddRows batch %d failed: %v", batch, err)
		}
		if err := st.Flush(); err != nil {
			tb.Fatalf("Flush batch %d failed: %v", batch, err)
		}
	}

	stats := st.Stats()
	if stats.DataMergedPartsTotal == 0 {
		tb.Fatalf("expected data LSM merges to run, stats=%+v", stats)
	}
	// 20000 * 16B = 320KB 原始数据，经列式增量压缩后应显著小于 80KB。
	if stats.DataTotalBytes >= 80*1024 {
		tb.Fatalf("expected strong columnar compression (<80KB), got %d bytes", stats.DataTotalBytes)
	}

	// 验证全量查询与子区间精确剪枝查询。
	allSeries, err := st.Search(TimeRange{MinTimestamp: baseTs, MaxTimestamp: baseTs + int64(totalPoints)*1000}, []TagFilter{
		{Key: "__name__", Value: "high_freq_counter"},
	})
	if err != nil || len(allSeries) != 1 || len(allSeries[0].Samples) != totalPoints {
		tb.Fatalf("expected %d samples, got series=%d err=%v", totalPoints, len(allSeries), err)
	}
	for idx, sample := range allSeries[0].Samples {
		wantTs := baseTs + int64(idx)*1000
		wantVal := float64(idx) * 0.5
		if sample.Timestamp != wantTs || sample.Value != wantVal {
			tb.Fatalf("sample[%d] mismatch: got=(%d,%v) want=(%d,%v)", idx, sample.Timestamp, sample.Value, wantTs, wantVal)
		}
	}

	subStart := baseTs + 9000*1000
	subEnd := baseTs + 9500*1000
	subSeries, err := st.Search(TimeRange{MinTimestamp: subStart, MaxTimestamp: subEnd}, []TagFilter{
		{Key: "instance", Value: "node-1"},
	})
	if err != nil || len(subSeries) != 1 || len(subSeries[0].Samples) != 501 {
		tb.Fatalf("expected 501 samples in subrange, got=%d err=%v", len(subSeries[0].Samples), err)
	}
}

func TestStorageRetentionAndDeleteSeries(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "retention_tsdb")
	st, err := OpenStorage(dir, &StorageOptions{
		RetentionPeriod: 35 * 24 * time.Hour,
		FlushInterval:   50 * time.Millisecond,
	})
	if err != nil {
		tb.Fatalf("OpenStorage failed: %v", err)
	}
	defer st.Close()

	now := time.Now().UTC()
	// 使用不带保留期的引擎先写入旧月份数据，再以带保留期配置重新打开测试过期清理。
	if err := st.Close(); err != nil {
		tb.Fatalf("Close failed: %v", err)
	}

	seed, err := OpenStorage(dir, &StorageOptions{FlushInterval: 50 * time.Millisecond})
	if err != nil {
		tb.Fatalf("seed OpenStorage failed: %v", err)
	}
	oldMonthTs := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC).UnixMilli()
	recentTs := now.Add(-2 * time.Hour).UnixMilli()
	mnOld := MetricName{MetricGroup: "disk_free", Tags: []Tag{{Key: "host", Value: "old-node"}}}
	mnNew := MetricName{MetricGroup: "disk_free", Tags: []Tag{{Key: "host", Value: "new-node"}}}
	if err := seed.AddRows([]MetricRow{
		{MetricName: mnOld, Timestamp: oldMonthTs, Value: 100},
		{MetricName: mnNew, Timestamp: recentTs, Value: 200},
	}); err != nil {
		tb.Fatalf("seed AddRows failed: %v", err)
	}
	if err := seed.Close(); err != nil {
		tb.Fatalf("seed Close failed: %v", err)
	}

	st, err = OpenStorage(dir, &StorageOptions{
		RetentionPeriod: 30 * 24 * time.Hour,
		FlushInterval:   50 * time.Millisecond,
	})
	if err != nil {
		tb.Fatalf("reopen with retention failed: %v", err)
	}
	defer st.Close()

	dropped, err := st.DropExpiredPartitions(now)
	if err != nil || dropped != 1 {
		tb.Fatalf("expected 1 dropped partition, got=%d err=%v", dropped, err)
	}
	if st.Stats().ActivePartitions != 1 {
		tb.Fatalf("expected 1 remaining partition, got=%d", st.Stats().ActivePartitions)
	}

	// 删除剩余时间线后查询应为空。
	deleted, err := st.DeleteSeries([]TagFilter{{Key: "host", Value: "new-node"}})
	if err != nil || deleted != 1 {
		tb.Fatalf("expected 1 deleted series, got=%d err=%v", deleted, err)
	}
	series, err := st.Search(AllTimeRange, []TagFilter{{Key: "__name__", Value: "disk_free"}})
	if err != nil || len(series) != 0 {
		tb.Fatalf("expected 0 series after retention+delete, got=%v err=%v", series, err)
	}
}

func TestStorageConcurrentReadWrite(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "concurrent_tsdb")
	st, err := OpenStorage(dir, &StorageOptions{
		FlushInterval: 15 * time.Millisecond,
		MaxRawRows:    128,
	})
	if err != nil {
		tb.Fatalf("OpenStorage failed: %v", err)
	}
	defer st.Close()

	baseTs := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC).UnixMilli()
	var wg sync.WaitGroup
	for writerID := 0; writerID < 4; writerID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			mn := MetricName{
				MetricGroup: "req_latency",
				Tags:        []Tag{{Key: "worker", Value: fmt.Sprintf("w-%d", id)}},
			}
			for seq := 0; seq < 150; seq++ {
				if writeErr := st.AddRows([]MetricRow{{
					MetricName: mn,
					Timestamp:  baseTs + int64(seq)*1000,
					Value:      float64(id*1000 + seq),
				}}); writeErr != nil {
					tb.Errorf("AddRows worker %d failed: %v", id, writeErr)
					return
				}
			}
		}(writerID)
	}
	for readerID := 0; readerID < 4; readerID++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tr := TimeRange{MinTimestamp: baseTs, MaxTimestamp: baseTs + 200_000}
			for round := 0; round < 25; round++ {
				if _, searchErr := st.Search(tr, []TagFilter{{Key: "__name__", Value: "req_latency"}}); searchErr != nil {
					tb.Errorf("Search failed: %v", searchErr)
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}
	wg.Wait()

	series, err := st.Search(TimeRange{MinTimestamp: baseTs, MaxTimestamp: baseTs + 200_000}, []TagFilter{
		{Key: "__name__", Value: "req_latency"},
	})
	if err != nil {
		tb.Fatalf("final Search failed: %v", err)
	}
	if len(series) != 4 {
		tb.Fatalf("expected 4 worker series, got %d", len(series))
	}
	for _, item := range series {
		if len(item.Samples) != 150 {
			tb.Fatalf("expected 150 samples for %s, got %d", item.MetricName.String(), len(item.Samples))
		}
	}
}
