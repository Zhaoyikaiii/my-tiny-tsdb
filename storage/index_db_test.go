package storage

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"my-tiny-tsdb/mergeset"
)

func TestIndexDBSearchFiltersAndPerDayIndex(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "indexdb")
	idb, err := OpenIndexDB(dir, &mergeset.TableOptions{FlushInterval: 50 * time.Millisecond})
	if err != nil {
		tb.Fatalf("OpenIndexDB failed: %v", err)
	}
	defer idb.Close()

	day1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	day2 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC).UnixMilli()

	series1 := MetricName{MetricGroup: "http_requests", Tags: []Tag{{Key: "env", Value: "prod"}, {Key: "host", Value: "web-01"}}}
	series2 := MetricName{MetricGroup: "http_requests", Tags: []Tag{{Key: "env", Value: "prod"}, {Key: "host", Value: "web-02"}}}
	series3 := MetricName{MetricGroup: "http_requests", Tags: []Tag{{Key: "env", Value: "staging"}, {Key: "host", Value: "api-01"}}}
	series4 := MetricName{MetricGroup: "cpu_usage", Tags: []Tag{{Key: "host", Value: "web-01"}}}

	tsid1, err := idb.GetOrCreateTSID(series1, day1)
	if err != nil {
		tb.Fatalf("GetOrCreateTSID series1 failed: %v", err)
	}
	tsid1Dup, err := idb.GetOrCreateTSID(MetricName{MetricGroup: "http_requests", Tags: []Tag{{Key: "host", Value: "web-01"}, {Key: "env", Value: "prod"}}}, day1+1000)
	if err != nil || tsid1Dup != tsid1 {
		tb.Fatalf("expected same TSID for reordered tags: got=%+v want=%+v err=%v", tsid1Dup, tsid1, err)
	}
	if _, err := idb.GetOrCreateTSID(series2, day1); err != nil {
		tb.Fatalf("GetOrCreateTSID series2 failed: %v", err)
	}
	if _, err := idb.GetOrCreateTSID(series3, day2); err != nil {
		tb.Fatalf("GetOrCreateTSID series3 failed: %v", err)
	}
	if _, err := idb.GetOrCreateTSID(series4, day1); err != nil {
		tb.Fatalf("GetOrCreateTSID series4 failed: %v", err)
	}

	// 按天剪枝：仅查询 day1 不应返回仅在 day2 活跃的 series3。
	day1Names, err := idb.SearchMetricNames(TimeRange{MinTimestamp: day1, MaxTimestamp: day1 + 3600_000}, []TagFilter{
		{Key: "__name__", Value: "http_requests"},
	})
	if err != nil {
		tb.Fatalf("SearchMetricNames day1 failed: %v", err)
	}
	if len(day1Names) != 2 {
		tb.Fatalf("expected 2 http_requests on day1, got %d: %v", len(day1Names), day1Names)
	}

	// 混合正则与负向匹配：host=~"web-.*" 且 env!=""。
	webProd, err := idb.SearchMetricNames(AllTimeRange, []TagFilter{
		{Key: "host", Value: "web-.*", IsRegexp: true},
		{Key: "env", Value: "", IsNegative: true},
	})
	if err != nil {
		tb.Fatalf("SearchMetricNames webProd failed: %v", err)
	}
	if len(webProd) != 2 {
		tb.Fatalf("expected 2 series matching host=~web-.* and env!=empty, got %v", webProd)
	}

	// 匹配缺失标签 env=""。
	noEnv, err := idb.SearchMetricNames(AllTimeRange, []TagFilter{
		{Key: "env", Value: ""},
	})
	if err != nil {
		tb.Fatalf("SearchMetricNames noEnv failed: %v", err)
	}
	if len(noEnv) != 1 || noEnv[0].MetricGroup != "cpu_usage" {
		tb.Fatalf("expected only cpu_usage without env tag, got %v", noEnv)
	}

	// 负向正则 host!~"web-.*"。
	notWeb, err := idb.SearchMetricNames(AllTimeRange, []TagFilter{
		{Key: "host", Value: "web-.*", IsRegexp: true, IsNegative: true},
	})
	if err != nil {
		tb.Fatalf("SearchMetricNames notWeb failed: %v", err)
	}
	if len(notWeb) != 1 || notWeb[0].GetTagValue("host") != "api-01" {
		tb.Fatalf("expected only api-01 for host!~web-.*, got %v", notWeb)
	}

	// 匹配空串的正向正则 env=~".*" 应匹配所有 4 条时间线（包含无 env 标签的 cpu_usage）。
	allByRegex, err := idb.SearchMetricNames(AllTimeRange, []TagFilter{
		{Key: "env", Value: ".*", IsRegexp: true},
	})
	if err != nil || len(allByRegex) != 4 {
		tb.Fatalf("expected 4 series for env=~.*, got %d err=%v", len(allByRegex), err)
	}

	labels, err := idb.SearchLabelNames(AllTimeRange, nil)
	if err != nil {
		tb.Fatalf("SearchLabelNames failed: %v", err)
	}
	if !reflect.DeepEqual(labels, []string{"__name__", "env", "host"}) {
		tb.Fatalf("unexpected labels: %v", labels)
	}

	hosts, err := idb.SearchLabelValues("host", AllTimeRange, nil)
	if err != nil {
		tb.Fatalf("SearchLabelValues failed: %v", err)
	}
	if !reflect.DeepEqual(hosts, []string{"api-01", "web-01", "web-02"}) {
		tb.Fatalf("unexpected hosts: %v", hosts)
	}
}

func TestIndexDBDeleteReopenAndRecreate(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "indexdb_del")
	idb, err := OpenIndexDB(dir, nil)
	if err != nil {
		tb.Fatalf("OpenIndexDB failed: %v", err)
	}

	day1 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	mn := MetricName{MetricGroup: "mem_used", Tags: []Tag{{Key: "host", Value: "node-1"}}}
	origTSID, err := idb.GetOrCreateTSID(mn, day1)
	if err != nil {
		tb.Fatalf("GetOrCreateTSID failed: %v", err)
	}
	deleted, err := idb.DeleteSeries([]TagFilter{{Key: "host", Value: "node-1"}})
	if err != nil || deleted != 1 {
		tb.Fatalf("expected 1 deleted series, got=%d err=%v", deleted, err)
	}
	foundAfterDelete, err := idb.SearchTSIDs(AllTimeRange, []TagFilter{{Key: "host", Value: "node-1"}})
	if err != nil || len(foundAfterDelete) != 0 {
		tb.Fatalf("expected 0 series after delete, got=%v err=%v", foundAfterDelete, err)
	}
	if err := idb.Close(); err != nil {
		tb.Fatalf("Close failed: %v", err)
	}

	reopened, err := OpenIndexDB(dir, nil)
	if err != nil {
		tb.Fatalf("reopen IndexDB failed: %v", err)
	}
	defer reopened.Close()

	foundAfterReopen, err := reopened.SearchTSIDs(AllTimeRange, []TagFilter{{Key: "host", Value: "node-1"}})
	if err != nil || len(foundAfterReopen) != 0 {
		tb.Fatalf("expected 0 series after reopen, got=%v err=%v", foundAfterReopen, err)
	}

	// 删除后再次写入同名时间线应分配新的 MetricID 且立即可查。
	newTSID, err := reopened.GetOrCreateTSID(mn, day1+msecPerDay)
	if err != nil {
		tb.Fatalf("recreate GetOrCreateTSID failed: %v", err)
	}
	if newTSID.MetricID == origTSID.MetricID {
		tb.Fatalf("expected recreated series to allocate fresh MetricID, got same %d", newTSID.MetricID)
	}
	foundRecreated, err := reopened.SearchTSIDs(AllTimeRange, []TagFilter{{Key: "host", Value: "node-1"}})
	if err != nil || len(foundRecreated) != 1 || foundRecreated[0] != newTSID {
		tb.Fatalf("expected recreated TSID %+v, got=%+v err=%v", newTSID, foundRecreated, err)
	}
}
