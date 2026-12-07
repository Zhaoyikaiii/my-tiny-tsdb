package query

import (
	"math"
	"path/filepath"
	"testing"
	"time"

	"my-tiny-tsdb/storage"
)

func TestQueryInstantRollupAggregationAndBinary(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "query_tsdb")
	st, err := storage.OpenStorage(dir, &storage.StorageOptions{FlushInterval: 50 * time.Millisecond})
	if err != nil {
		tb.Fatalf("OpenStorage failed: %v", err)
	}
	defer st.Close()

	base := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	reqA := storage.MetricName{MetricGroup: "http_requests_total", Tags: []storage.Tag{{Key: "env", Value: "prod"}, {Key: "host", Value: "web-1"}}}
	reqB := storage.MetricName{MetricGroup: "http_requests_total", Tags: []storage.Tag{{Key: "env", Value: "prod"}, {Key: "host", Value: "web-2"}}}
	errA := storage.MetricName{MetricGroup: "http_errors_total", Tags: []storage.Tag{{Key: "env", Value: "prod"}, {Key: "host", Value: "web-1"}}}
	errB := storage.MetricName{MetricGroup: "http_errors_total", Tags: []storage.Tag{{Key: "env", Value: "prod"}, {Key: "host", Value: "web-2"}}}

	// web-1 在 0s..120s 每 30s 增加 60（速率 2/s）；web-2 在 t=60s 模拟计数器重启归零后再增 30（总增量 30+30+30=90 over 90s -> 1/s）。
	rows := []storage.MetricRow{
		{MetricName: reqA, Timestamp: base.UnixMilli(), Value: 100},
		{MetricName: reqA, Timestamp: base.Add(30 * time.Second).UnixMilli(), Value: 160},
		{MetricName: reqA, Timestamp: base.Add(60 * time.Second).UnixMilli(), Value: 220},
		{MetricName: reqA, Timestamp: base.Add(90 * time.Second).UnixMilli(), Value: 280},
		{MetricName: reqB, Timestamp: base.UnixMilli(), Value: 50},
		{MetricName: reqB, Timestamp: base.Add(30 * time.Second).UnixMilli(), Value: 80},
		{MetricName: reqB, Timestamp: base.Add(60 * time.Second).UnixMilli(), Value: 30},
		{MetricName: reqB, Timestamp: base.Add(90 * time.Second).UnixMilli(), Value: 60},
		{MetricName: errA, Timestamp: base.Add(90 * time.Second).UnixMilli(), Value: 14},
		{MetricName: errB, Timestamp: base.Add(90 * time.Second).UnixMilli(), Value: 6},
	}
	if err := st.AddRows(rows); err != nil {
		tb.Fatalf("AddRows failed: %v", err)
	}

	eng := NewEngine(st, 5*time.Minute)
	evalAt := base.Add(90 * time.Second)

	// 1. rate + sum by (env)：web-1 rate=2/s，web-2 rate=1/s，合计 3/s。
	res, err := eng.EvalInstant(`sum by (env) (rate(http_requests_total{env="prod"}[2m]))`, evalAt)
	if err != nil {
		tb.Fatalf("EvalInstant sum(rate) failed: %v", err)
	}
	if res.Type != ResultTypeVector || len(res.Vector) != 1 {
		tb.Fatalf("unexpected sum(rate) result: %+v", res)
	}
	if math.Abs(res.Vector[0].Value-3.0) > 1e-9 || res.Vector[0].Metric.GetTagValue("env") != "prod" {
		tb.Fatalf("unexpected sum(rate) sample: %+v", res.Vector[0])
	}

	// 2. 向量相除（按标签自动匹配）计算错误率百分比并按阈值过滤。
	ratioRes, err := eng.EvalInstant(`(http_errors_total / http_requests_total) * 100 > 6`, evalAt)
	if err != nil {
		tb.Fatalf("EvalInstant ratio failed: %v", err)
	}
	// web-1: 14/280*100 = 5% (过滤掉); web-2: 6/60*100 = 10% (保留)。
	if len(ratioRes.Vector) != 1 || ratioRes.Vector[0].Metric.GetTagValue("host") != "web-2" || math.Abs(ratioRes.Vector[0].Value-10.0) > 1e-9 {
		tb.Fatalf("unexpected ratio result: %+v", ratioRes.Vector)
	}

	// 3. topk(1, avg_over_time(...))。
	topRes, err := eng.EvalInstant(`topk(1, avg_over_time(http_requests_total[2m]))`, evalAt)
	if err != nil {
		tb.Fatalf("EvalInstant topk failed: %v", err)
	}
	if len(topRes.Vector) != 1 || topRes.Vector[0].Metric.GetTagValue("host") != "web-1" || math.Abs(topRes.Vector[0].Value-190.0) > 1e-9 {
		tb.Fatalf("unexpected topk result: %+v", topRes.Vector)
	}

	// 4. 区间查询 EvalRange。
	rangeRes, err := eng.EvalRange(`sum(http_requests_total)`, base, base.Add(90*time.Second), 30*time.Second)
	if err != nil {
		tb.Fatalf("EvalRange failed: %v", err)
	}
	if rangeRes.Type != ResultTypeMatrix || len(rangeRes.Matrix) != 1 || len(rangeRes.Matrix[0].Samples) != 4 {
		tb.Fatalf("unexpected EvalRange result: %+v", rangeRes)
	}
	wantSums := []float64{150, 240, 250, 340}
	for idx, want := range wantSums {
		got := rangeRes.Matrix[0].Samples[idx].Value
		if math.Abs(got-want) > 1e-9 {
			tb.Fatalf("range sum[%d] mismatch: got=%v want=%v", idx, got, want)
		}
	}

	// 5. 后缀 grouping、without、increase、irate、delta、abs 与标量算术。
	incRes, err := eng.EvalInstant(`sum(increase(http_requests_total{env="prod",}[2m])) without (host)`, evalAt)
	if err != nil || len(incRes.Vector) != 1 || math.Abs(incRes.Vector[0].Value-270.0) > 1e-9 {
		tb.Fatalf("unexpected increase without(host) result: %+v err=%v", incRes, err)
	}
	irateRes, err := eng.EvalInstant(`irate(http_requests_total{host="web-2"}[2m])`, evalAt)
	if err != nil || len(irateRes.Vector) != 1 || math.Abs(irateRes.Vector[0].Value-1.0) > 1e-9 {
		tb.Fatalf("unexpected irate result: %+v err=%v", irateRes, err)
	}
	deltaRes, err := eng.EvalInstant(`delta(http_requests_total{host="web-1"}[2m])`, evalAt)
	if err != nil || len(deltaRes.Vector) != 1 || math.Abs(deltaRes.Vector[0].Value-180.0) > 1e-9 {
		tb.Fatalf("unexpected delta result: %+v err=%v", deltaRes, err)
	}
	scalarRes, err := eng.EvalInstant(`abs(-3 * 4 + 2)`, evalAt)
	if err != nil || scalarRes.Type != ResultTypeScalar || math.Abs(scalarRes.Scalar.Value-10.0) > 1e-9 {
		tb.Fatalf("unexpected scalar expr result: %+v err=%v", scalarRes, err)
	}
}
