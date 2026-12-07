package query

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"my-tiny-tsdb/storage"
)

// ResultType 标识 PromQL 求值结果类型（与 Prometheus HTTP API 对齐）。
type ResultType string

const (
	ResultTypeScalar ResultType = "scalar"
	ResultTypeVector ResultType = "vector"
	ResultTypeMatrix ResultType = "matrix"

	defaultLookbackDelta = 5 * time.Minute
)

// VectorSample 表示即时向量结果中的单条时间线采样。
type VectorSample struct {
	Metric    storage.MetricName
	Timestamp int64
	Value     float64
}

// MatrixSeries 表示区间向量结果中的单条时间线及其采样序列。
type MatrixSeries struct {
	Metric  storage.MetricName
	Samples []storage.Sample
}

// EvalResult 封装 PromQL 即时或区间求值的统一返回结构。
type EvalResult struct {
	Type   ResultType
	Scalar *storage.Sample
	Vector []VectorSample
	Matrix []MatrixSeries
}

// Engine 面向 storage.Storage 提供 PromQL 即时查询与区间查询求值能力。
type Engine struct {
	st            *storage.Storage
	lookbackDelta time.Duration
}

// NewEngine 创建绑定到指定存储引擎的 PromQL 查询引擎。
func NewEngine(st *storage.Storage, lookbackDelta time.Duration) *Engine {
	if lookbackDelta <= 0 {
		lookbackDelta = defaultLookbackDelta
	}
	return &Engine{
		st:            st,
		lookbackDelta: lookbackDelta,
	}
}

type evalContext struct {
	engine     *Engine
	prefetchTR storage.TimeRange
	cache      map[string][]storage.TimeSeries
}

func (ctx *evalContext) loadSeries(filters []storage.TagFilter) ([]storage.TimeSeries, error) {
	key := selectorCacheKey(filters)
	if cached, ok := ctx.cache[key]; ok {
		return cached, nil
	}
	series, err := ctx.engine.st.Search(ctx.prefetchTR, filters)
	if err != nil {
		return nil, err
	}
	ctx.cache[key] = series
	return series, nil
}

func selectorCacheKey(filters []storage.TagFilter) string {
	var builder strings.Builder
	for _, tf := range filters {
		builder.WriteString(tf.Key)
		builder.WriteByte(0)
		builder.WriteString(tf.Value)
		builder.WriteByte(0)
		if tf.IsNegative {
			builder.WriteByte('!')
		}
		if tf.IsRegexp {
			builder.WriteByte('~')
		}
		builder.WriteByte(1)
	}
	return builder.String()
}

func maxExprLookback(expr Expr, defaultLookback time.Duration) time.Duration {
	maxDur := defaultLookback
	var walk func(node Expr)
	walk = func(node Expr) {
		switch typed := node.(type) {
		case *MatrixSelector:
			if typed.Range > maxDur {
				maxDur = typed.Range
			}
		case *CallExpr:
			for _, arg := range typed.Args {
				walk(arg)
			}
		case *AggregateExpr:
			walk(typed.Expr)
			if typed.Param != nil {
				walk(typed.Param)
			}
		case *UnaryExpr:
			walk(typed.Expr)
		case *BinaryExpr:
			walk(typed.Left)
			walk(typed.Right)
		}
	}
	walk(expr)
	return maxDur
}

// EvalInstant 在指定时间点 evalTime 对 PromQL 表达式执行即时求值。
func (eng *Engine) EvalInstant(queryStr string, evalTime time.Time) (*EvalResult, error) {
	expr, err := ParseExpr(queryStr)
	if err != nil {
		return nil, err
	}
	evalTs := evalTime.UTC().UnixMilli()
	lookback := maxExprLookback(expr, eng.lookbackDelta)
	ctx := &evalContext{
		engine: eng,
		prefetchTR: storage.TimeRange{
			MinTimestamp: evalTs - lookback.Milliseconds(),
			MaxTimestamp: evalTs,
		},
		cache: make(map[string][]storage.TimeSeries),
	}
	return ctx.evalNode(expr, evalTs)
}

// EvalRange 在 [start, end] 区间内按固定步长 step 执行 PromQL 区间求值，返回 Matrix 结果。
func (eng *Engine) EvalRange(queryStr string, start, end time.Time, step time.Duration) (*EvalResult, error) {
	if step <= 0 {
		return nil, fmt.Errorf("query_range step must be positive")
	}
	startTs := start.UTC().UnixMilli()
	endTs := end.UTC().UnixMilli()
	if startTs > endTs {
		return nil, fmt.Errorf("query_range start (%d) must be <= end (%d)", startTs, endTs)
	}
	expr, err := ParseExpr(queryStr)
	if err != nil {
		return nil, err
	}
	if _, isMatrix := expr.(*MatrixSelector); isMatrix {
		return nil, fmt.Errorf("range query cannot directly evaluate raw matrix selector")
	}

	lookback := maxExprLookback(expr, eng.lookbackDelta)
	ctx := &evalContext{
		engine: eng,
		prefetchTR: storage.TimeRange{
			MinTimestamp: startTs - lookback.Milliseconds(),
			MaxTimestamp: endTs,
		},
		cache: make(map[string][]storage.TimeSeries),
	}

	stepMs := step.Milliseconds()
	if stepMs <= 0 {
		stepMs = 1
	}
	seriesMap := make(map[string]*MatrixSeries)
	for currTs := startTs; currTs <= endTs; currTs += stepMs {
		res, evalErr := ctx.evalNode(expr, currTs)
		if evalErr != nil {
			return nil, evalErr
		}
		switch res.Type {
		case ResultTypeScalar:
			entry, ok := seriesMap[""]
			if !ok {
				entry = &MatrixSeries{}
				seriesMap[""] = entry
			}
			entry.Samples = append(entry.Samples, storage.Sample{Timestamp: currTs, Value: res.Scalar.Value})
		case ResultTypeVector:
			for _, sample := range res.Vector {
				metricKey := sample.Metric.String()
				entry, ok := seriesMap[metricKey]
				if !ok {
					entry = &MatrixSeries{Metric: sample.Metric.Clone()}
					seriesMap[metricKey] = entry
				}
				entry.Samples = append(entry.Samples, storage.Sample{Timestamp: currTs, Value: sample.Value})
			}
		default:
			return nil, fmt.Errorf("unsupported range result type %q", res.Type)
		}
	}

	matrix := make([]MatrixSeries, 0, len(seriesMap))
	for _, entry := range seriesMap {
		matrix = append(matrix, *entry)
	}
	sort.Slice(matrix, func(left, right int) bool {
		return matrix[left].Metric.String() < matrix[right].Metric.String()
	})
	return &EvalResult{Type: ResultTypeMatrix, Matrix: matrix}, nil
}

func (ctx *evalContext) evalNode(expr Expr, evalTs int64) (*EvalResult, error) {
	switch typed := expr.(type) {
	case *NumberLiteral:
		return &EvalResult{
			Type:   ResultTypeScalar,
			Scalar: &storage.Sample{Timestamp: evalTs, Value: typed.Val},
		}, nil
	case *VectorSelector:
		return ctx.evalVectorSelector(typed, evalTs)
	case *MatrixSelector:
		return ctx.evalMatrixSelector(typed, evalTs)
	case *UnaryExpr:
		return ctx.evalUnary(typed, evalTs)
	case *BinaryExpr:
		return ctx.evalBinary(typed, evalTs)
	case *CallExpr:
		return ctx.evalCall(typed, evalTs)
	case *AggregateExpr:
		return ctx.evalAggregate(typed, evalTs)
	default:
		return nil, fmt.Errorf("unsupported AST node %T", expr)
	}
}

func (ctx *evalContext) evalVectorSelector(sel *VectorSelector, evalTs int64) (*EvalResult, error) {
	seriesList, err := ctx.loadSeries(sel.Filters)
	if err != nil {
		return nil, err
	}
	minTs := evalTs - ctx.engine.lookbackDelta.Milliseconds()
	vector := make([]VectorSample, 0, len(seriesList))
	for _, series := range seriesList {
		window := sliceSamplesInRange(series.Samples, minTs, evalTs)
		if len(window) == 0 {
			continue
		}
		last := window[len(window)-1]
		vector = append(vector, VectorSample{
			Metric:    series.MetricName.Clone(),
			Timestamp: evalTs,
			Value:     last.Value,
		})
	}
	return &EvalResult{Type: ResultTypeVector, Vector: vector}, nil
}

func (ctx *evalContext) evalMatrixSelector(sel *MatrixSelector, evalTs int64) (*EvalResult, error) {
	seriesList, err := ctx.loadSeries(sel.Selector.Filters)
	if err != nil {
		return nil, err
	}
	minTs := evalTs - sel.Range.Milliseconds()
	matrix := make([]MatrixSeries, 0, len(seriesList))
	for _, series := range seriesList {
		window := sliceSamplesInRange(series.Samples, minTs, evalTs)
		if len(window) == 0 {
			continue
		}
		copied := make([]storage.Sample, len(window))
		copy(copied, window)
		matrix = append(matrix, MatrixSeries{
			Metric:  series.MetricName.Clone(),
			Samples: copied,
		})
	}
	return &EvalResult{Type: ResultTypeMatrix, Matrix: matrix}, nil
}

func (ctx *evalContext) evalUnary(node *UnaryExpr, evalTs int64) (*EvalResult, error) {
	inner, err := ctx.evalNode(node.Expr, evalTs)
	if err != nil {
		return nil, err
	}
	if node.Op == "+" {
		return inner, nil
	}
	switch inner.Type {
	case ResultTypeScalar:
		return &EvalResult{
			Type:   ResultTypeScalar,
			Scalar: &storage.Sample{Timestamp: evalTs, Value: -inner.Scalar.Value},
		}, nil
	case ResultTypeVector:
		out := make([]VectorSample, len(inner.Vector))
		for idx, sample := range inner.Vector {
			sample.Metric = dropMetricName(sample.Metric)
			sample.Value = -sample.Value
			out[idx] = sample
		}
		return &EvalResult{Type: ResultTypeVector, Vector: out}, nil
	default:
		return nil, fmt.Errorf("unary %q not supported on %s", node.Op, inner.Type)
	}
}

func (ctx *evalContext) evalCall(call *CallExpr, evalTs int64) (*EvalResult, error) {
	switch call.Func {
	case "rate", "irate", "increase", "delta", "idelta",
		"avg_over_time", "sum_over_time", "min_over_time", "max_over_time", "count_over_time", "last_over_time":
		if len(call.Args) != 1 {
			return nil, fmt.Errorf("%s expects 1 argument, got %d", call.Func, len(call.Args))
		}
		matSel, ok := call.Args[0].(*MatrixSelector)
		if !ok {
			return nil, fmt.Errorf("%s expects range vector argument", call.Func)
		}
		matrixRes, err := ctx.evalMatrixSelector(matSel, evalTs)
		if err != nil {
			return nil, err
		}
		return evalRollup(call.Func, matrixRes.Matrix, evalTs), nil
	case "abs", "ceil", "floor", "round":
		if len(call.Args) != 1 {
			return nil, fmt.Errorf("%s expects 1 argument, got %d", call.Func, len(call.Args))
		}
		argRes, err := ctx.evalNode(call.Args[0], evalTs)
		if err != nil {
			return nil, err
		}
		return evalUnaryMathFunc(call.Func, argRes, evalTs)
	case "clamp_min", "clamp_max":
		if len(call.Args) != 2 {
			return nil, fmt.Errorf("%s expects 2 arguments, got %d", call.Func, len(call.Args))
		}
		vecRes, err := ctx.evalNode(call.Args[0], evalTs)
		if err != nil {
			return nil, err
		}
		boundRes, err := ctx.evalNode(call.Args[1], evalTs)
		if err != nil {
			return nil, err
		}
		if vecRes.Type != ResultTypeVector || boundRes.Type != ResultTypeScalar {
			return nil, fmt.Errorf("%s expects (vector, scalar)", call.Func)
		}
		bound := boundRes.Scalar.Value
		out := make([]VectorSample, len(vecRes.Vector))
		for idx, sample := range vecRes.Vector {
			sample.Metric = dropMetricName(sample.Metric)
			if call.Func == "clamp_min" && sample.Value < bound {
				sample.Value = bound
			}
			if call.Func == "clamp_max" && sample.Value > bound {
				sample.Value = bound
			}
			out[idx] = sample
		}
		return &EvalResult{Type: ResultTypeVector, Vector: out}, nil
	default:
		return nil, fmt.Errorf("unknown function %q", call.Func)
	}
}

func evalRollup(funcName string, matrix []MatrixSeries, evalTs int64) *EvalResult {
	vector := make([]VectorSample, 0, len(matrix))
	for _, series := range matrix {
		samples := series.Samples
		if len(samples) == 0 {
			continue
		}
		var val float64
		ok := true
		switch funcName {
		case "rate":
			if len(samples) < 2 {
				ok = false
				break
			}
			dt := float64(samples[len(samples)-1].Timestamp-samples[0].Timestamp) / 1000.0
			if dt <= 0 {
				ok = false
				break
			}
			val = calcCounterIncrease(samples) / dt
		case "irate":
			if len(samples) < 2 {
				ok = false
				break
			}
			prev := samples[len(samples)-2]
			last := samples[len(samples)-1]
			dt := float64(last.Timestamp-prev.Timestamp) / 1000.0
			if dt <= 0 {
				ok = false
				break
			}
			if last.Value >= prev.Value {
				val = (last.Value - prev.Value) / dt
			} else {
				val = last.Value / dt
			}
		case "increase":
			if len(samples) < 2 {
				ok = false
				break
			}
			val = calcCounterIncrease(samples)
		case "delta":
			if len(samples) < 2 {
				ok = false
				break
			}
			val = samples[len(samples)-1].Value - samples[0].Value
		case "idelta":
			if len(samples) < 2 {
				ok = false
				break
			}
			val = samples[len(samples)-1].Value - samples[len(samples)-2].Value
		case "avg_over_time":
			sum := 0.0
			for _, pt := range samples {
				sum += pt.Value
			}
			val = sum / float64(len(samples))
		case "sum_over_time":
			sum := 0.0
			for _, pt := range samples {
				sum += pt.Value
			}
			val = sum
		case "min_over_time":
			minVal := samples[0].Value
			for _, pt := range samples[1:] {
				if pt.Value < minVal {
					minVal = pt.Value
				}
			}
			val = minVal
		case "max_over_time":
			maxVal := samples[0].Value
			for _, pt := range samples[1:] {
				if pt.Value > maxVal {
					maxVal = pt.Value
				}
			}
			val = maxVal
		case "count_over_time":
			val = float64(len(samples))
		case "last_over_time":
			val = samples[len(samples)-1].Value
		}
		if !ok {
			continue
		}
		metric := dropMetricName(series.Metric)
		if funcName == "last_over_time" {
			metric = series.Metric.Clone()
		}
		vector = append(vector, VectorSample{
			Metric:    metric,
			Timestamp: evalTs,
			Value:     val,
		})
	}
	return &EvalResult{Type: ResultTypeVector, Vector: vector}
}

func calcCounterIncrease(samples []storage.Sample) float64 {
	total := 0.0
	prev := samples[0].Value
	for _, curr := range samples[1:] {
		if curr.Value >= prev {
			total += curr.Value - prev
		} else {
			// Counter 发生重启清零，累加重启后的增量。
			total += curr.Value
		}
		prev = curr.Value
	}
	return total
}

func evalUnaryMathFunc(funcName string, arg *EvalResult, evalTs int64) (*EvalResult, error) {
	apply := func(val float64) float64 {
		switch funcName {
		case "abs":
			return math.Abs(val)
		case "ceil":
			return math.Ceil(val)
		case "floor":
			return math.Floor(val)
		case "round":
			return math.Round(val)
		default:
			return val
		}
	}
	switch arg.Type {
	case ResultTypeScalar:
		return &EvalResult{
			Type:   ResultTypeScalar,
			Scalar: &storage.Sample{Timestamp: evalTs, Value: apply(arg.Scalar.Value)},
		}, nil
	case ResultTypeVector:
		out := make([]VectorSample, len(arg.Vector))
		for idx, sample := range arg.Vector {
			sample.Metric = dropMetricName(sample.Metric)
			sample.Value = apply(sample.Value)
			out[idx] = sample
		}
		return &EvalResult{Type: ResultTypeVector, Vector: out}, nil
	default:
		return nil, fmt.Errorf("%s does not support %s", funcName, arg.Type)
	}
}

func (ctx *evalContext) evalAggregate(agg *AggregateExpr, evalTs int64) (*EvalResult, error) {
	inner, err := ctx.evalNode(agg.Expr, evalTs)
	if err != nil {
		return nil, err
	}
	if inner.Type != ResultTypeVector {
		return nil, fmt.Errorf("aggregation %q expects instant vector, got %s", agg.Op, inner.Type)
	}
	if len(inner.Vector) == 0 {
		return &EvalResult{Type: ResultTypeVector}, nil
	}

	kLimit := 0
	if agg.Op == "topk" || agg.Op == "bottomk" {
		paramRes, err := ctx.evalNode(agg.Param, evalTs)
		if err != nil {
			return nil, err
		}
		if paramRes.Type != ResultTypeScalar {
			return nil, fmt.Errorf("%s parameter must be scalar", agg.Op)
		}
		kLimit = int(paramRes.Scalar.Value)
		if kLimit <= 0 {
			return &EvalResult{Type: ResultTypeVector}, nil
		}
	}

	type aggGroup struct {
		metric  storage.MetricName
		samples []VectorSample
	}
	groups := make(map[string]*aggGroup)
	for _, sample := range inner.Vector {
		groupMetric := buildGroupMetric(sample.Metric, agg.Grouping, agg.Without)
		groupKey := groupMetric.String()
		grp, ok := groups[groupKey]
		if !ok {
			grp = &aggGroup{metric: groupMetric}
			groups[groupKey] = grp
		}
		grp.samples = append(grp.samples, sample)
	}

	var out []VectorSample
	for _, grp := range groups {
		switch agg.Op {
		case "topk", "bottomk":
			sort.Slice(grp.samples, func(left, right int) bool {
				if grp.samples[left].Value == grp.samples[right].Value {
					return grp.samples[left].Metric.String() < grp.samples[right].Metric.String()
				}
				if agg.Op == "topk" {
					return grp.samples[left].Value > grp.samples[right].Value
				}
				return grp.samples[left].Value < grp.samples[right].Value
			})
			limit := kLimit
			if len(grp.samples) < limit {
				limit = len(grp.samples)
			}
			out = append(out, grp.samples[:limit]...)
		case "sum":
			total := 0.0
			for _, sample := range grp.samples {
				total += sample.Value
			}
			out = append(out, VectorSample{Metric: grp.metric, Timestamp: evalTs, Value: total})
		case "avg":
			total := 0.0
			for _, sample := range grp.samples {
				total += sample.Value
			}
			out = append(out, VectorSample{Metric: grp.metric, Timestamp: evalTs, Value: total / float64(len(grp.samples))})
		case "min":
			minVal := grp.samples[0].Value
			for _, sample := range grp.samples[1:] {
				if sample.Value < minVal {
					minVal = sample.Value
				}
			}
			out = append(out, VectorSample{Metric: grp.metric, Timestamp: evalTs, Value: minVal})
		case "max":
			maxVal := grp.samples[0].Value
			for _, sample := range grp.samples[1:] {
				if sample.Value > maxVal {
					maxVal = sample.Value
				}
			}
			out = append(out, VectorSample{Metric: grp.metric, Timestamp: evalTs, Value: maxVal})
		case "count":
			out = append(out, VectorSample{Metric: grp.metric, Timestamp: evalTs, Value: float64(len(grp.samples))})
		}
	}
	if agg.Op != "topk" && agg.Op != "bottomk" {
		sort.Slice(out, func(left, right int) bool {
			return out[left].Metric.String() < out[right].Metric.String()
		})
	}
	return &EvalResult{Type: ResultTypeVector, Vector: out}, nil
}

func (ctx *evalContext) evalBinary(bin *BinaryExpr, evalTs int64) (*EvalResult, error) {
	leftRes, err := ctx.evalNode(bin.Left, evalTs)
	if err != nil {
		return nil, err
	}
	rightRes, err := ctx.evalNode(bin.Right, evalTs)
	if err != nil {
		return nil, err
	}
	isCmp := isComparisonOp(bin.Op)

	if leftRes.Type == ResultTypeScalar && rightRes.Type == ResultTypeScalar {
		if isCmp {
			val := 0.0
			if evalComparison(bin.Op, leftRes.Scalar.Value, rightRes.Scalar.Value) {
				val = 1.0
			}
			return &EvalResult{Type: ResultTypeScalar, Scalar: &storage.Sample{Timestamp: evalTs, Value: val}}, nil
		}
		val, opErr := evalArithmetic(bin.Op, leftRes.Scalar.Value, rightRes.Scalar.Value)
		if opErr != nil {
			return nil, opErr
		}
		return &EvalResult{Type: ResultTypeScalar, Scalar: &storage.Sample{Timestamp: evalTs, Value: val}}, nil
	}

	if leftRes.Type == ResultTypeVector && rightRes.Type == ResultTypeScalar {
		scalar := rightRes.Scalar.Value
		out := make([]VectorSample, 0, len(leftRes.Vector))
		for _, sample := range leftRes.Vector {
			if isCmp {
				if evalComparison(bin.Op, sample.Value, scalar) {
					out = append(out, sample)
				}
				continue
			}
			val, opErr := evalArithmetic(bin.Op, sample.Value, scalar)
			if opErr != nil {
				return nil, opErr
			}
			out = append(out, VectorSample{
				Metric:    dropMetricName(sample.Metric),
				Timestamp: evalTs,
				Value:     val,
			})
		}
		return &EvalResult{Type: ResultTypeVector, Vector: out}, nil
	}

	if leftRes.Type == ResultTypeScalar && rightRes.Type == ResultTypeVector {
		scalar := leftRes.Scalar.Value
		out := make([]VectorSample, 0, len(rightRes.Vector))
		for _, sample := range rightRes.Vector {
			if isCmp {
				if evalComparison(bin.Op, scalar, sample.Value) {
					out = append(out, sample)
				}
				continue
			}
			val, opErr := evalArithmetic(bin.Op, scalar, sample.Value)
			if opErr != nil {
				return nil, opErr
			}
			out = append(out, VectorSample{
				Metric:    dropMetricName(sample.Metric),
				Timestamp: evalTs,
				Value:     val,
			})
		}
		return &EvalResult{Type: ResultTypeVector, Vector: out}, nil
	}

	if leftRes.Type == ResultTypeVector && rightRes.Type == ResultTypeVector {
		rightByLabels := make(map[string]VectorSample, len(rightRes.Vector))
		for _, sample := range rightRes.Vector {
			rightByLabels[dropMetricName(sample.Metric).String()] = sample
		}
		var out []VectorSample
		for _, leftSample := range leftRes.Vector {
			labelOnly := dropMetricName(leftSample.Metric)
			rightSample, matched := rightByLabels[labelOnly.String()]
			if !matched {
				continue
			}
			if isCmp {
				if evalComparison(bin.Op, leftSample.Value, rightSample.Value) {
					out = append(out, leftSample)
				}
				continue
			}
			val, opErr := evalArithmetic(bin.Op, leftSample.Value, rightSample.Value)
			if opErr != nil {
				return nil, opErr
			}
			out = append(out, VectorSample{
				Metric:    labelOnly,
				Timestamp: evalTs,
				Value:     val,
			})
		}
		return &EvalResult{Type: ResultTypeVector, Vector: out}, nil
	}

	return nil, fmt.Errorf("binary op %q not supported for (%s, %s)", bin.Op, leftRes.Type, rightRes.Type)
}

func isComparisonOp(op string) bool {
	switch op {
	case "==", "!=", ">", ">=", "<", "<=":
		return true
	default:
		return false
	}
}

func evalComparison(op string, left, right float64) bool {
	switch op {
	case "==":
		return left == right
	case "!=":
		return left != right
	case ">":
		return left > right
	case ">=":
		return left >= right
	case "<":
		return left < right
	case "<=":
		return left <= right
	default:
		return false
	}
}

func evalArithmetic(op string, left, right float64) (float64, error) {
	switch op {
	case "+":
		return left + right, nil
	case "-":
		return left - right, nil
	case "*":
		return left * right, nil
	case "/":
		return left / right, nil
	case "%":
		return math.Mod(left, right), nil
	default:
		return 0, fmt.Errorf("unsupported arithmetic operator %q", op)
	}
}

func dropMetricName(mn storage.MetricName) storage.MetricName {
	cloned := mn.Clone()
	cloned.MetricGroup = ""
	return cloned
}

func buildGroupMetric(mn storage.MetricName, grouping []string, without bool) storage.MetricName {
	var out storage.MetricName
	if !without {
		if len(grouping) == 0 {
			return out
		}
		for _, key := range grouping {
			if val := mn.GetTagValue(key); val != "" {
				if key == "__name__" {
					out.MetricGroup = val
				} else {
					out.Tags = append(out.Tags, storage.Tag{Key: key, Value: val})
				}
			}
		}
		out.Canonicalize()
		return out
	}
	exclude := make(map[string]struct{}, len(grouping))
	for _, key := range grouping {
		exclude[key] = struct{}{}
	}
	for _, tag := range mn.Tags {
		if _, dropped := exclude[tag.Key]; !dropped {
			out.Tags = append(out.Tags, tag)
		}
	}
	out.Canonicalize()
	return out
}

func sliceSamplesInRange(samples []storage.Sample, minTs, maxTs int64) []storage.Sample {
	if len(samples) == 0 || minTs > maxTs {
		return nil
	}
	startIdx := sort.Search(len(samples), func(idx int) bool {
		return samples[idx].Timestamp >= minTs
	})
	if startIdx >= len(samples) || samples[startIdx].Timestamp > maxTs {
		return nil
	}
	endIdx := sort.Search(len(samples), func(idx int) bool {
		return samples[idx].Timestamp > maxTs
	})
	return samples[startIdx:endIdx]
}
