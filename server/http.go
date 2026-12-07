package server

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"my-tiny-tsdb/query"
	"my-tiny-tsdb/storage"
)

// Server 提供兼容 Prometheus 与 VictoriaMetrics 的写入、查询、元数据与运维 HTTP API。
type Server struct {
	st  *storage.Storage
	eng *query.Engine
	mux *http.ServeMux
}

// NewServer 创建 HTTP API 处理器实例。
func NewServer(st *storage.Storage, eng *query.Engine) *Server {
	if eng == nil {
		eng = query.NewEngine(st, 0)
	}
	srv := &Server{
		st:  st,
		eng: eng,
		mux: http.NewServeMux(),
	}
	srv.registerRoutes()
	return srv
}

// ServeHTTP 实现 http.Handler 接口。
func (srv *Server) ServeHTTP(writer http.ResponseWriter, req *http.Request) {
	srv.mux.ServeHTTP(writer, req)
}

func (srv *Server) registerRoutes() {
	srv.mux.HandleFunc("/health", srv.handleHealth)
	srv.mux.HandleFunc("/metrics", srv.handleMetrics)
	srv.mux.HandleFunc("/api/v1/import/prometheus", srv.handleImportPrometheus)
	srv.mux.HandleFunc("/api/v1/import", srv.handleImportJSONL)
	srv.mux.HandleFunc("/api/v1/query", srv.handleQuery)
	srv.mux.HandleFunc("/api/v1/query_range", srv.handleQueryRange)
	srv.mux.HandleFunc("/api/v1/series", srv.handleSeries)
	srv.mux.HandleFunc("/api/v1/labels", srv.handleLabels)
	srv.mux.HandleFunc("/api/v1/label/{name}/values", srv.handleLabelValues)
	srv.mux.HandleFunc("/api/v1/admin/tsdb/delete_series", srv.handleDeleteSeries)
}

func (srv *Server) handleHealth(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write([]byte("OK\n"))
}

func (srv *Server) handleMetrics(writer http.ResponseWriter, _ *http.Request) {
	st := srv.st.Stats()
	writer.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_rows_added_total counter\ntiny_tsdb_rows_added_total %d\n", st.RowsAddedTotal)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_rows_stored gauge\ntiny_tsdb_rows_stored %d\n", st.RowsStored)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_active_partitions gauge\ntiny_tsdb_active_partitions %d\n", st.ActivePartitions)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_data_inmemory_parts gauge\ntiny_tsdb_data_inmemory_parts %d\n", st.DataInmemoryParts)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_data_disk_parts gauge\ntiny_tsdb_data_disk_parts %d\n", st.DataDiskParts)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_data_bytes gauge\ntiny_tsdb_data_bytes %d\n", st.DataTotalBytes)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_data_flushed_parts_total counter\ntiny_tsdb_data_flushed_parts_total %d\n", st.DataFlushedPartsTotal)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_data_merged_parts_total counter\ntiny_tsdb_data_merged_parts_total %d\n", st.DataMergedPartsTotal)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_index_items_total gauge\ntiny_tsdb_index_items_total %d\n", st.IndexStats.TotalItemsCount)
	fmt.Fprintf(writer, "# TYPE tiny_tsdb_index_bytes gauge\ntiny_tsdb_index_bytes %d\n", st.IndexStats.TotalBytes)
}

func (srv *Server) handleImportPrometheus(writer http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost && req.Method != http.MethodPut {
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	reader, closeReader, err := openRequestBody(req)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	defer closeReader()

	defaultTs := time.Now().UTC().UnixMilli()
	if tsParam := req.URL.Query().Get("timestamp"); tsParam != "" {
		parsed, parseErr := parseImportTimestampMs(tsParam)
		if parseErr != nil {
			writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid timestamp param: %v", parseErr))
			return
		}
		defaultTs = parsed
	}
	rows, err := ParsePrometheusLines(reader, defaultTs)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	if err := srv.st.AddRows(rows); err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func (srv *Server) handleImportJSONL(writer http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost && req.Method != http.MethodPut {
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	reader, closeReader, err := openRequestBody(req)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	defer closeReader()

	rows, err := ParseJSONLines(reader, time.Now().UTC().UnixMilli())
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	if err := srv.st.AddRows(rows); err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func (srv *Server) handleQuery(writer http.ResponseWriter, req *http.Request) {
	if err := req.ParseForm(); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	queryStr := req.FormValue("query")
	if strings.TrimSpace(queryStr) == "" {
		writeError(writer, http.StatusBadRequest, "missing query parameter")
		return
	}
	evalTime := time.Now().UTC()
	if rawTime := req.FormValue("time"); rawTime != "" {
		parsed, err := parseQueryTime(rawTime)
		if err != nil {
			writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid time: %v", err))
			return
		}
		evalTime = parsed
	}
	res, err := srv.eng.EvalInstant(queryStr, evalTime)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	writePromSuccess(writer, formatEvalResult(res))
}

func (srv *Server) handleQueryRange(writer http.ResponseWriter, req *http.Request) {
	if err := req.ParseForm(); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	queryStr := req.FormValue("query")
	if strings.TrimSpace(queryStr) == "" {
		writeError(writer, http.StatusBadRequest, "missing query parameter")
		return
	}
	startTime, err := parseQueryTime(req.FormValue("start"))
	if err != nil {
		writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid start: %v", err))
		return
	}
	endTime, err := parseQueryTime(req.FormValue("end"))
	if err != nil {
		writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid end: %v", err))
		return
	}
	stepDur, err := parseStepDuration(req.FormValue("step"))
	if err != nil {
		writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid step: %v", err))
		return
	}
	res, err := srv.eng.EvalRange(queryStr, startTime, endTime, stepDur)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	writePromSuccess(writer, formatEvalResult(res))
}

func (srv *Server) handleSeries(writer http.ResponseWriter, req *http.Request) {
	if err := req.ParseForm(); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	tr, err := parseOptionalTimeRange(req)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	matchers := req.Form["match[]"]
	if len(matchers) == 0 {
		matchers = []string{"{}"}
	}
	seen := make(map[string]storage.MetricName)
	for _, selector := range matchers {
		filters, parseErr := query.ParseMetricSelector(selector)
		if parseErr != nil {
			writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid match[] %q: %v", selector, parseErr))
			return
		}
		names, searchErr := srv.st.SearchMetricNames(tr, filters)
		if searchErr != nil {
			writeError(writer, http.StatusInternalServerError, searchErr.Error())
			return
		}
		for _, mn := range names {
			seen[mn.String()] = mn
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]map[string]string, 0, len(keys))
	for _, key := range keys {
		result = append(result, seen[key].LabelsMap())
	}
	writePromSuccess(writer, result)
}

func (srv *Server) handleLabels(writer http.ResponseWriter, req *http.Request) {
	if err := req.ParseForm(); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	tr, err := parseOptionalTimeRange(req)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	matchers := req.Form["match[]"]
	if len(matchers) == 0 {
		labels, searchErr := srv.st.SearchLabelNames(tr, nil)
		if searchErr != nil {
			writeError(writer, http.StatusInternalServerError, searchErr.Error())
			return
		}
		if labels == nil {
			labels = []string{}
		}
		writePromSuccess(writer, labels)
		return
	}
	labelSet := make(map[string]struct{})
	for _, selector := range matchers {
		filters, parseErr := query.ParseMetricSelector(selector)
		if parseErr != nil {
			writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid match[] %q: %v", selector, parseErr))
			return
		}
		labels, searchErr := srv.st.SearchLabelNames(tr, filters)
		if searchErr != nil {
			writeError(writer, http.StatusInternalServerError, searchErr.Error())
			return
		}
		for _, label := range labels {
			labelSet[label] = struct{}{}
		}
	}
	result := make([]string, 0, len(labelSet))
	for label := range labelSet {
		result = append(result, label)
	}
	sort.Strings(result)
	writePromSuccess(writer, result)
}

func (srv *Server) handleLabelValues(writer http.ResponseWriter, req *http.Request) {
	if err := req.ParseForm(); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	labelName := req.PathValue("name")
	if labelName == "" {
		writeError(writer, http.StatusBadRequest, "missing label name")
		return
	}
	tr, err := parseOptionalTimeRange(req)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	matchers := req.Form["match[]"]
	if len(matchers) == 0 {
		values, searchErr := srv.st.SearchLabelValues(labelName, tr, nil)
		if searchErr != nil {
			writeError(writer, http.StatusInternalServerError, searchErr.Error())
			return
		}
		if values == nil {
			values = []string{}
		}
		writePromSuccess(writer, values)
		return
	}
	valSet := make(map[string]struct{})
	for _, selector := range matchers {
		filters, parseErr := query.ParseMetricSelector(selector)
		if parseErr != nil {
			writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid match[] %q: %v", selector, parseErr))
			return
		}
		values, searchErr := srv.st.SearchLabelValues(labelName, tr, filters)
		if searchErr != nil {
			writeError(writer, http.StatusInternalServerError, searchErr.Error())
			return
		}
		for _, val := range values {
			valSet[val] = struct{}{}
		}
	}
	result := make([]string, 0, len(valSet))
	for val := range valSet {
		result = append(result, val)
	}
	sort.Strings(result)
	writePromSuccess(writer, result)
}

func (srv *Server) handleDeleteSeries(writer http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if err := req.ParseForm(); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	matchers := req.Form["match[]"]
	if len(matchers) == 0 {
		writeError(writer, http.StatusBadRequest, "missing match[] parameter")
		return
	}
	totalDeleted := 0
	for _, selector := range matchers {
		filters, parseErr := query.ParseMetricSelector(selector)
		if parseErr != nil {
			writeError(writer, http.StatusBadRequest, fmt.Sprintf("invalid match[] %q: %v", selector, parseErr))
			return
		}
		deleted, delErr := srv.st.DeleteSeries(filters)
		if delErr != nil {
			writeError(writer, http.StatusInternalServerError, delErr.Error())
			return
		}
		totalDeleted += deleted
	}
	writer.Header().Set("X-Deleted-Series", strconv.Itoa(totalDeleted))
	writer.WriteHeader(http.StatusNoContent)
}

func openRequestBody(req *http.Request) (io.Reader, func(), error) {
	if strings.EqualFold(req.Header.Get("Content-Encoding"), "gzip") {
		gzReader, err := gzip.NewReader(req.Body)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid gzip body: %w", err)
		}
		return gzReader, func() {
			_ = gzReader.Close()
			_ = req.Body.Close()
		}, nil
	}
	return req.Body, func() { _ = req.Body.Close() }, nil
}

func parseOptionalTimeRange(req *http.Request) (storage.TimeRange, error) {
	startRaw := req.FormValue("start")
	endRaw := req.FormValue("end")
	if startRaw == "" && endRaw == "" {
		return storage.AllTimeRange, nil
	}
	tr := storage.AllTimeRange
	if startRaw != "" {
		parsed, err := parseQueryTime(startRaw)
		if err != nil {
			return storage.TimeRange{}, fmt.Errorf("invalid start: %w", err)
		}
		tr.MinTimestamp = parsed.UnixMilli()
	}
	if endRaw != "" {
		parsed, err := parseQueryTime(endRaw)
		if err != nil {
			return storage.TimeRange{}, fmt.Errorf("invalid end: %w", err)
		}
		tr.MaxTimestamp = parsed.UnixMilli()
	}
	return tr, nil
}

func parseQueryTime(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, fmt.Errorf("empty time")
	}
	if secFloat, err := strconv.ParseFloat(raw, 64); err == nil {
		sec, frac := math.Modf(secFloat)
		nanos := int64(math.Round(frac * 1e9))
		return time.Unix(int64(sec), nanos).UTC(), nil
	}
	if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return parsed.UTC(), nil
	}
	return time.Time{}, fmt.Errorf("unrecognized timestamp %q", raw)
}

func parseStepDuration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty step")
	}
	if secFloat, err := strconv.ParseFloat(raw, 64); err == nil {
		if secFloat <= 0 {
			return 0, fmt.Errorf("step must be positive")
		}
		return time.Duration(math.Round(secFloat * float64(time.Second))), nil
	}
	return query.ParseDuration(raw)
}

type promQueryData struct {
	ResultType query.ResultType `json:"resultType"`
	Result     any              `json:"result"`
}

type promVectorItem struct {
	Metric map[string]string `json:"metric"`
	Value  [2]any            `json:"value"`
}

type promMatrixItem struct {
	Metric map[string]string `json:"metric"`
	Values [][2]any          `json:"values"`
}

func formatEvalResult(res *query.EvalResult) promQueryData {
	switch res.Type {
	case query.ResultTypeScalar:
		return promQueryData{
			ResultType: query.ResultTypeScalar,
			Result:     formatSamplePair(res.Scalar.Timestamp, res.Scalar.Value),
		}
	case query.ResultTypeVector:
		items := make([]promVectorItem, 0, len(res.Vector))
		for _, sample := range res.Vector {
			items = append(items, promVectorItem{
				Metric: sample.Metric.LabelsMap(),
				Value:  formatSamplePair(sample.Timestamp, sample.Value),
			})
		}
		return promQueryData{ResultType: query.ResultTypeVector, Result: items}
	case query.ResultTypeMatrix:
		items := make([]promMatrixItem, 0, len(res.Matrix))
		for _, series := range res.Matrix {
			values := make([][2]any, 0, len(series.Samples))
			for _, pt := range series.Samples {
				values = append(values, formatSamplePair(pt.Timestamp, pt.Value))
			}
			items = append(items, promMatrixItem{
				Metric: series.Metric.LabelsMap(),
				Values: values,
			})
		}
		return promQueryData{ResultType: query.ResultTypeMatrix, Result: items}
	default:
		return promQueryData{ResultType: res.Type}
	}
}

func formatSamplePair(tsMs int64, val float64) [2]any {
	var valStr string
	switch {
	case math.IsNaN(val):
		valStr = "NaN"
	case math.IsInf(val, 1):
		valStr = "+Inf"
	case math.IsInf(val, -1):
		valStr = "-Inf"
	default:
		valStr = strconv.FormatFloat(val, 'g', -1, 64)
	}
	return [2]any{float64(tsMs) / 1000.0, valStr}
}

func writePromSuccess(writer http.ResponseWriter, data any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(writer).Encode(map[string]any{
		"status": "success",
		"data":   data,
	})
}

func writeError(writer http.ResponseWriter, statusCode int, errMsg string) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(statusCode)
	_ = json.NewEncoder(writer).Encode(map[string]any{
		"status":    "error",
		"errorType": http.StatusText(statusCode),
		"error":     errMsg,
	})
}
