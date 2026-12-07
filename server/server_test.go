package server

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"my-tiny-tsdb/query"
	"my-tiny-tsdb/storage"
)

func TestServerEndToEndImportQueryMetadataAndDelete(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "http_tsdb")
	st, err := storage.OpenStorage(dir, &storage.StorageOptions{FlushInterval: 50 * time.Millisecond})
	if err != nil {
		tb.Fatalf("OpenStorage failed: %v", err)
	}
	defer st.Close()

	srv := NewServer(st, query.NewEngine(st, 5*time.Minute))
	httpSrv := httptest.NewServer(srv)
	defer httpSrv.Close()

	baseSec := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC).Unix()
	baseMs := baseSec * 1000

	// 1. 使用 gzip 压缩写入 Prometheus 文本格式数据。
	promPayload := strings.Join([]string{
		"# HELP http_requests_total Total HTTP requests",
		fmt.Sprintf(`http_requests_total{env="prod",host="web-1"} 100 %d`, baseMs),
		fmt.Sprintf(`http_requests_total{env="prod",host="web-1"} 160 %d`, baseMs+30_000),
		fmt.Sprintf(`http_requests_total{env="prod",host="web-2"} 50 %d`, baseMs),
		fmt.Sprintf(`http_requests_total{env="prod",host="web-2"} 80 %d`, baseMs+30_000),
	}, "\n") + "\n"

	var gzBuf bytes.Buffer
	gzWriter := gzip.NewWriter(&gzBuf)
	if _, err := gzWriter.Write([]byte(promPayload)); err != nil {
		tb.Fatalf("gzip write failed: %v", err)
	}
	if err := gzWriter.Close(); err != nil {
		tb.Fatalf("gzip close failed: %v", err)
	}

	importReq, err := http.NewRequest(http.MethodPost, httpSrv.URL+"/api/v1/import/prometheus", &gzBuf)
	if err != nil {
		tb.Fatalf("NewRequest failed: %v", err)
	}
	importReq.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(importReq)
	if err != nil {
		tb.Fatalf("import prometheus failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		tb.Fatalf("expected 204 from import/prometheus, got %d", resp.StatusCode)
	}

	// 2. 写入 VictoriaMetrics JSONL 格式数据。
	jsonlPayload := fmt.Sprintf(`{"metric":{"__name__":"cpu_usage","host":"web-1"},"values":[0.25,0.5],"timestamps":[%d,%d]}`+"\n", baseMs, baseMs+30_000)
	resp, err = http.Post(httpSrv.URL+"/api/v1/import", "application/x-ndjson", strings.NewReader(jsonlPayload))
	if err != nil {
		tb.Fatalf("import jsonl failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		tb.Fatalf("expected 204 from /api/v1/import, got %d", resp.StatusCode)
	}

	// 3. 即时查询 sum(rate(http_requests_total[1m])) -> 2/s + 1/s = 3/s。
	queryURL := fmt.Sprintf("%s/api/v1/query?query=%s&time=%d", httpSrv.URL, url.QueryEscape(`sum(rate(http_requests_total[1m]))`), baseSec+30)
	resp, err = http.Get(queryURL)
	if err != nil {
		tb.Fatalf("GET /api/v1/query failed: %v", err)
	}
	var queryResp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&queryResp); err != nil {
		tb.Fatalf("decode query response failed: %v", err)
	}
	resp.Body.Close()
	if queryResp.Status != "success" || queryResp.Data.ResultType != "vector" || len(queryResp.Data.Result) != 1 || queryResp.Data.Result[0].Value[1] != "3" {
		tb.Fatalf("unexpected instant query response: %+v", queryResp)
	}

	// 4. 区间查询 /api/v1/query_range。
	rangeURL := fmt.Sprintf("%s/api/v1/query_range?query=%s&start=%d&end=%d&step=30s", httpSrv.URL, url.QueryEscape(`cpu_usage{host="web-1"}`), baseSec, baseSec+30)
	resp, err = http.Get(rangeURL)
	if err != nil {
		tb.Fatalf("GET /api/v1/query_range failed: %v", err)
	}
	var rangeResp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Values [][2]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rangeResp); err != nil {
		tb.Fatalf("decode query_range response failed: %v", err)
	}
	resp.Body.Close()
	if rangeResp.Status != "success" || rangeResp.Data.ResultType != "matrix" || len(rangeResp.Data.Result) != 1 || len(rangeResp.Data.Result[0].Values) != 2 {
		tb.Fatalf("unexpected range query response: %+v", rangeResp)
	}

	// 5. 元数据查询：/api/v1/labels 与 /api/v1/label/host/values。
	resp, err = http.Get(httpSrv.URL + "/api/v1/label/host/values")
	if err != nil {
		tb.Fatalf("GET label values failed: %v", err)
	}
	var labelValsResp struct {
		Status string   `json:"status"`
		Data   []string `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&labelValsResp); err != nil {
		tb.Fatalf("decode label values failed: %v", err)
	}
	resp.Body.Close()
	if !reflect.DeepEqual(labelValsResp.Data, []string{"web-1", "web-2"}) {
		tb.Fatalf("unexpected host label values: %v", labelValsResp.Data)
	}

	// 6. 删除时间线并验证 /api/v1/series 反映删除结果。
	delURL := fmt.Sprintf("%s/api/v1/admin/tsdb/delete_series?match[]=%s", httpSrv.URL, url.QueryEscape(`{host="web-2"}`))
	resp, err = http.Post(delURL, "", nil)
	if err != nil {
		tb.Fatalf("POST delete_series failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		tb.Fatalf("expected 204 from delete_series, got %d", resp.StatusCode)
	}

	seriesURL := fmt.Sprintf("%s/api/v1/series?match[]=%s", httpSrv.URL, url.QueryEscape(`http_requests_total`))
	resp, err = http.Get(seriesURL)
	if err != nil {
		tb.Fatalf("GET /api/v1/series failed: %v", err)
	}
	var seriesResp struct {
		Status string              `json:"status"`
		Data   []map[string]string `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&seriesResp); err != nil {
		tb.Fatalf("decode series response failed: %v", err)
	}
	resp.Body.Close()
	if len(seriesResp.Data) != 1 || seriesResp.Data[0]["host"] != "web-1" {
		tb.Fatalf("expected only web-1 after delete, got %+v", seriesResp.Data)
	}

	// 7. 检查 /health 与 /metrics。
	resp, err = http.Get(httpSrv.URL + "/metrics")
	if err != nil {
		tb.Fatalf("GET /metrics failed: %v", err)
	}
	metricsBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(metricsBody), "tiny_tsdb_rows_added_total 6") {
		tb.Fatalf("expected rows_added_total=6 in /metrics, got:\n%s", metricsBody)
	}
}
