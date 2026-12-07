package server

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"my-tiny-tsdb/storage"
)

// ParsePrometheusLines 解析 Prometheus Exposition 文本格式（兼容 VictoriaMetrics /api/v1/import/prometheus）。
func ParsePrometheusLines(reader io.Reader, defaultTimestampMs int64) ([]storage.MetricRow, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var rows []storage.MetricRow
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		row, err := parsePrometheusLine(line, defaultTimestampMs)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		rows = append(rows, row)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read prometheus lines: %w", err)
	}
	return rows, nil
}

func parsePrometheusLine(line string, defaultTimestampMs int64) (storage.MetricRow, error) {
	idx := 0
	length := len(line)

	// 读取指标名（允许直接以 '{' 开头并在标签内提供 __name__）。
	nameStart := idx
	for idx < length && line[idx] != '{' && line[idx] != ' ' && line[idx] != '\t' {
		idx++
	}
	metricGroup := line[nameStart:idx]

	var tags []storage.Tag
	if idx < length && line[idx] == '{' {
		idx++
		for idx < length {
			idx = skipSpaces(line, idx)
			if idx < length && line[idx] == '}' {
				idx++
				break
			}
			keyStart := idx
			for idx < length && line[idx] != '=' && line[idx] != '}' && line[idx] != ' ' && line[idx] != '\t' {
				idx++
			}
			key := line[keyStart:idx]
			if key == "" {
				return storage.MetricRow{}, fmt.Errorf("empty label key in %q", line)
			}
			idx = skipSpaces(line, idx)
			if idx >= length || line[idx] != '=' {
				return storage.MetricRow{}, fmt.Errorf("expected '=' after label %q", key)
			}
			idx = skipSpaces(line, idx+1)
			if idx >= length || line[idx] != '"' {
				return storage.MetricRow{}, fmt.Errorf("expected quoted value for label %q", key)
			}
			val, nextIdx, err := parseQuotedLabelValue(line, idx)
			if err != nil {
				return storage.MetricRow{}, err
			}
			idx = skipSpaces(line, nextIdx)
			tags = append(tags, storage.Tag{Key: key, Value: val})
			if idx < length && line[idx] == ',' {
				idx++
				continue
			}
			if idx < length && line[idx] == '}' {
				idx++
				break
			}
			return storage.MetricRow{}, fmt.Errorf("expected ',' or '}' in labels of %q", line)
		}
	}

	rest := strings.TrimSpace(line[idx:])
	fields := strings.Fields(rest)
	if len(fields) == 0 || len(fields) > 2 {
		return storage.MetricRow{}, fmt.Errorf("expected '<value> [timestamp]', got %q", rest)
	}
	val, err := parsePrometheusFloat(fields[0])
	if err != nil {
		return storage.MetricRow{}, fmt.Errorf("invalid sample value %q: %w", fields[0], err)
	}

	tsMs := defaultTimestampMs
	if len(fields) == 2 {
		parsedTs, tsErr := parseImportTimestampMs(fields[1])
		if tsErr != nil {
			return storage.MetricRow{}, fmt.Errorf("invalid timestamp %q: %w", fields[1], tsErr)
		}
		tsMs = parsedTs
	}

	mn := storage.MetricName{MetricGroup: metricGroup, Tags: tags}
	mn.Canonicalize()
	if mn.MetricGroup == "" && len(mn.Tags) == 0 {
		return storage.MetricRow{}, fmt.Errorf("metric name and labels cannot both be empty")
	}
	return storage.MetricRow{
		MetricName: mn,
		Timestamp:  tsMs,
		Value:      val,
	}, nil
}

func skipSpaces(text string, idx int) int {
	for idx < len(text) && (text[idx] == ' ' || text[idx] == '\t') {
		idx++
	}
	return idx
}

func parseQuotedLabelValue(text string, start int) (string, int, error) {
	var builder strings.Builder
	idx := start + 1
	for idx < len(text) {
		ch := text[idx]
		if ch == '"' {
			return builder.String(), idx + 1, nil
		}
		if ch == '\\' {
			idx++
			if idx >= len(text) {
				return "", 0, fmt.Errorf("unterminated escape in label value")
			}
			switch text[idx] {
			case 'n':
				builder.WriteByte('\n')
			case '\\':
				builder.WriteByte('\\')
			case '"':
				builder.WriteByte('"')
			default:
				builder.WriteByte('\\')
				builder.WriteByte(text[idx])
			}
			idx++
			continue
		}
		builder.WriteByte(ch)
		idx++
	}
	return "", 0, fmt.Errorf("unterminated quoted label value")
}

func parsePrometheusFloat(raw string) (float64, error) {
	switch strings.ToLower(raw) {
	case "nan":
		return math.NaN(), nil
	case "inf", "+inf":
		return math.Inf(1), nil
	case "-inf":
		return math.Inf(-1), nil
	default:
		return strconv.ParseFloat(raw, 64)
	}
}

func parseImportTimestampMs(raw string) (int64, error) {
	if intVal, err := strconv.ParseInt(raw, 10, 64); err == nil {
		// 兼容秒级与毫秒级时间戳：小于 1e11 视为 Unix 秒。
		if intVal > 0 && intVal < 1e11 {
			return intVal * 1000, nil
		}
		return intVal, nil
	}
	floatVal, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, err
	}
	if floatVal > 0 && floatVal < 1e11 {
		return int64(math.Round(floatVal * 1000)), nil
	}
	return int64(math.Round(floatVal)), nil
}

type vmJSONLine struct {
	Metric     map[string]string `json:"metric"`
	Values     []float64         `json:"values"`
	Timestamps []int64           `json:"timestamps"`
}

// ParseJSONLines 解析 VictoriaMetrics /api/v1/import 的 JSON Lines 格式批量写入数据。
func ParseJSONLines(reader io.Reader, defaultTimestampMs int64) ([]storage.MetricRow, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var rows []storage.MetricRow
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var record vmJSONLine
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			return nil, fmt.Errorf("line %d invalid JSON: %w", lineNo, err)
		}
		if len(record.Values) == 0 {
			continue
		}
		if len(record.Timestamps) == 0 && len(record.Values) == 1 {
			record.Timestamps = []int64{defaultTimestampMs}
		}
		if len(record.Values) != len(record.Timestamps) {
			return nil, fmt.Errorf("line %d: values count (%d) != timestamps count (%d)", lineNo, len(record.Values), len(record.Timestamps))
		}
		var mn storage.MetricName
		for key, val := range record.Metric {
			if key == "__name__" {
				mn.MetricGroup = val
				continue
			}
			mn.Tags = append(mn.Tags, storage.Tag{Key: key, Value: val})
		}
		mn.Canonicalize()
		if mn.MetricGroup == "" && len(mn.Tags) == 0 {
			return nil, fmt.Errorf("line %d: empty metric", lineNo)
		}
		for idx := range record.Values {
			ts := record.Timestamps[idx]
			if ts > 0 && ts < 1e11 {
				ts *= 1000
			}
			rows = append(rows, storage.MetricRow{
				MetricName: mn,
				Timestamp:  ts,
				Value:      record.Values[idx],
			})
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read json lines: %w", err)
	}
	return rows, nil
}
