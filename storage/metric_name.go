package storage

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/cespare/xxhash/v2"
	"my-tiny-tsdb/encoding"
)

// AllTimeRange 表示不限时间范围的全量查询区间。
var AllTimeRange = TimeRange{
	MinTimestamp: math.MinInt64,
	MaxTimestamp: math.MaxInt64,
}

// TimeRange 表示毫秒级闭区间时间范围 [MinTimestamp, MaxTimestamp]。
type TimeRange struct {
	MinTimestamp int64
	MaxTimestamp int64
}

// Overlaps 判断两个闭区间时间范围是否有交集。
func (tr TimeRange) Overlaps(other TimeRange) bool {
	return tr.MinTimestamp <= other.MaxTimestamp && other.MinTimestamp <= tr.MaxTimestamp
}

// Contains 判断毫秒时间戳 ts 是否落在当前闭区间内。
func (tr TimeRange) Contains(ts int64) bool {
	return ts >= tr.MinTimestamp && ts <= tr.MaxTimestamp
}

// Tag 表示时间线的单个标签键值对。
type Tag struct {
	Key   string
	Value string
}

// MetricName 仿照 VictoriaMetrics 表示指标名（MetricGroup 对应 __name__）与规范化后的标签集合。
type MetricName struct {
	MetricGroup string
	Tags        []Tag
}

// Canonicalize 原地规范化 MetricName：提升 __name__、剔除空值标签、按 Key 升序排列并保留重复 Key 的最后值。
func (mn *MetricName) Canonicalize() {
	if len(mn.Tags) == 0 {
		return
	}
	cleaned := make([]Tag, 0, len(mn.Tags))
	for _, tag := range mn.Tags {
		if tag.Key == "__name__" {
			if tag.Value != "" {
				mn.MetricGroup = tag.Value
			}
			continue
		}
		if tag.Key == "" || tag.Value == "" {
			continue
		}
		cleaned = append(cleaned, tag)
	}
	sort.SliceStable(cleaned, func(left, right int) bool {
		return cleaned[left].Key < cleaned[right].Key
	})
	deduped := cleaned[:0]
	for idx := range cleaned {
		if len(deduped) > 0 && deduped[len(deduped)-1].Key == cleaned[idx].Key {
			deduped[len(deduped)-1].Value = cleaned[idx].Value
			continue
		}
		deduped = append(deduped, cleaned[idx])
	}
	mn.Tags = deduped
}

// Clone 返回 MetricName 的深拷贝。
func (mn MetricName) Clone() MetricName {
	cloned := MetricName{MetricGroup: mn.MetricGroup}
	if len(mn.Tags) > 0 {
		cloned.Tags = make([]Tag, len(mn.Tags))
		copy(cloned.Tags, mn.Tags)
	}
	return cloned
}

// GetTagValue 获取指定标签值；key 为空字符串或 "__name__" 时返回 MetricGroup。
func (mn MetricName) GetTagValue(key string) string {
	if key == "" || key == "__name__" {
		return mn.MetricGroup
	}
	for _, tag := range mn.Tags {
		if tag.Key == key {
			return tag.Value
		}
	}
	return ""
}

// LabelsMap 返回包含 __name__ 在内的完整 Prometheus 标签映射。
func (mn MetricName) LabelsMap() map[string]string {
	labels := make(map[string]string, len(mn.Tags)+1)
	if mn.MetricGroup != "" {
		labels["__name__"] = mn.MetricGroup
	}
	for _, tag := range mn.Tags {
		labels[tag.Key] = tag.Value
	}
	return labels
}

// MarshalRaw 将已规范化的 MetricName 编码为无前缀歧义的二进制格式。
func (mn MetricName) MarshalRaw(dst []byte) []byte {
	dst = encoding.MarshalBytes(dst, []byte(mn.MetricGroup))
	dst = encoding.MarshalVarUint64(dst, uint64(len(mn.Tags)))
	for _, tag := range mn.Tags {
		dst = encoding.MarshalBytes(dst, []byte(tag.Key))
		dst = encoding.MarshalBytes(dst, []byte(tag.Value))
	}
	return dst
}

// UnmarshalRaw 从二进制字节流解码 MetricName，并返回剩余未读取的切片。
func (mn *MetricName) UnmarshalRaw(src []byte) ([]byte, error) {
	groupBytes, tail, err := encoding.UnmarshalBytes(src)
	if err != nil {
		return nil, fmt.Errorf("unmarshal metric group: %w", err)
	}
	mn.MetricGroup = string(groupBytes)

	tagCount, tail, err := encoding.UnmarshalVarUint64(tail)
	if err != nil {
		return nil, fmt.Errorf("unmarshal metric tag count: %w", err)
	}
	if tagCount == 0 {
		mn.Tags = nil
		return tail, nil
	}
	tags := make([]Tag, 0, tagCount)
	for idx := uint64(0); idx < tagCount; idx++ {
		keyBytes, nextTail, keyErr := encoding.UnmarshalBytes(tail)
		if keyErr != nil {
			return nil, fmt.Errorf("unmarshal tag key: %w", keyErr)
		}
		valBytes, nextTail, valErr := encoding.UnmarshalBytes(nextTail)
		if valErr != nil {
			return nil, fmt.Errorf("unmarshal tag value: %w", valErr)
		}
		tags = append(tags, Tag{Key: string(keyBytes), Value: string(valBytes)})
		tail = nextTail
	}
	mn.Tags = tags
	return tail, nil
}

// String 返回 Prometheus 文本格式的指标表示。
func (mn MetricName) String() string {
	var builder strings.Builder
	builder.WriteString(mn.MetricGroup)
	if len(mn.Tags) > 0 {
		builder.WriteByte('{')
		for idx, tag := range mn.Tags {
			if idx > 0 {
				builder.WriteByte(',')
			}
			builder.WriteString(tag.Key)
			builder.WriteString(`="`)
			writeEscapedLabelValue(&builder, tag.Value)
			builder.WriteByte('"')
		}
		builder.WriteByte('}')
	}
	return builder.String()
}

func writeEscapedLabelValue(builder *strings.Builder, val string) {
	for idx := 0; idx < len(val); idx++ {
		switch val[idx] {
		case '\\':
			builder.WriteString(`\\`)
		case '"':
			builder.WriteString(`\"`)
		case '\n':
			builder.WriteString(`\n`)
		default:
			builder.WriteByte(val[idx])
		}
	}
}

// TSID 是时间线的内部物理标识，按 MetricGroupID 聚簇、MetricID 唯一区分时间线。
type TSID struct {
	MetricGroupID uint64
	MetricID      uint64
}

const marshaledTSIDSize = 16

// Compare 按 (MetricGroupID, MetricID) 字典序比较两个 TSID。
func (tsid TSID) Compare(other TSID) int {
	if tsid.MetricGroupID < other.MetricGroupID {
		return -1
	}
	if tsid.MetricGroupID > other.MetricGroupID {
		return 1
	}
	if tsid.MetricID < other.MetricID {
		return -1
	}
	if tsid.MetricID > other.MetricID {
		return 1
	}
	return 0
}

// Marshal 将 TSID 编码为 16 字节大端序。
func (tsid TSID) Marshal(dst []byte) []byte {
	dst = encoding.MarshalUint64(dst, tsid.MetricGroupID)
	dst = encoding.MarshalUint64(dst, tsid.MetricID)
	return dst
}

// Unmarshal 从 16 字节大端序解码 TSID。
func (tsid *TSID) Unmarshal(src []byte) error {
	if len(src) < marshaledTSIDSize {
		return fmt.Errorf("truncated TSID: got %d bytes, want %d", len(src), marshaledTSIDSize)
	}
	tsid.MetricGroupID = encoding.UnmarshalUint64(src[:8])
	tsid.MetricID = encoding.UnmarshalUint64(src[8:16])
	return nil
}

func hashMetricGroup(metricGroup string) uint64 {
	return xxhash.Sum64String(metricGroup)
}

// MetricRow 表示待写入存储引擎的单条指标采样。
type MetricRow struct {
	MetricName MetricName
	Timestamp  int64
	Value      float64
}

// Sample 表示时间线上的单个 (Timestamp, Value) 采样点。
type Sample struct {
	Timestamp int64
	Value     float64
}

// TimeSeries 表示一条完整的时间线及其按时间戳升序排列的采样序列。
type TimeSeries struct {
	MetricName MetricName
	Samples    []Sample
}
