package encoding

import (
	"encoding/binary"
	"fmt"
	"math"
)

// MarshalType 标识数据块内时间戳或采样值的自适应压缩算法类型。
type MarshalType uint8

const (
	MarshalTypeUnknown MarshalType = iota
	MarshalTypeConst
	MarshalTypeDeltaConst
	MarshalTypeZSTD
	MarshalTypeDeltaZSTD
	MarshalTypeDelta2ZSTD
	MarshalTypeNearestDeltaZSTD
	MarshalTypeRawZSTD
)

// String 返回压缩类型的可读名称。
func (mt MarshalType) String() string {
	switch mt {
	case MarshalTypeConst:
		return "const"
	case MarshalTypeDeltaConst:
		return "delta_const"
	case MarshalTypeZSTD:
		return "zstd"
	case MarshalTypeDeltaZSTD:
		return "delta_zstd"
	case MarshalTypeDelta2ZSTD:
		return "delta2_zstd"
	case MarshalTypeNearestDeltaZSTD:
		return "nearest_delta_zstd"
	case MarshalTypeRawZSTD:
		return "raw_zstd"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(mt))
	}
}

// MarshalInt64s 自适应选择最优策略压缩 int64 序列（常量 -> 等差 -> ZSTD/Delta/Delta2）。
func MarshalInt64s(dst []byte, src []int64) (result []byte, mt MarshalType, firstVal int64) {
	if len(src) == 0 {
		return dst, MarshalTypeConst, 0
	}
	firstVal = src[0]
	if len(src) == 1 || isConstInt64s(src) {
		return dst, MarshalTypeConst, firstVal
	}
	if step, ok := detectDeltaConst(src); ok {
		return MarshalVarInt64(dst, step), MarshalTypeDeltaConst, firstVal
	}

	plainBuf := encodeVarInt64s(nil, src[1:])
	deltaBuf := encodeDeltaVarInt64s(nil, src)
	delta2Buf := encodeDelta2VarInt64s(nil, src)

	bestType := MarshalTypeZSTD
	bestRaw := plainBuf
	if len(deltaBuf) < len(bestRaw) {
		bestType = MarshalTypeDeltaZSTD
		bestRaw = deltaBuf
	}
	if len(delta2Buf) < len(bestRaw) {
		bestType = MarshalTypeDelta2ZSTD
		bestRaw = delta2Buf
	}
	if nearestBuf, ok := encodeNearestDeltaVarInt64s(nil, src); ok && len(nearestBuf) < len(bestRaw) {
		bestType = MarshalTypeNearestDeltaZSTD
		bestRaw = nearestBuf
	}
	return CompressZSTD(dst, bestRaw), bestType, firstVal
}

// UnmarshalInt64s 根据 MarshalType 与首元素还原 count 个 int64 数值。
func UnmarshalInt64s(dst []int64, src []byte, mt MarshalType, firstVal int64, count int) ([]int64, error) {
	if count < 0 {
		return nil, fmt.Errorf("negative item count: %d", count)
	}
	if count == 0 {
		return dst, nil
	}
	switch mt {
	case MarshalTypeConst:
		for idx := 0; idx < count; idx++ {
			dst = append(dst, firstVal)
		}
		return dst, nil
	case MarshalTypeDeltaConst:
		step, tail, err := UnmarshalVarInt64(src)
		if err != nil {
			return nil, fmt.Errorf("unmarshal delta_const step: %w", err)
		}
		if len(tail) != 0 {
			return nil, fmt.Errorf("unexpected %d trailing bytes in delta_const", len(tail))
		}
		curr := firstVal
		for idx := 0; idx < count; idx++ {
			dst = append(dst, curr)
			curr += step
		}
		return dst, nil
	case MarshalTypeZSTD, MarshalTypeDeltaZSTD, MarshalTypeDelta2ZSTD, MarshalTypeNearestDeltaZSTD:
		raw, err := DecompressZSTD(nil, src)
		if err != nil {
			return nil, fmt.Errorf("decompress %s: %w", mt, err)
		}
		dst = append(dst, firstVal)
		switch mt {
		case MarshalTypeZSTD:
			return decodeVarInt64s(dst, raw, count-1)
		case MarshalTypeDeltaZSTD:
			return decodeDeltaVarInt64s(dst, raw, firstVal, count-1)
		case MarshalTypeDelta2ZSTD:
			return decodeDelta2VarInt64s(dst, raw, firstVal, count-1)
		case MarshalTypeNearestDeltaZSTD:
			return decodeNearestDeltaVarInt64s(dst, raw, firstVal, count-1)
		}
	}
	return nil, fmt.Errorf("unsupported int64 MarshalType: %s", mt)
}

// MarshalTimestamps 压缩时间戳数组，precisionBits 为 0 或 64 时保持毫秒级无损。
func MarshalTimestamps(dst []byte, timestamps []int64, precisionBits uint8) (result []byte, mt MarshalType, firstTimestamp int64) {
	if len(timestamps) == 0 {
		return dst, MarshalTypeConst, 0
	}
	if precisionBits == 0 || precisionBits >= 64 {
		return MarshalInt64s(dst, timestamps)
	}
	rounded := make([]int64, len(timestamps))
	shift := uint(64 - precisionBits)
	for idx, ts := range timestamps {
		rounded[idx] = int64((uint64(ts) >> shift) << shift)
	}
	return MarshalInt64s(dst, rounded)
}

// UnmarshalTimestamps 解压时间戳序列。
func UnmarshalTimestamps(dst []int64, src []byte, mt MarshalType, firstTimestamp int64, count int) ([]int64, error) {
	return UnmarshalInt64s(dst, src, mt, firstTimestamp, count)
}

// MarshalValues 优先将 float64 转换为对齐的十进制整数再做压缩，若无法精确转换则回退到原始字节 ZSTD。
func MarshalValues(dst []byte, values []float64, precisionBits uint8) (result []byte, mt MarshalType, firstValue int64) {
	_ = precisionBits
	if len(values) == 0 {
		return dst, MarshalTypeConst, 0
	}
	if isConstFloat64s(values) {
		return dst, MarshalTypeConst, int64(math.Float64bits(values[0]))
	}
	mantissas, commonExp, ok := Float64sToDecimals(nil, values)
	if ok {
		dst = MarshalInt16(dst, commonExp)
		return MarshalInt64s(dst, mantissas)
	}
	rawBytes := make([]byte, 0, len(values)*8)
	for _, val := range values {
		rawBytes = binary.LittleEndian.AppendUint64(rawBytes, math.Float64bits(val))
	}
	return CompressZSTD(dst, rawBytes), MarshalTypeRawZSTD, 0
}

// UnmarshalValues 解压还原 count 个 float64 采样值。
func UnmarshalValues(dst []float64, src []byte, mt MarshalType, firstValue int64, count int) ([]float64, error) {
	if count < 0 {
		return nil, fmt.Errorf("negative value count: %d", count)
	}
	if count == 0 {
		return dst, nil
	}
	if mt == MarshalTypeConst {
		val := math.Float64frombits(uint64(firstValue))
		for idx := 0; idx < count; idx++ {
			dst = append(dst, val)
		}
		return dst, nil
	}
	if mt == MarshalTypeRawZSTD {
		rawBytes, err := DecompressZSTD(nil, src)
		if err != nil {
			return nil, fmt.Errorf("decompress raw_zstd values: %w", err)
		}
		if len(rawBytes) != count*8 {
			return nil, fmt.Errorf("unexpected raw_zstd byte length: got %d, want %d", len(rawBytes), count*8)
		}
		for idx := 0; idx < count; idx++ {
			bits := binary.LittleEndian.Uint64(rawBytes[idx*8 : (idx+1)*8])
			dst = append(dst, math.Float64frombits(bits))
		}
		return dst, nil
	}
	if len(src) < 2 {
		return nil, fmt.Errorf("truncated decimal header: len=%d", len(src))
	}
	commonExp := UnmarshalInt16(src[:2])
	mantissas, err := UnmarshalInt64s(nil, src[2:], mt, firstValue, count)
	if err != nil {
		return nil, err
	}
	for _, mantissa := range mantissas {
		dst = append(dst, ToFloat64(mantissa, commonExp))
	}
	return dst, nil
}

func isConstInt64s(src []int64) bool {
	first := src[0]
	for _, val := range src[1:] {
		if val != first {
			return false
		}
	}
	return true
}

func isConstFloat64s(src []float64) bool {
	firstBits := math.Float64bits(src[0])
	for _, val := range src[1:] {
		if math.Float64bits(val) != firstBits {
			return false
		}
	}
	return true
}

func detectDeltaConst(src []int64) (int64, bool) {
	step := src[1] - src[0]
	for idx := 2; idx < len(src); idx++ {
		if src[idx]-src[idx-1] != step {
			return 0, false
		}
	}
	return step, true
}

func encodeVarInt64s(dst []byte, src []int64) []byte {
	for _, val := range src {
		dst = MarshalVarInt64(dst, val)
	}
	return dst
}

func encodeDeltaVarInt64s(dst []byte, src []int64) []byte {
	prev := src[0]
	for _, val := range src[1:] {
		dst = MarshalVarInt64(dst, val-prev)
		prev = val
	}
	return dst
}

func encodeDelta2VarInt64s(dst []byte, src []int64) []byte {
	prev := src[0]
	prevDelta := int64(0)
	for idx, val := range src[1:] {
		delta := val - prev
		if idx == 0 {
			dst = MarshalVarInt64(dst, delta)
		} else {
			dst = MarshalVarInt64(dst, delta-prevDelta)
		}
		prev = val
		prevDelta = delta
	}
	return dst
}

func decodeVarInt64s(dst []int64, raw []byte, count int) ([]int64, error) {
	cursor := raw
	for idx := 0; idx < count; idx++ {
		val, tail, err := UnmarshalVarInt64(cursor)
		if err != nil {
			return nil, err
		}
		dst = append(dst, val)
		cursor = tail
	}
	if len(cursor) != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in zstd int64s", len(cursor))
	}
	return dst, nil
}

func decodeDeltaVarInt64s(dst []int64, raw []byte, firstVal int64, count int) ([]int64, error) {
	cursor := raw
	prev := firstVal
	for idx := 0; idx < count; idx++ {
		delta, tail, err := UnmarshalVarInt64(cursor)
		if err != nil {
			return nil, err
		}
		prev += delta
		dst = append(dst, prev)
		cursor = tail
	}
	if len(cursor) != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in delta_zstd int64s", len(cursor))
	}
	return dst, nil
}

func decodeDelta2VarInt64s(dst []int64, raw []byte, firstVal int64, count int) ([]int64, error) {
	cursor := raw
	prev := firstVal
	prevDelta := int64(0)
	for idx := 0; idx < count; idx++ {
		dd, tail, err := UnmarshalVarInt64(cursor)
		if err != nil {
			return nil, err
		}
		var delta int64
		if idx == 0 {
			delta = dd
		} else {
			delta = prevDelta + dd
		}
		prev += delta
		prevDelta = delta
		dst = append(dst, prev)
		cursor = tail
	}
	if len(cursor) != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in delta2_zstd int64s", len(cursor))
	}
	return dst, nil
}

func encodeNearestDeltaVarInt64s(dst []byte, src []int64) ([]byte, bool) {
	if len(src) < 3 {
		return nil, false
	}
	span, ok := subInt64Checked(src[len(src)-1], src[0])
	if !ok {
		return nil, false
	}
	intervals := int64(len(src) - 1)
	step := span / intervals
	rem := span % intervals
	if rem > 0 && rem >= (intervals+1)/2 {
		step++
	} else if rem < 0 && -rem >= (intervals+1)/2 {
		step--
	}
	if step == 0 {
		return nil, false
	}
	buf := MarshalVarInt64(dst, step)
	predicted := src[0]
	for _, val := range src[1:] {
		var addOK bool
		predicted, addOK = addInt64Checked(predicted, step)
		if !addOK {
			return nil, false
		}
		residual, subOK := subInt64Checked(val, predicted)
		if !subOK {
			return nil, false
		}
		buf = MarshalVarInt64(buf, residual)
	}
	return buf, true
}

func decodeNearestDeltaVarInt64s(dst []int64, raw []byte, firstVal int64, count int) ([]int64, error) {
	step, cursor, err := UnmarshalVarInt64(raw)
	if err != nil {
		return nil, err
	}
	predicted := firstVal
	for idx := 0; idx < count; idx++ {
		residual, tail, err := UnmarshalVarInt64(cursor)
		if err != nil {
			return nil, err
		}
		predicted += step
		dst = append(dst, predicted+residual)
		cursor = tail
	}
	if len(cursor) != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in nearest_delta_zstd int64s", len(cursor))
	}
	return dst, nil
}

func addInt64Checked(left, right int64) (int64, bool) {
	sum := left + right
	if (right > 0 && left > math.MaxInt64-right) || (right < 0 && left < math.MinInt64-right) {
		return 0, false
	}
	return sum, true
}

func subInt64Checked(left, right int64) (int64, bool) {
	diff := left - right
	if (right < 0 && left > math.MaxInt64+right) || (right > 0 && left < math.MinInt64+right) {
		return 0, false
	}
	return diff, true
}
