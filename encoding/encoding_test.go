package encoding

import (
	"math"
	"math/rand"
	"testing"
)

func TestVarIntsRoundTrip(tb *testing.T) {
	uintCases := []uint64{0, 1, 127, 128, 16384, 1 << 32, math.MaxUint64}
	for _, expected := range uintCases {
		encoded := MarshalVarUint64(nil, expected)
		got, tail, err := UnmarshalVarUint64(encoded)
		if err != nil || len(tail) != 0 || got != expected {
			tb.Fatalf("varuint64 mismatch for %d: got=%d tail=%d err=%v", expected, got, len(tail), err)
		}
	}
	intCases := []int64{0, 1, -1, 63, -64, 1024, -1024, math.MinInt64, math.MaxInt64}
	for _, expected := range intCases {
		encoded := MarshalVarInt64(nil, expected)
		got, tail, err := UnmarshalVarInt64(encoded)
		if err != nil || len(tail) != 0 || got != expected {
			tb.Fatalf("varint64 mismatch for %d: got=%d tail=%d err=%v", expected, got, len(tail), err)
		}
	}
}

func TestDecimalRoundTrip(tb *testing.T) {
	values := []float64{
		0, 1, -1, 12.34, -0.00125, 99.9999, 1e12, 3.141592653589793,
		100000.5, 0.000000123456,
	}
	for _, expected := range values {
		mantissa, exp, ok := FromFloat64(expected)
		if !ok {
			tb.Fatalf("expected FromFloat64 to succeed for %v", expected)
		}
		got := ToFloat64(mantissa, exp)
		if got != expected {
			tb.Fatalf("decimal mismatch for %v: mantissa=%d exp=%d got=%v", expected, mantissa, exp, got)
		}
	}
}

func TestMarshalTimestamps(tb *testing.T) {
	base := int64(1700000000000)
	regular := make([]int64, 4096)
	for idx := range regular {
		regular[idx] = base + int64(idx)*15000
	}
	compressed, mt, firstTs := MarshalTimestamps(nil, regular, 64)
	if mt != MarshalTypeDeltaConst {
		tb.Fatalf("expected MarshalTypeDeltaConst for regular timestamps, got %s", mt)
	}
	if len(compressed) > 10 {
		tb.Fatalf("expected compact delta_const output, got %d bytes", len(compressed))
	}
	got, err := UnmarshalTimestamps(nil, compressed, mt, firstTs, len(regular))
	if err != nil {
		tb.Fatalf("UnmarshalTimestamps failed: %v", err)
	}
	for idx := range regular {
		if got[idx] != regular[idx] {
			tb.Fatalf("timestamp[%d] mismatch: got=%d want=%d", idx, got[idx], regular[idx])
		}
	}

	rng := rand.New(rand.NewSource(42))
	jittered := make([]int64, 4096)
	for idx := range jittered {
		jittered[idx] = base + int64(idx)*15000 + int64(rng.Intn(40)-20)
	}
	compressed, mt, firstTs = MarshalTimestamps(nil, jittered, 64)
	if mt != MarshalTypeNearestDeltaZSTD {
		tb.Fatalf("expected nearest_delta_zstd for jittered timestamps, got %s", mt)
	}
	// 4096 个 8 字节时间戳共 32768 字节，预期压缩率应远高于 6 倍（< 4500 字节）。
	if len(compressed) > 4500 {
		tb.Fatalf("expected high compression ratio for jittered timestamps, got %d bytes", len(compressed))
	}
	got, err = UnmarshalTimestamps(nil, compressed, mt, firstTs, len(jittered))
	if err != nil {
		tb.Fatalf("UnmarshalTimestamps jittered failed: %v", err)
	}
	for idx := range jittered {
		if got[idx] != jittered[idx] {
			tb.Fatalf("jittered timestamp[%d] mismatch: got=%d want=%d", idx, got[idx], jittered[idx])
		}
	}
}

func TestMarshalValuesLossless(tb *testing.T) {
	cases := [][]float64{
		{42.5, 42.5, 42.5, 42.5},
		{10.1, 10.2, 10.3, 10.4, 10.5},
		{0, 1.25, 2.50, 3.75, 5.00, 6.25},
		{math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1), 1.2345678901234567, 1e250, 1e-250},
		{0.0001, 1e18, 123.456},
	}
	for caseIdx, values := range cases {
		compressed, mt, firstVal := MarshalValues(nil, values, 64)
		got, err := UnmarshalValues(nil, compressed, mt, firstVal, len(values))
		if err != nil {
			tb.Fatalf("case %d UnmarshalValues failed: %v", caseIdx, err)
		}
		if len(got) != len(values) {
			tb.Fatalf("case %d length mismatch: got=%d want=%d", caseIdx, len(got), len(values))
		}
		for idx := range values {
			if math.Float64bits(got[idx]) != math.Float64bits(values[idx]) {
				tb.Fatalf("case %d idx %d bit mismatch: got=%v want=%v", caseIdx, idx, got[idx], values[idx])
			}
		}
	}
}
