package encoding

import (
	"math"
	"strconv"
)

// 10^0..10^22 在 IEEE-754 float64 中可以精确表示（5^22 < 2^53），直接查表整除比乘以 10^-n 更精确。
var pow10Table = [...]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
	1e20, 1e21, 1e22,
}

const maxDecimalMantissa int64 = 9_000_000_000_000_000

// ToFloat64 根据十进制尾数 mantissa 和指数 exp 还原 float64（即 mantissa * 10^exp）。
func ToFloat64(mantissa int64, exp int16) float64 {
	if mantissa == 0 {
		return 0
	}
	if exp == 0 {
		return float64(mantissa)
	}
	if exp > 0 {
		if int(exp) < len(pow10Table) {
			return float64(mantissa) * pow10Table[exp]
		}
		return float64(mantissa) * math.Pow10(int(exp))
	}
	negExp := -int(exp)
	if negExp < len(pow10Table) {
		return float64(mantissa) / pow10Table[negExp]
	}
	return float64(mantissa) / math.Pow10(negExp)
}

// FromFloat64 仿照 VictoriaMetrics 将 float64 拆解为整数尾数与十进制指数，便于后续做整数增量压缩。
// 对于 NaN、Inf、-0.0 或超出 int64 精确表示范围的数值返回 ok=false，由调用方回退到原始浮点存储。
func FromFloat64(val float64) (mantissa int64, exp int16, ok bool) {
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return 0, 0, false
	}
	if val == 0 {
		if math.Signbit(val) {
			return 0, 0, false
		}
		return 0, 0, true
	}
	if val >= -float64(maxDecimalMantissa) && val <= float64(maxDecimalMantissa) {
		intVal := int64(val)
		if float64(intVal) == val {
			return intVal, 0, true
		}
	}
	var scratch [32]byte
	formatted := strconv.AppendFloat(scratch[:0], val, 'e', -1, 64)
	parsedMantissa, parsedExp, parsedOK := parseScientificDecimal(formatted)
	if !parsedOK {
		return 0, 0, false
	}
	if ToFloat64(parsedMantissa, parsedExp) != val {
		return 0, 0, false
	}
	return parsedMantissa, parsedExp, true
}

func parseScientificDecimal(raw []byte) (int64, int16, bool) {
	idx := 0
	negative := false
	if idx < len(raw) && raw[idx] == '-' {
		negative = true
		idx++
	}
	var mantissa uint64
	digitCount := 0
	fracDigits := 0
	seenDot := false
	for idx < len(raw) {
		ch := raw[idx]
		if ch == 'e' || ch == 'E' {
			idx++
			break
		}
		if ch == '.' {
			seenDot = true
			idx++
			continue
		}
		if ch < '0' || ch > '9' {
			return 0, 0, false
		}
		if digitCount >= 18 {
			return 0, 0, false
		}
		mantissa = mantissa*10 + uint64(ch-'0')
		digitCount++
		if seenDot {
			fracDigits++
		}
		idx++
	}
	expSign := 1
	if idx < len(raw) {
		if raw[idx] == '-' {
			expSign = -1
			idx++
		} else if raw[idx] == '+' {
			idx++
		}
	}
	expVal := 0
	for idx < len(raw) {
		ch := raw[idx]
		if ch < '0' || ch > '9' {
			return 0, 0, false
		}
		expVal = expVal*10 + int(ch-'0')
		idx++
	}
	totalExp := expSign*expVal - fracDigits
	if totalExp < -320 || totalExp > 320 {
		return 0, 0, false
	}
	if mantissa > uint64(math.MaxInt64) {
		return 0, 0, false
	}
	signedMantissa := int64(mantissa)
	if negative {
		signedMantissa = -signedMantissa
	}
	return signedMantissa, int16(totalExp), true
}

// Float64sToDecimals 将一组 float64 对齐到同一个最小十进制指数 commonExp，生成可无损还原的 int64 尾数数组。
// 如果任意元素无法转换或放大对齐后发生 int64 溢出，则返回 ok=false。
func Float64sToDecimals(dst []int64, src []float64) (mantissas []int64, commonExp int16, ok bool) {
	if len(src) == 0 {
		return dst[:0], 0, true
	}
	var exps [64]int16
	expSlice := exps[:0]
	if len(src) > cap(exps) {
		expSlice = make([]int16, 0, len(src))
	}
	startLen := len(dst)
	hasNonZero := false
	minExp := int16(0)
	for _, val := range src {
		mantissa, exp, convOK := FromFloat64(val)
		if !convOK {
			return nil, 0, false
		}
		dst = append(dst, mantissa)
		expSlice = append(expSlice, exp)
		if mantissa != 0 {
			if !hasNonZero || exp < minExp {
				minExp = exp
				hasNonZero = true
			}
		}
	}
	if !hasNonZero {
		return dst, 0, true
	}
	for idx := range src {
		mantissa := dst[startLen+idx]
		if mantissa == 0 {
			continue
		}
		diff := int(expSlice[idx]) - int(minExp)
		for step := 0; step < diff; step++ {
			if mantissa > math.MaxInt64/10 || mantissa < math.MinInt64/10 {
				return nil, 0, false
			}
			mantissa *= 10
		}
		if ToFloat64(mantissa, minExp) != src[idx] {
			return nil, 0, false
		}
		dst[startLen+idx] = mantissa
	}
	return dst, minExp, true
}
