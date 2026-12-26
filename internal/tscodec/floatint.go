package tscodec

import "math"

// EncFloatInt stores doubles as EncInt over int64(v). The Builder picks it
// for a double column when Integral holds for the part, which is the TSBS
// case: L11 M7 measured 0.544 B/pt for simple8b against 0.964 for XOR on
// the same integer-valued walk.

// Integral reports whether every value has an exact int64 form and none is
// -0, so EncFloatInt round-trips v bit for bit. NaN and the infinities are
// not integral.
func Integral(v []float64) bool {
	for _, f := range v {
		if !isIntegral(f) {
			return false
		}
	}
	return true
}

func isIntegral(f float64) bool {
	// -2^63 <= f < 2^63 also rules out NaN and the infinities.
	if !(f >= -(1<<63) && f < 1<<63) || f != math.Trunc(f) {
		return false
	}
	return f != 0 || !math.Signbit(f)
}

// decodeFloatInts appends n doubles decoded from EncFloatInt bytes to dst,
// using scratch for the integers.
func decodeFloatInts(dst []float64, src []byte, n int, scratch []int64) ([]float64, []int64, error) {
	ints, err := DecodeInts(scratch[:0], src, n)
	if err != nil {
		return dst, scratch, err
	}
	for _, v := range ints {
		dst = append(dst, float64(v))
	}
	return dst, ints, nil
}
