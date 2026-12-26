package tscmd

import (
	"math"
	"strconv"
)

// FormatDouble is the RESP2 text of a sample value (decision A31): the
// shortest digits that parse back to v, written as an integer without a
// decimal point when v is integral and below 10^17 in magnitude, in fixed
// notation when v has an integer part and at most 16 fractional digits,
// and otherwise as d.dddE<exponent> with a capital E and no '+'. NaN is
// "NaN" and the infinities are "Infinity" and "-Infinity".
//
// The form was read in RedisTimeSeries' dragonbox source, so it is
// provisional row P2 of design section 1.3: tests compare RESP2 values by
// their parsed double until the baseline step diffs the text against Redis
// 8.10.2.
func FormatDouble(v float64) string {
	var buf [40]byte
	return string(appendDouble(buf[:0], v))
}

// appendDouble appends FormatDouble(v) to dst.
func appendDouble(dst []byte, v float64) []byte {
	switch {
	case math.IsNaN(v):
		return append(dst, "NaN"...)
	case math.IsInf(v, 1):
		return append(dst, "Infinity"...)
	case math.IsInf(v, -1):
		return append(dst, "-Infinity"...)
	}
	var sci [32]byte
	s := strconv.AppendFloat(sci[:0], v, 'e', -1, 64) // "-d.ddde-XX"
	if s[0] == '-' {
		dst = append(dst, '-')
		s = s[1:]
	}
	e := 0
	for i := range s {
		if s[i] == 'e' {
			exp, _ := strconv.Atoi(string(s[i+1:]))
			e, s = exp, s[:i]
			break
		}
	}
	var digits [24]byte
	n := 0
	for _, c := range s {
		if c != '.' {
			digits[n] = c
			n++
		}
	}
	point := e + 1 // digits before the decimal point
	switch {
	case point >= n && point <= 17:
		dst = append(dst, digits[:n]...)
		for range point - n {
			dst = append(dst, '0')
		}
	case point > 0 && point < n && n-point <= 16:
		dst = append(dst, digits[:point]...)
		dst = append(dst, '.')
		dst = append(dst, digits[point:n]...)
	default:
		dst = append(dst, digits[0])
		if n > 1 {
			dst = append(dst, '.')
			dst = append(dst, digits[1:n]...)
		}
		dst = append(dst, 'E')
		dst = strconv.AppendInt(dst, int64(e), 10)
	}
	return dst
}
