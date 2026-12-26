package tsagg

import "math"

// EmptyValue is what EMPTY reports for a bucket with no sample: 0 for Sum
// and Count, the value of the last sample before the bucket's start for
// Last (NaN when havePrev is false), and NaN for every other kind.
//
// The redis.io TS.RANGE EMPTY table lists sum, count, last, min, max,
// range, avg, first, std.p and std.s; var.p, var.s, countNaN and countAll
// are not listed and report NaN with the rest (design section 2.3).
func EmptyValue(k Kind, prevLast float64, havePrev bool) float64 {
	switch k {
	case Sum, Count:
		return 0
	case Last:
		if havePrev {
			return prevLast
		}
	}
	return math.NaN()
}
