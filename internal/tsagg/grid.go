package tsagg

import "math"

// Grid is TS.RANGE's bucket layout: starts are multiples of Bucket with
// remainder Align mod Bucket, so the epoch is the default origin. Bucket
// must be positive.
//
// ALIGN start and ALIGN end are resolved by the caller, which passes the
// query's from or to timestamp as Align. 7-day buckets on the default grid
// start on Thursdays, since 1970-01-01 was one (design section 5.7).
type Grid struct{ Bucket, Align int64 }

// Start returns the start of the bucket that holds ts: the largest start
// <= ts whose remainder mod Bucket equals Align's. Negative timestamps and
// alignments round toward minus infinity, so Grid{10, 0}.Start(-1) is -10.
// When that start would fall below math.MinInt64, Start returns
// math.MinInt64. It panics when Bucket <= 0.
func (g Grid) Start(ts int64) int64 {
	if g.Bucket <= 0 {
		panic("tsagg: Grid.Bucket must be positive")
	}
	off := mod(ts, g.Bucket) - mod(g.Align, g.Bucket)
	if off < 0 {
		off += g.Bucket
	}
	if ts < math.MinInt64+off {
		return math.MinInt64
	}
	return ts - off
}

// mod returns a mod b in [0, b) for b > 0.
func mod(a, b int64) int64 {
	m := a % b
	if m < 0 {
		m += b
	}
	return m
}
