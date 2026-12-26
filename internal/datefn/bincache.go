package datefn

import (
	"fmt"
	"time"
)

// BinCache truncates sorted input, recomputing only when a value leaves
// the cached [lo, hi). On the M3 Max a New York day bin costs about 2 ns
// per value through the cache against 82 ns through Trunc
// (BenchmarkBinCacheNewYorkDay, BenchmarkTruncNewYorkDay); L8 section 6
// measured 0.8 ns against 40 ns with the host's zone files. Input in any
// order gives Trunc's answers; sorted input keeps the cache hit. A
// BinCache is not safe for concurrent use.
type BinCache struct {
	u      Unit
	size   int64
	loc    *time.Location
	sow    time.Weekday
	lo, hi int64
	ok     bool
}

// NewBinCache returns a cache for Trunc(ms, u, binSize, loc, startOfWeek).
// It panics when Trunc would refuse u or binSize, so callers validate them
// first, as $dateTrunc does at compile time.
func NewBinCache(u Unit, binSize int64, loc *time.Location, startOfWeek time.Weekday) *BinCache {
	if u < Year || u > Second || binSize <= 0 {
		panic(fmt.Sprintf("datefn: NewBinCache(%v, %d): Trunc refuses this unit or bin size", u, binSize))
	}
	if loc == nil {
		loc = time.UTC
	}
	return &BinCache{u: u, size: binSize, loc: loc, sow: startOfWeek}
}

// Trunc returns Trunc(ms, ...) for the cache's unit, size, zone and start
// of week. A value whose bin falls outside the range of a BSON date comes
// back unchanged.
func (c *BinCache) Trunc(ms int64) int64 {
	if c.ok && c.lo <= ms && ms < c.hi {
		return c.lo
	}
	lo, hi, err := bin(ms, c.u, c.size, c.loc, c.sow, true)
	if err != nil {
		c.ok = false
		return ms
	}
	c.lo, c.hi, c.ok = lo, hi, lo <= ms && ms < hi
	return lo
}
