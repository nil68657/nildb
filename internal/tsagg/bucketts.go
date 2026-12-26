package tsagg

import (
	"math"
	"strings"
)

// BucketTS is the BUCKETTIMESTAMP choice: which timestamp TS.RANGE reports
// for a bucket.
type BucketTS uint8

const (
	StampStart BucketTS = iota // "-" or "start", the default
	StampEnd                   // "+" or "end"
	StampMid                   // "~" or "mid"
)

// ParseBucketTS accepts -, start, +, end, ~ and mid, the words in any
// letter case.
func ParseBucketTS(s string) (BucketTS, bool) {
	switch {
	case s == "-" || strings.EqualFold(s, "start"):
		return StampStart, true
	case s == "+" || strings.EqualFold(s, "end"):
		return StampEnd, true
	case s == "~" || strings.EqualFold(s, "mid"):
		return StampMid, true
	}
	return 0, false
}

// Stamp returns the timestamp reported for the bucket that starts at start
// and lasts bucket milliseconds: start itself, the end start+bucket, or the
// middle start+bucket/2 rounded down, as the redis.io TS.RANGE page states.
// The end and the middle saturate at math.MaxInt64. A BucketTS outside the
// three constants reports start.
func (b BucketTS) Stamp(start, bucket int64) int64 {
	switch b {
	case StampEnd:
		return addSat(start, bucket)
	case StampMid:
		return addSat(start, bucket/2) // bucket > 0, so / rounds down
	}
	return start
}

// addSat returns a+b clamped to the int64 range.
func addSat(a, b int64) int64 {
	switch {
	case b > 0 && a > math.MaxInt64-b:
		return math.MaxInt64
	case b < 0 && a < math.MinInt64-b:
		return math.MinInt64
	}
	return a + b
}
