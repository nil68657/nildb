package tsagg

import (
	"math"
	"testing"
)

func TestParseBucketTS(t *testing.T) {
	cases := map[string]BucketTS{
		"-": StampStart, "start": StampStart, "START": StampStart, "Start": StampStart,
		"+": StampEnd, "end": StampEnd, "END": StampEnd,
		"~": StampMid, "mid": StampMid, "MID": StampMid,
	}
	for s, want := range cases {
		if got, ok := ParseBucketTS(s); !ok || got != want {
			t.Errorf("ParseBucketTS(%q) = %v, %v; want %v", s, got, ok, want)
		}
	}
	for _, s := range []string{"", "s", "middle", " start", "--", "0"} {
		if b, ok := ParseBucketTS(s); ok {
			t.Errorf("ParseBucketTS(%q) = %v, want false", s, b)
		}
	}
}

func TestStamp(t *testing.T) {
	cases := []struct {
		b             BucketTS
		start, bucket int64
		want          int64
	}{
		{StampStart, 1000, 20, 1000},
		{StampEnd, 1000, 20, 1020},
		{StampMid, 1000, 20, 1010},
		{StampMid, 0, 5, 2},    // 2.5 rounds down
		{StampMid, -10, 5, -8}, // -7.5 rounds down to -8
		{StampMid, -11, 5, -9}, // -8.5 rounds down to -9
		{StampMid, -20, 20, -10},
		{StampEnd, -20, 20, 0},
		{StampEnd, math.MaxInt64 - 5, 10, math.MaxInt64},
		{StampMid, math.MaxInt64 - 5, 10, math.MaxInt64},
		{StampMid, math.MaxInt64 - 3, 10, math.MaxInt64},
		{BucketTS(9), 1000, 20, 1000},
	}
	for _, c := range cases {
		if got := c.b.Stamp(c.start, c.bucket); got != c.want {
			t.Errorf("BucketTS(%d).Stamp(%d, %d) = %d, want %d", c.b, c.start, c.bucket, got, c.want)
		}
	}
}

func TestAddSat(t *testing.T) {
	cases := []struct{ a, b, want int64 }{
		{1, 2, 3},
		{math.MaxInt64, 1, math.MaxInt64},
		{math.MinInt64, -1, math.MinInt64},
		{math.MinInt64 + 1, -1, math.MinInt64},
		{-5, -5, -10},
	}
	for _, c := range cases {
		if got := addSat(c.a, c.b); got != c.want {
			t.Errorf("addSat(%d, %d) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}
