package tsagg

import (
	"math"
	"math/big"
	"math/rand/v2"
	"testing"
	"time"
)

func TestGridDocExamples(t *testing.T) {
	// The redis.io TS.RANGE ALIGN examples over stock:A, with 20 ms
	// buckets: each row is the bucket start TS.RANGE reports for samples at
	// 1000, 1010 and 1020.
	samples := []int64{1000, 1010, 1020}
	cases := []struct {
		name  string
		align int64
		want  []int64
	}{
		{"no ALIGN", 0, []int64{1000, 1000, 1020}},
		{"ALIGN 10", 10, []int64{990, 1010, 1010}},
		{"ALIGN - with from 5", 5, []int64{985, 1005, 1005}},
		// ALIGN + with to 3025: 3025 mod 20 is 5, the same grid as from 5.
		{"ALIGN + with to 3025", 3025, []int64{985, 1005, 1005}},
	}
	for _, c := range cases {
		g := Grid{Bucket: 20, Align: c.align}
		for i, ts := range samples {
			if got := g.Start(ts); got != c.want[i] {
				t.Errorf("%s: Start(%d) = %d, want %d", c.name, ts, got, c.want[i])
			}
		}
	}
}

func TestGridNegative(t *testing.T) {
	cases := []struct {
		g    Grid
		ts   int64
		want int64
	}{
		{Grid{10, 0}, -1, -10},
		{Grid{10, 0}, -10, -10},
		{Grid{10, 0}, -11, -20},
		{Grid{10, 0}, 0, 0},
		{Grid{10, 0}, 9, 0},
		{Grid{10, 3}, -1, -7},
		{Grid{10, 3}, 2, -7},
		{Grid{10, 3}, 3, 3},
		{Grid{10, 3}, -7, -7},
		{Grid{10, 3}, -8, -17},
		{Grid{10, -3}, 0, -3}, // -3 mod 10 is 7
		{Grid{10, -3}, 6, -3},
		{Grid{10, -3}, 7, 7},
		{Grid{10, -3}, -4, -13},
		{Grid{10, -13}, -4, -13},
		{Grid{10, 1_000_003}, -4, -7},
		{Grid{1, 99}, -12345, -12345},
		{Grid{math.MaxInt64, 0}, math.MaxInt64 - 1, 0},
		{Grid{math.MaxInt64, 0}, -1, -math.MaxInt64},
		{Grid{math.MaxInt64, 0}, math.MaxInt64, math.MaxInt64},
		// math.MinInt64 mod 100 is 92, so the lowest start with remainder
		// 50 is math.MinInt64 + 58; below it the true start does not fit.
		{Grid{100, 50}, math.MinInt64, math.MinInt64},
		{Grid{100, 50}, math.MinInt64 + 57, math.MinInt64},
		{Grid{100, 50}, math.MinInt64 + 58, math.MinInt64 + 58},
		{Grid{100, 50}, math.MinInt64 + 157, math.MinInt64 + 58},
	}
	for _, c := range cases {
		if got := c.g.Start(c.ts); got != c.want {
			t.Errorf("%+v.Start(%d) = %d, want %d", c.g, c.ts, got, c.want)
		}
	}
}

func TestGridProperty(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	randInt := func() int64 {
		switch r.IntN(3) {
		case 0:
			return int64(r.Uint64())
		case 1:
			return r.Int64N(2_000_000_000_000) - 1_000_000_000_000
		default:
			return r.Int64N(2001) - 1000
		}
	}
	for range 200_000 {
		var bucket int64
		switch r.IntN(3) {
		case 0:
			bucket = 1 + r.Int64N(100)
		case 1:
			bucket = 1 + r.Int64N(30*86_400_000)
		default:
			bucket = 1 + r.Int64N(math.MaxInt64)
		}
		g := Grid{Bucket: bucket, Align: randInt()}
		ts := randInt()
		got := g.Start(ts)
		// In exact arithmetic: start <= ts < start+bucket and
		// start ≡ align (mod bucket), unless saturated.
		B, T := big.NewInt(bucket), big.NewInt(ts)
		off := new(big.Int).Sub(T, big.NewInt(g.Align))
		off.Mod(off, B) // big.Int Mod is Euclidean: 0 <= off < B
		want := new(big.Int).Sub(T, off)
		if !want.IsInt64() {
			if got != math.MinInt64 {
				t.Fatalf("%+v.Start(%d) = %d, want saturation", g, ts, got)
			}
			continue
		}
		if got != want.Int64() {
			t.Fatalf("%+v.Start(%d) = %d, want %d", g, ts, got, want)
		}
	}
}

func TestGridWeeksStartThursday(t *testing.T) {
	// The epoch grid puts 7-day buckets on Thursdays (design section 5.7).
	g := Grid{Bucket: 7 * 86_400_000}
	monday := time.Date(2026, 10, 19, 15, 4, 5, 0, time.UTC).UnixMilli()
	start := time.UnixMilli(g.Start(monday)).UTC()
	if start != time.Date(2026, 10, 15, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("week of Monday 2026-10-19 starts %v, want Thursday 2026-10-15", start)
	}
	before := time.Date(1969, 12, 31, 23, 0, 0, 0, time.UTC).UnixMilli()
	if s := time.UnixMilli(g.Start(before)).UTC(); s != time.Date(1969, 12, 25, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("week of 1969-12-31 starts %v, want Thursday 1969-12-25", s)
	}
}

func TestGridPanicsOnBadBucket(t *testing.T) {
	for _, b := range []int64{0, -5} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Grid{Bucket: %d}.Start did not panic", b)
				}
			}()
			Grid{Bucket: b}.Start(1)
		}()
	}
}
