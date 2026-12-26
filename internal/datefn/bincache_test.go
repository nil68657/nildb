package datefn

import (
	"math/rand/v2"
	"testing"
	"time"
)

// TestBinCacheTransitions feeds sorted 1 s inputs across each transition
// and compares the cache with Trunc.
func TestBinCacheTransitions(t *testing.T) {
	for _, tc := range []struct{ zone, around string }{
		{"America/New_York", "2026-03-08T07:00:00Z"},
		{"America/New_York", "2026-11-01T06:00:00Z"},
		{"Asia/Kolkata", "2026-03-01T00:00:00Z"},
		{"America/Santiago", "2026-09-06T04:00:00Z"},
		{"America/Havana", "2026-03-08T05:00:00Z"},
	} {
		loc := zone(t, tc.zone)
		mid := ms(t, tc.around)
		for _, u := range []Unit{Hour, Day, Week} {
			for _, size := range []int64{1, 2} {
				c := NewBinCache(u, size, loc, time.Monday)
				for v := mid - 2*msPerDay; v < mid+2*msPerDay; v += msPerSecond {
					want, err := Trunc(v, u, size, loc, time.Monday)
					if err != nil {
						t.Fatal(err)
					}
					if got := c.Trunc(v); got != want {
						t.Fatalf("%s %v/%d: BinCache.Trunc(%s) = %s, Trunc = %s", tc.zone, u, size, iso(v), iso(got), iso(want))
					}
				}
			}
		}
	}
}

func TestBinCacheTwoMillion(t *testing.T) {
	ny := zone(t, "America/New_York")
	for _, u := range []Unit{Day, Hour, Month} {
		c := NewBinCache(u, 1, ny, time.Sunday)
		v := ms(t, "2026-01-01T00:00:00Z")
		for range 2_000_000 {
			want, _ := Trunc(v, u, 1, ny, time.Sunday)
			if got := c.Trunc(v); got != want {
				t.Fatalf("%v: BinCache.Trunc(%s) = %s, Trunc = %s", u, iso(v), iso(got), iso(want))
			}
			v += msPerSecond
		}
	}
}

func TestBinCacheUnsorted(t *testing.T) {
	r := rand.New(rand.NewPCG(13, 14))
	loc := zone(t, "Europe/London")
	c := NewBinCache(Quarter, 1, loc, time.Sunday)
	for range 20000 {
		v := ms(t, "1990-01-01T00:00:00Z") + r.Int64N(60*365*msPerDay)
		want, _ := Trunc(v, Quarter, 1, loc, time.Sunday)
		if got := c.Trunc(v); got != want {
			t.Fatalf("BinCache.Trunc(%s) = %s, Trunc = %s", iso(v), iso(got), iso(want))
		}
	}
}

func TestNewBinCachePanics(t *testing.T) {
	for _, tc := range []struct {
		u    Unit
		size int64
	}{{Millisecond, 1}, {0, 1}, {Day, 0}, {Hour, -2}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("NewBinCache(%v, %d) did not panic", tc.u, tc.size)
				}
			}()
			NewBinCache(tc.u, tc.size, time.UTC, time.Sunday)
		}()
	}
}

func BenchmarkBinCacheNewYorkDay(b *testing.B) {
	ny := zone(b, "America/New_York")
	c := NewBinCache(Day, 1, ny, time.Sunday)
	v := int64(1767225600000)
	for b.Loop() {
		c.Trunc(v)
		v += 1000
	}
}
