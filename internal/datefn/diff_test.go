package datefn

import (
	"math/rand/v2"
	"testing"
	"time"
)

func TestDiffManual(t *testing.T) {
	// The week table of the $dateDiff manual page (L8 section 2.5).
	for _, tc := range []struct {
		start, end    string
		sun, mon, fri int64
	}{
		{"2021-01-01", "2021-01-31", 5, 4, 4},
		{"2021-02-01", "2021-02-28", 4, 3, 4},
		{"2021-03-01", "2021-03-31", 4, 4, 4},
	} {
		s, e := ms(t, tc.start+"T00:00:00Z"), ms(t, tc.end+"T00:00:00Z")
		for _, w := range []struct {
			sow  time.Weekday
			want int64
		}{{time.Sunday, tc.sun}, {time.Monday, tc.mon}, {time.Friday, tc.fri}} {
			if got := Diff(s, e, Week, time.UTC, w.sow); got != w.want {
				t.Errorf("weeks %s to %s from %v = %d, want %d", tc.start, tc.end, w.sow, got, w.want)
			}
		}
	}
	s, e := ms(t, "2010-01-01T00:00:00Z"), ms(t, "2011-07-01T00:00:00Z")
	for _, tc := range []struct {
		u    Unit
		want int64
	}{{Year, 1}, {Quarter, 6}, {Month, 18}, {Day, 546}} {
		if got := Diff(s, e, tc.u, time.UTC, time.Sunday); got != tc.want {
			t.Errorf("2010-01-01 to 2011-07-01 in %v = %d, want %d", tc.u, got, tc.want)
		}
	}
	if got := Diff(ms(t, "2022-12-31T20:00:00Z"), ms(t, "2023-01-01T02:00:00Z"), Year, time.UTC, 0); got != 1 {
		t.Errorf("six hours across New Year = %d years, want 1", got)
	}
	if got := Diff(e, s, Month, time.UTC, 0); got != -18 {
		t.Errorf("reversed months = %d, want -18", got)
	}
}

func TestDiffZones(t *testing.T) {
	ny, kol := zone(t, "America/New_York"), zone(t, "Asia/Kolkata")
	for _, tc := range []struct {
		start, end string
		u          Unit
		loc        *time.Location
		want       int64
	}{
		// 01:00 EST to 04:00 EDT is two elapsed hours.
		{"2026-03-08T06:00:00Z", "2026-03-08T08:00:00Z", Hour, ny, 2},
		// 01:00 EDT to 01:00 EST (the second one) is one hour; to 02:00 EST two.
		{"2026-11-01T05:00:00Z", "2026-11-01T06:00:00Z", Hour, ny, 1},
		{"2026-11-01T05:00:00Z", "2026-11-01T07:00:00Z", Hour, ny, 2},
		{"2026-03-07T17:00:00Z", "2026-03-09T16:00:00Z", Hour, ny, 47},
		{"2026-03-07T17:00:00Z", "2026-03-09T16:00:00Z", Day, ny, 2},
		{"2026-10-31T16:00:00Z", "2026-11-02T17:00:00Z", Hour, ny, 49},
		{"2026-10-31T16:00:00Z", "2026-11-02T17:00:00Z", Day, ny, 2},
		// 23:00 EST on Jan 1 is 04:00Z on Jan 2: one UTC day, no New York day.
		{"2026-01-01T12:00:00Z", "2026-01-02T04:00:00Z", Day, time.UTC, 1},
		{"2026-01-01T12:00:00Z", "2026-01-02T04:00:00Z", Day, ny, 0},
		// Hour boundaries in Kolkata fall on local :00, which is :30 UTC.
		{"2026-01-01T00:20:00Z", "2026-01-01T00:40:00Z", Hour, kol, 1},
		{"2026-01-01T00:20:00Z", "2026-01-01T00:40:00Z", Hour, time.UTC, 0},
		{"2026-01-01T00:00:00.250Z", "2026-01-01T00:00:01.100Z", Second, time.UTC, 1},
		{"2026-01-01T00:00:00.250Z", "2026-01-01T00:00:01.100Z", Millisecond, time.UTC, 850},
		{"2026-01-01T00:00:59Z", "2026-01-01T00:01:00Z", Minute, time.UTC, 1},
		{"1969-12-31T23:59:59Z", "1970-01-01T00:00:00Z", Second, time.UTC, 1},
	} {
		if got := Diff(ms(t, tc.start), ms(t, tc.end), tc.u, tc.loc, time.Sunday); got != tc.want {
			t.Errorf("Diff(%s, %s, %v, %v) = %d, want %d", tc.start, tc.end, tc.u, tc.loc, got, tc.want)
		}
	}
}

// Diff counts the bin boundaries Trunc draws: for sizes of one,
// Diff(a, b) equals the number of distinct bins from a to b minus one.
func TestDiffMatchesTrunc(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	zones := []string{"UTC", "America/New_York", "Asia/Kolkata", "America/Santiago"}
	for range 20000 {
		loc := zone(t, zones[r.IntN(len(zones))])
		a := ms(t, "2025-01-01T00:00:00Z") + r.Int64N(2*365*msPerDay)
		b := a + r.Int64N(3*msPerDay) - msPerDay
		for _, u := range []Unit{Hour, Minute, Second} {
			ta, _ := Trunc(a, u, 1, loc, 0)
			tb, _ := Trunc(b, u, 1, loc, 0)
			if got, want := Diff(a, b, u, loc, 0), (tb-ta)/fixedMS(u); got != want {
				t.Fatalf("Diff(%s, %s, %v, %v) = %d, Trunc says %d", iso(a), iso(b), u, loc, got, want)
			}
		}
	}
}
