package datefn

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/tzdb"
)

// zone loads a zone from the embedded database.
func zone(t testing.TB, name string) *time.Location {
	t.Helper()
	loc, err := tzdb.Load(name)
	if err != nil {
		t.Fatalf("tzdb.Load(%q): %v", name, err)
	}
	return loc
}

// ms parses an RFC 3339 instant to Unix milliseconds.
func ms(t testing.TB, s string) int64 {
	t.Helper()
	tm, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatalf("time.Parse(%q): %v", s, err)
	}
	return tm.UnixMilli()
}

func iso(v int64) string { return time.UnixMilli(v).UTC().Format("2006-01-02T15:04:05.000Z") }

func TestParseUnit(t *testing.T) {
	for u := Year; u <= Millisecond; u++ {
		got, ok := ParseUnit(u.String())
		if !ok || got != u {
			t.Errorf("ParseUnit(%q) = %v, %v", u.String(), got, ok)
		}
	}
	for _, bad := range []string{"", "Year", "years", "ms", "week "} {
		if _, ok := ParseUnit(bad); ok {
			t.Errorf("ParseUnit(%q) accepted", bad)
		}
	}
}

func TestParseWeekday(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want time.Weekday
	}{
		{"sunday", time.Sunday}, {"SUN", time.Sunday}, {"Monday", time.Monday}, {"mon", time.Monday},
		{"tue", time.Tuesday}, {"WEDNESDAY", time.Wednesday}, {"thu", time.Thursday},
		{"Friday", time.Friday}, {"sat", time.Saturday},
	} {
		if got, ok := ParseWeekday(tc.in); !ok || got != tc.want {
			t.Errorf("ParseWeekday(%q) = %v, %v", tc.in, got, ok)
		}
	}
	for _, bad := range []string{"", "tues", "mo", "sundays", "lundi"} {
		if _, ok := ParseWeekday(bad); ok {
			t.Errorf("ParseWeekday(%q) accepted", bad)
		}
	}
}

func TestCivil(t *testing.T) {
	if d := daysFromCivil(2000, 1, 1); d != day2000 {
		t.Fatalf("daysFromCivil(2000-01-01) = %d", d)
	}
	if d := daysFromCivil(1970, 1, 1); d != 0 {
		t.Fatalf("daysFromCivil(1970-01-01) = %d", d)
	}
	r := rand.New(rand.NewPCG(1, 2))
	for range 100000 {
		days := r.Int64N(2*106_000_000_000) - 106_000_000_000
		y, m, d := civilFromDays(days)
		if back := daysFromCivil(y, m, d); back != days {
			t.Fatalf("civil round trip of %d: %d-%d-%d gives %d", days, y, m, d, back)
		}
		if d < 1 || d > daysInMonth(y, m) {
			t.Fatalf("civilFromDays(%d) = %d-%d-%d", days, y, m, d)
		}
	}
	for days := int64(-800000); days < 800000; days += 997 {
		y, m, d := civilFromDays(days)
		tm := time.Unix(days*86400, 0).UTC()
		if int(y) != tm.Year() || m != int(tm.Month()) || d != tm.Day() {
			t.Fatalf("civilFromDays(%d) = %d-%d-%d, time says %s", days, y, m, d, tm)
		}
	}
}

func TestArithmetic(t *testing.T) {
	for _, tc := range []struct{ a, b, q, m int64 }{
		{7, 2, 3, 1}, {-7, 2, -4, 1}, {-8, 2, -4, 0}, {0, 5, 0, 0}, {math.MinInt64, 10, math.MinInt64/10 - 1, 2},
	} {
		if q, m := floorDiv(tc.a, tc.b), floorMod(tc.a, tc.b); q != tc.q || m != tc.m {
			t.Errorf("floor(%d / %d) = %d rem %d, want %d rem %d", tc.a, tc.b, q, m, tc.q, tc.m)
		}
	}
	if _, ok := addOK(math.MaxInt64, 1); ok {
		t.Error("addOK overflow not reported")
	}
	if _, ok := mulOK(math.MinInt64, -1); ok {
		t.Error("mulOK(MinInt64, -1) not reported")
	}
	if p, ok := mulOK(-3, 4); !ok || p != -12 {
		t.Error("mulOK(-3, 4)")
	}
}

func TestDayStart(t *testing.T) {
	for _, tc := range []struct {
		zone, day, want string
	}{
		{"America/New_York", "2026-03-08", "2026-03-08T05:00:00Z"},
		{"America/New_York", "2026-11-01", "2026-11-01T04:00:00Z"},
		// No local midnight: the day starts when the clocks jump.
		{"America/Santiago", "2026-09-06", "2026-09-06T04:00:00Z"},
		{"America/Havana", "2026-03-08", "2026-03-08T05:00:00Z"},
		// Midnight twice (Cuba falls back from 01:00 to 00:00): the first.
		{"America/Havana", "2026-11-01", "2026-11-01T04:00:00Z"},
		{"Asia/Kolkata", "2026-03-01", "2026-02-28T18:30:00Z"},
		{"UTC", "1969-12-31", "1969-12-31T00:00:00Z"},
	} {
		loc := zone(t, tc.zone)
		d, _ := time.Parse("2006-01-02", tc.day)
		got, err := dayStart(d.Unix()/86400, loc)
		if err != nil || got != ms(t, tc.want) {
			t.Errorf("dayStart(%s, %s) = %s, %v; want %s", tc.day, tc.zone, iso(got), err, tc.want)
		}
	}
}

func TestSubDayRef(t *testing.T) {
	for _, tc := range []struct{ zone, want string }{
		{"UTC", "2000-01-01T00:00:00Z"},
		{"America/New_York", "2000-01-01T05:00:00Z"},
		{"Asia/Kolkata", "1999-12-31T18:30:00Z"},
		{"+05:45", "1999-12-31T18:15:00Z"},
	} {
		if got := subDayRef(zone(t, tc.zone)); got != ms(t, tc.want) {
			t.Errorf("subDayRef(%s) = %s, want %s", tc.zone, iso(got), tc.want)
		}
	}
}
