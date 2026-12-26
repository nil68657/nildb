package datefn

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

// The twelve examples of the $dateTrunc manual page (L8 section 2.3).
func TestTruncManualExamples(t *testing.T) {
	la := zone(t, "America/Los_Angeles")
	week := []struct{ in, want string }{
		{"2020-05-18T14:10:30Z", "2020-05-11T07:00:00Z"},
		{"2021-03-20T11:30:05Z", "2021-03-15T07:00:00Z"},
		{"2021-01-11T06:31:15Z", "2021-01-04T08:00:00Z"},
		{"2020-02-08T13:13:23Z", "2020-02-03T08:00:00Z"},
		{"2019-05-18T16:09:01Z", "2019-05-13T07:00:00Z"},
		{"2019-01-08T06:12:03Z", "2019-01-07T08:00:00Z"},
	}
	for _, tc := range week {
		got, err := Trunc(ms(t, tc.in), Week, 2, la, time.Monday)
		if err != nil || got != ms(t, tc.want) {
			t.Errorf("week/2 Los Angeles Monday %s = %s, %v; want %s", tc.in, iso(got), err, tc.want)
		}
	}
	month := []struct{ in, want string }{
		{"2020-05-18T14:10:30Z", "2020-01-01T00:00:00Z"},
		{"2021-03-20T11:30:05Z", "2021-01-01T00:00:00Z"},
		{"2021-01-11T06:31:15Z", "2021-01-01T00:00:00Z"},
		{"2020-02-08T13:13:23Z", "2020-01-01T00:00:00Z"},
		{"2019-05-18T16:09:01Z", "2019-01-01T00:00:00Z"},
		{"2019-01-08T06:12:03Z", "2019-01-01T00:00:00Z"},
	}
	for _, tc := range month {
		got, err := Trunc(ms(t, tc.in), Month, 6, time.UTC, time.Sunday)
		if err != nil || got != ms(t, tc.want) {
			t.Errorf("month/6 %s = %s, %v; want %s", tc.in, iso(got), err, tc.want)
		}
	}
}

func TestTruncUnits(t *testing.T) {
	for _, tc := range []struct {
		in   string
		u    Unit
		size int64
		zone string
		sow  time.Weekday
		want string
	}{
		{"2026-05-15T10:11:12.345Z", Year, 1, "UTC", 0, "2026-01-01T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Year, 5, "UTC", 0, "2025-01-01T00:00:00Z"},
		{"1999-05-15T10:11:12.345Z", Year, 5, "UTC", 0, "1995-01-01T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Quarter, 1, "UTC", 0, "2026-04-01T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Quarter, 2, "UTC", 0, "2026-01-01T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Month, 1, "UTC", 0, "2026-05-01T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Week, 1, "UTC", time.Sunday, "2026-05-10T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Week, 1, "UTC", time.Monday, "2026-05-11T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Day, 1, "UTC", 0, "2026-05-15T00:00:00Z"},
		{"1999-12-31T23:00:00Z", Day, 3, "UTC", 0, "1999-12-29T00:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Hour, 1, "UTC", 0, "2026-05-15T10:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Minute, 15, "UTC", 0, "2026-05-15T10:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Second, 10, "UTC", 0, "2026-05-15T10:11:10Z"},
		// 5-hour bins from 2000-01-01 sit 3 hours off epoch-aligned ones
		// (262,968 hours mod 5 = 3, L8 section 7).
		{"1970-01-01T00:00:00Z", Hour, 5, "UTC", 0, "1969-12-31T22:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Day, 1, "America/New_York", 0, "2026-05-15T04:00:00Z"},
		{"2026-05-15T02:11:12.345Z", Day, 1, "America/New_York", 0, "2026-05-14T04:00:00Z"},
		{"2026-05-15T10:11:12.345Z", Month, 1, "America/New_York", 0, "2026-05-01T04:00:00Z"},
		{"2026-01-15T10:11:12.345Z", Month, 1, "America/New_York", 0, "2026-01-01T05:00:00Z"},
		{"2026-03-01T10:47:00Z", Hour, 1, "Asia/Kolkata", 0, "2026-03-01T10:30:00Z"},
		{"2026-03-01T10:47:00Z", Day, 1, "Asia/Kolkata", 0, "2026-02-28T18:30:00Z"},
		{"2026-09-06T15:00:00Z", Day, 1, "America/Santiago", 0, "2026-09-06T04:00:00Z"},
		{"2026-09-06T15:00:00Z", Week, 1, "America/Santiago", time.Sunday, "2026-09-06T04:00:00Z"},
		{"2026-03-08T15:00:00Z", Day, 1, "America/Havana", 0, "2026-03-08T05:00:00Z"},
		{"2026-03-08T15:00:00Z", Week, 1, "America/Havana", time.Sunday, "2026-03-08T05:00:00Z"},
		{"2026-03-08T04:30:00Z", Day, 1, "America/Havana", 0, "2026-03-07T05:00:00Z"},
		// 15:56 local at +05:45: the hour bin is 15:00 local, the 2-hour
		// bin 14:00 local.
		{"2026-05-15T10:11:12.345Z", Hour, 1, "+05:45", 0, "2026-05-15T09:15:00Z"},
		{"2026-05-15T10:11:12.345Z", Hour, 2, "+05:45", 0, "2026-05-15T08:15:00Z"},
	} {
		got, err := Trunc(ms(t, tc.in), tc.u, tc.size, zone(t, tc.zone), tc.sow)
		if err != nil || got != ms(t, tc.want) {
			t.Errorf("Trunc(%s, %v/%d, %s) = %s, %v; want %s", tc.in, tc.u, tc.size, tc.zone, iso(got), err, tc.want)
		}
	}
}

func TestTruncRefusals(t *testing.T) {
	now := ms(t, "2026-05-15T10:11:12Z")
	if _, err := Trunc(now, Millisecond, 1, time.UTC, 0); err == nil {
		t.Error("millisecond accepted")
	}
	for _, size := range []int64{0, -1} {
		if _, err := Trunc(now, Day, size, time.UTC, 0); err == nil {
			t.Errorf("binSize %d accepted", size)
		}
	}
	if _, err := Trunc(now, 0, 1, time.UTC, 0); err == nil {
		t.Error("unit 0 accepted")
	}
	// Extreme values fail cleanly or return a bound at or below the input.
	ny := zone(t, "America/New_York")
	for _, v := range []int64{math.MinInt64, math.MinInt64 + 1, math.MaxInt64, math.MaxInt64 - 1} {
		for u := Year; u <= Second; u++ {
			for _, size := range []int64{1, 7, math.MaxInt64} {
				for _, loc := range []*time.Location{time.UTC, ny} {
					if got, err := Trunc(v, u, size, loc, time.Monday); err == nil && got > v {
						t.Errorf("Trunc(%d, %v/%d, %v) = %d, above the input", v, u, size, loc, got)
					}
				}
			}
		}
	}
	if got, err := Trunc(now, Hour, math.MaxInt64, time.UTC, 0); err != nil || got != ms2000 {
		t.Errorf("a bin wider than int64 = %s, %v; want 2000-01-01", iso(got), err)
	}
}

// TestTruncDST pins NilDB's sub-day rule (design row P1, provisional):
// 2-hour bins in New York land on even EST hours on every hour of the two
// 2026 transition weekends, and day bins follow local midnight.
func TestTruncDST(t *testing.T) {
	ny := zone(t, "America/New_York")
	for _, span := range [][2]string{
		{"2026-03-07T00:00:00Z", "2026-03-10T00:00:00Z"},
		{"2026-10-31T00:00:00Z", "2026-11-03T00:00:00Z"},
	} {
		for v := ms(t, span[0]); v < ms(t, span[1]); v += 15 * msPerMinute {
			lo, err := Trunc(v, Hour, 2, ny, 0)
			if err != nil {
				t.Fatal(err)
			}
			est := lo - 5*msPerHour // EST is UTC-5 all year
			if lo > v || v >= lo+2*msPerHour || floorMod(est, msPerHour) != 0 || floorMod(floorDiv(est, msPerHour), 2) != 0 {
				t.Fatalf("2-hour bin of %s is %s, not an even EST hour at or below it", iso(v), iso(lo))
			}
		}
	}
	dayLen := func(day string) time.Duration {
		lo, _ := Trunc(ms(t, day+"T17:00:00Z"), Day, 1, ny, 0)
		hi, _ := Trunc(lo+26*msPerHour, Day, 1, ny, 0)
		return time.Duration(hi-lo) * time.Millisecond
	}
	if d := dayLen("2026-03-08"); d != 23*time.Hour {
		t.Errorf("New York 2026-03-08 day bin spans %v", d)
	}
	if d := dayLen("2026-11-01"); d != 25*time.Hour {
		t.Errorf("New York 2026-11-01 day bin spans %v", d)
	}
	if d := dayLen("2026-11-02"); d != 24*time.Hour {
		t.Errorf("New York 2026-11-02 day bin spans %v", d)
	}
}

// Kolkata is UTC+05:30: hour bins must sit on local :00, which
// Time.Truncate gets wrong (L8 section 6).
func TestTruncKolkata(t *testing.T) {
	kol := zone(t, "Asia/Kolkata")
	r := rand.New(rand.NewPCG(3, 4))
	for range 10000 {
		v := ms(t, "2020-01-01T00:00:00Z") + r.Int64N(10*365*msPerDay)
		for _, u := range []Unit{Hour, Day} {
			lo, err := Trunc(v, u, 1, kol, 0)
			if err != nil {
				t.Fatal(err)
			}
			local := time.UnixMilli(lo).In(kol)
			if local.Minute() != 0 || local.Second() != 0 || (u == Day && local.Hour() != 0) {
				t.Fatalf("%v bin of %s starts at local %s", u, iso(v), local)
			}
		}
	}
}

// TestTruncProperties checks, over random instants and zones, that a bin
// starts at or below its input, that truncating the start gives the start,
// and that calendar bins start at a local midnight unless the day has none.
func TestTruncProperties(t *testing.T) {
	zones := []string{"UTC", "America/New_York", "Asia/Kolkata", "America/Santiago", "America/Havana", "Australia/Lord_Howe", "Pacific/Chatham", "Asia/Kathmandu", "Europe/London", "+05:30", "-09:30"}
	r := rand.New(rand.NewPCG(5, 6))
	lo1900, hi2100 := ms(t, "1900-01-01T00:00:00Z"), ms(t, "2100-01-01T00:00:00Z")
	for range 50000 {
		loc := zone(t, zones[r.IntN(len(zones))])
		v := lo1900 + r.Int64N(hi2100-lo1900)
		u := Year + Unit(r.IntN(int(Second)))
		size := 1 + r.Int64N(10)
		sow := time.Weekday(r.IntN(7))
		lo, err := Trunc(v, u, size, loc, sow)
		if err != nil {
			t.Fatalf("Trunc(%s, %v/%d, %v): %v", iso(v), u, size, loc, err)
		}
		if lo > v {
			t.Fatalf("Trunc(%s, %v/%d, %v) = %s, above the input", iso(v), u, size, loc, iso(lo))
		}
		if again, _ := Trunc(lo, u, size, loc, sow); again != lo {
			t.Fatalf("Trunc(%s, %v/%d, %v) = %s, but Trunc of that is %s", iso(v), u, size, loc, iso(lo), iso(again))
		}
		if u <= Day {
			local := time.UnixMilli(lo).In(loc)
			before := time.UnixMilli(lo - 1).In(loc)
			if before.YearDay() == local.YearDay() && before.Year() == local.Year() {
				t.Fatalf("%v/%d bin of %s in %v starts at %s, not at the start of a local day", u, size, iso(v), loc, local)
			}
			if u == Week && local.Weekday() != sow {
				t.Fatalf("week bin of %s starts on %v, want %v", iso(v), local.Weekday(), sow)
			}
		}
	}
}

func BenchmarkTruncUTCHour(b *testing.B) {
	v := int64(1767225600000)
	for b.Loop() {
		Trunc(v, Hour, 1, time.UTC, 0)
		v += 1000
	}
}

func BenchmarkTruncNewYorkDay(b *testing.B) {
	ny := zone(b, "America/New_York")
	v := int64(1767225600000)
	for b.Loop() {
		Trunc(v, Day, 1, ny, 0)
		v += 1000
	}
}
