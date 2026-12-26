package datefn

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"
)

func TestDatePartManual(t *testing.T) {
	ny := zone(t, "America/New_York")
	for _, tc := range []struct {
		in   string
		p    Part
		loc  *time.Location
		want int32
	}{
		// The $hour, $dayOfWeek, $week, $isoWeek and $dateToParts pages
		// (L8 section 2.2).
		{"2017-10-19T00:00:00Z", PartHour, zone(t, "+0530"), 5},
		{"2016-01-01T00:00:00Z", PartDayOfWeek, nil, 6},
		{"1998-11-07T00:00:00Z", PartDayOfWeek, nil, 7},
		{"1998-11-07T00:00:00Z", PartDayOfWeek, zone(t, "-0400"), 6},
		{"2016-01-01T00:00:00Z", PartWeek, nil, 0},
		{"2016-01-04T00:00:00Z", PartWeek, nil, 1},
		{"2016-01-01T00:00:00Z", PartISOWeek, nil, 53},
		{"2016-01-04T00:00:00Z", PartISOWeek, nil, 1},
		{"2017-01-01T01:29:09.123Z", PartISOWeekYear, nil, 2016},
		{"2017-01-01T01:29:09.123Z", PartISOWeek, nil, 52},
		{"2017-01-01T01:29:09.123Z", PartISODayOfWeek, nil, 7},
		{"2017-01-01T01:29:09.123Z", PartYear, ny, 2016},
		{"2017-01-01T01:29:09.123Z", PartMonth, ny, 12},
		{"2017-01-01T01:29:09.123Z", PartDayOfMonth, ny, 31},
		{"2017-01-01T01:29:09.123Z", PartHour, ny, 20},
		{"2017-01-01T01:29:09.123Z", PartMinute, ny, 29},
		{"2017-01-01T01:29:09.123Z", PartSecond, ny, 9},
		{"2017-01-01T01:29:09.123Z", PartMillisecond, ny, 123},
		{"2024-12-31T00:00:00Z", PartDayOfYear, nil, 366},
		{"1969-12-31T23:59:59.999Z", PartMillisecond, nil, 999},
		{"1969-12-31T23:59:59.999Z", PartYear, nil, 1969},
	} {
		if got := DatePart(ms(t, tc.in), tc.p, tc.loc); got != tc.want {
			t.Errorf("DatePart(%s, %d, %v) = %d, want %d", tc.in, tc.p, tc.loc, got, tc.want)
		}
	}
}

// The %W %U %V %G table of L8 section 3.2, through DatePart where MongoDB
// has the part and through the SQLite port for all four.
func TestWeekNumbers(t *testing.T) {
	for _, tc := range []struct {
		day        string
		w, u, v, g string
	}{
		{"2023-01-01", "00", "01", "52", "2022"},
		{"2024-12-30", "53", "52", "01", "2025"},
		{"2021-01-03", "00", "01", "53", "2020"},
		{"2026-01-01", "00", "00", "01", "2026"},
	} {
		v := ms(t, tc.day+"T12:00:00Z")
		got, ok := Strftime(v, "%W %U %V %G")
		if want := tc.w + " " + tc.u + " " + tc.v + " " + tc.g; !ok || got != want {
			t.Errorf("strftime(%%W %%U %%V %%G, %s) = %q, want %q", tc.day, got, want)
		}
		if p := DatePart(v, PartWeek, nil); pad2(p) != tc.u {
			t.Errorf("$week of %s = %d, want %s", tc.day, p, tc.u)
		}
		if p := DatePart(v, PartISOWeek, nil); pad2(p) != tc.v {
			t.Errorf("$isoWeek of %s = %d, want %s", tc.day, p, tc.v)
		}
		if p := DatePart(v, PartISOWeekYear, nil); strconv.Itoa(int(p)) != tc.g {
			t.Errorf("$isoWeekYear of %s = %d, want %s", tc.day, p, tc.g)
		}
	}
}

func pad2(v int32) string {
	if v < 10 {
		return "0" + strconv.Itoa(int(v))
	}
	return strconv.Itoa(int(v))
}

// TestDatePartAgainstTime compares every part with package time and with
// the SQLite port's %U over random instants, before and after 1970.
func TestDatePartAgainstTime(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	zones := []string{"UTC", "America/New_York", "Asia/Kolkata", "Australia/Lord_Howe", "America/Santiago", "-03:30"}
	lo, hi := ms(t, "1800-01-01T00:00:00Z"), ms(t, "2300-01-01T00:00:00Z")
	for range 50000 {
		loc := zone(t, zones[r.IntN(len(zones))])
		v := lo + r.Int64N(hi-lo)
		tm := time.UnixMilli(v).In(loc)
		isoY, isoW := tm.ISOWeek()
		want := map[Part]int{
			PartYear: tm.Year(), PartMonth: int(tm.Month()), PartDayOfMonth: tm.Day(),
			PartHour: tm.Hour(), PartMinute: tm.Minute(), PartSecond: tm.Second(),
			PartMillisecond: tm.Nanosecond() / 1e6, PartDayOfWeek: int(tm.Weekday()) + 1,
			PartDayOfYear: tm.YearDay(), PartWeek: (tm.YearDay() - 1 + 7 - int(tm.Weekday())) / 7,
			PartISOWeek: isoW, PartISOWeekYear: isoY, PartISODayOfWeek: (int(tm.Weekday())+6)%7 + 1,
		}
		for p, w := range want {
			if got := DatePart(v, p, loc); int(got) != w {
				t.Fatalf("DatePart(%s, %d, %v) = %d, time says %d", iso(v), p, loc, got, w)
			}
		}
		if loc == time.UTC {
			if s, _ := Strftime(v, "%U"); s != pad2(DatePart(v, PartWeek, nil)) {
				t.Fatalf("%%U of %s = %s, $week = %d", iso(v), s, DatePart(v, PartWeek, nil))
			}
		}
	}
}

func BenchmarkDatePartHourNewYork(b *testing.B) {
	ny := zone(b, "America/New_York")
	v := int64(1767225600000)
	for b.Loop() {
		DatePart(v, PartHour, ny)
		v += 1000
	}
}
