package datefn

import (
	"errors"
	"testing"
)

// sqliteCall evaluates strftime(format, value, mods...) with a text value.
func sqliteCall(format, value string, mods ...string) (string, bool) {
	t, ok := SQLiteText(value, 1767225600000) // now = 2026-01-01T00:00:00Z
	if !ok {
		return "", false
	}
	if t.Modify(mods) != nil {
		return "", false
	}
	return t.Format(format)
}

const (
	dateFmt     = "%Y-%m-%d"
	datetimeFmt = "%Y-%m-%d %H:%M:%S"
)

// Behaviour observed in SQLite 3.53.4 (L8 sections 3.1 and 3.3, and the
// probes run for this file).
func TestSQLiteBehaviour(t *testing.T) {
	null := "NULL"
	for _, tc := range []struct {
		format, value string
		mods          []string
		want          string
	}{
		{dateFmt, "2024-02-30", nil, "2024-03-01"},
		{dateFmt, "2024-02-30", []string{"subsec"}, "2024-02-30"},
		{dateFmt, "2024-02-30", []string{"floor"}, "2024-02-29"},
		{dateFmt, "2024-02-32", nil, null},
		{dateFmt, "2026-3-1", nil, null},
		{dateFmt, "2026-03-01t10:00:00", nil, null},
		{dateFmt, "12026-03-01", nil, null},
		{dateFmt, "2026-03-01 junk", nil, null},
		{dateFmt, "2026-03-01 ", nil, "2026-03-01"},
		{datetimeFmt, "2016-12-31 23:59:60", nil, null},
		{datetimeFmt, "2026-03-01T10:00:00.123+05:30", nil, "2026-03-01 04:30:00"},
		{datetimeFmt, "2026-03-01 10:00Z", nil, "2026-03-01 10:00:00"},
		{datetimeFmt, "10:30", nil, "2000-01-01 10:30:00"},
		// date.c on master turns 24:00 into 00:00 of the next day; 3.53.4
		// still prints hour 24 for both.
		{"%Y-%m-%d %H", "24:00", nil, "2000-01-02 00"},
		{datetimeFmt, "2026-12-31 24:00", nil, "2027-01-01 00:00:00"},
		{"%f", "2026-01-01 10:00:59.9996", nil, "59.999"},
		{"%Q", "2026-01-01", nil, null},
		{"%Y%", "2026-01-01", nil, null},
		{"%J", "2000-01-01T12:00:00Z", nil, "2451545"},
		{"%J", "2026-03-01 10:00:00.123", nil, "2461100.916668091"},
		{"%s", "2026-01-01 00:00:00.5", []string{"subsec"}, "1767225600.500"},
		{"%s", "1969-12-31 23:59:59.5", nil, "-1"},
		{"%e|%k|%l|%I|%p|%P|%R|%T|%u|%w|%g", "2026-01-04 00:05:06", nil, " 4| 0|12|12|AM|am|00:05|00:05:06|7|0|26"},
		{"%F %j", "2026-12-31 13:00", nil, "2026-12-31 365"},
		{dateFmt, "now", nil, "2026-01-01"},
		{dateFmt, "NOW", nil, "2026-01-01"},
		{"%Y", "-0001-01-01", nil, null},
		{"%Y", "2451545", nil, "2000"},
		// Modifiers (L8 section 3.3).
		{dateFmt, "2026-01-31", []string{"+1 month"}, "2026-03-03"},
		{dateFmt, "2026-01-31", []string{"+1 month", "floor"}, "2026-02-28"},
		{dateFmt, "2026-01-31", []string{"+1 month", "ceiling"}, "2026-03-03"},
		{dateFmt, "2024-02-29", []string{"+1 year"}, "2025-03-01"},
		{dateFmt, "2024-02-29", []string{"+1 year", "floor"}, "2025-02-28"},
		{dateFmt, "2026-10-22", []string{"weekday 0", "-6 days"}, "2026-10-19"},
		{dateFmt, "2026-10-22", []string{"-6 days", "weekday 1"}, "2026-10-19"},
		{dateFmt, "2026-10-22", []string{"start of month", "weekday 1"}, "2026-10-05"},
		{dateFmt, "2026-10-22", []string{"weekday 4"}, "2026-10-22"},
		{dateFmt, "2026-10-22", []string{"weekday -1"}, "2026-10-19"},
		{dateFmt, "2026-10-22", []string{"weekday 7"}, null},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"start of day"}, "2026-10-22 00:00:00"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"start of year"}, "2026-01-01 00:00:00"},
		{"%Y-%m-%d %H:%M:%f", "2026-02-10 13:14:15", []string{"end of month"}, "2026-02-28 23:59:59.999"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"end of year"}, "2026-12-31 23:59:59"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"START OF MONTH", "+1 Day"}, "2026-10-02 00:00:00"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"+1.5 days"}, "2026-10-24 01:14:15"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"-90 minutes"}, "2026-10-22 11:44:15"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"+01:30"}, "2026-10-22 14:44:15"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"-00:00:15"}, "2026-10-22 13:14:00"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"+0001-02-03"}, "2027-12-25 13:14:15"},
		{datetimeFmt, "2026-10-22 13:14:15", []string{"-0001-00-00 01:00"}, "2025-10-22 12:14:15"},
		{"%H:%M:%S", "12:00", []string{"+01:30+05:00"}, "08:30:00"},
		{datetimeFmt, "2026-10-22", []string{"+1 fortnight"}, null},
		{datetimeFmt, "2026-10-22", []string{" +1 day"}, null},
		{datetimeFmt, "2026-10-22", []string{""}, null},
		{datetimeFmt, "2026-10-22", []string{"+2 years", "-1 month"}, "2028-09-22 00:00:00"},
		{datetimeFmt, "9999-12-31", []string{"+1 day"}, null},
	} {
		got, ok := sqliteCall(tc.format, tc.value, tc.mods...)
		if !ok {
			got = null
		}
		if got != tc.want {
			t.Errorf("strftime(%q, %q, %q) = %q, want %q", tc.format, tc.value, tc.mods, got, tc.want)
		}
	}
}

func TestSQLiteNumbers(t *testing.T) {
	for _, tc := range []struct {
		v    float64
		mods []string
		want string
	}{
		{1772323200, nil, "NULL"},
		{1772323200, []string{"unixepoch"}, "2026-03-01"},
		{1772323200, []string{"auto"}, "2026-03-01"},
		{2451545.0, []string{"auto"}, "2000-01-01"},
		{2451545.0, []string{"julianday"}, "2000-01-01"},
		{1772323200, []string{"julianday"}, "NULL"},
		{1772323200123, []string{"unixepoch"}, "NULL"},
		{1772323200, []string{"+1 day", "unixepoch"}, "NULL"},
		{-86400, []string{"unixepoch"}, "1969-12-31"},
	} {
		tm := SQLiteReal(tc.v)
		got, ok := "NULL", false
		if tm.Modify(tc.mods) == nil {
			if got, ok = tm.Format(dateFmt); !ok {
				got = "NULL"
			}
		}
		if got != tc.want {
			t.Errorf("date(%v, %q) = %s, want %s", tc.v, tc.mods, got, tc.want)
		}
	}
	if v, ok := SQLiteNumber(1772323200, true); !ok || v != 1772323200000 {
		t.Errorf("SQLiteNumber(unixepoch) = %d, %v", v, ok)
	}
	if v, ok := SQLiteNumber(2440587.5, false); !ok || v != 0 {
		t.Errorf("SQLiteNumber(2440587.5) = %d, %v", v, ok)
	}
	if _, ok := SQLiteNumber(1772323200, false); ok {
		t.Error("Unix seconds read as a Julian day")
	}
}

func TestParseSQLiteTime(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string // "" for not ok
	}{
		{"2026-03-01", "2026-03-01T00:00:00.000Z"},
		{"2026-03-01 10:20", "2026-03-01T10:20:00.000Z"},
		{"2026-03-01 10:20:30", "2026-03-01T10:20:30.000Z"},
		{"2026-03-01 10:20:30.456", "2026-03-01T10:20:30.456Z"},
		{"2026-03-01T10:20", "2026-03-01T10:20:00.000Z"},
		{"2026-03-01T10:20:30", "2026-03-01T10:20:30.000Z"},
		{"2026-03-01T10:20:30.456", "2026-03-01T10:20:30.456Z"},
		{"10:20", "2000-01-01T10:20:00.000Z"},
		{"10:20:30", "2000-01-01T10:20:30.000Z"},
		{"10:20:30.456", "2000-01-01T10:20:30.456Z"},
		{"2026-03-01T10:20:30Z", "2026-03-01T10:20:30.000Z"},
		{"2026-03-01 10:20-01:00", "2026-03-01T11:20:00.000Z"},
		{"2024-02-30", "2024-03-01T00:00:00.000Z"},
		{"now", ""},
		{"2451545", ""},
		{"2026-03-01 25:00", ""},
		{"", ""},
	} {
		v, ok := ParseSQLiteTime(tc.in)
		got := ""
		if ok {
			got = iso(v)
		}
		if got != tc.want {
			t.Errorf("ParseSQLiteTime(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestApplyModifiers(t *testing.T) {
	v := ms(t, "2026-01-31T10:00:00Z")
	got, err := ApplyModifiers(v, []string{"+1 month", "floor", "start of day"}, 0)
	if err != nil || got != ms(t, "2026-02-28T00:00:00Z") {
		t.Errorf("ApplyModifiers = %s, %v", iso(got), err)
	}
	for _, mod := range []string{"localtime", "LOCALTIME", "utc", "Utc"} {
		if _, err := ApplyModifiers(v, []string{mod}, 0); !errors.Is(err, ErrZoneModifier) {
			t.Errorf("%q: %v, want ErrZoneModifier", mod, err)
		}
	}
	for _, mods := range [][]string{{"+1 eon"}, {"unixepoch"}, {"weekday 9"}, {"+10000 years"}, {"start of week"}} {
		if _, err := ApplyModifiers(v, mods, 0); !errors.Is(err, ErrModifier) {
			t.Errorf("%q: %v, want ErrModifier", mods, err)
		}
	}
	// The first failing modifier decides: a bad one before 'utc' is NULL.
	if _, err := ApplyModifiers(v, []string{"bogus", "utc"}, 0); !errors.Is(err, ErrModifier) {
		t.Errorf("bogus then utc: %v", err)
	}
}

func TestJulianDayUnixEpoch(t *testing.T) {
	if got := JulianDay(ms(t, "2000-01-01T12:00:00Z")); got != 2451545.0 {
		t.Errorf("JulianDay(2000-01-01T12:00Z) = %v", got)
	}
	if got := JulianDay(0); got != 2440587.5 {
		t.Errorf("JulianDay(0) = %v", got)
	}
	// 36 hours apart is 1.5 days (L8 section 3.4).
	if d := JulianDay(36*msPerHour) - JulianDay(0); d != 1.5 {
		t.Errorf("36 hours = %v Julian days", d)
	}
	for _, tc := range []struct{ in, want int64 }{{1500, 1}, {-1, -1}, {-1000, -1}, {-1001, -2}, {0, 0}} {
		if got := UnixEpoch(tc.in); got != tc.want {
			t.Errorf("UnixEpoch(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestAtof(t *testing.T) {
	for _, tc := range []struct {
		in string
		v  float64
		ok bool
	}{
		{"5", 5, true}, {" -2.5 ", -2.5, true}, {"+.5", 0.5, true}, {"1.", 1, true}, {"1e3", 1000, true},
		{"1E-2", 0.01, true}, {"1e", 0, false}, {"", 0, false}, {".", 0, false}, {"- 5", 0, false},
		{"5x", 0, false}, {"0x10", 0, false}, {"inf", 0, false}, {"1_000", 0, false},
	} {
		v, ok := atof(tc.in)
		if ok != tc.ok || (ok && v != tc.v) {
			t.Errorf("atof(%q) = %v, %v; want %v, %v", tc.in, v, ok, tc.v, tc.ok)
		}
	}
}
