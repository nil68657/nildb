package datefn

import (
	"testing"
	"time"
)

func TestFormatMongoManual(t *testing.T) {
	// The $dateToString manual page's example document.
	v := ms(t, "2014-01-01T08:15:39.736Z")
	ny, p430 := zone(t, "America/New_York"), zone(t, "+04:30")
	for _, tc := range []struct {
		format string
		loc    *time.Location
		want   string
	}{
		{"%Y-%m-%d", nil, "2014-01-01"},
		{"%H:%M:%S:%L%z", ny, "03:15:39:736-0500"},
		{"%H:%M:%S:%L%z", p430, "12:45:39:736+0430"},
		{"%Z", ny, "-300"},
		{"%Z", p430, "270"},
		{"%b", p430, "Jan"},
		{"%B", p430, "January"},
		{DefaultMongoFormat(false), nil, "2014-01-01T08:15:39.736Z"},
		{DefaultMongoFormat(true), ny, "2014-01-01T03:15:39.736"},
		{"%j %u %w %U %V %G %%", nil, "001 3 4 00 01 2014 %"},
		{"%z %Z", nil, "+0000 0"},
		{"literal text", nil, "literal text"},
		{"", nil, ""},
	} {
		got, err := FormatMongo(v, tc.format, tc.loc)
		if err != nil || got != tc.want {
			t.Errorf("FormatMongo(%q, %v) = %q, %v; want %q", tc.format, tc.loc, got, err, tc.want)
		}
	}
	// $dateToString's %w counts from 1 (Sunday), SQLite's from 0.
	sun := ms(t, "2026-10-18T12:00:00Z")
	if got, _ := FormatMongo(sun, "%w %u", nil); got != "1 7" {
		t.Errorf("Sunday %%w %%u = %q, want \"1 7\"", got)
	}
}

func TestFormatMongoErrors(t *testing.T) {
	v := ms(t, "2014-01-01T08:15:39.736Z")
	for _, f := range []string{"%", "%Y%", "%Q", "%e", "%f"} {
		if got, err := FormatMongo(v, f, nil); err == nil {
			t.Errorf("FormatMongo(%q) = %q, want an error", f, got)
		}
	}
	far := ms(t, "2014-01-01T00:00:00Z") + 8000*365*msPerDay
	if _, err := FormatMongo(far, "%Y", nil); err == nil {
		t.Error("year above 9999 printed")
	}
	if got, err := FormatMongo(far, "%m-%d", nil); err != nil || len(got) != 5 {
		t.Errorf("a format without %%Y on year 10000+ = %q, %v", got, err)
	}
	if _, err := FormatMongo(ms(t, "0000-06-01T00:00:00Z")-365*msPerDay, "%Y", nil); err == nil {
		t.Error("year -1 printed")
	}
}
