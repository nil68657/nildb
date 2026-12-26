package datefn

import (
	"math"
	"testing"
	"time"
)

func TestAdd(t *testing.T) {
	for _, tc := range []struct {
		in     string
		u      Unit
		amount int64
		zone   string
		want   string
	}{
		// The $dateAdd and $dateSubtract manual pages (L8 section 2.4).
		{"2020-10-31T12:10:05Z", Month, 1, "UTC", "2020-11-30T12:10:05Z"},
		{"2021-03-31T12:10:05Z", Month, -1, "UTC", "2021-02-28T12:10:05Z"},
		{"2021-03-13T15:00:00Z", Day, 1, "America/New_York", "2021-03-14T14:00:00Z"},
		{"2021-03-13T15:00:00Z", Hour, 24, "America/New_York", "2021-03-14T15:00:00Z"},
		// Clamps for quarter and year.
		{"2024-02-29T00:00:00Z", Year, 1, "UTC", "2025-02-28T00:00:00Z"},
		{"2024-02-29T00:00:00Z", Year, 4, "UTC", "2028-02-29T00:00:00Z"},
		{"2025-11-30T08:00:00Z", Quarter, 1, "UTC", "2026-02-28T08:00:00Z"},
		{"2026-01-31T00:00:00Z", Month, 13, "UTC", "2027-02-28T00:00:00Z"},
		{"2026-01-31T00:00:00Z", Month, -2, "UTC", "2025-11-30T00:00:00Z"},
		// A month in New York keeps the local clock across DST.
		{"2026-02-15T17:00:00Z", Month, 1, "America/New_York", "2026-03-15T16:00:00Z"},
		{"2026-03-01T12:00:00Z", Week, 2, "UTC", "2026-03-15T12:00:00Z"},
		{"2026-03-01T12:00:00Z", Week, -1, "UTC", "2026-02-22T12:00:00Z"},
		{"2026-03-01T12:00:00Z", Minute, 90, "UTC", "2026-03-01T13:30:00Z"},
		{"2026-03-01T12:00:00Z", Second, -1, "UTC", "2026-03-01T11:59:59Z"},
		{"2026-03-01T12:00:00Z", Millisecond, 1500, "UTC", "2026-03-01T12:00:01.5Z"},
		{"1969-12-31T23:59:59.999Z", Millisecond, 1, "UTC", "1970-01-01T00:00:00Z"},
		{"2026-03-01T00:00:00Z", Day, 1, "Asia/Kolkata", "2026-03-02T00:00:00Z"},
	} {
		got, err := Add(ms(t, tc.in), tc.u, tc.amount, zone(t, tc.zone))
		if err != nil || got != ms(t, tc.want) {
			t.Errorf("Add(%s, %d %v, %s) = %s, %v; want %s", tc.in, tc.amount, tc.u, tc.zone, iso(got), err, tc.want)
		}
	}
}

func TestAddRange(t *testing.T) {
	for _, tc := range []struct {
		v      int64
		u      Unit
		amount int64
	}{
		{math.MaxInt64, Millisecond, 1},
		{math.MaxInt64 - 1000, Hour, 1},
		{0, Hour, math.MaxInt64},
		{0, Day, math.MaxInt64 / 2},
		{0, Week, math.MaxInt64},
		{0, Month, math.MaxInt64},
		{0, Year, math.MinInt64},
		{0, Year, 300_000_000},
	} {
		for _, loc := range []*time.Location{time.UTC, zone(t, "America/New_York")} {
			if got, err := Add(tc.v, tc.u, tc.amount, loc); err == nil {
				t.Errorf("Add(%d, %d %v, %v) = %d, want a range error", tc.v, tc.amount, tc.u, loc, got)
			}
		}
	}
	if _, err := Add(0, 0, 1, time.UTC); err == nil {
		t.Error("unit 0 accepted")
	}
}

func BenchmarkAddMonthNewYork(b *testing.B) {
	ny := zone(b, "America/New_York")
	v := int64(1767225600000)
	for b.Loop() {
		Add(v, Month, 1, ny)
	}
}
