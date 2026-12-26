package layout

import "testing"

// TestLayoutLevel covers the three markers of server-aliases.md 3.2 and
// the values a later binary or a damaged store could hold.
func TestLayoutLevel(t *testing.T) {
	cases := []struct {
		marker string
		level  int
	}{
		{"nildb-layout-1", 1},
		{"nildb-layout-2", 2},
		{"nildb-layout-3", 3},
		{"nildb-layout-4", 0},
		{"nildb-layout-0", 0},
		{"NILDB-LAYOUT-1", 0},
		{"nildb-layout-1\x00", 0},
		{"nildb-layout-", 0},
		{"", 0},
	}
	for _, c := range cases {
		if got := LayoutLevel(c.marker); got != c.level {
			t.Errorf("LayoutLevel(%q) = %d, want %d", c.marker, got, c.level)
		}
	}
	if LayoutMarker3 != "nildb-layout-3" {
		t.Errorf("LayoutMarker3 = %q", LayoutMarker3)
	}
	for n := 1; n <= MaxLayoutLevel; n++ {
		m := LayoutMarkerOf(n)
		if LayoutLevel(m) != n {
			t.Errorf("LayoutLevel(LayoutMarkerOf(%d)) = %d (marker %q)", n, LayoutLevel(m), m)
		}
	}
	for _, n := range []int{-1, 0, MaxLayoutLevel + 1} {
		if m := LayoutMarkerOf(n); m != "" {
			t.Errorf("LayoutMarkerOf(%d) = %q, want \"\"", n, m)
		}
	}
}
