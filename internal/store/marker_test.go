package store

import (
	"fmt"
	"testing"

	"github.com/nil68657/nildb/internal/layout"
)

// wantLevel checks LayoutLevel and LayoutMarker together.
func wantLevel(t *testing.T, s *Store, what string, level int) {
	t.Helper()
	if got := s.LayoutLevel(); got != level {
		t.Errorf("%s: LayoutLevel() = %d, want %d", what, got, level)
	}
	if got, want := s.LayoutMarker(), layout.LayoutMarkerOf(level); got != want {
		t.Errorf("%s: LayoutMarker() = %q, want %q", what, got, want)
	}
}

// putMarker writes v as the layout marker in an ordinary batch, as the
// catalog and tsstore do.
func putMarker(t *testing.T, s *Store, v string) {
	t.Helper()
	txn := s.Begin()
	txn.Put(CFDefault, layout.LayoutMarkerKey, []byte(v))
	commit(t, txn)
}

// TestLayoutMarkers covers decision A23 of the time-series design and
// server-aliases.md 3.2 and 3.3: a new database gets nildb-layout-1, a
// store sees a higher marker as soon as a batch writes it, Open and
// OpenReadOnly accept -1, -2 and -3, the level never goes down once the
// store has read -3, and a marker from a later binary is refused with the
// text that names all three.
func TestLayoutMarkers(t *testing.T) {
	if testing.Short() {
		t.Skip("opens the engine")
	}
	cfg := testConfig(t, nil)
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	wantLevel(t, s, "new store", 1)
	wantValue(t, s, CFDefault, layout.LayoutMarkerKey, []byte(layout.LayoutMarker))
	for _, n := range []int{2, 3} {
		marker := layout.LayoutMarkerOf(n)
		putMarker(t, s, marker)
		wantLevel(t, s, "after the "+marker+" batch", n)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}

		s, err = Open(cfg)
		if err != nil {
			t.Fatalf("Open at %s: %v", marker, err)
		}
		wantLevel(t, s, "reopened at "+marker, n)
		wantValue(t, s, CFDefault, layout.LayoutMarkerKey, []byte(marker))
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}

		ro, err := OpenReadOnly(cfg)
		if err != nil {
			t.Fatalf("OpenReadOnly at %s: %v", marker, err)
		}
		wantLevel(t, ro, "read-only at "+marker, n)
		if err := ro.Close(); err != nil {
			t.Fatal(err)
		}

		s, err = Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Level 3 is final: a lower or unknown value written over it later does
	// not lower the answer.
	for _, v := range []string{layout.LayoutMarker2, layout.LayoutMarker, "nildb-layout-0"} {
		putMarker(t, s, v)
		wantLevel(t, s, "after "+v+" over -3", 3)
	}
	putMarker(t, s, layout.LayoutMarker3)

	// A marker from a later binary.
	putMarker(t, s, "nildb-layout-4")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf(`store: %s has layout marker "nildb-layout-4", want "nildb-layout-1", "nildb-layout-2" or "nildb-layout-3"`, cfg.Dir)
	for _, o := range []struct {
		name string
		open func(Config) (*Store, error)
	}{{"Open", Open}, {"OpenReadOnly", OpenReadOnly}} {
		got, err := o.open(cfg)
		if err == nil {
			got.Close()
			t.Fatalf("%s accepted nildb-layout-4", o.name)
		}
		if err.Error() != want {
			t.Errorf("%s at nildb-layout-4:\n got %v\nwant %s", o.name, err, want)
		}
	}
}

// TestLayoutLevelRaisedBetweenCalls checks that a store opened at a lower
// level sees a marker raised by a batch it did not write, as the catalog
// and tsstore raise it, and that LayoutLevel keeps working after Close.
func TestLayoutLevelRaisedBetweenCalls(t *testing.T) {
	if testing.Short() {
		t.Skip("opens the engine")
	}
	cfg := testConfig(t, nil)
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	wantLevel(t, s, "new store", 1)
	putMarker(t, s, layout.LayoutMarker3)
	wantLevel(t, s, "-1 to -3 in one batch", 3)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	wantLevel(t, s, "after Close", 3)

	cfg2 := testConfig(t, nil)
	s2, err := Open(cfg2)
	if err != nil {
		t.Fatal(err)
	}
	putMarker(t, s2, layout.LayoutMarker2)
	wantLevel(t, s2, "after -2", 2)
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	// The read after Close fails; the store reports the level it last read.
	wantLevel(t, s2, "after Close at -2", 2)
}
