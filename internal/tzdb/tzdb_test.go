package tzdb

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNames(t *testing.T) {
	names := Names()
	if len(names) != 598 {
		t.Fatalf("Names() has %d zones, want 598 (tzdata %s)", len(names), Version)
	}
	if !slices.IsSorted(names) {
		t.Fatal("Names() is not sorted")
	}
	x, err := index()
	if err != nil {
		t.Fatal(err)
	}
	if len(x.collisions) != 0 {
		t.Fatalf("names that differ only in case: %v", x.collisions)
	}
	for _, n := range names {
		for _, spelling := range []string{n, strings.ToLower(n), strings.ToUpper(n)} {
			if got, ok := Canonical(spelling); !ok || got != n {
				t.Errorf("Canonical(%q) = %q, %v; want %q", spelling, got, ok, n)
			}
		}
	}
}

func TestLoadIgnoresCase(t *testing.T) {
	for _, name := range []string{"America/New_York", "america/new_york", "AMERICA/NEW_YORK"} {
		loc, err := Load(name)
		if err != nil {
			t.Fatalf("Load(%q): %v", name, err)
		}
		if loc.String() != "America/New_York" {
			t.Errorf("Load(%q) is named %q", name, loc)
		}
		summer := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC).In(loc)
		winter := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC).In(loc)
		if _, off := summer.Zone(); off != -4*3600 {
			t.Errorf("%s July offset %d", name, off)
		}
		if _, off := winter.Zone(); off != -5*3600 {
			t.Errorf("%s January offset %d", name, off)
		}
	}
	a, _ := Load("america/new_york")
	b, _ := Load("America/New_York")
	if a != b {
		t.Error("two spellings of one zone gave two Locations")
	}
	for _, name := range []string{"UTC", "utc", "Utc"} {
		if loc, err := Load(name); err != nil || loc != time.UTC {
			t.Errorf("Load(%q) = %v, %v; want time.UTC", name, loc, err)
		}
	}
	if loc, err := Load("Etc/UTC"); err != nil || loc.String() != "Etc/UTC" {
		t.Errorf("Load(Etc/UTC) = %v, %v", loc, err)
	}
}

func TestOffsets(t *testing.T) {
	for _, tc := range []struct {
		in    string
		secs  int
		canon string
	}{
		{"+05:30", 19800, "+05:30"},
		{"+0530", 19800, "+05:30"},
		{"+05", 18000, "+05:00"},
		{"-04:00", -14400, "-04:00"},
		{"-0930", -34200, "-09:30"},
		{"+00", 0, "+00:00"},
		{"+23:59", 86340, "+23:59"},
	} {
		loc, err := Load(tc.in)
		if err != nil {
			t.Errorf("Load(%q): %v", tc.in, err)
			continue
		}
		name, off := time.Unix(0, 0).In(loc).Zone()
		if off != tc.secs || name != tc.canon || loc.String() != tc.canon {
			t.Errorf("Load(%q) = %s offset %d, want %s %d", tc.in, name, off, tc.canon, tc.secs)
		}
		if c, ok := Canonical(tc.in); !ok || c != tc.canon {
			t.Errorf("Canonical(%q) = %q, %v", tc.in, c, ok)
		}
	}
	for _, bad := range []string{"+05:", "+99", "+24:00", "+24", "+05:60", "+5", "+005", "05:30", "+05:3", "+05-30", "+0530 ", "", "Local", "Mars/Base", "+", "-"} {
		if loc, err := Load(bad); !errors.Is(err, ErrUnknown) {
			t.Errorf("Load(%q) = %v, %v; want ErrUnknown", bad, loc, err)
		}
	}
}

func TestZipChecksum(t *testing.T) {
	sum := sha256.Sum256([]byte(zipData))
	if got := hex.EncodeToString(sum[:]); got != zipSHA256 {
		t.Fatalf("zoneinfo.zip SHA-256 %s, version.go records %s; run make tzdb-update", got, zipSHA256)
	}
}

// TestNoHostDatabase loads every zone with ZONEINFO pointing at an empty
// directory and the caches bypassed, so each load reads the embedded zip.
func TestNoHostDatabase(t *testing.T) {
	t.Setenv("ZONEINFO", t.TempDir())
	for _, n := range Names() {
		zones.Delete(n)
		loc, err := load(n)
		if err != nil {
			t.Fatalf("load(%q): %v", n, err)
		}
		if n != "UTC" && loc.String() != n {
			t.Errorf("load(%q) is named %q", n, loc)
		}
	}
	kolkata, err := load("asia/kolkata")
	if err != nil {
		t.Fatal(err)
	}
	if _, off := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).In(kolkata).Zone(); off != 19800 {
		t.Errorf("Asia/Kolkata offset %d", off)
	}
}

func TestConcurrentLoad(t *testing.T) {
	names := Names()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := g; i < len(names); i += 3 {
				if _, err := Load(strings.ToLower(names[i])); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestSpellingCacheBound(t *testing.T) {
	old := maxSpellings
	maxSpellings = nSpellings.Load()
	defer func() { maxSpellings = old }()
	before := nSpellings.Load()
	if _, err := Load("aMeRiCa/ChIcAgO"); err != nil {
		t.Fatal(err)
	}
	if nSpellings.Load() != before {
		t.Error("the spelling cache grew past its bound")
	}
}

// TestFatMatchesSlim checks that the transitions loadZone writes out give
// the same offset, abbreviation and DST flag as the slim file's rule
// string, for every zone: at random instants from 1700 to 2300 and on
// both sides of every transition up to 2101.
func TestFatMatchesSlim(t *testing.T) {
	x, err := index()
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(1, 2))
	lo := time.Date(1700, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	hi := time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	stop := time.Date(fatUntil+1, 6, 1, 0, 0, 0, 0, time.UTC)
	fattened := 0
	for i, e := range x.entries {
		if e.name == "UTC" {
			continue
		}
		b, err := x.data(zipData, i)
		if err != nil {
			t.Fatal(err)
		}
		slim, err := time.LoadLocationFromTZData(e.name, b)
		if err != nil {
			t.Fatal(err)
		}
		fat, err := loadZone(e.name, b)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := fatten(b, slim); ok {
			fattened++
		}
		same := func(sec int64) {
			a, f := time.Unix(sec, 0).In(slim), time.Unix(sec, 0).In(fat)
			an, ao := a.Zone()
			fn, fo := f.Zone()
			if an != fn || ao != fo || a.IsDST() != f.IsDST() {
				t.Fatalf("%s at %d: slim %s %d %v, fat %s %d %v", e.name, sec, an, ao, a.IsDST(), fn, fo, f.IsDST())
			}
		}
		for range 300 {
			same(lo + r.Int64N(hi-lo))
		}
		at := time.Unix(lo, 0).In(fat)
		for at.Before(stop) {
			_, end := at.ZoneBounds()
			if end.IsZero() {
				break
			}
			if !end.After(at) {
				// time's rule evaluation stalls on Dec 31 of a leap year.
				at = at.Add(time.Hour)
				continue
			}
			same(end.Unix() - 1)
			same(end.Unix())
			at = end.In(fat)
		}
	}
	if fattened < 100 {
		t.Errorf("only %d zones gained transitions", fattened)
	}
}

func BenchmarkOffsetNewYork2026(b *testing.B) {
	ny, err := Load("America/New_York")
	if err != nil {
		b.Fatal(err)
	}
	v := int64(1767225600000)
	for b.Loop() {
		time.UnixMilli(v).In(ny).Zone()
		v += 1000
	}
}

func BenchmarkLoadCached(b *testing.B) {
	if _, err := Load("America/New_York"); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		Load("America/New_York")
	}
}
