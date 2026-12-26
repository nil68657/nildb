package tsstore

import (
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The seal batch that commits a store's first part with
// tscodec.FlagStrStats writes nildb-layout-3 (ts-performance-phase2.md
// 3.5), so a phase 1 binary refuses the store at open instead of failing
// on that header later.

// markerWatch records, from the seal test hooks, the stored marker and
// LayoutLevel after the first batch commits, and how many batches wrote
// the marker.
type markerWatch struct {
	stored  string // the marker key's value after the first batch
	level   int
	batches int
	writes  int
}

func (e *env) watchMarker(c *Collection) *markerWatch {
	e.t.Helper()
	m := &markerWatch{}
	testHook = func(point string, hc *Collection) {
		if hc != c {
			return
		}
		switch point {
		case "seal:batch":
			m.batches++
			if m.batches == 1 {
				v, _, err := e.st.Get(store.CFDefault, layout.LayoutMarkerKey)
				if err != nil {
					e.t.Errorf("Get marker: %v", err)
				}
				m.stored, m.level = string(v), e.st.LayoutLevel()
			}
		case "seal:marker":
			m.writes++
		}
	}
	e.t.Cleanup(func() { testHook = nil })
	return m
}

// strDocs returns hosts × rows documents in the hour starting at start,
// each with a string field.
func strDocs(t *testing.T, start int64, hosts, rows int) []bson.Raw {
	var docs []bson.Raw
	for h := range hosts {
		for i := range rows {
			docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(start + int64(i)*60_000)},
				{Key: "m", Value: bson.D{{Key: "host", Value: h}}}, {Key: "measurement", Value: "cpu"}, {Key: "v", Value: i}}))
		}
	}
	return docs
}

func TestStrStatsMarker(t *testing.T) {
	e := newEnv(t)
	c := e.collection("db.strmark", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	if got := e.st.LayoutLevel(); got != 2 {
		t.Fatalf("level %d after the first time-series collection, want 2", got)
	}
	start := c.Window(e.nowMS()) - 3*3600_000
	e.insert(c, strDocs(t, start, 3, 20)...)
	m := e.watchMarker(c)
	e.seal(c)
	if m.batches == 0 || m.stored != layout.LayoutMarker3 || m.level != 3 || m.writes != 1 {
		t.Fatalf("after the first seal batch: marker %q, level %d, %d batches, %d marker writes; want %q, 3, at least 1, 1",
			m.stored, m.level, m.batches, m.writes, layout.LayoutMarker3)
	}
	// A later seal finds the store at level 3 and writes no marker.
	e.insert(c, strDocs(t, start+3600_000, 3, 20)...)
	*m = markerWatch{}
	e.seal(c)
	if m.batches == 0 || m.writes != 0 || m.stored != layout.LayoutMarker3 {
		t.Fatalf("second seal: %d batches, %d marker writes, marker %q", m.batches, m.writes, m.stored)
	}
	e.reopen()
	if got := e.st.LayoutMarker(); got != layout.LayoutMarker3 {
		t.Fatalf("marker %q after a restart", got)
	}
}

// TestStrStatsMarkerNoStrings: parts without a KindString column keep
// the phase 1 header format, so sealing them leaves the store at level 2.
func TestStrStatsMarkerNoStrings(t *testing.T) {
	e := newEnv(t)
	e.create("k", Attrs{Dup: DupLast})
	now := e.nowMS()
	for i := range 50 {
		e.mustAdd("k", now-7200_000+int64(i)*1000, float64(i))
	}
	c := e.collection("db.nostr", catalog.TimeSeriesOptions{TimeField: "t"})
	var docs []bson.Raw
	for i := range 50 {
		docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(now - 7200_000 + int64(i)*1000)}, {Key: "v", Value: float64(i)}}))
	}
	e.insert(c, docs...)
	batches, writes := 0, 0
	testHook = func(point string, _ *Collection) {
		switch point {
		case "seal:batch":
			batches++
		case "seal:marker":
			writes++
		}
	}
	t.Cleanup(func() { testHook = nil })
	e.seal(e.redis())
	e.seal(c)
	if batches < 2 || writes != 0 || e.st.LayoutLevel() != 2 {
		t.Fatalf("%d batches, %d marker writes, level %d; want at least 2 batches, 0 writes, level 2", batches, writes, e.st.LayoutLevel())
	}
}

// TestStrStatsMarkerLevel3: a store that its first field alias already
// raised to level 3 gets no marker write from the seal.
func TestStrStatsMarkerLevel3(t *testing.T) {
	e := newEnv(t)
	c := e.collection("db.strmark3", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	if _, err := e.cat.AddAlias(c.Coll, "kind", "measurement"); err != nil {
		t.Fatal(err)
	}
	if got := e.st.LayoutLevel(); got != 3 {
		t.Fatalf("level %d after the first alias, want 3", got)
	}
	e.insert(c, strDocs(t, c.Window(e.nowMS())-3*3600_000, 2, 10)...)
	m := e.watchMarker(c)
	e.seal(c)
	if m.batches == 0 || m.writes != 0 || m.stored != layout.LayoutMarker3 || m.level != 3 {
		t.Fatalf("%d batches, %d marker writes, marker %q, level %d", m.batches, m.writes, m.stored, m.level)
	}
}
