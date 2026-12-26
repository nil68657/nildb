package tsstore

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// longTests reports whether NILDB_LONG_TESTS=1 asks for the long tests
// (ts-performance-phase2.md section 7).
func longTests() bool { return os.Getenv("NILDB_LONG_TESTS") == "1" }

// collectWork records what workHook reports while fn runs.
func collectWork(fn func()) []readWork {
	var mu sync.Mutex
	var out []readWork
	f := func(w readWork) {
		mu.Lock()
		out = append(out, w)
		mu.Unlock()
	}
	workHook.Store(&f)
	defer workHook.Store(nil)
	fn()
	return out
}

func workOf(ws []readWork, op string) []readWork {
	var out []readWork
	for _, w := range ws {
		if w.op == op {
			out = append(out, w)
		}
	}
	return out
}

// bumpEpoch does what step 1 of a seal pass does: under the collection's
// exclusive lock it persists epoch E+1 and makes writers use it.
func (e *env) bumpEpoch(c *Collection) {
	e.t.Helper()
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.id, true)})
	defer unlock()
	g := c.epoch.Load() + 1
	txn := e.st.Begin()
	txn.Put(store.CFTS, layout.TSEpochKey(c.id), binary.BigEndian.AppendUint32(nil, g))
	if err := txn.Commit(); err != nil {
		e.t.Fatal(err)
	}
	c.epoch.Store(g)
}

// wideKey is the name wideWindow gives its i-th key.
func wideKey(i int) string { return fmt.Sprintf("w%d", i) }

// wideWindow fills one window of the TS.* collection with keys
// wideKey(0) to wideKey(series-1), each holding a sample at each of steps
// timestamps gap ms apart, every key at every timestamp. One command
// writes one timestamp of every key, holding the collection's shared
// lock alone, since nothing else writes. The steps are split evenly
// between epochs epochs. It returns the window start and the keys in
// creation order, which is version order.
func (e *env) wideWindow(series, steps int, gap int64, epochs int) (int64, []*Entity) {
	e.t.Helper()
	c := e.redis()
	w := e.windowStart(c)
	if int64(steps-1)*gap >= c.spanMS {
		e.t.Fatalf("%d steps of %d ms do not fit one window", steps, gap)
	}
	ents := make([]*Entity, 0, series)
	lock := []store.LockKey{catalog.CollLock(c.id, false)}
	for lo := 0; lo < series; lo += 1000 {
		if err := e.run(lock, func(wc *WriteCtx) error {
			for i := lo; i < min(series, lo+1000); i++ {
				ent, err := c.CreateKey(wc, 0, []byte(wideKey(i)), Attrs{Dup: DupLast})
				if err != nil {
					return err
				}
				ents = append(ents, ent)
			}
			return nil
		}); err != nil {
			e.t.Fatal(err)
		}
	}
	per := (steps + epochs - 1) / epochs
	for s := range steps {
		if s > 0 && s%per == 0 {
			e.bumpEpoch(c)
		}
		ts := w + int64(s)*gap
		if err := e.run(lock, func(wc *WriteCtx) error {
			for _, ent := range ents {
				if _, err := c.AddSample(wc, ent, ts, float64(s), DupLast); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			e.t.Fatal(err)
		}
	}
	return w, ents
}

// evictTail drops ent's tail, as the cache's eviction does.
func (e *env) evictTail(ent *Entity) {
	ent.mu.Lock()
	n := ent.dropTailLocked()
	ent.mu.Unlock()
	e.ts.cache.grew(-n)
}

// storedValueLookup runs TS.ADD ent ts v ON_DUPLICATE SUM under the key's
// lock and returns what the head scans of its stored-value lookup did.
func (e *env) storedValueLookup(c *Collection, key string, ent *Entity, ts int64, v float64) []readWork {
	e.t.Helper()
	var work []readWork
	if err := e.run(keyLocks(c, key), func(wc *WriteCtx) error {
		var err error
		work = workOf(collectWork(func() { _, err = c.AddSample(wc, ent, ts, v, DupSum) }), "head")
		return err
	}); err != nil {
		e.t.Fatal(err)
	}
	return work
}

// checkLookupWork is the stored-value lookup of TS.ADD at an existing
// timestamp of a key whose tail was evicted, in a window of series ×
// steps head rows over two epochs (design 4.5): one seek per epoch, at
// most skipNexts Next calls past other keys per timestamp, and at most
// skipNexts keys read per epoch beyond the key's own rows.
func checkLookupWork(t *testing.T, series, steps int, gap int64) {
	e := newEnv(t)
	c := e.redis()
	start := time.Now()
	w, ents := e.wideWindow(series, steps, gap, 2)
	t.Logf("%d head rows written in %v", series*steps, time.Since(start).Round(time.Millisecond))
	key := wideKey(series / 2)
	ent := ents[series/2]
	if e.key(key) != ent {
		t.Fatalf("key %s is not the entity created %d-th", key, series/2)
	}
	e.evictTail(ent)
	ts := w + int64(steps/4)*gap // a timestamp of the first epoch
	work := e.storedValueLookup(c, key, ent, ts, 1000)
	if len(work) != 1 {
		t.Fatalf("the lookup ran %d head scans: %+v", len(work), work)
	}
	wk := work[0]
	t.Logf("lookup work: %+v", wk)
	if wk.epochs != 2 || wk.seeks < 1 || wk.seeks > wk.epochs {
		t.Errorf("%d seeks over %d epochs, want one per epoch of the window's two", wk.seeks, wk.epochs)
	}
	if wk.run > skipNexts {
		t.Errorf("%d Next calls in a row past other keys, want at most %d", wk.run, skipNexts)
	}
	if wk.own != 1 {
		t.Errorf("the lookup read %d of the key's own rows, want its one row at the timestamp", wk.own)
	}
	if extra := wk.keys - wk.own; extra > skipNexts*wk.epochs {
		t.Errorf("the lookup read %d other keys over %d epochs, want at most %d per epoch", extra, wk.epochs, skipNexts)
	}
	got := e.series(c, ent, ts, ts)
	if len(got) != 1 || got[0].v != float64(steps/4)+1000 {
		t.Errorf("after ON_DUPLICATE SUM the sample reads %v, want %v", got, float64(steps/4)+1000)
	}

	// A read of the whole window: in dense data every timestamp costs at
	// most two seeks and two other keys, after one run of Next calls per
	// epoch finds the data dense.
	var n int
	work = workOf(collectWork(func() { n = len(e.series(c, ent, w, w+c.spanMS-1)) }), "head")
	if n != steps || len(work) != 1 {
		t.Fatalf("the window read %d samples in %d head scans, want %d in one", n, len(work), steps)
	}
	wk = work[0]
	t.Logf("window work: %+v", wk)
	if wk.own != steps+1 || wk.seeks > 2*wk.own+wk.epochs || wk.nexts > 2*wk.own+skipNexts*wk.epochs {
		t.Errorf("the window read %d own rows with %d seeks and %d Next calls over %d epochs", wk.own, wk.seeks, wk.nexts, wk.epochs)
	}
}

// TestStoredValueLookupWorkShort is TestStoredValueLookupWork on a
// 100,000-row window, for the default suites.
func TestStoredValueLookupWorkShort(t *testing.T) {
	checkLookupWork(t, 250, 400, 9000)
}

// TestStoredValueLookupWork runs the stored-value lookup in a window of
// 10 million head rows. It is a long test (NILDB_LONG_TESTS=1).
func TestStoredValueLookupWork(t *testing.T) {
	if !longTests() {
		t.Skip("a long test: set NILDB_LONG_TESTS=1")
	}
	checkLookupWork(t, 25_000, 400, 9000)
}

// rowKey is what the skip-scan tests compare of a head row.
type rowKey struct {
	w      int64
	gen    uint32
	ts     int64
	seq    uint64
	row    uint32
	kind   tscodec.RowKind
	to     int64
	values int
}

// fullScan is the head read the skip-scan replaced: every key of the
// windows of [from, to], kept when it is ent's and its time is in the
// skip-scan's range (from, or the window's start in a window that may
// hold a marker, through to).
func fullScan(t *testing.T, v *View, ent uint64, from, to int64) []rowKey {
	t.Helper()
	c := v.c
	lo, _ := layout.TSHeadWindowBounds(c.id, c.Window(from), 0)
	_, hi := layout.TSHeadWindowBounds(c.id, c.Window(to), math.MaxUint32)
	it := v.r.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	var out []rowKey
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, w, gen, ts, e, seq, row, ok := layout.SplitTSHeadKey(it.Key())
		if !ok || e != ent {
			continue
		}
		start := max(from, w)
		if c.mayHoldMarker(w) {
			start = w
		}
		if ts < start || ts > to {
			continue
		}
		u, err := parseURow(it.Value(), gen, ts, seq, row)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, rowKey{w, gen, ts, seq, row, u.kind, u.to, len(u.vals)})
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// skipScan reads ent's rows of [from, to] through a skip-scan, with the
// view's head plan when usePlan is set.
func skipScan(t *testing.T, v *View, e *Entity, from, to int64, usePlan bool) ([]rowKey, readWork) {
	t.Helper()
	c := v.c
	var plan []winGens
	if usePlan {
		var ok bool
		if plan, ok = v.headPlan(e, c.Window(from), c.Window(to)); !ok {
			t.Fatalf("no head plan for entity %d", e.Version)
		}
	}
	sc := v.newHeadScan(c.Window(from), c.Window(to))
	defer sc.close()
	var out []rowKey
	var work []readWork
	work = workOf(collectWork(func() {
		if err := sc.entity(e.Version, from, to, plan, usePlan, func(w int64, gen uint32, ts int64, seq uint64, row uint32, val []byte) error {
			u, err := parseURow(val, gen, ts, seq, row)
			if err != nil {
				return err
			}
			out = append(out, rowKey{w, gen, ts, seq, row, u.kind, u.to, len(u.vals)})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}), "head")
	if len(work) != 1 {
		t.Fatalf("one skip-scan reported %d times", len(work))
	}
	return out, work[0]
}

// TestSkipScanMatchesFullScan: over dense, jittered and sparse series,
// several epochs and windows, delete markers, a seal and a lease taken
// before it, the skip-scan returns what a scan of every head key returns,
// with and without the head plan, and a point read seeks once per epoch.
func TestSkipScanMatchesFullScan(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	rng := rand.New(rand.NewPCG(5, 9))
	const dense, jitter = 30, 6
	write := func(win int64, n int) {
		for i := range n {
			ts := win + int64(i)*10_000
			for k := range dense {
				e.mustAdd(fmt.Sprintf("d%d", k), ts, float64(i))
			}
			for k := range jitter {
				e.mustAdd(fmt.Sprintf("j%d", k), ts+int64(rng.IntN(9_000))+1, float64(i))
			}
			if i%7 == 0 {
				e.mustAdd("sparse", ts+3, float64(i))
			}
		}
	}
	write(w, 120)
	e.bumpEpoch(c)
	write(w+1_300_000, 100) // the same window, a later epoch
	e.bumpEpoch(c)
	write(w+c.spanMS, 60) // the next window
	e.del("d3", w+c.spanMS+100_000, w+c.spanMS+300_000)
	e.mustAdd("d3", w+c.spanMS+200_000, 7) // after the marker
	keys := []string{"d0", "d3", "d17", "d29", "j0", "j5", "sparse"}
	ranges := [][2]int64{
		{w + 500_000, w + 500_000},
		{w + 300_000, w + 1_500_000},
		{w + 1_100_000, w + c.spanMS + 400_000},
		{w + c.spanMS + 250_000, w + c.spanMS + 260_000},
		{minTime, maxTime},
	}
	check := func(what string, v *View, plan bool) {
		t.Helper()
		for _, k := range keys {
			ent := e.key(k)
			for _, r := range ranges {
				want := fullScan(t, v, ent.Version, r[0], r[1])
				got, wk := skipScan(t, v, ent, r[0], r[1], false)
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("%s, %s [%d, %d] by seeking:\n got %v\nwant %v", what, k, r[0]-w, r[1]-w, got, want)
				}
				if wk.run > skipNexts {
					t.Errorf("%s, %s: %d Next calls in a row", what, k, wk.run)
				}
				if plan {
					got, wk = skipScan(t, v, ent, r[0], r[1], true)
					if fmt.Sprint(got) != fmt.Sprint(want) {
						t.Errorf("%s, %s [%d, %d] by plan:\n got %v\nwant %v", what, k, r[0]-w, r[1]-w, got, want)
					}
					if r[0] == r[1] && wk.seeks > wk.epochs {
						t.Errorf("%s, %s: a point read took %d seeks over %d epochs", what, k, wk.seeks, wk.epochs)
					}
				}
			}
		}
	}
	oltp := func() *View {
		v, err := c.NewView(nil, ReadOpts{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		return v
	}
	check("oltp", oltp(), true)
	rv, err := c.NewView(e.st, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rv.Close()
	check("reader", rv, false)

	// Jittered rows: the Next budget reads them without a seek per row.
	// Dense rows between jittered ones: at most two seeks per timestamp.
	j := e.key("j0")
	_, wk := skipScan(t, oltp(), j, w, w+c.spanMS-1, true)
	if wk.seeks*4 > wk.keys {
		t.Errorf("a jittered series took %d seeks for %d keys", wk.seeks, wk.keys)
	}
	d := e.key("d17")
	_, wk = skipScan(t, oltp(), d, w, w+c.spanMS-1, true)
	if wk.own != 220 || wk.seeks > 2*(wk.own+wk.epochs) {
		t.Errorf("a dense series read %d own rows with %d seeks over %d epochs", wk.own, wk.seeks, wk.epochs)
	}

	// A lease taken before a seal keeps seeing the head rows the seal
	// removed. An OLTP view made before the seal has no plan after it, and
	// one made after it plans no head read.
	lease := e.st.Snapshot()
	defer e.st.Release(lease)
	lv, err := c.NewView(e.st.At(lease), ReadOpts{Analytic: true, AsOf: lease.Created})
	if err != nil {
		t.Fatal(err)
	}
	defer lv.Close()
	before := oltp()
	e.seal(c)
	check("lease before a seal", lv, false)
	if _, ok := before.headPlan(e.key("d0"), minTime, maxTime); ok {
		t.Error("an OLTP view made before a seal still plans head reads")
	}
	after := oltp()
	for _, k := range keys {
		if plan, ok := after.headPlan(e.key(k), minTime, maxTime); !ok || len(plan) != 0 {
			t.Errorf("after sealing every window %s has the plan %v, %v", k, plan, ok)
		}
	}
	if _, ok := rv.headPlan(e.key("d0"), minTime, maxTime); ok {
		t.Error("a reader view has a head plan")
	}
}

// TestTailLessSeriesReadsThroughSkipScan: Series of a key whose tail was
// evicted returns what it returned through the tail, on an OLTP view
// (with the head plan) and a reader view (seeking), and the OLTP read of
// a key with no head row left opens no head iterator.
func TestTailLessSeriesReadsThroughSkipScan(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	for i := range 200 {
		for k := range 12 {
			e.mustAdd(fmt.Sprintf("k%d", k), w+int64(i)*20_000, float64(i*k))
		}
	}
	e.seal(c)
	for i := 200; i < 400; i++ {
		for k := range 12 {
			e.mustAdd(fmt.Sprintf("k%d", k), w+int64(i)*20_000, float64(i*k))
		}
	}
	e.del("k4", w+7_000_000, w+7_500_000)
	ent := e.key("k4")
	want := e.series(c, ent, minTime, maxTime)
	e.evictTail(ent)
	var work []readWork
	work = workOf(collectWork(func() {
		if got := e.series(c, ent, minTime, maxTime); !samplesEqual(got, want) {
			t.Errorf("OLTP read without a tail:\n got %v\nwant %v", got, want)
		}
	}), "head")
	if len(work) != 1 {
		t.Fatalf("%d head scans", len(work))
	}
	rv, err := c.NewView(e.st, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rv.Close()
	if got := readSamples(t, rv, ent, minTime, maxTime); !samplesEqual(got, want) {
		t.Errorf("reader view:\n got %v\nwant %v", got, want)
	}
	e.seal(c)
	other := e.key("k5")
	e.evictTail(other)
	work = workOf(collectWork(func() { e.series(c, other, minTime, maxTime) }), "head")
	if len(work) != 0 {
		t.Errorf("a key with no head row ran head scans: %+v", work)
	}
	if !slices.Equal(e.series(c, ent, minTime, maxTime), want) {
		t.Error("after the seal the series changed")
	}
}
