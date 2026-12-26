package tsstore

import (
	"fmt"
	"testing"

	"github.com/nil68657/nildb/internal/tscodec"
)

// byteCount is a ByteTaker that adds up what a view charges.
type byteCount struct{ n int }

func (b *byteCount) Take(n int) { b.n += n }

// headRowKey is what TestHeadSeeksToItsRange compares of a head row.
type headRowKey struct {
	ent    uint64
	ts, to int64
	gen    uint32
	seq    uint64
	row    uint32
	kind   tscodec.RowKind
	vals   int
}

func readHead(t *testing.T, v *View, ents EntitySet, from, to int64) []headRowKey {
	t.Helper()
	var out []headRowKey
	if err := v.Head(ents, from, to, func(r *HeadRow) error {
		out = append(out, headRowKey{r.Entity, r.TS, r.DeleteTo, r.Gen, r.CmdSeq, r.Row, r.Kind, len(r.Vals)})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// headWant filters a whole-head read to [from, to] by Head's documented
// rule: a sample inside the range, a marker whose [TS, DeleteTo] overlaps
// it.
func headWant(all []headRowKey, from, to int64) []headRowKey {
	var out []headRowKey
	for _, r := range all {
		switch {
		case r.kind == tscodec.RowSample && r.ts >= from && r.ts <= to,
			r.kind == tscodec.RowDelete && r.to >= from && r.ts <= to:
			out = append(out, r)
		}
	}
	return out
}

// TestHeadSeeksToItsRange: Head over part of the head returns what a
// read of the whole head filtered to the range returns, across epochs and
// windows, with markers that start before the range; it reads only the
// rows of the range in a window without markers; and a window keeps its
// markers known after a restart and after a seal, for a lease taken
// before the seal.
func TestHeadSeeksToItsRange(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	w2 := w + c.spanMS
	for i := range 300 { // window 1, first epoch
		e.mustAdd("a", w+int64(i)*1000, float64(i))
		e.mustAdd("b", w+int64(i)*1000+500, float64(i))
	}
	e.reopen() // a new epoch
	c = e.redis()
	for i := 300; i < 600; i++ {
		e.mustAdd("a", w+int64(i)*1000, float64(i))
		e.mustAdd("b", w+int64(i)*1000+500, float64(i))
	}
	for i := range 100 { // window 2
		for _, k := range []string{"a", "b", "m"} {
			e.mustAdd(k, w2+int64(i)*1000, float64(i))
		}
	}
	e.del("m", w2+10_000, w2+50_000)
	e.del("b", w2+5_000, w2+70_000)
	if c.mayHoldMarker(w) || !c.mayHoldMarker(w2) {
		t.Fatalf("mayHoldMarker: window 1 %v, window 2 %v", c.mayHoldMarker(w), c.mayHoldMarker(w2))
	}
	a, b, m := e.key("a"), e.key("b"), e.key("m")
	sets := map[string]EntitySet{
		"all": nil,
		"a":   versionSet{a.Version: a},
		"b":   versionSet{b.Version: b},
		"m":   versionSet{m.Version: m},
	}
	ranges := [][2]int64{
		{w + 450_000, w + 450_000}, // one sample, second epoch
		{w + 100_000, w + 400_000}, // both epochs
		{w + 700_000, w + 800_000}, // nothing
		{w + 590_000, w2 + 30_000}, // two windows
		{w2 + 30_000, w2 + 40_000}, // markers that start before the range
		{w2 + 60_000, w2 + 60_000}, // b's marker alone overlaps
		{minTime, maxTime},
	}
	check := func(what string, v *View) {
		t.Helper()
		for name, set := range sets {
			all := readHead(t, v, set, minTime, maxTime)
			for _, r := range ranges {
				got := readHead(t, v, set, r[0], r[1])
				want := headWant(all, r[0], r[1])
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("%s, set %s, [%d, %d]:\n got %v\nwant %v", what, name, r[0]-w, r[1]-w, got, want)
				}
			}
		}
		marks := readHead(t, v, sets["m"], w2+30_000, w2+40_000)
		found := false
		for _, r := range marks {
			found = found || r.kind == tscodec.RowDelete && r.ts == w2+10_000 && r.to == w2+50_000
		}
		if !found {
			t.Errorf("%s: m's marker from before the range is missing: %v", what, marks)
		}
	}
	view := func() *View {
		t.Helper()
		v, err := c.NewView(e.st, ReadOpts{Analytic: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		return v
	}
	check("live", view())

	// In window 1, which has no marker, a one-sample read of a reads that
	// sample's row and no other row of a.
	var bc byteCount
	v, err := c.NewView(e.st, ReadOpts{Analytic: true, Bucket: &bc})
	if err != nil {
		t.Fatal(err)
	}
	if got := readHead(t, v, sets["a"], w+450_000, w+450_000); len(got) != 1 {
		t.Fatalf("one-sample read gave %v", got)
	}
	v.Close()
	if bc.n > 3*64 {
		t.Errorf("a one-sample read charged %d bytes; a's 600 rows in the window take about %d", bc.n, 600*57)
	}

	e.reopen()
	c = e.redis()
	if c.mayHoldMarker(w) || !c.mayHoldMarker(w2) {
		t.Fatalf("after a restart, mayHoldMarker: window 1 %v, window 2 %v", c.mayHoldMarker(w), c.mayHoldMarker(w2))
	}
	check("after a restart", view())

	lease := e.st.Snapshot()
	defer e.st.Release(lease)
	e.seal(c)
	if n := e.headRows(c); n != 0 {
		t.Fatalf("%d head rows after sealing every window", n)
	}
	v, err = c.NewView(e.st.At(lease), ReadOpts{Analytic: true, AsOf: lease.Created})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	check("on a lease taken before the seal", v)

	// DeleteRange records the window before its marker commits.
	w3 := w2 + c.spanMS
	e.mustAdd("a", w3+1000, 1)
	ent := e.key("a")
	if err := e.run(keyLocks(c, "a"), func(wc *WriteCtx) error {
		if _, err := c.DeleteRange(wc, ent, w3, w3+5000); err != nil {
			return err
		}
		if !c.mayHoldMarker(w3) {
			t.Error("the marker's window is not recorded before the commit")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestReaderClampWithoutRetention: a view through a reader takes no pass
// over the head for a key without RETENTION, whose clamp is its floor,
// and still takes it for a key with RETENTION.
func TestReaderClampWithoutRetention(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	e.create("r0", Attrs{Dup: DupLast})
	e.create("r1", Attrs{Dup: DupLast, Retention: 60_000})
	for i := range 90 {
		e.mustAdd("r0", w+int64(i)*1000, float64(i))
		e.mustAdd("r1", w+int64(i)*1000, float64(i))
	}
	r0, r1 := e.key("r0"), e.key("r1")
	oltp, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	defer oltp.Close()
	v, err := c.NewView(e.st, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if got, want := v.Clamp(r0), oltp.Clamp(r0); got != want {
		t.Errorf("Clamp(r0) = %d through the reader, %d through tails", got, want)
	}
	if v.headsDone {
		t.Error("Clamp of a key without RETENTION read the head")
	}
	if got, want := v.Clamp(r1), w+89_000-60_000; got != want {
		t.Errorf("Clamp(r1) = %d, want %d", got-w, want-w)
	}
	if !v.headsDone {
		t.Error("Clamp of a key with RETENTION did not read the newest head rows")
	}
}

// TestHeadSeekMatchesWalk: Head over a set of at most an eighth of the
// entities skip-scans each of them and returns what the walk of every
// head key returns for the set, across epochs, windows and markers that
// start before the range, on an OLTP view, a reader view and a lease
// taken before a seal.
func TestHeadSeekMatchesWalk(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	const n = 32
	keys := make([]string, n)
	for k := range keys {
		keys[k] = fmt.Sprintf("s%02d", k)
	}
	write := func(from int64, steps int) {
		for i := range steps {
			for k, key := range keys {
				e.mustAdd(key, from+int64(i)*15_000+int64(k%3), float64(i))
			}
		}
	}
	write(w, 100)
	e.bumpEpoch(c)
	write(w+1_600_000, 80)
	write(w+c.spanMS, 50)
	e.del("s07", w+c.spanMS+60_000, w+c.spanMS+400_000)
	e.del("s20", w+c.spanMS, w+c.spanMS+30_000)
	ent := func(i int) *Entity { return e.key(keys[i]) }
	sets := map[string]versionSet{
		"one":   {ent(7).Version: ent(7)},
		"three": {ent(0).Version: ent(0), ent(20).Version: ent(20), ent(31).Version: ent(31)},
		"four":  {ent(1).Version: ent(1), ent(2).Version: ent(2), ent(3).Version: ent(3), ent(7).Version: ent(7)},
	}
	ranges := [][2]int64{
		{w + 500_000, w + 500_000},
		{w + 200_000, w + 2_000_000},
		{w + c.spanMS + 200_000, w + c.spanMS + 300_000},
		{w + c.spanMS + 35_000, w + c.spanMS + 35_000},
		{minTime, maxTime},
	}
	check := func(what string, v *View) {
		t.Helper()
		for name, set := range sets {
			for _, r := range ranges {
				var want []headRowKey
				if err := v.headWalk(set, r[0], r[1], func(h *HeadRow) error {
					want = append(want, headRowKey{h.Entity, h.TS, h.DeleteTo, h.Gen, h.CmdSeq, h.Row, h.Kind, len(h.Vals)})
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				var got []headRowKey
				work := workOf(collectWork(func() { got = readHead(t, v, set, r[0], r[1]) }), "head")
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("%s, set %s, [%d, %d]:\n got %v\nwant %v", what, name, r[0]-w, r[1]-w, got, want)
				}
				if len(work) != len(set) {
					t.Errorf("%s, set %s: %d skip-scans for %d entities", what, name, len(work), len(set))
				}
			}
		}
		// Five entities are more than an eighth of 32: Head walks.
		five := versionSet{}
		for i := range 5 {
			five[ent(i).Version] = ent(i)
		}
		if work := workOf(collectWork(func() { readHead(t, v, five, minTime, maxTime) }), "head"); len(work) != 0 {
			t.Errorf("%s: a set of five ran %d skip-scans", what, len(work))
		}
	}
	oltp, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	defer oltp.Close()
	check("oltp", oltp)
	rv, err := c.NewView(e.st, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rv.Close()
	check("reader", rv)
	lease := e.st.Snapshot()
	defer e.st.Release(lease)
	e.seal(c)
	lv, err := c.NewView(e.st.At(lease), ReadOpts{Analytic: true, AsOf: lease.Created})
	if err != nil {
		t.Fatal(err)
	}
	defer lv.Close()
	check("lease before a seal", lv)
}
