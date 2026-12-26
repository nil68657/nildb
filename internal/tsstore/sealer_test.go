package tsstore

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// headersOf returns every stored header of entity ver, oldest first.
func (e *env) headersOf(c *Collection, ver uint64) []tscodec.Header {
	e.t.Helper()
	v := &View{c: c, r: e.st, mode: viewReader}
	parts, err := v.partitions(minTime, maxTime)
	if err != nil {
		e.t.Fatal(err)
	}
	var out []tscodec.Header
	for _, p := range parts {
		if err := v.entityHeaders(ver, p, p, p+c.partMS-c.spanMS, func(_ int64, mp mpart) {
			out = append(out, mp.hdr)
		}); err != nil {
			e.t.Fatal(err)
		}
	}
	return out
}

// windowStart returns the start of the hour after now, so a test's
// samples sit in one window.
func (e *env) windowStart(c *Collection) int64 { return c.Window(e.nowMS()) + c.spanMS }

func TestLateSamplesResealMerged(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	for i := range 10 {
		e.mustAdd("k", w+int64(i)*60_000, float64(i))
	}
	e.seal(c)
	ent := e.key("k")
	hs := e.headersOf(c, ent.Version)
	if len(hs) != 1 || hs[0].Flags&tscodec.FlagMerged != 0 || hs[0].Rows != 10 {
		t.Fatalf("first seal: %+v", hs)
	}
	first := hs[0].AbsorbedGen
	e.mustAdd("k", w+30_000, 100) // late, between two sealed samples
	if got := e.series(c, ent, w, w+60_000); len(got) != 3 || got[1] != (sample{w + 30_000, 100}) {
		t.Fatalf("before the re-seal %v", got)
	}
	e.seal(c)
	hs = e.headersOf(c, ent.Version)
	if len(hs) != 1 || hs[0].Flags&tscodec.FlagMerged == 0 || hs[0].Rows != 11 || hs[0].AbsorbedGen <= first {
		t.Fatalf("re-seal: %+v (first absorbed %d)", hs, first)
	}
	if got := e.series(c, ent, w, w+60_000); len(got) != 3 || got[1] != (sample{w + 30_000, 100}) {
		t.Fatalf("after the re-seal %v", got)
	}
	if e.ts.stats.lateRows.Load() == 0 {
		t.Error("the late row was not counted")
	}
}

func TestSupersessionKeepsHighestSeq(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	e.mustAdd("k", w, 1)
	e.seal(c)
	e.mustAdd("k", w, 2) // supersedes a sealed row
	e.mustAdd("k", w+1000, 5)
	e.mustAdd("k", w+1000, 6) // supersedes an unsealed row
	ent := e.key("k")
	want := []sample{{w, 2}, {w + 1000, 6}}
	if got := e.series(c, ent, minTime, maxTime); !samplesEqual(got, want) {
		t.Fatalf("before seal %v, want %v", got, want)
	}
	e.seal(c)
	if got := e.series(c, ent, minTime, maxTime); !samplesEqual(got, want) {
		t.Fatalf("after seal %v, want %v", got, want)
	}
	hs := e.headersOf(c, ent.Version)
	if len(hs) != 1 || hs[0].Rows != 2 || hs[0].Flags&tscodec.FlagDuplicates != 0 {
		t.Fatalf("headers %+v", hs)
	}
	if ts, v, _ := ent.Last(); ts != w+1000 || v != 6 {
		t.Errorf("Last = %d %v", ts, v)
	}
	if in := ent.Info(); in.SealedRows != 2 || in.TailRows != 0 {
		t.Errorf("Info = %+v", in)
	}
}

func TestCollectionsKeepDuplicates(t *testing.T) {
	e := newEnv(t)
	coll := e.collection("dup.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	ts := e.windowStart(coll)
	for i := range 3 {
		e.insert(coll, mkDoc(t, bson.D{{Key: "t", Value: dateMS(ts)}, {Key: "m", Value: "a"}, {Key: "v", Value: int64(i)}}))
	}
	ent := coll.entities()[0]
	f, _ := coll.Fields().ID("v")
	read := func() []int64 {
		v, _ := coll.NewView(nil, ReadOpts{})
		defer v.Close()
		var out []int64
		_ = v.Series(ent, minTime, maxTime, false, []uint32{f}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
			for i := range b.N {
				out = append(out, b.Cols[0].Ints[i])
			}
			return nil
		})
		return out
	}
	if got := read(); len(got) != 3 || got[0] != 0 || got[2] != 2 {
		t.Fatalf("before seal %v", got)
	}
	e.seal(coll)
	if got := read(); len(got) != 3 || got[0] != 0 || got[2] != 2 {
		t.Fatalf("after seal %v", got)
	}
	hs := e.headersOf(coll, ent.Version)
	if len(hs) != 1 || hs[0].Flags&tscodec.FlagDuplicates == 0 {
		t.Fatalf("headers %+v", hs)
	}
}

// TestPartsRespectEngineCaps writes incompressible doubles into one window
// and checks every part against the engine's byte cap (decision A10) and
// MaxPartRows.
func TestPartsRespectEngineCaps(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	rng := rand.New(rand.NewPCG(1, 2))
	if err := e.run(keyLocks(c, "k"), func(wc *WriteCtx) error {
		ent, err := c.CreateKey(wc, 0, []byte("k"), Attrs{Dup: DupLast})
		if err != nil {
			return err
		}
		for i := range 20_000 {
			if _, err := c.AddSample(wc, ent, w+int64(i)*100, rng.Float64(), 0); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	e.seal(c)
	ent := e.key("k")
	hs := e.headersOf(c, ent.Version)
	limit := partCap(e.st.Engine())
	var rows uint32
	for _, h := range hs {
		rows += h.Rows
		if h.Rows > tscodec.MaxPartRows || int(h.BodyLen) > limit+256 {
			t.Errorf("part of %d rows, %d body bytes; cap %d", h.Rows, h.BodyLen, limit)
		}
	}
	if rows != 20_000 || len(hs) < 2 {
		t.Fatalf("%d parts holding %d rows", len(hs), rows)
	}
	t.Logf("%s: %d parts for 20,000 random doubles (cap %d B)", e.st.Engine(), len(hs), limit)
}

// TestConstantSeriesSealsInto879Parts: an hour of a constant TS.* series
// sampled every millisecond is 3.6M rows at about a bit each, so only the
// row cap cuts parts: at least 3,600,000 / 4,096 = 879 of them.
func TestConstantSeriesSealsInto879Parts(t *testing.T) {
	if raceEnabled {
		t.Skip("3.6M samples are too slow under the race detector")
	}
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	ent := e.create("k", Attrs{Dup: DupLast})
	const total = 3_600_000
	for start := 0; start < total; start += 100_000 {
		if err := e.run(keyLocks(c, "k"), func(wc *WriteCtx) error {
			for i := start; i < start+100_000; i++ {
				if _, err := c.AddSample(wc, ent, w+int64(i), 1, 0); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	st := e.seal(c)
	hs := e.headersOf(c, ent.Version)
	var rows int64
	for _, h := range hs {
		rows += int64(h.Rows)
		if h.Rows > tscodec.MaxPartRows {
			t.Fatalf("part of %d rows", h.Rows)
		}
	}
	if len(hs) < 879 || rows != total || st.Rows != total {
		t.Fatalf("%d parts, %d rows (seal %+v)", len(hs), rows, st)
	}
	if n := e.headRows(c); n != 0 {
		t.Errorf("%d head rows left", n)
	}
	lo, hi := layout.TSPartitionBounds(c.id, c.Partition(w))
	t.Logf("%s: %d parts, %d chunk keys", e.st.Engine(), len(hs), e.tsKeys(lo, hi))
}

// TestSealSkipsAbsorbedRows writes the parts of a window, then seals again
// as a pass repeated after a crash would: the head rows of epochs the
// parts absorbed are not counted twice.
func TestSealSkipsAbsorbedRows(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	for i := range 5 {
		e.mustAdd("k", w+int64(i)*1000, float64(i))
	}
	ent := e.key("k")
	// Seal, then put the head rows back as a crash before step 5 leaves them.
	lo, hi := layout.TSHeadWindowBounds(c.id, w, ^uint32(0))
	var keys, vals [][]byte
	it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	for it.SeekToFirst(); it.Valid(); it.Next() {
		keys = append(keys, append([]byte(nil), it.Key()...))
		vals = append(vals, append([]byte(nil), it.Value()...))
	}
	it.Close()
	e.seal(c)
	txn := e.st.Begin()
	for i := range keys {
		txn.Put(store.CFTS, keys[i], vals[i])
	}
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	c = e.redis()
	ent = e.key("k")
	if got := e.series(c, ent, minTime, maxTime); len(got) != 5 {
		t.Fatalf("parts and absorbed head rows read %v", got)
	}
	if st := e.seal(c); st.Rows != 0 {
		t.Errorf("the repeated seal wrote %d rows", st.Rows)
	}
	if got := e.series(c, ent, minTime, maxTime); len(got) != 5 {
		t.Fatalf("after the repeated seal %v", got)
	}
	if hs := e.headersOf(c, ent.Version); len(hs) != 1 || hs[0].Rows != 5 {
		t.Fatalf("headers %+v", hs)
	}
	if n := e.headRows(c); n != 0 {
		t.Errorf("%d head rows left", n)
	}
}

// expectedParts builds with the buffered path (buildWindow, which the
// streaming seal replaced for windows without parts) the parts a seal at
// epoch gen should write for each entity with head rows in window w, by
// version, and the rows they hold. A TS.* key the version map no longer
// holds gets none, and an entity whose rows a marker all deleted gets
// none.
func expectedParts(t *testing.T, e *env, c *Collection, w int64, gen uint32) (map[uint64][]builtPart, int64) {
	t.Helper()
	type acc struct {
		rows  []srow
		arena []byte
	}
	byVer := map[uint64]*acc{}
	lo, hi := layout.TSHeadWindowBounds(c.id, w, gen)
	it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, g, ts, ver, seq, row, ok := layout.SplitTSHeadKey(it.Key())
		val := it.Value()
		if !ok || len(val) == 0 {
			continue
		}
		a := byVer[ver]
		if a == nil {
			a = &acc{}
			byVer[ver] = a
		}
		a.rows = append(a.rows, srow{ts: ts, seq: seq, row: row, gen: g, off: uint32(len(a.arena)), n: uint32(len(val)), kind: tscodec.RowKind(val[0])})
		a.arena = append(a.arena, val...)
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	it.Close()
	vers := make([]uint64, 0, len(byVer))
	for v := range byVer {
		vers = append(vers, v)
	}
	slices.Sort(vers)
	if c.redis {
		live, err := e.ts.liveVersions(c, slices.Clone(vers))
		if err != nil {
			t.Fatal(err)
		}
		vers = live
	}
	out := map[uint64][]builtPart{}
	var n int64
	for _, v := range vers {
		a := byVer[v]
		built, rows, err := e.ts.buildWindow(c, a.rows, a.arena, nil, gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(built) > 0 {
			out[v] = built
		}
		n += rows
	}
	return out, n
}

// storedParts returns the stored header and body bytes of every part in
// window w, by version, in part order.
func storedParts(t *testing.T, e *env, c *Collection, w int64) map[uint64][][2][]byte {
	t.Helper()
	p := c.Partition(w)
	out := map[uint64][][2][]byte{}
	lo, hi := layout.TSHeaderBounds(c.id, p)
	it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, _, ver, win, num, ok := layout.SplitTSChunkKey(it.Key())
		if !ok || win != w {
			continue
		}
		if int(num) != len(out[ver]) {
			t.Fatalf("version %d: part %d after %d parts", ver, num, len(out[ver]))
		}
		body, ok, err := e.st.Get(store.CFTS, layout.TSChunkKey(nil, c.id, p, layout.ChunkBody, ver, w, num))
		if err != nil || !ok {
			t.Fatalf("version %d part %d: body %v %v", ver, num, ok, err)
		}
		out[ver] = append(out[ver], [2][]byte{slices.Clone(it.Value()), body})
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// dumpLive prints every row of c's live entities through a fresh view:
// version, time and every field's value.
func dumpLive(t *testing.T, e *env, c *Collection) []string {
	t.Helper()
	ents := c.entities()
	if c.redis {
		vers := make([]uint64, len(ents))
		for i, ent := range ents {
			vers[i] = ent.Version
		}
		live, err := e.ts.liveVersions(c, vers)
		if err != nil {
			t.Fatal(err)
		}
		ents = slices.DeleteFunc(ents, func(ent *Entity) bool { _, ok := slices.BinarySearch(live, ent.Version); return !ok })
	}
	v, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	var out []string
	for _, ent := range ents {
		if err := v.Series(ent, minTime, maxTime, false, nil, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
			for r := range b.N {
				line := fmt.Sprintf("%d %d", ent.Version, b.Time[r])
				for ci := range b.Cols {
					if b.Cols[ci].Has(r) {
						line += fmt.Sprintf(" %d=%s", b.Cols[ci].Field, b.Value(ci, r))
					}
				}
				out = append(out, line)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// sealScenario writes, into window w0 of a TS.* collection and of a
// document collection, constant values that a pass then seals, and into
// window w random samples of two epochs: duplicates, values a TS.* key
// supersedes, delete markers, a dead key and a key deleted and created
// again. It returns both collections and w.
func sealScenario(t *testing.T, e *env, seed uint64) ([]*Collection, int64) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 7))
	c := e.redis()
	coll := e.collection("seal.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	w0 := e.windowStart(c)
	w := w0 + c.spanMS
	if coll.spanMS != c.spanMS {
		t.Fatalf("spans %d and %d", coll.spanMS, c.spanMS)
	}
	const keys = 16
	name := func(i int) string { return fmt.Sprintf("s%02d", i) }
	addRandom := func(i, n int, constant bool) {
		t.Helper()
		k := name(i)
		if err := e.run(keyLocks(c, k), func(wc *WriteCtx) error {
			ent, ok, err := c.Key(wc.Reader, 0, []byte(k), wc.Now.UnixMilli())
			if err != nil {
				return err
			}
			if !ok {
				if ent, err = c.CreateKey(wc, 0, []byte(k), Attrs{Dup: DupLast}); err != nil {
					return err
				}
			}
			for j := range n {
				ts, v := w0+int64(j)*30_000, 1.0
				if !constant {
					ts, v = w+rng.Int64N(c.spanMS), rng.Float64()
				}
				if _, err := c.AddSample(wc, ent, ts, v, 0); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	docs := func(n int, constant bool) {
		t.Helper()
		var ds []bson.Raw
		for j := range n {
			ts := w0 + int64(j)*20_000
			d := bson.D{{Key: "t", Value: dateMS(ts)}, {Key: "m", Value: j % 6}, {Key: "v", Value: int64(7)}}
			if !constant {
				ts = w + rng.Int64N(c.spanMS)/1000*1000 // whole seconds: duplicates
				d = bson.D{{Key: "t", Value: dateMS(ts)}, {Key: "m", Value: rng.IntN(6)}, {Key: "v", Value: rng.Int64()},
					{Key: "f", Value: rng.Float64()}, {Key: "s", Value: fmt.Sprintf("x%d", rng.IntN(50))}}
			}
			ds = append(ds, mkDoc(t, d))
		}
		e.insert(coll, ds...)
	}
	for i := range keys {
		addRandom(i, 120, true)
	}
	docs(360, true)
	for i := range keys {
		addRandom(i, 300, false)
	}
	docs(800, false)
	// Seal window w0 alone, so window w holds rows of two epochs.
	for _, x := range []*Collection{c, coll} {
		st, err := e.ts.Seal(x.Coll, false)
		if err != nil || st.Windows != 1 {
			t.Fatalf("seal of w0: %+v %v", st, err)
		}
	}
	for i := range keys {
		addRandom(i, 100, false)
	}
	docs(400, false)
	for _, i := range []int{1, 4, 9} {
		from := w + rng.Int64N(c.spanMS/2)
		e.del(name(i), from, from+rng.Int64N(c.spanMS/2))
	}
	e.del(name(5), w, w+c.spanMS-1) // every sample of the window
	e.redisDel(0, name(12))         // dead: the seal skips its rows
	e.redisDel(0, name(13))
	addRandom(13, 40, false) // a new key of the same name
	for _, ent := range coll.entities()[:2] {
		from := w + rng.Int64N(c.spanMS/2)
		if err := e.run([]store.LockKey{catalog.CollLock(coll.id, true)}, func(wc *WriteCtx) error {
			_, err := coll.DeleteRange(wc, ent, from, from+rng.Int64N(c.spanMS/2))
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	return []*Collection{c, coll}, w
}

// TestStreamingSealMatchesBufferedBuild seals windows without parts
// through the streaming path (seal_stream.go) and checks every part
// against the bytes the buffered path builds from the same head rows:
// in one pass, in sub-passes the plan splits the window into, and in
// sub-passes that a range over the budget splits again
// (ts-performance-phase2.md 4.4 steps 1 to 6). Reads before and after the
// seal agree, the window's head is gone, and INFO counts the passes.
func TestStreamingSealMatchesBufferedBuild(t *testing.T) {
	defer func(u int64) { sealMemUnit = u }(sealMemUnit)
	for _, mode := range []string{"one pass", "planned", "over budget"} {
		t.Run(mode, func(t *testing.T) {
			e := newEnv(t)
			colls, w := sealScenario(t, e, 11)
			for _, c := range colls {
				gen := c.epoch.Load()
				want, wantRows := expectedParts(t, e, c, w, gen)
				before := dumpLive(t, e, c)
				planned := 1
				switch mode {
				case "one pass":
					sealMemUnit = 1 << 20
					if err := e.cfg.Set("nildb.ts-seal-mem-mb", "512"); err != nil {
						t.Fatal(err)
					}
				case "planned":
					// A budget of 6.4 KB: the plan splits the window, and a
					// range of one entity over it runs unchecked.
					sealMemUnit = 1 << 10
					if err := e.cfg.Set("nildb.ts-seal-mem-mb", "16"); err != nil {
						t.Fatal(err)
					}
				case "over budget":
					// The estimate takes w0's constant values' bytes per row,
					// far below what w's random values encode to, so the plan
					// keeps one range and the range stops over the budget.
					sealMemUnit = 1
					p, err := e.ts.planSeal(c, w, gen, math.MaxInt64)
					if err != nil {
						t.Fatal(err)
					}
					if err := e.cfg.Set("nildb.ts-seal-mem-mb", strconv.FormatInt(p.est*6/5*5/2, 10)); err != nil {
						t.Fatal(err)
					}
					if p, err = e.ts.planSeal(c, w, gen, e.ts.sealLimit()); err != nil {
						t.Fatal(err)
					}
					planned = len(p.ranges)
					if planned != 1 {
						t.Fatalf("%s: the plan made %d ranges, want 1", c.Coll.NS, planned)
					}
				}
				reads := e.ts.stats.sealSubpasses.Load()
				st := e.seal(c)
				reads = e.ts.stats.sealSubpasses.Load() - reads
				t.Logf("%s: %+v, %d head reads, %d bytes held at the peak", c.Coll.NS, st, max(reads, 1), e.ts.stats.sealPeakBytes.Load())
				if st.Rows != wantRows || st.Windows != 1 {
					t.Errorf("%s: seal %+v, want 1 window of %d rows", c.Coll.NS, st, wantRows)
				}
				switch {
				case mode == "one pass" && reads != 0:
					t.Errorf("%s: %d head reads at the default budget", c.Coll.NS, reads)
				case mode != "one pass" && reads <= int64(planned):
					t.Errorf("%s: %d head reads, want more than the %d ranges planned", c.Coll.NS, reads, planned)
				}
				if e.ts.stats.sealPeakBytes.Load() <= 0 {
					t.Errorf("%s: ts_seal_peak_bytes is 0", c.Coll.NS)
				}
				got := storedParts(t, e, c, w)
				if len(got) != len(want) {
					t.Errorf("%s: %d entities have parts, want %d", c.Coll.NS, len(got), len(want))
				}
				for ver, parts := range want {
					g := got[ver]
					if len(g) != len(parts) {
						t.Errorf("%s: version %d has %d parts, want %d", c.Coll.NS, ver, len(g), len(parts))
						continue
					}
					for i, bp := range parts {
						if !bytes.Equal(g[i][0], bp.head) || !bytes.Equal(g[i][1], bp.body) {
							t.Errorf("%s: version %d part %d differs from the buffered build", c.Coll.NS, ver, i)
						}
					}
				}
				lo, hi := layout.TSHeadWindowBounds(c.id, w, ^uint32(0))
				if n := e.tsKeys(lo, hi); n != 0 {
					t.Errorf("%s: %d head rows left", c.Coll.NS, n)
				}
				if after := dumpLive(t, e, c); !slices.Equal(before, after) {
					t.Errorf("%s: reads changed across the seal: %d rows before, %d after", c.Coll.NS, len(before), len(after))
				}
			}
		})
	}
}

// TestResealMixesBufferedAndStreaming seals a window again after late
// rows reached some of its keys and new keys wrote into it, with a budget
// that splits the window: keys with parts there take the buffered merge
// (FlagMerged), the new keys stream, and reads agree before and after.
func TestResealMixesBufferedAndStreaming(t *testing.T) {
	defer func(u int64) { sealMemUnit = u }(sealMemUnit)
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	for i := range 6 {
		for j := range 40 {
			e.mustAdd(fmt.Sprintf("old%d", i), w+int64(j)*60_000, float64(j))
		}
	}
	e.seal(c)
	for i := range 6 {
		e.mustAdd(fmt.Sprintf("old%d", i), w+int64(i)*60_000+30_000, 100) // late, between sealed rows
		for j := range 40 {
			e.mustAdd(fmt.Sprintf("new%d", i), w+int64(j)*60_000+int64(i), float64(j))
		}
	}
	e.del("old2", w+10*60_000, w+20*60_000)
	before := dumpLive(t, e, c)
	sealMemUnit = 1 << 10
	if err := e.cfg.Set("nildb.ts-seal-mem-mb", "16"); err != nil {
		t.Fatal(err)
	}
	reads := e.ts.stats.sealSubpasses.Load()
	st := e.seal(c)
	if reads = e.ts.stats.sealSubpasses.Load() - reads; reads < 2 {
		t.Errorf("%d head reads; the budget should split the window", reads)
	}
	if st.Entities != 12 {
		t.Errorf("seal %+v, want 12 entities", st)
	}
	if after := dumpLive(t, e, c); !slices.Equal(before, after) {
		t.Errorf("reads changed across the re-seal: %d rows before, %d after", len(before), len(after))
	}
	for i := range 6 {
		for _, k := range []string{"old", "new"} {
			hs := e.headersOf(c, e.key(fmt.Sprintf("%s%d", k, i)).Version)
			if len(hs) != 1 || (hs[0].Flags&tscodec.FlagMerged != 0) != (k == "old") {
				t.Errorf("%s%d: headers %+v", k, i, hs)
			}
		}
	}
	if n := e.headRows(c); n != 0 {
		t.Errorf("%d head rows left", n)
	}
}
