package tsstore

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// TestClampUnderLease: a view on a lease derives last, retention and
// floor through the lease's reader, so the same count comes back while
// ingest, seals and a TS.ALTER that raises RETENTION run in between.
func TestClampUnderLease(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	e.create("r", Attrs{Dup: DupLast, Retention: 60_000})
	for i := range 90 {
		e.mustAdd("r", w+int64(i)*1000, float64(i))
	}
	ent := e.key("r")
	lease := e.st.Snapshot()
	defer e.st.Release(lease)
	count := func() int {
		v, err := c.NewView(e.st.At(lease), ReadOpts{Analytic: true, AsOf: lease.Created})
		if err != nil {
			t.Fatal(err)
		}
		defer v.Close()
		n := 0
		if err := v.Series(ent, minTime, maxTime, false, []uint32{}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
			n += b.N
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}
	want := 61 // [89 - 60, 89] seconds
	if n := count(); n != want {
		t.Fatalf("lease count %d, want %d", n, want)
	}
	for i := 90; i < 300; i++ { // past twice the retention
		e.mustAdd("r", w+int64(i)*1000, float64(i))
	}
	if n := count(); n != want {
		t.Fatalf("lease count after ingest %d, want %d", n, want)
	}
	if got := e.series(c, ent, minTime, maxTime); len(got) != 61 || got[0].ts != w+239_000 {
		t.Fatalf("live series %d samples from %d", len(got), got[0].ts)
	}
	e.seal(c)
	if n := count(); n != want {
		t.Fatalf("lease count after a seal %d, want %d", n, want)
	}
	if err := e.run(keyLocks(c, "r"), func(wc *WriteCtx) error {
		return c.AlterKey(wc, ent, Attrs{Retention: 600_000}, AlterRetention)
	}); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != want {
		t.Fatalf("lease count after TS.ALTER %d, want %d", n, want)
	}
	// The live view now keeps the floor the old retention set: 299 - 60.
	if got := e.series(c, ent, minTime, maxTime); len(got) != 61 || got[0].ts != w+239_000 {
		t.Fatalf("live series after raising RETENTION: %d samples from %d", len(got), got[0].ts)
	}
}

// TestHeadersHeadAndEntities walks the block executor's read API:
// Entities, Headers with an entity set and a time range, Body, and Head
// with its absorbed-gen filter and markers.
func TestHeadersHeadAndEntities(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	for _, k := range []string{"a", "b", "gone"} {
		e.create(k, Attrs{Dup: DupLast})
		for i := range 3 {
			e.mustAdd(k, w+int64(i)*3600_000, float64(i)) // one sample in each of three windows
		}
	}
	e.seal(c)
	e.mustAdd("a", w+3*3600_000, 3) // unsealed
	e.del("b", w, w+10)             // a marker over a sealed sample
	e.redisDel(0, "gone")
	a, b := e.key("a"), e.key("b")

	v, err := c.NewView(nil, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	ents, err := v.Entities()
	if err != nil || len(ents) != 2 || ents[0] != a || ents[1] != b {
		t.Fatalf("Entities = %v, %v", ents, err)
	}
	var refs []ChunkRef
	if err := v.Headers(nil, w+3600_000, maxTime, func(r *ChunkRef) error {
		cp := *r
		h := *r.Header
		cp.Header = &h
		refs = append(refs, cp)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(refs) != 4 { // windows 1 and 2 of a and b; the dead key is left out
		t.Fatalf("Headers visited %d parts", len(refs))
	}
	for _, r := range refs {
		if r.Entity != a.Version && r.Entity != b.Version || r.Window < w+3600_000 {
			t.Errorf("unexpected part %+v", r)
		}
		body, err := v.Body(&r)
		if err != nil || len(body) != int(r.Header.BodyLen) {
			t.Errorf("Body: %d bytes, %v", len(body), err)
		}
	}
	only := versionSet{a.Version: a}
	n := 0
	_ = v.Headers(only, minTime, maxTime, func(r *ChunkRef) error { n++; return nil })
	if n != 3 {
		t.Errorf("Headers of a alone visited %d parts, want 3", n)
	}
	var rows []HeadRow
	if err := v.Head(nil, minTime, maxTime, func(r *HeadRow) error {
		rows = append(rows, *r)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("Head visited %+v", rows)
	}
	for _, r := range rows {
		switch r.Entity {
		case a.Version:
			if r.Kind != tscodec.RowSample || r.TS != w+3*3600_000 {
				t.Errorf("a's head row %+v", r)
			}
		case b.Version:
			if r.Kind != tscodec.RowDelete || r.TS != w || r.DeleteTo != w+10 {
				t.Errorf("b's marker %+v", r)
			}
		default:
			t.Errorf("a head row of entity %d", r.Entity)
		}
	}
	if x, y := (&HeadRow{CmdSeq: 1 << 61, Row: 9}), (&HeadRow{CmdSeq: 1<<61 + 1}); !x.Before(y) || y.Before(x) {
		t.Error("Before does not order by CmdSeq first")
	}
	// The block path through Series applies the marker.
	if got := readSamples(t, v, b, minTime, maxTime); len(got) != 2 || got[0].ts != w+3600_000 {
		t.Errorf("b through Series %v", got)
	}
	if e.ts.BytesWrittenSince(e.clock.Now().Add(-time.Minute)) <= 0 {
		t.Error("BytesWrittenSince reports nothing written")
	}
}

// refString is what the Headers and NewestParts tests compare of a part.
func refString(r *ChunkRef) string {
	return fmt.Sprintf("e%d p%d w%d #%d [%d, %d] %d", r.Entity, r.Partition, r.Window, r.Part, r.Header.MinTime, r.Header.MaxTime, r.Header.Rows)
}

func readHeaders(t *testing.T, v *View, ents EntitySet, from, to int64) []string {
	t.Helper()
	var out []string
	if err := v.Headers(ents, from, to, func(r *ChunkRef) error {
		out = append(out, refString(r))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// sealedKeys writes n keys with samples in three windows of one partition
// and two of the next, seals them and returns their entities in version
// order and the first window.
func sealedKeys(e *env, n int) ([]*Entity, int64) {
	e.t.Helper()
	c := e.redis()
	w := e.windowStart(c)
	var ents []*Entity
	for k := range n {
		key := fmt.Sprintf("h%02d", k)
		for _, base := range []int64{w, w + c.spanMS, w + 3*c.spanMS, w + c.partMS, w + c.partMS + 2*c.spanMS} {
			for i := range 4 {
				e.mustAdd(key, base+int64(i)*600_000+int64(k), float64(i))
			}
		}
		ents = append(ents, e.key(key))
	}
	e.seal(c)
	return ents, w
}

// TestHeadersSeekToFewEntities: Headers of a set of at most an eighth of
// the view's entities seeks to each of them and visits what a walk of
// every header visits for them, in the same order, looking at fewer
// keys; a larger set walks.
func TestHeadersSeekToFewEntities(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	ents, w := sealedKeys(e, 48)
	v, err := c.NewView(nil, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	set := func(idx ...int) versionSet {
		s := versionSet{}
		for _, i := range idx {
			s[ents[i].Version] = ents[i]
		}
		return s
	}
	sets := []struct {
		name string
		s    versionSet
		seek bool
	}{
		{"one", set(0), true},
		{"two apart", set(5, 30), true},
		{"adjacent six", set(10, 11, 12, 13, 14, 15), true},
		{"seven", set(0, 1, 2, 3, 4, 5, 6), false},
	}
	ranges := [][2]int64{
		{minTime, maxTime},
		{w + c.spanMS + 1, w + c.partMS + c.spanMS},
		{w + 3*c.spanMS + 700_000, w + 3*c.spanMS + 700_000},
		{w + 5*c.spanMS, w + 6*c.spanMS},
	}
	for _, r := range ranges {
		all := readHeaders(t, v, nil, r[0], r[1])
		var walk readWork
		for _, w := range workOf(collectWork(func() { readHeaders(t, v, nil, r[0], r[1]) }), "headers") {
			walk = w
		}
		for _, sc := range sets {
			var want []string
			for _, ref := range all {
				var ver uint64
				fmt.Sscanf(ref, "e%d", &ver)
				if sc.s.Has(ver) {
					want = append(want, ref)
				}
			}
			var got []string
			work := workOf(collectWork(func() { got = readHeaders(t, v, sc.s, r[0], r[1]) }), "headers")
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("set %s, [%d, %d]:\n got %v\nwant %v", sc.name, r[0]-w, r[1]-w, got, want)
			}
			if len(work) != 1 {
				t.Fatalf("%d headers reports", len(work))
			}
			switch wk := work[0]; {
			case sc.seek && walk.keys > 0 && wk.keys >= walk.keys:
				t.Errorf("set %s, [%d, %d]: seeking looked at %d keys, the walk %d", sc.name, r[0]-w, r[1]-w, wk.keys, walk.keys)
			case !sc.seek && wk.keys != walk.keys:
				t.Errorf("set %s walked %d keys, the full walk %d", sc.name, wk.keys, walk.keys)
			}
		}
	}
	// Six adjacent entities need one seek per partition.
	work := workOf(collectWork(func() { readHeaders(t, v, sets[2].s, minTime, maxTime) }), "headers")
	if work[0].seeks != 2 {
		t.Errorf("six adjacent entities in two partitions took %d seeks", work[0].seeks)
	}
	// A dead key is not listed, so seeking leaves it out.
	e.redisDel(0, "h00")
	v2, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	defer v2.Close()
	if got := readHeaders(t, v2, set(0), minTime, maxTime); len(got) != 0 {
		t.Errorf("headers of a deleted key: %v", got)
	}
}

// TestPartitionsOncePerView: the partitions of a range are probed once per
// view, whatever reads ask for them.
func TestPartitionsOncePerView(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	ents, _ := sealedKeys(e, 20)
	v, err := c.NewView(nil, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	work := collectWork(func() {
		for range 3 {
			readHeaders(t, v, nil, minTime, maxTime)
			for _, ent := range ents {
				readSamples(t, v, ent, minTime, maxTime)
			}
		}
		cu := v.Cursor(ents, minTime, maxTime)
		for _, ent := range ents {
			if err := cu.Series(ent, minTime, maxTime, false, nil, nil, func(*tscodec.Header, *tscodec.Block) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
		cu.Close()
	})
	if p := workOf(work, "partitions"); len(p) != 1 || p[0].seeks != 3 {
		t.Errorf("partition probes %+v, want one of three seeks (two partitions, then the end)", p)
	}
}

// newestWant computes NewestParts from a walk of every header up to to:
// per entity the newest window holding a part that starts at or before
// to, and that window's parts doing so; every part up to to for an entity
// whose window may hold a marker.
func newestWant(t *testing.T, v *View, ents []*Entity, to int64) []string {
	t.Helper()
	c := v.c
	byEnt := map[uint64][]ChunkRef{}
	if err := v.Headers(nil, minTime, to, func(r *ChunkRef) error {
		cp := *r
		h := *r.Header
		cp.Header = &h
		byEnt[r.Entity] = append(byEnt[r.Entity], cp)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		refs := byEnt[e.Version]
		newest := int64(math.MinInt64)
		for _, r := range refs {
			if r.Header.MinTime <= to {
				newest = max(newest, r.Window)
			}
		}
		if newest == math.MinInt64 {
			continue
		}
		marked := c.mayHoldMarker(newest)
		for _, r := range refs {
			if r.Header.MinTime <= to && (marked || r.Window == newest) {
				out = append(out, refString(&r))
			}
		}
	}
	return out
}

// TestNewestParts: NewestParts gives each entity's newest window's parts
// at or before to with one SeekForPrev per entity in its newest
// partition, steps back a partition for an entity absent from the newest,
// leaves out parts that start after to, and visits every part of an
// entity whose newest window may hold a delete marker.
func TestNewestParts(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	p2 := c.Partition(w) + c.partMS
	add := func(key string, from int64, n int, step int64) {
		for i := range n {
			e.mustAdd(key, from+int64(i)*step, float64(i))
		}
	}
	add("a", w, 10, 60_000)
	add("a", w+c.spanMS, 10, 60_000)
	add("a", p2, 10, 60_000)
	add("b", w, 10, 60_000)
	add("b", w+2*c.spanMS, 10, 60_000)
	add("c", p2+c.spanMS, 6000, 500) // two parts in one window
	add("d", w, 10, 60_000)
	add("d", p2, 10, 60_000)
	for i := range 10 {
		add(fmt.Sprintf("f%d", i), p2+5*c.spanMS, 5, 60_000)
	}
	e.seal(c)
	e.del("d", p2, p2+120_000) // a marker in d's newest window
	if !c.mayHoldMarker(p2) {
		t.Fatal("the marker's window is not recorded")
	}
	// The part cap depends on the engine (partCap): c's window holds two
	// parts on RocksDB and the LSM, more on the B+ tree and pgheap.
	hs := e.headersOf(c, e.key("c").Version)
	if len(hs) < 2 {
		t.Fatalf("c has %d parts, want at least 2", len(hs))
	}
	v, err := c.NewView(nil, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	ents, err := v.Entities()
	if err != nil {
		t.Fatal(err)
	}
	read := func(set EntitySet, to int64) ([]string, readWork) {
		t.Helper()
		var out []string
		var work []readWork
		work = workOf(collectWork(func() {
			if err := v.NewestParts(set, to, func(r *ChunkRef) error {
				out = append(out, refString(r))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}), "newest")
		if len(work) != 1 {
			t.Fatalf("%d newest reports", len(work))
		}
		return out, work[0]
	}
	for _, to := range []int64{maxTime, p2 + c.spanMS + 1_000_000, p2 + c.spanMS + 2_500_000, p2 - 1, w + 30*60_000, w - 1} {
		got, wk := read(nil, to)
		want := newestWant(t, v, ents, to)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("to %d:\n got %v\nwant %v", to-w, got, want)
		}
		if to == maxTime {
			// One SeekForPrev for each entity in the newest partition, one
			// more for b, which is absent from it, and a walk of both
			// partitions for d and for a, whose newest window is the one
			// d's marker went into.
			if wk.seeks != len(ents)+1+2*2 {
				t.Errorf("to max: %d seeks for %d entities", wk.seeks, len(ents))
			}
		}
	}
	// A set of one entity, and every part of c, oldest first.
	cv := e.key("c")
	got, _ := read(versionSet{cv.Version: cv}, maxTime)
	ordered := len(got) == len(hs)
	for i := 0; ordered && i < len(got); i++ {
		ordered = strings.Contains(got[i], fmt.Sprintf(" #%d ", i))
	}
	if !ordered {
		t.Errorf("c's newest parts: %v, want its %d parts in order", got, len(hs))
	}
	got, _ = read(versionSet{cv.Version: cv}, hs[0].MaxTime)
	if len(got) != 1 || !strings.Contains(got[0], " #0 ") {
		t.Errorf("c's parts up to the last time of its first part: %v", got)
	}
}

// BenchmarkHeadersFewEntities reads sealed headers of 4,000 keys, each with
// one part in each of 12 hourly windows (TSBS's host count at scale 4,000):
// one key's headers by the phase 1 walk of every header (walk-one) and by
// the per-entity seek (seek-one), and every key's newest part by a walk of
// every header (headers-all) and by NewestParts (newest-all).
func BenchmarkHeadersFewEntities(b *testing.B) {
	const keys, windows = 4000, 12
	e := newBigCacheEnv(b)
	c := e.redis()
	w := e.windowStart(c)
	ents := make([]*Entity, 0, keys)
	lock := []store.LockKey{catalog.CollLock(c.id, false)}
	for lo := 0; lo < keys; lo += 1000 {
		if err := e.run(lock, func(wc *WriteCtx) error {
			for i := lo; i < lo+1000; i++ {
				ent, err := c.CreateKey(wc, 0, []byte(fmt.Sprintf("host_%d", i)), Attrs{Dup: DupLast})
				if err != nil {
					return err
				}
				ents = append(ents, ent)
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	for win := range windows {
		for s := range 6 {
			ts := w + int64(win)*c.spanMS + int64(s)*600_000
			if err := e.run(lock, func(wc *WriteCtx) error {
				for _, ent := range ents {
					if _, err := c.AddSample(wc, ent, ts, float64(s), DupLast); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	}
	e.seal(c)
	one := ents[keys/2]
	set := versionSet{one.Version: one}
	from, to := w, w+windows*c.spanMS-1
	view := func(b *testing.B) *View {
		v, err := c.NewView(nil, ReadOpts{Analytic: true})
		if err != nil {
			b.Fatal(err)
		}
		return v
	}
	count := func(b *testing.B, want int, read func(v *View, fn func(*ChunkRef) error) error) {
		for b.Loop() {
			v := view(b)
			n := 0
			err := read(v, func(*ChunkRef) error { n++; return nil })
			v.Close()
			if err != nil || n != want {
				b.Fatalf("visited %d parts, want %d: %v", n, want, err)
			}
		}
	}
	b.Run("walk-one", func(b *testing.B) {
		count(b, windows, func(v *View, fn func(*ChunkRef) error) error { return walkHeaders(v, set, from, to, fn) })
	})
	b.Run("seek-one", func(b *testing.B) {
		count(b, windows, func(v *View, fn func(*ChunkRef) error) error { return v.Headers(set, from, to, fn) })
	})
	b.Run("headers-all", func(b *testing.B) {
		count(b, keys*windows, func(v *View, fn func(*ChunkRef) error) error { return v.Headers(nil, from, to, fn) })
	})
	b.Run("newest-all", func(b *testing.B) {
		count(b, keys, func(v *View, fn func(*ChunkRef) error) error { return v.NewestParts(nil, to, fn) })
	})
}

// walkHeaders is Headers as phase 1 ran it for any entity set: every header
// key of each partition, the set's members parsed.
func walkHeaders(v *View, ents EntitySet, from, to int64, fn func(*ChunkRef) error) error {
	c := v.c
	parts, err := v.partitions(from, to)
	if err != nil {
		return err
	}
	var h tscodec.Header
	ref := ChunkRef{Header: &h}
	for _, p := range parts {
		lo, hi := layout.TSHeaderBounds(c.id, p)
		it := v.r.Iter(store.CFTS, lo, hi, v.hio)
		for it.SeekToFirst(); it.Valid() && err == nil; it.Next() {
			_, part, _, ent, win, num, ok := layout.SplitTSChunkKey(it.Key())
			if !ok || !ents.Has(ent) || win > to || win+c.spanMS <= from {
				continue
			}
			if err = tscodec.ParseHeader(it.Value(), &h); err == nil {
				ref.Entity, ref.Partition, ref.Window, ref.Part = ent, part, win, num
				err = fn(&ref)
			}
		}
		if err == nil {
			err = it.Err()
		}
		it.Close()
		if err != nil {
			return err
		}
	}
	return nil
}
