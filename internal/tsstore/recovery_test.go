package tsstore

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// snapshotState is what recovery must give back.
type snapshotState struct {
	series map[string][]sample
	last   map[string]sample
	wm     int64
}

func (e *env) state(c *Collection, keys []string) snapshotState {
	e.t.Helper()
	st := snapshotState{series: map[string][]sample{}, last: map[string]sample{}, wm: c.wm.Load()}
	for _, k := range keys {
		ent := e.key(k)
		st.series[k] = e.series(c, ent, minTime, maxTime)
		ts, v, _ := ent.Last()
		st.last[k] = sample{ts, v}
	}
	return st
}

func (a snapshotState) equal(t *testing.T, b snapshotState, what string) {
	t.Helper()
	if a.wm != b.wm {
		t.Errorf("%s: watermark %d, want %d", what, b.wm, a.wm)
	}
	for k, s := range a.series {
		if !samplesEqual(s, b.series[k]) {
			t.Errorf("%s: %s series %v, want %v", what, k, b.series[k], s)
		}
		if a.last[k] != b.last[k] {
			t.Errorf("%s: %s last %v, want %v", what, k, b.last[k], a.last[k])
		}
	}
}

func TestRecoveryRebuildsTails(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	keys := []string{"a", "b", "c"}
	for i := range 50 {
		for j, k := range keys {
			e.mustAdd(k, w+int64(i)*60_000+int64(j), float64(i*10+j))
		}
	}
	e.seal(c)
	for i := 50; i < 80; i++ { // open windows: head rows and tails
		e.mustAdd("a", w+int64(i)*60_000, float64(i))
	}
	e.mustAdd("b", w+10*60_000, 999) // a late row superseding a sealed one
	e.del("c", w+40*60_000, w+49*60_000+2)
	before := e.state(c, keys)
	e.reopen() // recovery also seals window 0, whose late row and marker are due
	c = e.redis()
	after := e.state(c, keys)
	before.equal(t, after, "after reopen")
	if n := e.headRows(c); n != 20 {
		t.Errorf("%d head rows after recovery, want the 20 of the open window", n)
	}
	for _, k := range keys {
		ent := e.key(k)
		ent.mu.Lock()
		inc, tail := ent.incomplete, len(ent.tail)
		ent.mu.Unlock()
		if inc != 0 {
			t.Errorf("%s: %d incomplete tail windows after recovery", k, inc)
		}
		if k == "a" && tail == 0 {
			t.Error("a: no tail rebuilt")
		}
		// The rebuilt tail and a head scan agree.
		v, _ := c.NewView(nil, ReadOpts{})
		tailRead := readSamples(t, v, ent, minTime, maxTime)
		v.forceHead = true
		headRead := readSamples(t, v, ent, minTime, maxTime)
		v.Close()
		if !samplesEqual(tailRead, headRead) {
			t.Errorf("%s: tail %v, head %v", k, tailRead, headRead)
		}
	}
	if in := e.key("c").Info(); in.SealedRows+in.TailRows != 40 {
		t.Errorf("c: Info %+v, want 40 samples", in)
	}
}

func TestReadOnlyOpenWritesNothing(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	coll := e.collection("ro.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	for i := range 40 {
		e.mustAdd("k", w+int64(i)*120_000, float64(i))
		e.insert(coll, mkDoc(t, bson.D{{Key: "t", Value: dateMS(w + int64(i)*120_000)}, {Key: "m", Value: i % 2}, {Key: "v", Value: i}}))
	}
	e.seal(c)
	e.mustAdd("k", w+100*120_000, 5) // open window
	e.advance(time.Hour)             // the open window is now due for sealing
	rw := e.state(c, []string{"k"})
	e.close()

	gor := runtime.NumGoroutine()
	e.openReadOnly()
	if n := runtime.NumGoroutine(); n > gor+1 {
		t.Errorf("read-only Open started goroutines: %d before, %d after", gor, n)
	}
	seq := e.st.LatestSeq()
	c, _ = e.ts.Redis(0)
	ro := e.state(c, []string{"k"})
	rw.equal(t, ro, "read-only")
	// A read-only Open builds tails as a read-write one does
	// (ts-performance-phase2.md 4.5 step 2), and they agree with the head.
	ent := e.key("k")
	ent.mu.Lock()
	inc, tail := ent.incomplete, ent.tailBytes
	ent.mu.Unlock()
	if inc != 0 || tail == 0 {
		t.Errorf("read-only tail: %d incomplete windows, %d bytes; want a complete tail", inc, tail)
	}
	v, _ := c.NewView(nil, ReadOpts{})
	tailRead := readSamples(t, v, ent, minTime, maxTime)
	v.forceHead = true
	headRead := readSamples(t, v, ent, minTime, maxTime)
	v.Close()
	if !samplesEqual(tailRead, headRead) || !samplesEqual(tailRead, rw.series["k"]) {
		t.Errorf("read-only: tail %v, head %v, read-write %v", tailRead, headRead, rw.series["k"])
	}
	if _, err := e.ts.Seal(nil, true); err != ErrReadOnlyCall {
		t.Errorf("Seal on a read-only store: %v", err)
	}
	if e.st.LatestSeq() != seq {
		t.Error("the read-only store wrote")
	}
	cc, _ := e.cat.Resolve("ro.m")
	coll, _ = e.ts.Collection(cc)
	v, _ = coll.NewView(nil, ReadOpts{})
	defer v.Close()
	if n := countRows(t, coll, v); n != 40 {
		t.Errorf("read-only collection rows %d, want 40", n)
	}
}

// tailState counts c's entities whose tails are complete and incomplete.
func tailState(c *Collection) (complete, incomplete int) {
	for _, ent := range c.entities() {
		ent.mu.Lock()
		inc, n := ent.incomplete, ent.tailBytes
		ent.mu.Unlock()
		switch {
		case inc != 0:
			incomplete++
		case n > 0:
			complete++
		}
	}
	return complete, incomplete
}

// TestRecoveryTailsWithinCacheBudget rebuilds the tails of 200 keys whose
// unsealed rows need about 1.8 MB of tails into a 1 MiB ts-cache-mb, on a
// read-write and on a read-only Open (ts-performance-phase2.md 4.4 step 7
// and 4.5 step 2). Tails past the budget stay incomplete, the cache ends
// under its budget, and every key keeps its samples, its unsealed count
// and its last sample.
func TestRecoveryTailsWithinCacheBudget(t *testing.T) {
	e := newEnvCfg(t, func(cfg *config.Config) { cfg.TSCacheMB = 1 })
	c := e.redis()
	w := e.windowStart(c)
	const keys, perKey = 200, 1000
	rng := rand.New(rand.NewPCG(3, 4))
	names := make([]string, keys)
	for i := range names {
		names[i] = fmt.Sprintf("b%03d", i)
		ent := e.create(names[i], Attrs{Dup: DupLast})
		if err := e.run(keyLocks(c, names[i]), func(wc *WriteCtx) error {
			for j := range perKey {
				// Shared timestamps: reads of evicted tails seek once
				// per timestamp instead of walking every key's rows.
				if _, err := c.AddSample(wc, ent, w+int64(j)*1000, rng.Float64(), 0); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	before := e.state(c, names)
	check := func(what string) {
		t.Helper()
		c := e.redis()
		after := e.state(c, names)
		before.equal(t, after, what)
		complete, incomplete := tailState(c)
		t.Logf("%s: %d complete and %d incomplete tails, %d evictions", what, complete, incomplete, e.ts.cache.evictions.Load())
		if complete == 0 || incomplete == 0 {
			t.Errorf("%s: %d complete and %d incomplete tails; a 1 MiB budget should hold some and not all", what, complete, incomplete)
		}
		if b, budget := e.ts.cache.bytes.Load(), e.ts.cacheBudget(); b > budget {
			t.Errorf("%s: the cache holds %d bytes, over its budget of %d", what, b, budget)
		}
		for _, k := range names {
			ent := e.key(k)
			if in := ent.Info(); in.TailRows != perKey {
				t.Errorf("%s: %s counts %d unsealed rows, want %d", what, k, in.TailRows, perKey)
			}
			ent.mu.Lock()
			inc := ent.incomplete
			ent.mu.Unlock()
			if inc != 0 {
				continue // the state read above went to the head
			}
			v, _ := c.NewView(nil, ReadOpts{})
			v.forceHead = true
			headRead := readSamples(t, v, ent, minTime, maxTime)
			v.Close()
			if !samplesEqual(after.series[k], headRead) {
				t.Errorf("%s: %s tail and head reads differ", what, k)
			}
		}
	}
	e.reopen()
	check("read-write")
	e.close()
	e.openReadOnly()
	check("read-only")
}

// TestRecoveryOutOfOrderAndEmptiedWindows reopens a store whose open
// window holds rows of one key out of commit order, a key whose open
// window lost every sample to a marker written after them, and a
// collection with duplicate timestamps written out of order. The head
// stream meets these rows in time order, not commit order; the rebuilt
// tails hold what the merge kept, so every tail comes back complete, and
// every series, last sample and unsealed count with it.
func TestRecoveryOutOfOrderAndEmptiedWindows(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	for i := range 20 {
		e.mustAdd("sealed", w+int64(i)*60_000, float64(i))
	}
	e.seal(c)
	w1 := w + c.spanMS
	for i := 10; i < 20; i++ {
		e.mustAdd("late", w1+int64(i)*60_000, float64(i))
		e.mustAdd("order", w1+int64(i)*60_000, float64(i))
		e.mustAdd("sealed", w1+int64(i)*60_000, float64(i))
	}
	e.mustAdd("late", w1+5*60_000, 5)     // before every earlier row
	e.mustAdd("late", w1+15*60_000, 150)  // supersedes a row between others
	e.del("sealed", w1, w1+c.spanMS-1)    // the open window loses every sample
	e.mustAdd("order", w1+25*60_000, 250) // in order
	coll := e.collection("ooo.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	cw := e.windowStart(coll)
	for i, ts := range []int64{30, 10, 20, 10, 30, 0} {
		e.insert(coll, mkDoc(t, bson.D{{Key: "t", Value: dateMS(cw + ts*1000)}, {Key: "m", Value: "x"}, {Key: "v", Value: int64(i)}}))
	}
	keys := []string{"late", "order", "sealed"}
	before := e.state(c, keys)
	unsealed := map[string]int64{}
	for _, k := range keys {
		unsealed[k] = e.key(k).Info().TailRows
	}
	cv, _ := coll.NewView(nil, ReadOpts{})
	collRows := countRows(t, coll, cv)
	cv.Close()

	e.reopen()
	c = e.redis()
	before.equal(t, e.state(c, keys), "after reopen")
	for _, k := range keys {
		ent := e.key(k)
		if in := ent.Info(); in.TailRows != unsealed[k] {
			t.Errorf("%s: %d unsealed rows, want %d", k, in.TailRows, unsealed[k])
		}
		ent.mu.Lock()
		inc := ent.incomplete
		ent.mu.Unlock()
		if inc != 0 {
			t.Errorf("%s: %d incomplete tail windows", k, inc)
		}
		v, _ := c.NewView(nil, ReadOpts{})
		tailRead := readSamples(t, v, ent, minTime, maxTime)
		v.forceHead = true
		headRead := readSamples(t, v, ent, minTime, maxTime)
		v.Close()
		if !samplesEqual(tailRead, headRead) {
			t.Errorf("%s: tail %v, head %v", k, tailRead, headRead)
		}
	}
	if ts, v, ok := e.key("sealed").Last(); !ok || ts != w+19*60_000 || v != 19 {
		t.Errorf("sealed: last %d %v %v, want the newest sealed sample", ts, v, ok)
	}
	cc, _ := e.cat.Resolve("ooo.m")
	coll, _ = e.ts.Collection(cc)
	cv, _ = coll.NewView(nil, ReadOpts{})
	defer cv.Close()
	if n := countRows(t, coll, cv); n != collRows || n != 6 {
		t.Errorf("collection rows %d after reopen, %d before, want 6", n, collRows)
	}
	if complete, incomplete := tailState(coll); complete != 1 || incomplete != 0 {
		t.Errorf("collection tails: %d complete, %d incomplete; want one complete", complete, incomplete)
	}
	// Rows come back by time and, at one time, in insertion order: v is
	// each document's place in the insertion order.
	f, _ := coll.Fields().ID("v")
	ent := coll.entities()[0]
	var got []int64
	if err := cv.Series(ent, minTime, maxTime, false, []uint32{f}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := range b.N {
			got = append(got, b.Cols[0].Ints[i])
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []int64{5, 1, 3, 2, 0, 4}; !slices.Equal(got, want) {
		t.Errorf("collection rows %v, want %v", got, want)
	}
}
