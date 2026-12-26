package tsstore

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/layout"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Close stops the sealer, the retention job and the sweeper inside a pass
// (ts-performance-phase2.md 4.7 step 3). Each test parks a job at a hook
// point until Close closes s.stop; the job then meets the stop at its
// next check and abandons the pass, and Close returns once it has. The
// store then holds what a crash at that point leaves, and a reopen
// repeats the work with nothing lost and nothing counted twice.

// parkAt makes the first run of hook point p wait until the store's stop
// channel closes. The returned channel closes when a job reaches p.
func parkAt(t *testing.T, p string) <-chan struct{} {
	t.Helper()
	reached := make(chan struct{})
	var once sync.Once
	testHook = func(point string, c *Collection) {
		if point != p {
			return
		}
		first := false
		once.Do(func() { first = true })
		if first {
			close(reached)
			<-c.s.stop
		}
	}
	t.Cleanup(func() { testHook = nil })
	return reached
}

// asJob runs fn as one of the store's job goroutines, so Close waits for
// it as it waits for the sealer.
func asJob(s *Store, fn func() error) <-chan error {
	done := make(chan error, 1)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		done <- fn()
	}()
	return done
}

// closeParked closes the store once a job reached its park point and
// checks the job abandoned its pass without committing after the stop.
func closeParked(t *testing.T, e *env, reached <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case <-reached:
	case err := <-done:
		t.Fatalf("the job ended before its park point: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("the job never reached its park point")
	}
	seq := e.st.LatestSeq()
	if err := e.ts.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, errAbandoned) {
		t.Fatalf("the job returned %v, want errAbandoned", err)
	}
	if got := e.st.LatestSeq(); got != seq {
		t.Errorf("the job committed after the stop: sequence %d, then %d", seq, got)
	}
}

// partsIn counts c's part headers in window w.
func partsIn(t *testing.T, e *env, c *Collection, w int64) int {
	t.Helper()
	n := 0
	for _, parts := range storedParts(t, e, c, w) {
		n += len(parts)
	}
	return n
}

// stopKeys writes n TS.* keys of 100 samples each into one window.
func stopKeys(e *env, c *Collection, w int64, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("stop%02d", i)
		for j := range 100 {
			e.mustAdd(keys[i], w+int64(j)*30_000+int64(i), float64(i*1000+j))
		}
	}
	return keys
}

// TestCloseStopsBackgroundSeal parks the background sealer after its
// epoch bump, then closes: the pass stops before it reads the window and
// writes no part, Close returns, and the next Open seals the window.
func TestCloseStopsBackgroundSeal(t *testing.T) {
	reached := parkAt(t, "seal:epoch")
	e := newEnvCfg(t, func(cfg *config.Config) { cfg.TSSealInterval = 20 * time.Millisecond })
	c := e.redis()
	w := e.windowStart(c)
	keys := stopKeys(e, c, w, 20)
	e.mustAdd("next", w+c.spanMS+5*60_000, 1) // the watermark passes w's end and grace
	select {
	case <-reached:
	case <-time.After(time.Minute):
		t.Fatal("the sealer never ran")
	}
	before := e.state(c, keys)
	seq := e.st.LatestSeq()
	if err := e.ts.Close(); err != nil {
		t.Fatal(err)
	}
	if got := e.st.LatestSeq(); got != seq {
		t.Errorf("the sealer committed after the stop: sequence %d, then %d", seq, got)
	}
	if n := partsIn(t, e, c, w); n != 0 {
		t.Errorf("%d parts written after the stop", n)
	}
	lo, hi := layout.TSHeadWindowBounds(c.id, w, ^uint32(0))
	if n := e.tsKeys(lo, hi); n != 2000 {
		t.Errorf("%d head rows in the window, want 2000", n)
	}
	e.reopen() // recovery seals the window, which is due
	c = e.redis()
	before.equal(t, e.state(c, keys), "after reopen")
	if n := partsIn(t, e, c, w); n != 20 {
		t.Errorf("%d parts after the recovery seal, want 20", n)
	}
	if n := e.tsKeys(lo, hi); n != 0 {
		t.Errorf("%d head rows left after the recovery seal", n)
	}
}

// TestCloseStopsSealBeforeBatch parks a seal after its first batch of
// three entities and closes: the next batch does not commit, the head
// stays, and a repeat pass seals the other entities once.
func TestCloseStopsSealBeforeBatch(t *testing.T) {
	defer func(n int) { sealBatchEntities = n }(sealBatchEntities)
	sealBatchEntities = 3
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	keys := stopKeys(e, c, w, 12)
	before := e.state(c, keys)
	reached := parkAt(t, "seal:batch")
	done := asJob(e.ts, func() error { _, err := e.ts.Seal(c.Coll, true); return err })
	closeParked(t, e, reached, done)
	if n := partsIn(t, e, c, w); n != 3 {
		t.Errorf("%d parts after the stop, want the first batch's 3", n)
	}
	lo, hi := layout.TSHeadWindowBounds(c.id, w, ^uint32(0))
	if n := e.tsKeys(lo, hi); n != 1200 {
		t.Errorf("%d head rows, want 1200", n)
	}
	e.reopen()
	c = e.redis()
	before.equal(t, e.state(c, keys), "after reopen")
	if st := e.seal(c); st.Entities != 9 || st.Rows != 900 {
		t.Errorf("repeat seal %+v, want the 9 entities the stop left", st)
	}
	before.equal(t, e.state(c, keys), "after the repeat seal")
	if n := partsIn(t, e, c, w); n != 12 {
		t.Errorf("%d parts, want 12", n)
	}
}

// TestCloseStopsSealBetweenSubpasses parks a window split into entity
// ranges after the first range committed, and closes: the next range
// does not read the head, and a repeat pass seals the rest once.
func TestCloseStopsSealBetweenSubpasses(t *testing.T) {
	defer func(u int64) { sealMemUnit = u }(sealMemUnit)
	sealMemUnit = 1 << 10 // with ts-seal-mem-mb 16: 6.4 KB a range
	e := newEnvCfg(t, func(cfg *config.Config) { cfg.TSSealMemMB = 16 })
	c := e.redis()
	w := e.windowStart(c)
	keys := stopKeys(e, c, w, 12)
	before := e.state(c, keys)
	reached := parkAt(t, "seal:batch")
	done := asJob(e.ts, func() error { _, err := e.ts.Seal(c.Coll, true); return err })
	closeParked(t, e, reached, done)
	first := partsIn(t, e, c, w)
	if first == 0 || first >= 12 {
		t.Fatalf("%d parts after the stop, want those of the first range only", first)
	}
	if n := e.ts.stats.sealSubpasses.Load(); n != 0 {
		t.Errorf("ts_seal_subpasses %d for an abandoned window", n)
	}
	e.reopen()
	c = e.redis()
	if st := e.seal(c); st.Entities != 12-first || st.Rows != int64(100*(12-first)) {
		t.Errorf("repeat seal %+v after %d entities sealed", st, first)
	}
	before.equal(t, e.state(c, keys), "after the repeat seal")
}

// TestCloseStopsRetention parks the retention job after the first of five
// expired partitions and closes: X stops at that partition's end, the
// other four keep their keys, and the next run drops them.
func TestCloseStopsRetention(t *testing.T) {
	e := newEnv(t)
	c := ttlColl(e, "stop.m")
	start := c.Partition(e.nowMS()) + c.partMS
	var docs []bson.Raw
	for i := range 60 {
		docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(start + int64(i)*10_000 + 5_000)}, {Key: "m", Value: i % 3}, {Key: "v", Value: i}}))
	}
	e.advance(20 * time.Minute)
	e.insert(c, docs...)
	e.seal(c)
	e.advance(time.Duration(start+5*c.partMS+c.ttlMS-e.nowMS()) * time.Millisecond)
	reached := parkAt(t, "retain:partition")
	done := asJob(e.ts, func() error { _, err := e.ts.Retain(c.Coll); return err })
	closeParked(t, e, reached, done)
	if x := c.xmark.Load(); x != start+c.partMS {
		t.Errorf("X = %d, want the first partition's end %d", x, start+c.partMS)
	}
	for p := range int64(5) {
		lo, hi := layout.TSPartitionBounds(c.id, start+p*c.partMS)
		if n := e.tsKeys(lo, hi); (n == 0) != (p == 0) {
			t.Errorf("partition %d holds %d keys after the stop", p, n)
		}
	}
	e.reopen()
	cc, _ := e.cat.Resolve("stop.m")
	c, _ = e.ts.Collection(cc)
	st, err := e.ts.Retain(c.Coll)
	if err != nil || st.Partitions != 4 {
		t.Fatalf("Retain after reopen = %+v, %v; want the 4 partitions left", st, err)
	}
	if x := c.xmark.Load(); x != start+5*c.partMS {
		t.Errorf("X = %d, want %d", x, start+5*c.partMS)
	}
}

// TestCloseStopsSweeper parks the sweeper after its first batch over
// dead keys and closes. That batch ends inside the first key, whose two
// parts and records take more deletes than one batch holds; the round
// finishes that key, commits it and stops, so every key is swept whole or
// not at all, and the next round sweeps the rest.
func TestCloseStopsSweeper(t *testing.T) {
	defer func(n int) { sweepBatchKeys = n }(sweepBatchKeys)
	sweepBatchKeys = 4
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	keys := stopKeys(e, c, w, 8)
	for j := range 100 { // a second window: the first key gets two parts
		e.mustAdd(keys[0], w+c.spanMS+int64(j)*30_000, 1)
	}
	e.seal(c)
	vers := make([]uint64, len(keys))
	for i, k := range keys {
		vers[i] = e.key(k).Version
		e.redisDel(0, k)
	}
	reached := parkAt(t, "sweep:batch")
	done := asJob(e.ts, func() error { _, err := e.ts.Sweep(c.Coll); return err })
	select {
	case <-reached:
	case <-time.After(time.Minute):
		t.Fatal("the sweeper never committed a batch")
	}
	if err := e.ts.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, errAbandoned) {
		t.Fatalf("the sweep returned %v, want errAbandoned", err)
	}
	for i, ver := range vers {
		parts, recs := len(e.headersOf(c, ver)), e.entityKeys(c, ver, nil)
		if swept := parts == 0 && recs == 0; swept != (i == 0) {
			t.Errorf("%s: %d parts and %d records left after the stop; want only the first key swept", keys[i], parts, recs)
		}
	}
	e.reopen()
	c = e.redis()
	if st, err := e.ts.Sweep(c.Coll); err != nil || st.Entities != len(keys)-1 {
		t.Errorf("Sweep after reopen = %+v, %v; want %d entities", st, err, len(keys)-1)
	}
	for i, ver := range vers {
		if parts, recs := len(e.headersOf(c, ver)), e.entityKeys(c, ver, nil); parts != 0 || recs != 0 {
			t.Errorf("%s: %d parts and %d records left", keys[i], parts, recs)
		}
	}
}

// TestJobsCheckStopWhileReading closes the store first and then calls
// each job's read directly, so its first look at s.stop finds it closed:
// a seal range, a partition drop and a sweeper round each stop at the
// first key they read (stopEvery 1), return errAbandoned and write
// nothing.
func TestJobsCheckStopWhileReading(t *testing.T) {
	defer func(n int) { stopEvery = n }(stopEvery)
	stopEvery = 1
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	stopKeys(e, c, w, 4)
	e.seal(c)
	coll := ttlColl(e, "read.m")
	p := coll.Partition(e.nowMS()) + coll.partMS
	e.advance(10 * time.Minute)
	e.insert(coll, mkDoc(t, bson.D{{Key: "t", Value: dateMS(p + 5_000)}, {Key: "m", Value: 1}, {Key: "v", Value: 1}}))
	e.seal(coll)
	e.mustAdd("stop00", w+50_000, 7) // a head row to seal
	if err := e.ts.Close(); err != nil {
		t.Fatal(err)
	}
	seq := e.st.LatestSeq()
	gen := c.epoch.Load()
	plan, err := e.ts.planSeal(c, w, gen, e.ts.sealLimit())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.ts.sealRange(c, w, gen, allVersions, e.ts.sealLimit(), false, plan, &passStats{}); !errors.Is(err, errAbandoned) {
		t.Errorf("sealRange after Close: %v", err)
	}
	if _, err := e.ts.Seal(c.Coll, true); !errors.Is(err, errAbandoned) {
		t.Errorf("Seal after Close: %v", err)
	}
	if _, err := e.ts.dropPartition(coll, p, nil); !errors.Is(err, errAbandoned) {
		t.Errorf("dropPartition after Close: %v", err)
	}
	c.maint.Lock()
	_, err = e.ts.sweepLocked(c, e.clock.Now())
	c.maint.Unlock()
	if !errors.Is(err, errAbandoned) {
		t.Errorf("sweep after Close: %v", err)
	}
	if got := e.st.LatestSeq(); got != seq {
		t.Errorf("a stopped job wrote: sequence %d, then %d", seq, got)
	}
	lo, hi := layout.TSPartitionBounds(coll.id, p)
	if n := e.tsKeys(lo, hi); n == 0 {
		t.Error("the partition drop deleted after the stop")
	}
}
