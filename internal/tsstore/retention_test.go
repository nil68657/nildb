package tsstore

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// ttlColl is a collection with 60 s windows and a one-hour TTL, so its
// partitions are 120 s wide (TTL/25 rounded down to the span).
func ttlColl(e *env, ns string) *Collection {
	c := e.collection(ns, catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m", SpanSeconds: 60, ExpireAfterSeconds: 3600})
	if c.partMS != 120_000 {
		e.t.Fatalf("partition %d ms", c.partMS)
	}
	return c
}

func countRows(t testing.TB, c *Collection, v *View) int {
	t.Helper()
	ents, err := v.Entities()
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ent := range ents {
		if err := v.Series(ent, minTime, maxTime, false, []uint32{}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
			n += b.N
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return n
}

func TestRetentionDropsPartitions(t *testing.T) {
	e := newEnv(t)
	c := ttlColl(e, "ttl.m")
	start := c.Partition(e.nowMS()) + c.partMS
	// Ten partitions of rows, 10 s apart and 5 s off the partition
	// bounds, so the wall time the test takes does not move a row
	// across the clamp.
	var docs []bson.Raw
	for i := range 120 {
		docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(start + int64(i)*10_000 + 5_000)}, {Key: "m", Value: i % 3}, {Key: "v", Value: i}}))
	}
	e.advance(20 * time.Minute) // every row is in the past now
	e.insert(c, docs...)
	e.seal(c)
	// A lease taken before the drop keeps seeing every row.
	lease := e.st.Snapshot() // uncounted: a counted lease would expire under the moved clock
	defer e.st.Release(lease)

	// Expire the first five partitions: now - TTL lands on start + 5 partitions.
	target := start + 5*c.partMS + c.ttlMS
	e.advance(time.Duration(target-e.nowMS()) * time.Millisecond)
	before, _ := c.NewView(nil, ReadOpts{})
	if n := countRows(t, c, before); n != 60 {
		t.Errorf("before the drop the clamp shows %d rows, want 60", n)
	}
	before.Close()
	st, err := e.ts.Retain(c.Coll)
	if err != nil {
		t.Fatal(err)
	}
	if st.Partitions != 5 || st.Rows != 60 {
		t.Fatalf("Retain = %+v", st)
	}
	if x := c.xmark.Load(); x != start+5*c.partMS {
		t.Errorf("X = %d, want %d", x, start+5*c.partMS)
	}
	if v, ok, _ := e.st.Get(store.CFTS, layout.TSDroppedKey(c.id)); !ok || int64(binary.BigEndian.Uint64(v)) != start+5*c.partMS {
		t.Errorf("stored X %x %v", v, ok)
	}
	for p := range int64(5) {
		lo, hi := layout.TSPartitionBounds(c.id, start+p*c.partMS)
		if n := e.tsKeys(lo, hi); n != 0 {
			t.Errorf("partition %d keeps %d keys", p, n)
		}
	}
	after, _ := c.NewView(nil, ReadOpts{})
	if n := countRows(t, c, after); n != 60 {
		t.Errorf("after the drop %d rows, want 60", n)
	}
	after.Close()
	old, _ := c.NewView(e.st.At(lease), ReadOpts{Analytic: true, AsOf: lease.Created})
	if n := countRows(t, c, old); n != 120 {
		t.Errorf("the lease sees %d rows, want 120", n)
	}
	old.Close()
	ent := c.entities()[0]
	if in := ent.Info(); in.SealedRows != 20 {
		t.Errorf("entity sealed rows %d after the drop, want 20", in.SealedRows)
	}

	// A second pass with nothing newly expired writes nothing.
	seq := e.st.LatestSeq()
	if st, err := e.ts.Retain(c.Coll); err != nil || st.Partitions != 0 {
		t.Fatalf("second Retain = %+v, %v", st, err)
	}
	if e.st.LatestSeq() != seq {
		t.Error("a pass with nothing to drop wrote")
	}

	// A document twice the TTL old counts and is not written.
	ttlOld := start + c.partMS
	n := e.insert(c, mkDoc(t, bson.D{{Key: "t", Value: dateMS(ttlOld)}, {Key: "m", Value: 0}, {Key: "v", Value: -1}}))
	if n != 1 {
		t.Errorf("insert of an expired document counted %d", n)
	}
	e.seal(c)
	lo, hi := layout.TSPartitionBounds(c.id, c.Partition(ttlOld))
	if n := e.tsKeys(lo, hi); n != 0 {
		t.Errorf("the dropped partition holds %d keys after a seal", n)
	}

	// A writer that passed the TTL check before the drop: its head row
	// lands in an expired window, and the next seal deletes it unsealed.
	ttl := c.ttlMS
	c.ttlMS = 0
	e.insert(c, mkDoc(t, bson.D{{Key: "t", Value: dateMS(ttlOld)}, {Key: "m", Value: 0}, {Key: "v", Value: -2}}))
	c.ttlMS = ttl
	if e.headRows(c) != 1 {
		t.Fatal("the racing row is not in the head")
	}
	e.seal(c)
	if n := e.headRows(c); n != 0 {
		t.Errorf("%d head rows after the seal", n)
	}
	if n := e.tsKeys(lo, hi); n != 0 {
		t.Errorf("the seal wrote %d keys into a dropped partition", n)
	}
}

// TestRetentionPassesKeepIteratorsCheap: after the first pass, 200 more
// passes with no newly expired partition must not add range tombstones,
// so opening an iterator stays as cheap as after the first pass (the
// Rust LSM rebuilds its fragment list on every open, L11 M4).
func TestRetentionPassesKeepIteratorsCheap(t *testing.T) {
	e := newEnv(t)
	c := ttlColl(e, "ttl.iter")
	start := c.Partition(e.nowMS()) + c.partMS
	var docs []bson.Raw
	for i := range 2400 {
		docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(start + int64(i)*1000)}, {Key: "m", Value: i % 4}, {Key: "v", Value: i}}))
	}
	e.advance(time.Hour)
	e.insert(c, docs...)
	e.seal(c)
	e.advance(time.Duration(start+10*c.partMS+c.ttlMS-e.nowMS()) * time.Millisecond)
	if st, err := e.ts.Retain(c.Coll); err != nil || st.Partitions != 10 {
		t.Fatalf("first Retain = %+v, %v", st, err)
	}
	lo, hi := layout.TSCollBounds(c.id)
	openTime := func() time.Duration {
		const n = 200
		best := time.Duration(1 << 62)
		for range 5 {
			t0 := time.Now()
			for range n {
				it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
				it.SeekToFirst()
				it.Close()
			}
			best = min(best, time.Since(t0)/n)
		}
		return best
	}
	first := openTime()
	seq := e.st.LatestSeq()
	for range 200 {
		e.advance(100 * time.Millisecond)
		if _, err := e.ts.Retain(c.Coll); err != nil {
			t.Fatal(err)
		}
	}
	if e.st.LatestSeq() != seq {
		t.Error("passes with nothing to drop wrote")
	}
	later := openTime()
	t.Logf("%s: iterator open %v after the first pass, %v after 200 more", e.st.Engine(), first, later)
	if later > 2*first+20*time.Microsecond {
		t.Errorf("iterator open went from %v to %v", first, later)
	}
}

// TestRetentionTakesNoExclusiveLock: a writer holding the collection's
// shared lock for a whole pass does not block it.
func TestRetentionTakesNoExclusiveLock(t *testing.T) {
	e := newEnv(t)
	c := ttlColl(e, "ttl.lock")
	start := c.Partition(e.nowMS()) + c.partMS
	e.advance(time.Hour)
	e.insert(c, mkDoc(t, bson.D{{Key: "t", Value: dateMS(start)}, {Key: "m", Value: 1}, {Key: "v", Value: 1}}))
	e.seal(c)
	e.advance(2 * time.Hour)
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.id, false)})
	defer unlock()
	done := make(chan error, 1)
	go func() {
		_, err := e.ts.Retain(c.Coll)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Retain waited for a writer holding the shared lock")
	}
}
