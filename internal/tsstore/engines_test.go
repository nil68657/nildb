package tsstore

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// rangeLog records every ts range delete the store commits.
type rangeLog struct {
	mu   sync.Mutex
	dels []rangeDel
}

type rangeDel struct {
	lo, hi []byte
	keys   int
}

func (l *rangeLog) install(t *testing.T) {
	rangeDeleteHook = func(lo, hi []byte, keys int) {
		l.mu.Lock()
		l.dels = append(l.dels, rangeDel{bytes.Clone(lo), bytes.Clone(hi), keys})
		l.mu.Unlock()
	}
	t.Cleanup(func() { rangeDeleteHook = nil })
}

// within returns the deletes inside [lo, hi) and clears the log.
func (l *rangeLog) within(lo, hi []byte) []rangeDel {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []rangeDel
	for _, d := range l.dels {
		if bytes.Compare(d.lo, lo) >= 0 && (hi == nil || bytes.Compare(d.hi, hi) <= 0) {
			out = append(out, d)
		}
	}
	l.dels = nil
	return out
}

// checkSplit asserts how a range was deleted: on pgheap in sub-ranges of
// at most limit keys, covering want keys in all; elsewhere in one range.
func checkSplit(t *testing.T, e *env, what string, dels []rangeDel, limit, want int) {
	t.Helper()
	if e.st.Engine() != store.EnginePgHeap {
		if len(dels) != 1 {
			t.Errorf("%s: %d range deletes, want 1", what, len(dels))
		}
		return
	}
	total := 0
	for _, d := range dels {
		if d.keys > limit {
			t.Errorf("%s: a sub-range of %d keys, limit %d", what, d.keys, limit)
		}
		total += d.keys
	}
	if total != want || len(dels) < (want+limit-1)/limit {
		t.Errorf("%s: %d sub-ranges covering %d keys, want %d keys", what, len(dels), total, want)
	}
}

// TestRangeDeletesPerEngine checks every kind of ts range delete: a
// sealed window, an expired head window, a retention partition and a
// DOC.DROP. On pgheap each goes in sub-ranges of at most pgheapSubRange
// keys, each its own commit (design 4.6 step 5, 4.8); elsewhere it is one
// range delete. Afterwards every range is empty.
func TestRangeDeletesPerEngine(t *testing.T) {
	e := newEnv(t)
	var log rangeLog
	log.install(t)

	// A sealed window of 5,000 head rows, with the real limit of 4,096.
	c := e.redis()
	w := e.windowStart(c)
	ent := e.create("k", Attrs{Dup: DupLast})
	if err := e.run(keyLocks(c, "k"), func(wc *WriteCtx) error {
		for i := range 5000 {
			if _, err := c.AddSample(wc, ent, w+int64(i), 1, 0); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	e.seal(c)
	hlo, hhi := layout.TSHeadBounds(c.id)
	checkSplit(t, e, "sealed window", log.within(hlo, hhi), 4096, 5000)
	if n := e.headRows(c); n != 0 {
		t.Errorf("%d head rows after the seal", n)
	}

	// The other kinds with a small limit, to keep the data small.
	old := pgheapSubRange
	pgheapSubRange = 50
	defer func() { pgheapSubRange = old }()
	tc := ttlColl(e, "eng.ttl")
	start := tc.Partition(e.nowMS()) + tc.partMS
	var docs []bson.Raw
	for i := range 240 { // 240 entities, one partition
		docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(start + int64(i))}, {Key: "m", Value: i}, {Key: "v", Value: i}}))
	}
	e.advance(10 * time.Minute)
	e.insert(tc, docs...)
	e.seal(tc)
	plo, phi := layout.TSPartitionBounds(tc.id, start)
	partKeys := e.tsKeys(plo, phi)
	if partKeys != 480 {
		t.Fatalf("partition holds %d keys, want 480", partKeys)
	}
	log.within(nil, nil)
	e.advance(2 * time.Hour)
	if st, err := e.ts.Retain(tc.Coll); err != nil || st.Partitions != 1 {
		t.Fatalf("Retain = %+v, %v", st, err)
	}
	checkSplit(t, e, "partition", log.within(plo, phi), 50, partKeys)
	if n := e.tsKeys(plo, phi); n != 0 {
		t.Errorf("partition keeps %d keys", n)
	}

	// Head rows a racing writer left at or below X: the seal deletes them.
	ttl := tc.ttlMS
	tc.ttlMS = 0
	e.insert(tc, docs[:120]...)
	tc.ttlMS = ttl
	e.seal(tc)
	tlo, thi := layout.TSHeadBounds(tc.id)
	checkSplit(t, e, "expired head window", log.within(tlo, thi), 50, 120)
	if n := e.headRows(tc); n != 0 {
		t.Errorf("%d expired head rows left", n)
	}

	// DOC.DROP of a collection with 300 entities.
	dc := e.collection("eng.drop", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	docs = docs[:0]
	for i := range 300 {
		docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(e.nowMS())}, {Key: "m", Value: i}, {Key: "v", Value: i}}))
	}
	e.insert(dc, docs...)
	clo, chi := layout.TSCollBounds(dc.id)
	keys := e.tsKeys(clo, chi)
	log.within(nil, nil)
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(dc.id, true)})
	if err := e.ts.DropCollection(dc.Coll, e.dropFunc(dc.Coll)); err != nil {
		t.Fatal(err)
	}
	unlock()
	if e.st.Engine() == store.EnginePgHeap {
		checkSplit(t, e, "drop", log.within(clo, chi), 50, keys)
	} else if d := log.within(clo, chi); len(d) != 0 {
		t.Errorf("tsstore deleted the range the drop batch holds: %d deletes", len(d))
	}
	if n := e.tsKeys(clo, chi); n != 0 {
		t.Errorf("%d keys left after the drop", n)
	}
}
