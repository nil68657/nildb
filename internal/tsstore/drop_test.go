package tsstore

import (
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// dropFunc stands in for docstore.DropCollection: the catalog drop and,
// except on pgheap, the collection's ts range in one batch.
func (e *env) dropFunc(coll *catalog.Collection) func() error {
	return func() error {
		d, err := e.cat.DropCollection(coll)
		if err != nil {
			return err
		}
		var ranges []store.RangeDelete
		if e.st.Engine() != store.EnginePgHeap {
			lo, hi := layout.TSCollBounds(coll.ID)
			ranges = append(ranges, store.RangeDelete{CF: store.CFTS, Lo: lo, Hi: hi})
		}
		if err := e.st.DeleteRanges(ranges, d.Records); err != nil {
			e.cat.AbortDrop(d)
			return err
		}
		e.cat.CommitDrop(d)
		return nil
	}
}

// TestDropDuringSeal drops a collection from a sealer hook between steps
// 2 and 4: the pass then writes nothing, and the collection's ts range is
// empty afterwards.
func TestDropDuringSeal(t *testing.T) {
	e := newEnv(t)
	c := e.collection("drop.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	now := e.nowMS()
	var docs []bson.Raw
	for i := range 200 {
		docs = append(docs, mkDoc(t, bson.D{{Key: "t", Value: dateMS(now + int64(i))}, {Key: "m", Value: i % 7}, {Key: "v", Value: i}}))
	}
	e.insert(c, docs...)
	dropped := false
	testHook = func(point string, hc *Collection) {
		if point != "seal:read" || hc != c || dropped {
			return
		}
		dropped = true
		unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.id, true)})
		defer unlock()
		if err := e.ts.DropCollection(c.Coll, e.dropFunc(c.Coll)); err != nil {
			t.Errorf("DropCollection: %v", err)
		}
	}
	defer func() { testHook = nil }()
	if _, err := e.ts.Seal(c.Coll, true); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !dropped {
		t.Fatal("the hook never ran")
	}
	lo, hi := layout.TSCollBounds(c.id)
	if n := e.tsKeys(lo, hi); n != 0 {
		t.Errorf("%d ts keys left after the drop", n)
	}
	if _, err := e.ts.Collection(c.Coll); err == nil {
		t.Error("Collection of a dropped collection succeeded")
	}
	e.reopen()
	if n := e.tsKeys(lo, hi); n != 0 {
		t.Errorf("%d ts keys after reopen", n)
	}
}

// TestOpenDeletesOrphans: ts keys of a coll_id the catalog does not have
// (a crash between a pgheap drop's catalog commit and its sub-range
// deletes) go at the next Open.
func TestOpenDeletesOrphans(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	e.mustAdd("k", e.nowMS(), 1)
	const orphan = 900_000
	txn := e.st.Begin()
	for i := range 10 {
		txn.Put(store.CFTS, layout.TSEntityKey(nil, orphan, uint64(i)), []byte{1})
		txn.Put(store.CFTS, layout.TSHeadKey(nil, orphan, 0, 0, int64(i), 1, 1, 0), []byte{0, 0})
	}
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	lo, hi := layout.TSCollBounds(orphan)
	if n := e.tsKeys(lo, hi); n != 0 {
		t.Errorf("%d orphan keys survived Open", n)
	}
	c = e.redis()
	if got := e.series(c, e.key("k"), minTime, maxTime); len(got) != 1 {
		t.Errorf("live data lost: %v", got)
	}
}
