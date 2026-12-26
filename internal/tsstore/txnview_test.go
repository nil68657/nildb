package tsstore

import (
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestTxnViewListsPendingEntities is lead decision 8 of the build plan: a
// view on a transaction's reader lists the entities that the same
// transaction created before it commits, and their rows, while a view
// outside the transaction and a second, uncommitted transaction's
// entities stay out. A DeleteRange through the transaction then deletes
// rows of the new entity.
func TestTxnViewListsPendingEntities(t *testing.T) {
	e := newEnv(t)
	c := e.collection("txn.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	base := c.Window(e.nowMS()) - c.spanMS
	row := func(meta string, ts int64, v int32) bson.Raw {
		return mkDoc(t, bson.D{{Key: "t", Value: dateMS(ts)}, {Key: "m", Value: meta}, {Key: "v", Value: v}})
	}
	e.insert(c, row("a", base, 1))

	fresh := []bson.Raw{row("b", base+1, 2), row("b", base+2, 3)}
	unlock := e.st.Lock(append([]store.LockKey{catalog.CollLock(c.id, false)}, c.LockKeys(fresh)...))
	defer unlock()
	state := command.NewTxnState()
	txn := e.st.BeginIndexed()
	now := e.clock.Now()
	wctx := func(txn store.Txn, state *command.TxnState) *WriteCtx {
		return &WriteCtx{Txn: txn, Reader: txn, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
	}
	if n, errs := c.Insert(wctx(txn, state), fresh, true); n != 2 || len(errs) > 0 {
		t.Fatalf("Insert in the transaction: %d, %+v", n, errs)
	}
	// A second transaction creates an entity of its own and never
	// commits; the first one's view must not list it.
	otherState := command.NewTxnState()
	other := e.st.BeginIndexed()
	if n, errs := c.Insert(wctx(other, otherState), []bson.Raw{row("z", base+3, 9)}, true); n != 1 || len(errs) > 0 {
		t.Fatalf("Insert in the other transaction: %d, %+v", n, errs)
	}
	defer other.Discard()

	metas := func(v *View) map[string]*Entity {
		t.Helper()
		ents, err := v.Entities()
		if err != nil {
			t.Fatal(err)
		}
		out := make(map[string]*Entity, len(ents))
		for i, ent := range ents {
			if i > 0 && ents[i-1].Version >= ent.Version {
				t.Errorf("entities out of version order: %d after %d", ent.Version, ents[i-1].Version)
			}
			out[ent.Meta.StringValue()] = ent
		}
		return out
	}
	rows := func(v *View, ent *Entity) int {
		t.Helper()
		n := 0
		if err := v.Series(ent, minTime, maxTime, false, []uint32{}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
			n += b.N
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}

	in, err := c.NewView(txn, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	got := metas(in)
	if len(got) != 2 || got["a"] == nil || got["b"] == nil {
		t.Fatalf("entities inside the transaction: %v, want a and b", got)
	}
	if n := rows(in, got["b"]); n != 2 {
		t.Errorf("rows of the new entity inside the transaction: %d, want 2", n)
	}
	if n := countRows(t, c, in); n != 3 {
		t.Errorf("rows inside the transaction: %d, want 3", n)
	}
	in.Close()

	out, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if got := metas(out); len(got) != 1 || got["a"] == nil {
		t.Errorf("entities outside the transaction: %v, want a alone", got)
	}
	out.Close()

	newEnt := got["b"]
	if n, err := c.DeleteRange(wctx(txn, state), newEnt, base+1, base+1); err != nil || n != 1 {
		t.Fatalf("DeleteRange of the new entity inside the transaction = %d, %v; want 1", n, err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	state.RunAfterCommit()

	after, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	defer after.Close()
	got = metas(after)
	if len(got) != 2 || got["b"] != newEnt {
		t.Fatalf("entities after the commit: %v, want a and the same b", got)
	}
	if n := rows(after, got["b"]); n != 1 {
		t.Errorf("rows of b after the commit: %d, want 1", n)
	}
}
