package tsstore

import (
	"bytes"
	"errors"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestDuplicatePolicies(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	for _, tc := range []struct {
		pol     DupPolicy
		want    float64
		wantErr error
	}{
		{DupBlock, 10, ErrDuplicate},
		{DupFirst, 10, nil},
		{DupLast, 3, nil},
		{DupMin, 3, nil},
		{DupMax, 10, nil},
		{DupSum, 13, nil},
	} {
		for _, sealed := range []bool{false, true} {
			key := tc.pol.String()
			if sealed {
				key += "-sealed"
			}
			e.create(key, Attrs{Dup: tc.pol})
			e.mustAdd(key, w, 10)
			e.mustAdd(key, w+1000, 20)
			if sealed {
				e.seal(c)
			}
			res, err := e.add(key, w, 3, 0)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s: err %v, want %v", key, err, tc.wantErr)
			}
			if err == nil && res.Stored != w {
				t.Errorf("%s: Stored %d, want %d", key, res.Stored, w)
			}
			got := e.series(c, e.key(key), w, w)
			if len(got) != 1 || got[0].v != tc.want {
				t.Errorf("%s: value %v, want %v", key, got, tc.want)
			}
		}
	}
	// ON_DUPLICATE overrides the key's policy.
	e.create("over", Attrs{Dup: DupBlock})
	e.mustAdd("over", w, 1)
	if _, err := e.add("over", w, 5, DupSum); err != nil {
		t.Fatal(err)
	}
	if got := e.series(c, e.key("over"), w, w); len(got) != 1 || got[0].v != 6 {
		t.Errorf("ON_DUPLICATE SUM gave %v", got)
	}
	// An out-of-order sample at a new timestamp is no duplicate, even under
	// BLOCK; one in the same TS.MADD as an earlier slot is.
	e.create("ooo", Attrs{Dup: DupBlock})
	e.mustAdd("ooo", w+5000, 1)
	if _, err := e.add("ooo", w+1000, 2, 0); err != nil {
		t.Fatalf("out of order: %v", err)
	}
	err := e.run(keyLocks(c, "ooo"), func(wc *WriteCtx) error {
		ent, _, _ := c.Key(wc.Reader, 0, []byte("ooo"), wc.Now.UnixMilli())
		if _, err := c.AddSample(wc, ent, w+9000, 1, 0); err != nil {
			return err
		}
		_, err := c.AddSample(wc, ent, w+9000, 2, 0)
		return err
	})
	if !errors.Is(err, ErrDuplicate) {
		t.Fatalf("second slot of one command: %v", err)
	}
}

func TestIgnoreAndRetention(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	e.create("ig", Attrs{Dup: DupLast, IgnoreMaxTime: 1000, IgnoreMaxVal: 0.5})
	e.mustAdd("ig", w, 10)
	res, err := e.add("ig", w+500, 10.25, 0)
	if err != nil || !res.Ignored || res.Stored != w {
		t.Fatalf("IGNORE: %+v %v", res, err)
	}
	if res, _ := e.add("ig", w+2000, 10.25, 0); res.Ignored {
		t.Error("a sample past the time difference was ignored")
	}
	if res, _ := e.add("ig", w+2500, 20, 0); res.Ignored {
		t.Error("a sample past the value difference was ignored")
	}
	if got := e.series(c, e.key("ig"), minTime, maxTime); len(got) != 3 {
		t.Errorf("series %v", got)
	}

	e.create("ret", Attrs{Dup: DupLast, Retention: 10_000})
	e.mustAdd("ret", w+100_000, 1)
	if _, err := e.add("ret", w+89_000, 2, 0); !errors.Is(err, ErrRetention) {
		t.Fatalf("older than retention: %v", err)
	}
	if _, err := e.add("ret", w+90_000, 3, 0); err != nil {
		t.Fatalf("at the retention bound: %v", err)
	}
	ent := e.key("ret")
	e.mustAdd("ret", w+105_000, 4)
	v, _ := c.NewView(nil, ReadOpts{})
	if cl := v.Clamp(ent); cl != w+95_000 {
		t.Errorf("Clamp = %d, want %d", cl, w+95_000)
	}
	if got := readSamples(t, v, ent, minTime, maxTime); len(got) != 2 || got[0].ts != w+100_000 {
		t.Errorf("clamped series %v", got)
	}
	v.Close()

	// Raising RETENTION keeps a floor: what the old bound hid stays hidden.
	if err := e.run(keyLocks(c, "ret"), func(wc *WriteCtx) error {
		return c.AlterKey(wc, ent, Attrs{Retention: 0}, AlterRetention)
	}); err != nil {
		t.Fatal(err)
	}
	if f := ent.FloorMS(); f != w+95_000 {
		t.Fatalf("floor %d, want %d", f, w+95_000)
	}
	if got := e.series(c, ent, minTime, maxTime); len(got) != 2 {
		t.Errorf("after raising RETENTION %v", got)
	}
	if _, err := e.add("ret", w+94_000, 5, 0); !errors.Is(err, ErrRetention) {
		t.Errorf("below the floor: %v", err)
	}
}

func TestRenameKeepsDataAndDelGivesNewSeries(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	e.create("old", Attrs{Dup: DupLast, Labels: []Label{{Name: []byte("host"), Value: []byte("a")}}})
	for i := range 5 {
		e.mustAdd("old", w+int64(i)*1000, float64(i))
	}
	e.seal(c)
	e.mustAdd("old", w+10_000, 10)
	before := e.series(c, e.key("old"), minTime, maxTime)
	e.redisRename(0, "old", "new")
	if _, ok, _ := c.Key(e.st, 0, []byte("old"), e.nowMS()); ok {
		t.Fatal("the old name still resolves")
	}
	ent := e.key("new")
	if got := e.series(c, ent, minTime, maxTime); !samplesEqual(got, before) {
		t.Fatalf("after RENAME %v, want %v", got, before)
	}
	f, _ := ParseFilter([][]byte{[]byte("host=a")})
	refs, err := c.Query(e.st, 0, f, e.nowMS())
	if err != nil || len(refs) != 1 || string(refs[0].Key) != "new" {
		t.Fatalf("Query after RENAME: %v %v", refs, err)
	}

	e.redisDel(0, "new")
	if _, ok, _ := c.Key(e.st, 0, []byte("new"), e.nowMS()); ok {
		t.Fatal("DEL left the key")
	}
	e.mustAdd("new", w+20_000, 7)
	ent2 := e.key("new")
	if ent2.Version == ent.Version {
		t.Fatal("re-created key reuses the entity")
	}
	if got := e.series(c, ent2, minTime, maxTime); len(got) != 1 || got[0] != (sample{w + 20_000, 7}) {
		t.Fatalf("new series %v", got)
	}
	if refs, _ := c.Query(e.st, 0, f, e.nowMS()); len(refs) != 0 {
		t.Errorf("the dead key still matches: %v", refs)
	}
}

func TestCreateKeyRefusals(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	e.create("k", Attrs{})
	err := e.run(keyLocks(c, "k"), func(w *WriteCtx) error {
		_, err := c.CreateKey(w, 0, []byte("k"), Attrs{})
		return err
	})
	if !errors.Is(err, ErrKeyExists) {
		t.Errorf("second CreateKey: %v", err)
	}
	txn := e.st.Begin()
	txn.Put(store.CFMeta, layout.MetaKey(nil, 0, []byte("str")), layout.Meta{Type: layout.TString, Payload: []byte("x")}.Encode(nil))
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Key(e.st, 0, []byte("str"), e.nowMS()); !errors.Is(err, ErrNotTSKey) {
		t.Errorf("Key of a string: %v", err)
	}
	err = e.run(keyLocks(c, "str"), func(w *WriteCtx) error {
		_, err := c.CreateKey(w, 0, []byte("str"), Attrs{})
		return err
	})
	if !errors.Is(err, ErrNotTSKey) {
		t.Errorf("CreateKey over a string: %v", err)
	}
	// An expired key of another type is replaced.
	e.redisExpire(0, "str", e.nowMS()-1)
	e.create("str", Attrs{})
}

// TestReadYourWritesInExec runs MULTI; TS.ADD; TS.RANGE; TS.DEL; EXEC
// through one indexed transaction.
func TestReadYourWritesInExec(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	e.mustAdd("k", w, 1)
	unlock := e.st.Lock(keyLocks(c, "k"))
	defer unlock()
	state := command.NewTxnState()
	txn := e.st.BeginIndexed()
	now := e.clock.Now()
	ctx := func() *WriteCtx {
		return &WriteCtx{Txn: txn, Reader: txn, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
	}
	ent, ok, err := c.Key(txn, 0, []byte("k"), now.UnixMilli())
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err := c.AddSample(ctx(), ent, w+5, 5, 0); err != nil {
		t.Fatal(err)
	}
	v, err := c.NewView(txn, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if got := readSamples(t, v, ent, minTime, maxTime); len(got) != 2 || got[1] != (sample{w + 5, 5}) {
		t.Fatalf("read inside EXEC %v", got)
	}
	if cl := v.Clamp(ent); cl != minTime {
		t.Errorf("Clamp %d", cl)
	}
	nk, err := c.CreateKey(ctx(), 0, []byte("fresh"), Attrs{Dup: DupBlock})
	if err != nil {
		t.Fatal(err)
	}
	again, ok, err := c.Key(txn, 0, []byte("fresh"), now.UnixMilli())
	if err != nil || !ok || again != nk {
		t.Fatalf("a key created in the transaction resolves to %p (%v %v), want %p", again, ok, err, nk)
	}
	if _, err := c.AddSample(ctx(), nk, w, 1, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddSample(ctx(), nk, w, 2, 0); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate inside EXEC: %v", err)
	}
	if n, err := c.DeleteRange(ctx(), ent, w+5, w+5); err != nil || n != 1 {
		t.Fatalf("DeleteRange inside EXEC = %d, %v", n, err)
	}
	v.Close()
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	state.RunAfterCommit()
	if got := e.series(c, ent, minTime, maxTime); len(got) != 1 {
		t.Fatalf("after EXEC %v", got)
	}
	if ts, _, _ := ent.Last(); ts != w {
		t.Errorf("Last after the delete %d, want %d", ts, w)
	}
	if got := e.series(c, e.key("fresh"), minTime, maxTime); len(got) != 1 || got[0].v != 1 {
		t.Fatalf("fresh after EXEC %v", got)
	}
}

func TestInsertRefusals(t *testing.T) {
	e := newEnv(t)
	coll := e.collection("ins.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m", ExpireAfterSeconds: 3600})
	now := e.nowMS()
	docs := []bson.Raw{
		mkDoc(t, bson.D{{Key: "m", Value: "a"}, {Key: "v", Value: 1}}),
		mkDoc(t, bson.D{{Key: "t", Value: "noon"}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: bson.A{1}}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "$x", Value: 1}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "a.b", Value: 1}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "v", Value: 1}, {Key: "v", Value: 2}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now - 2*3600_000)}, {Key: "v", Value: 1}}), // past the TTL
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "_id", Value: 7}, {Key: "v", Value: 1}}),
	}
	var n int
	var errs []InsertError
	if err := e.run([]store.LockKey{catalog.CollLock(coll.id, false)}, func(w *WriteCtx) error {
		n, errs = coll.Insert(w, docs, false)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"'t' must be present and contain a valid BSON UTC datetime value",
		"'t' must be present and contain a valid BSON UTC datetime value",
		"'m' cannot be an array",
		"Document can't have $ prefixed field names: $x",
		"The dotted field 'a.b' in 'a.b' is not valid for storage.",
		"duplicate field name 'v'",
	}
	if n != 2 || len(errs) != len(want) {
		t.Fatalf("n = %d, errs = %+v", n, errs)
	}
	for i, er := range errs {
		if er.Index != i || er.Msg != want[i] {
			t.Errorf("error %d: %+v, want %q", i, er, want[i])
		}
	}
	if rows := e.headRows(coll); rows != 1 {
		t.Errorf("%d head rows, want 1 (the TTL-expired document is not written)", rows)
	}
	if id, ok := coll.Fields().ID("_id"); !ok || id == 0 {
		t.Error("a client _id is not an ordinary field")
	}
	big := mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "s", Value: string(bytes.Repeat([]byte("x"), maxMeasurement))}})
	if err := e.run([]store.LockKey{catalog.CollLock(coll.id, false)}, func(w *WriteCtx) error {
		n, errs = coll.Insert(w, []bson.Raw{big}, true)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if n != 0 || len(errs) != 1 || errs[0].Code != 2 {
		t.Errorf("a %d-byte measurement: n %d errs %+v", len(big), n, errs)
	}
}

func TestMetaCanonicalEntity(t *testing.T) {
	e := newEnv(t)
	coll := e.collection("canon.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	now := e.nowMS()
	e.insert(coll,
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: bson.D{{Key: "b", Value: 1}, {Key: "a", Value: bson.D{{Key: "y", Value: 1}, {Key: "x", Value: 2}}}}}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: bson.D{{Key: "a", Value: bson.D{{Key: "x", Value: 2}, {Key: "y", Value: 1}}}, {Key: "b", Value: 1}}}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: bson.D{{Key: "b", Value: int64(1)}}}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}}),
	)
	ents := coll.entities()
	if len(ents) != 3 {
		t.Fatalf("%d entities, want 3", len(ents))
	}
	want, _ := bson.Marshal(bson.D{{Key: "a", Value: bson.D{{Key: "x", Value: 2}, {Key: "y", Value: 1}}}, {Key: "b", Value: 1}})
	found := false
	for _, ent := range ents {
		if bytes.Equal(ent.Meta.Value, want) {
			found = true
		}
	}
	if !found {
		t.Error("no entity holds the sorted meta value")
	}
	e.reopen()
	cc, _ := e.cat.Resolve("canon.m")
	coll, _ = e.ts.Collection(cc)
	e.insert(coll, mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: bson.D{{Key: "b", Value: 1}, {Key: "a", Value: bson.D{{Key: "x", Value: 2}, {Key: "y", Value: 1}}}}}}))
	if n := len(coll.entities()); n != 3 {
		t.Errorf("after reopen %d entities", n)
	}
}
