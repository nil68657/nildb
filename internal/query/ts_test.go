package query

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// tsEnv is a store, catalog, time-series store and query engine in a
// temporary directory, on the engine NILDB_TEST_ENGINE names, with an
// adjustable clock and the background time-series jobs asleep.
type tsEnv struct {
	t     testing.TB
	clock *config.OffsetClock
	cfg   *config.Config
	st    *store.Store
	cat   *catalog.Catalog
	ts    *tsstore.Store
	q     *Engine
}

func newTSEnv(t testing.TB) *tsEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("opens a store")
	}
	clock := &config.OffsetClock{}
	cfg := config.Default()
	cfg.Clock = clock
	cfg.TSSealInterval = 24 * time.Hour
	cfg.TSRetentionInterval = 24 * time.Hour
	cfg.TSSweepInterval = 24 * time.Hour
	st, err := store.Open(store.Config{
		Dir:                 t.TempDir(),
		Engine:              store.TestEngine(),
		BlockCacheBytes:     8 << 20,
		AnalyticsCacheBytes: 4 << 20,
		// The ts family has four 32 MiB memtables; a smaller budget
		// stalls RocksDB writers on large batches (W3.1).
		WriteBufferBytes: 160 << 20,
		Fsync:            store.FsyncNo,
		Clock:            clock.Now,
	})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	cat, err := catalog.Open(st)
	if err != nil {
		st.Close()
		t.Fatalf("catalog.Open: %v", err)
	}
	ts, err := tsstore.Open(st, cat, &cfg)
	if err != nil {
		st.Close()
		t.Fatalf("tsstore.Open: %v", err)
	}
	q := New(st, &cfg)
	q.AttachTimeSeries(ts)
	e := &tsEnv{t: t, clock: clock, cfg: &cfg, st: st, cat: cat, ts: ts, q: q}
	t.Cleanup(func() {
		q.Close()
		ts.Close()
		st.Close()
	})
	return e
}

func (e *tsEnv) nowMS() int64 { return e.clock.Now().UnixMilli() }

// run executes one write command as the server does: locks, one WriteCtx,
// commit, after-commit hooks.
func (e *tsEnv) run(locks []store.LockKey, fn func(w *tsstore.WriteCtx) error) {
	e.t.Helper()
	unlock := e.st.Lock(locks)
	defer unlock()
	state := command.NewTxnState()
	now := e.clock.Now()
	w := &tsstore.WriteCtx{Txn: e.st.Begin(), Reader: e.st, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
	if err := fn(w); err != nil {
		w.Txn.Discard()
		e.t.Fatalf("write: %v", err)
	}
	if err := w.Txn.Commit(); err != nil {
		e.t.Fatalf("Commit: %v", err)
	}
	state.RunAfterCommit()
}

// coll creates a time-series collection.
func (e *tsEnv) coll(ns string, o catalog.TimeSeriesOptions) (*catalog.Collection, *tsstore.Collection) {
	e.t.Helper()
	coll, err := e.cat.CreateTimeSeries(ns, o)
	if err != nil {
		e.t.Fatalf("CreateTimeSeries(%s): %v", ns, err)
	}
	c, err := e.ts.Collection(coll)
	if err != nil {
		e.t.Fatal(err)
	}
	return coll, c
}

// insert runs DOC.INSERT of docs.
func (e *tsEnv) insert(c *tsstore.Collection, docs ...bson.Raw) {
	e.t.Helper()
	locks := append([]store.LockKey{catalog.CollLock(c.Coll.ID, false)}, c.LockKeys(docs)...)
	e.run(locks, func(w *tsstore.WriteCtx) error {
		if _, errs := c.Insert(w, docs, true); len(errs) > 0 {
			return fmt.Errorf("Insert: %+v", errs)
		}
		return nil
	})
}

// deleteMeta writes delete markers over [from, to] for the entities whose
// meta value has host h, as DOC.DELETE does.
func (e *tsEnv) deleteMeta(c *tsstore.Collection, metaField, host string, from, to int64) {
	e.t.Helper()
	e.run([]store.LockKey{catalog.CollLock(c.Coll.ID, true)}, func(w *tsstore.WriteCtx) error {
		v, err := c.NewView(nil, tsstore.ReadOpts{})
		if err != nil {
			return err
		}
		ents, err := v.Entities()
		v.Close()
		if err != nil {
			return err
		}
		for _, ent := range ents {
			if ent.Meta.Type != bson.TypeEmbeddedDocument {
				continue
			}
			if hv, err := bson.Raw(ent.Meta.Value).LookupErr("host"); err != nil || hv.StringValue() != host {
				continue
			}
			if _, err := c.DeleteRange(w, ent, from, to); err != nil {
				return err
			}
		}
		return nil
	})
}

// redisKey creates TS.* key k in db 0 with labels.
func (e *tsEnv) redisKey(k string, a tsstore.Attrs) *tsstore.Entity {
	e.t.Helper()
	c := e.redis()
	var ent *tsstore.Entity
	e.run(e.keyLocks(c, k), func(w *tsstore.WriteCtx) error {
		var err error
		ent, err = c.CreateKey(w, 0, []byte(k), a)
		return err
	})
	return ent
}

func (e *tsEnv) redis() *tsstore.Collection {
	e.t.Helper()
	c, err := e.ts.Redis(0)
	if err != nil {
		e.t.Fatal(err)
	}
	return c
}

func (e *tsEnv) keyLocks(c *tsstore.Collection, keys ...string) []store.LockKey {
	ls := []store.LockKey{catalog.CollLock(c.Coll.ID, false)}
	for _, k := range keys {
		ls = append(ls, store.LockKey{Kind: store.LockRedis, NS: 0, Key: []byte(k)})
	}
	return ls
}

// add runs TS.MADD on key k: one command for every sample.
func (e *tsEnv) add(k string, samples ...[2]float64) {
	e.t.Helper()
	c := e.redis()
	e.run(e.keyLocks(c, k), func(w *tsstore.WriteCtx) error {
		ent, ok, err := c.Key(w.Reader, 0, []byte(k), w.Now.UnixMilli())
		if err != nil || !ok {
			return fmt.Errorf("Key(%s): %v %v", k, ok, err)
		}
		for _, s := range samples {
			if _, err := c.AddSample(w, ent, int64(s[0]), s[1], 0); err != nil {
				return err
			}
		}
		return nil
	})
}

// seal seals every window of coll with head rows.
func (e *tsEnv) seal(coll *catalog.Collection) {
	e.t.Helper()
	if _, err := e.ts.Seal(coll, true); err != nil {
		e.t.Fatalf("Seal: %v", err)
	}
}

// aggregate plans and runs pipeline.
func (e *tsEnv) aggregate(coll *catalog.Collection, pipeline string, o Options) (*Plan, []bson.Raw, error) {
	e.t.Helper()
	p, err := e.q.PlanPipeline(coll, pipe(e.t, pipeline), o)
	if err != nil {
		return nil, nil, err
	}
	run, err := p.Start()
	if err != nil {
		return p, nil, err
	}
	defer run.Close()
	run.x.startBatch()
	var out []bson.Raw
	for {
		r, ok, err := run.root.Next()
		if err != nil {
			return p, nil, err
		}
		if !ok {
			return p, out, nil
		}
		out = append(out, r.Doc)
	}
}

func (e *tsEnv) mustAgg(coll *catalog.Collection, pipeline string, o Options) []bson.Raw {
	e.t.Helper()
	_, docs, err := e.aggregate(coll, pipeline, o)
	if err != nil {
		e.t.Fatalf("aggregate %s: %v", pipeline, err)
	}
	return docs
}

// rows runs a find and returns its rows, Row.ID included.
func (e *tsEnv) rows(coll *catalog.Collection, f Find, o Options) []Row {
	e.t.Helper()
	p, err := e.q.PlanFind(coll, f, o)
	if err != nil {
		e.t.Fatalf("PlanFind: %v", err)
	}
	run, err := p.Start()
	if err != nil {
		e.t.Fatal(err)
	}
	defer run.Close()
	run.x.startBatch()
	var out []Row
	for {
		r, ok, err := run.root.Next()
		if err != nil {
			e.t.Fatalf("Next: %v", err)
		}
		if !ok {
			return out
		}
		out = append(out, r)
	}
}

// rowsPlain is Options that turns every time-series rewrite off, so a
// pipeline runs on unpacked rows.
var rowsPlain = Options{disable: rewriteTSBlock | rewriteTSHeaders | rewriteTSLastpoint}

// noHeaders turns header answers off.
var noHeaders = Options{disable: rewriteTSHeaders}

func mkTS(t testing.TB, d bson.D) bson.Raw { return mustMarshal(t, d) }

// tsBase is 2026-01-05T00:00:00Z, a Monday.
const tsBase int64 = 1767571200000

func sensorOpts() catalog.TimeSeriesOptions {
	return catalog.TimeSeriesOptions{TimeField: "t", MetaField: "tags"}
}

func sensorDoc(t testing.TB, ms int64, host string, v float64) bson.Raw {
	return mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(ms)}, {Key: "tags", Value: bson.D{{Key: "host", Value: host}}}, {Key: "v", Value: v}})
}

// sameDocs compares results: equal field names and types, doubles within
// 1e-12 relative (NaN equal to NaN), everything else byte for byte.
func sameDocs(t testing.TB, what string, got, want []bson.Raw) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d docs, want %d\ngot  %v\nwant %v", what, len(got), len(want), head(ejsonList(got)), head(ejsonList(want)))
	}
	for i := range got {
		if msg := diffDoc(got[i], want[i]); msg != "" {
			t.Fatalf("%s: doc %d differs (%s)\ngot  %s\nwant %s", what, i, msg, ejsonOf(got[i]), ejsonOf(want[i]))
		}
	}
}

func diffDoc(a, b []byte) string {
	ia, ib := iterDoc(a), iterDoc(b)
	for {
		ea, oka := ia.next()
		eb, okb := ib.next()
		if oka != okb {
			return "field count"
		}
		if !oka {
			return ""
		}
		if !bytes.Equal(ea.name, eb.name) {
			return fmt.Sprintf("name %q vs %q", ea.name, eb.name)
		}
		if msg := diffValue(ea.value(), eb.value()); msg != "" {
			return string(ea.name) + ": " + msg
		}
	}
}

func diffValue(a, b bson.RawValue) string {
	if a.Type != b.Type {
		return fmt.Sprintf("type %v vs %v", a.Type, b.Type)
	}
	switch a.Type {
	case bson.TypeDouble:
		x, y := a.Double(), b.Double()
		switch {
		case math.IsNaN(x) && math.IsNaN(y), x == y:
			return ""
		case math.Abs(x-y) <= 1e-12*math.Max(math.Abs(x), math.Abs(y)):
			return ""
		}
		return fmt.Sprintf("%v vs %v", x, y)
	case bson.TypeEmbeddedDocument, bson.TypeArray:
		return diffDoc(a.Value, b.Value)
	}
	if !bytes.Equal(a.Value, b.Value) {
		return "value"
	}
	return ""
}

// explainMap returns what EXPLAIN shows of a time-series plan.
func explainMap(p *Plan) map[string]string {
	w := fmt.Sprint(p.Workers)
	if p.why != "" {
		w += " (" + p.why + ")"
	}
	return map[string]string{"plan": p.Source, "executor": p.Executor, "workers": w, "bounds": strings.Join(p.Bounds, "; ")}
}

func TestTSFindRowShapeOrderAndIDs(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.m", sensorOpts())
	// Two entities, two windows, two partitions (day 0 and day 1).
	var docs []bson.Raw
	for _, h := range []string{"b", "a"} {
		for _, ms := range []int64{tsBase + 10, tsBase + 3_600_000 + 5, tsBase + 86_400_000 + 7} {
			docs = append(docs, mkTS(t, bson.D{{Key: "v", Value: int32(len(h))}, {Key: "t", Value: bson.DateTime(ms)}, {Key: "tags", Value: bson.D{{Key: "z", Value: 1}, {Key: "host", Value: h}}}}))
		}
	}
	docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase + 20)}, {Key: "w", Value: "x"}}))
	e.insert(c, docs...)
	check := func(stage string) []Row {
		rows := e.rows(coll, Find{}, Options{})
		if len(rows) != len(docs) {
			t.Fatalf("%s: %d rows, want %d", stage, len(rows), len(docs))
		}
		// The meta value reads back with sorted fields (P10); a document
		// without a meta field reads back without one; time comes first.
		first := ejsonOf(rows[0].Doc)
		if !strings.HasPrefix(first, `{"t":{"$date"`) {
			t.Errorf("%s: row 0 = %s", stage, first)
		}
		var keys []string
		for _, r := range rows {
			if len(r.ID) != rowIDLen {
				t.Fatalf("%s: Row.ID of %d bytes", stage, len(r.ID))
			}
			keys = append(keys, fmt.Sprintf("%x", r.ID[8:16]))
			if tags, err := r.Doc.LookupErr("tags"); err == nil {
				if s := ejsonOf(tags.Document()); s != `{"host":"`+tags.Document().Lookup("host").StringValue()+`","z":{"$numberInt":"1"}}` {
					t.Errorf("%s: meta %s not canonical", stage, s)
				}
			}
		}
		// Partition order first: every day-0 row before any day-1 row.
		var day []int64
		for _, r := range rows {
			day = append(day, r.Doc.Lookup("t").Time().UnixMilli()/86_400_000)
		}
		if !slices.IsSorted(day) {
			t.Errorf("%s: rows not in partition order: %v", stage, ejsonList(rowDocs(rows)))
		}
		again := e.rows(coll, Find{}, Options{})
		for i := range rows {
			if !bytes.Equal(rows[i].ID, again[i].ID) || !bytes.Equal(rows[i].Doc, again[i].Doc) {
				t.Fatalf("%s: row %d differs between two runs", stage, i)
			}
		}
		return rows
	}
	head := check("head")
	for _, r := range head {
		if bytes.Equal(r.ID[16:24], make([]byte, 8)) {
			t.Errorf("head row with cmdseq 0: %x", r.ID)
		}
	}
	e.seal(coll)
	sealed := check("sealed")
	for i, r := range sealed {
		if !bytes.Equal(r.ID[16:24], make([]byte, 8)) {
			t.Errorf("sealed row %d has cmdseq %x", i, r.ID[16:24])
		}
		if !bytes.Equal(r.Doc, head[i].Doc) {
			t.Errorf("row %d changed by the seal: %s vs %s", i, ejsonOf(r.Doc), ejsonOf(head[i].Doc))
		}
	}
}

func rowDocs(rows []Row) []bson.Raw {
	out := make([]bson.Raw, len(rows))
	for i, r := range rows {
		out[i] = r.Doc
	}
	return out
}

func TestTSRedisRowShape(t *testing.T) {
	e := newTSEnv(t)
	e.redisKey("k1", tsstore.Attrs{Dup: tsstore.DupLast, Labels: []tsstore.Label{{Name: []byte("region"), Value: []byte("eu")}, {Name: []byte("bin"), Value: []byte{0xff, 1}}}})
	e.add("k1", [2]float64{1000, 1.5}, [2]float64{2000, 2.5}, [2]float64{2000, 3.5})
	coll := e.redis().Coll
	for _, stage := range []string{"head", "sealed"} {
		rows := e.rows(coll, Find{Filter: ej(t, `{"meta.__key":"k1"}`)}, Options{})
		got := ejsonList(rowDocs(rows))
		want := []string{
			`{"time":{"$date":{"$numberLong":"1000"}},"value":{"$numberDouble":"1.5"},"meta":{"__key":"k1","region":"eu","bin":{"$binary":{"base64":"/wE=","subType":"00"}}}}`,
			`{"time":{"$date":{"$numberLong":"2000"}},"value":{"$numberDouble":"3.5"},"meta":{"__key":"k1","region":"eu","bin":{"$binary":{"base64":"/wE=","subType":"00"}}}}`,
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: rows\n%v\nwant\n%v", stage, got, want)
		}
		e.seal(coll)
	}
}

func TestTSEmptyInput(t *testing.T) {
	e := newTSEnv(t)
	o := sensorOpts()
	o.ExpireAfterSeconds = 3600
	coll, c := e.coll("db.ttl", o)
	empty, _ := e.coll("db.empty", sensorOpts())
	now := e.nowMS()
	e.insert(c, sensorDoc(t, now-1000, "a", 1), sensorDoc(t, now-2000, "b", 2))
	e.seal(coll)
	e.clock.Advance(2 * time.Hour) // the TTL clamp now hides both rows
	for _, cl := range []*catalog.Collection{coll, empty} {
		for _, o := range []Options{{}, noHeaders, rowsPlain, {Mode: Analytic}} {
			for _, p := range []string{`[{"$group":{"_id":null,"n":{"$sum":1}}}]`, `[{"$count":"n"}]`,
				`[{"$match":{"t":{"$gte":{"$date":"2020-01-01T00:00:00Z"}}}},{"$group":{"_id":null,"m":{"$max":"$v"}}}]`} {
				if docs := e.mustAgg(cl, p, o); len(docs) != 0 {
					t.Errorf("%s %s %+v: %v", cl.NS, p, o.disable, ejsonList(docs))
				}
			}
		}
		if n, err := e.q.Count(cl, nil, Options{}); err != nil || n != 0 {
			t.Errorf("Count(%s) = %d, %v", cl.NS, n, err)
		}
		if n, err := e.q.Count(cl, ej(t, `{"v":{"$gt":0}}`), Options{}); err != nil || n != 0 {
			t.Errorf("Count(%s, filter) = %d, %v", cl.NS, n, err)
		}
	}
}

func TestTSCountAndDistinct(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.cd", sensorOpts())
	var docs []bson.Raw
	for i := range 300 {
		docs = append(docs, sensorDoc(t, tsBase+int64(i)*60_000, []string{"a", "b", "c"}[i%3], float64(i)))
	}
	docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase)}, {Key: "v", Value: 1.0}}))
	docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase)}, {Key: "tags", Value: nil}, {Key: "v", Value: 1.0}}))
	e.insert(c, docs[:150]...)
	e.seal(coll)
	e.insert(c, docs[150:]...)
	for _, o := range []Options{{}, rowsPlain} {
		if n, err := e.q.Count(coll, nil, o); err != nil || n != 302 {
			t.Errorf("Count %v = %d, %v", o.disable, n, err)
		}
		if n, err := e.q.Count(coll, ej(t, `{"v":{"$gte":100},"tags.host":"a"}`), o); err != nil || n != 66 {
			t.Errorf("Count filtered %v = %d, %v", o.disable, n, err)
		}
		vals, err := e.q.Distinct(coll, "tags.host", nil, o)
		if err != nil || len(vals) != 3 || vals[0].StringValue() != "a" {
			t.Errorf("Distinct tags.host %v = %v, %v", o.disable, vals, err)
		}
		vals, err = e.q.Distinct(coll, "tags", nil, o)
		if err != nil || len(vals) != 4 || vals[0].Type != bson.TypeNull {
			t.Errorf("Distinct tags %v = %v, %v", o.disable, vals, err)
		}
		vals, err = e.q.Distinct(coll, "tags.host", ej(t, `{"v":{"$lt":2}}`), o)
		if err != nil || len(vals) != 2 {
			t.Errorf("Distinct with filter %v = %v, %v", o.disable, vals, err)
		}
	}
	e.deleteMeta(c, "tags", "b", tsBase, tsBase+86_400_000)
	if vals, err := e.q.Distinct(coll, "tags.host", nil, Options{}); err != nil || len(vals) != 2 {
		t.Errorf("Distinct after deleting b = %v, %v", vals, err)
	}
	if n, err := e.q.Count(coll, nil, Options{}); err != nil || n != 202 {
		t.Errorf("Count after delete = %d, %v", n, err)
	}
}

func TestTSFreshnessAndLeaseClamps(t *testing.T) {
	e := newTSEnv(t)
	o := sensorOpts()
	o.ExpireAfterSeconds = 3600
	coll, c := e.coll("db.fresh", o)
	now := e.nowMS()
	e.insert(c, sensorDoc(t, now-30*60_000, "a", 1))
	e.seal(coll)
	e.insert(c, sensorDoc(t, now-1000, "a", 2))
	lease, err := e.st.Lease("test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer e.st.Release(lease)
	at := Options{Mode: Analytic, Reader: e.st.At(lease), Now: lease.Created}
	count := func() int64 {
		docs := e.mustAgg(coll, `[{"$count":"n"}]`, at)
		if len(docs) == 0 {
			return 0
		}
		return int64(docs[0].Lookup("n").Int32())
	}
	// Freshness: the head row written just before the lease is counted.
	if n := count(); n != 2 {
		t.Fatalf("count at the lease = %d, want 2", n)
	}
	// TTL clamp at the lease's creation time: later rows and a later
	// clock change nothing.
	e.insert(c, sensorDoc(t, now+1000, "a", 3))
	e.clock.Advance(45 * time.Minute)
	if n := count(); n != 2 {
		t.Errorf("count at the lease after 45 min = %d, want 2", n)
	}
	if n, err := e.q.Count(coll, nil, Options{}); err != nil || n != 2 {
		t.Errorf("live count after 45 min = %d, %v; want 2 (the oldest row expired)", n, err)
	}
}

func TestTSRedisRetentionClampUnderLease(t *testing.T) {
	e := newTSEnv(t)
	ent := e.redisKey("r", tsstore.Attrs{Retention: 60_000, Dup: tsstore.DupLast})
	coll := e.redis().Coll
	var ss [][2]float64
	for i := range 60 {
		ss = append(ss, [2]float64{float64(tsBase + int64(i)*1000), float64(i)})
	}
	e.add("r", ss...)
	lease, err := e.st.Lease("test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer e.st.Release(lease)
	at := Options{Mode: Analytic, Reader: e.st.At(lease), Now: lease.Created}
	count := func() int32 {
		docs := e.mustAgg(coll, `[{"$match":{"meta.__key":"r"}},{"$count":"n"}]`, at)
		if len(docs) == 0 {
			return 0
		}
		return docs[0].Lookup("n").Int32()
	}
	if n := count(); n != 60 {
		t.Fatalf("count at the lease = %d, want 60", n)
	}
	// Ingest past twice the retention: the lease's count stays.
	ss = ss[:0]
	for i := 60; i < 200; i++ {
		ss = append(ss, [2]float64{float64(tsBase + int64(i)*1000), float64(i)})
	}
	e.add("r", ss...)
	if n := count(); n != 60 {
		t.Errorf("count at the lease after ingest = %d, want 60", n)
	}
	e.seal(coll)
	if n := count(); n != 60 {
		t.Errorf("count at the lease after a seal = %d, want 60", n)
	}
	// A raised RETENTION changes neither the record the lease sees nor
	// its answer.
	e.run(e.keyLocks(e.redis(), "r"), func(w *tsstore.WriteCtx) error {
		return e.redis().AlterKey(w, ent, tsstore.Attrs{Retention: 1_000_000}, tsstore.AlterRetention)
	})
	if n := count(); n != 60 {
		t.Errorf("count at the lease after TS.ALTER = %d, want 60", n)
	}
	// Live, the clamp is last - retention: 61 samples in [139 s, 199 s].
	if n, err := e.q.Count(coll, ej(t, `{"meta.__key":"r"}`), Options{}); err != nil || n != 61 {
		t.Errorf("live count = %d, %v; want 61", n, err)
	}
}

func TestTSPruning(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.prune", sensorOpts())
	var docs []bson.Raw
	for day := range 3 {
		for _, h := range []string{"a", "b", "c"} {
			for i := range 30 {
				docs = append(docs, sensorDoc(t, tsBase+int64(day)*86_400_000+int64(i)*60_000, h, float64(day*100+i)))
			}
		}
	}
	e.insert(c, docs...)
	e.seal(coll)
	cr := &countingReader{Reader: e.st}
	o := Options{Mode: Analytic, Reader: cr}
	run := func(p string) []bson.Raw {
		cr.reset()
		return e.mustAgg(coll, p, o)
	}
	// Meta predicates read the bodies of matching entities only.
	run(`[{"$match":{"tags.host":"b","v":{"$gte":0}}},{"$group":{"_id":null,"s":{"$sum":"$v"}}}]`)
	if len(cr.bodyEnts) != 1 {
		t.Errorf("meta filter read bodies of %d entities", len(cr.bodyEnts))
	}
	// A time range reads only the partitions it overlaps.
	run(`[{"$match":{"t":{"$gte":{"$date":"2026-01-06T00:00:00Z"},"$lt":{"$date":"2026-01-07T00:00:00Z"}},"v":{"$gte":0}}},{"$count":"n"}]`)
	if len(cr.parts) != 1 {
		t.Errorf("one day's range touched %d partitions: %v", len(cr.parts), cr.parts)
	}
	// Loose measurement predicates skip parts whose statistics rule them
	// out: v >= 200 is only in day 2.
	docsGot := run(`[{"$match":{"v":{"$gte":200}}},{"$count":"n"}]`)
	if len(cr.parts) != 1 || len(docsGot) != 1 || docsGot[0].Lookup("n").Int32() != 90 {
		t.Errorf("v >= 200 read bodies in %v, got %v", cr.parts, ejsonList(docsGot))
	}
	p, _, err := e.aggregate(coll, `[{"$match":{"tags.host":{"$in":["a","b"]},"t":{"$gte":{"$date":"2026-01-06T00:00:00Z"},"$lt":{"$date":"2026-01-07T00:00:00Z"}}}},{"$count":"n"}]`, Options{})
	if err != nil {
		t.Fatal(err)
	}
	ex := explainMap(p)
	if ex["plan"] != "timeseries" || !strings.Contains(ex["bounds"], "entities: 2 of 3") || !strings.Contains(ex["bounds"], "partitions: 1") ||
		!strings.Contains(ex["bounds"], "time: [2026-01-06T00:00:00.000Z, 2026-01-06T23:59:59.999Z]") {
		t.Errorf("EXPLAIN = %v", ex)
	}
}

// countingReader wraps a reader and records which chunk bodies it reads.
type countingReader struct {
	store.Reader
	bodies   int
	bodyEnts map[uint64]bool
	parts    map[int64]bool
}

func (r *countingReader) reset() {
	r.bodies, r.bodyEnts, r.parts = 0, map[uint64]bool{}, map[int64]bool{}
}

func (r *countingReader) Get(cf store.CF, key []byte) ([]byte, bool, error) {
	if cf == store.CFTS {
		if _, p, kind, ent, _, _, ok := layout.SplitTSChunkKey(key); ok && kind == layout.ChunkBody {
			r.bodies++
			if r.bodyEnts == nil {
				r.reset()
			}
			r.bodyEnts[ent], r.parts[p] = true, true
		}
	}
	return r.Reader.Get(cf, key)
}

func TestTSLastpointEqualsRows(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.lp", sensorOpts())
	var docs []bson.Raw
	for i := range 400 {
		h := []string{"a", "b", "c", "d"}[i%4]
		d := bson.D{{Key: "t", Value: bson.DateTime(tsBase + int64(i/4)*600_000)}, {Key: "tags", Value: bson.D{{Key: "host", Value: h}, {Key: "dc", Value: []string{"x", "y"}[i%2]}}}, {Key: "v", Value: float64(i)}}
		if i%7 == 0 {
			d = append(d, bson.E{Key: "s", Value: "str"})
		}
		docs = append(docs, mkTS(t, d))
	}
	// Duplicate times: two rows of host a at its last time.
	docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase + 99*600_000)}, {Key: "tags", Value: bson.D{{Key: "host", Value: "a"}, {Key: "dc", Value: "x"}}}, {Key: "v", Value: -1.0}}))
	e.insert(c, docs[:300]...)
	e.seal(coll)
	e.insert(c, docs[300:]...)
	e.deleteMeta(c, "tags", "d", tsBase+90*600_000, tsBase+100*600_000)
	for _, p := range []string{
		`[{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","t":{"$first":"$t"},"v":{"$first":"$v"},"s":{"$first":"$s"},"dc":{"$first":"$tags.dc"}}}]`,
		`[{"$sort":{"t":-1}},{"$group":{"_id":{"dc":"$tags.dc"},"v":{"$first":"$v"},"t":{"$first":"$t"}}}]`,
		`[{"$sort":{"t":-1}},{"$group":{"_id":null,"v":{"$first":"$v"}}}]`,
		`[{"$match":{"t":{"$lt":{"$date":"2026-01-05T12:00:00Z"}}}},{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","v":{"$first":"$v"}}},{"$sort":{"_id":1}}]`,
	} {
		plan, got, err := e.aggregate(coll, p, Options{Mode: Analytic})
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if !slices.Contains(plan.Stages, "$group (lastpoint)") {
			t.Errorf("%s: stages %v", p, plan.Stages)
		}
		want := e.mustAgg(coll, p, rowsPlain)
		sameDocs(t, p, got, want)
		sameDocs(t, p+" (no headers)", e.mustAgg(coll, p, noHeaders), want)
	}
	e.seal(coll)
	p := `[{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","v":{"$first":"$v"},"t":{"$first":"$t"}}}]`
	sameDocs(t, "sealed", e.mustAgg(coll, p, Options{}), e.mustAgg(coll, p, rowsPlain))
}

func TestTSDocFindSortSkipLimitProject(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.f", sensorOpts())
	var docs []bson.Raw
	for i := range 50 {
		docs = append(docs, sensorDoc(t, tsBase+int64(i)*1000, []string{"a", "b"}[i%2], float64(i)))
	}
	e.insert(c, docs...)
	f := Find{Filter: ej(t, `{"v":{"$gte":10}}`), Sort: ej(t, `{"t":-1}`), Skip: 2, Limit: 3, Project: ej(t, `{"v":1,"_id":0}`)}
	got := ejsonList(rowDocs(e.rows(coll, f, Options{})))
	if want := []string{`{"v":{"$numberDouble":"47.0"}}`, `{"v":{"$numberDouble":"46.0"}}`, `{"v":{"$numberDouble":"45.0"}}`}; !slices.Equal(got, want) {
		t.Errorf("find = %v, want %v", got, want)
	}
	if _, err := e.q.PlanFind(coll, Find{Hint: "x"}, Options{}); err == nil {
		t.Error("HINT on a time-series collection planned")
	}
}

// constantSeries writes a TS.* key with one sample per ms over n ms.
func (e *tsEnv) constantSeries(k string, n int) {
	e.t.Helper()
	e.redisKey(k, tsstore.Attrs{Dup: tsstore.DupLast})
	for start := 0; start < n; start += 50_000 {
		var ss [][2]float64
		for i := start; i < min(start+50_000, n); i++ {
			ss = append(ss, [2]float64{float64(tsBase + int64(i)), 7})
		}
		e.add(k, ss...)
	}
}

func TestTSValueMatchOverConstantSeries(t *testing.T) {
	e := newTSEnv(t)
	n := 3 * tscodec.MaxPartRows * 4
	e.constantSeries("c", n)
	coll := e.redis().Coll
	e.seal(coll)
	var st Stats
	o := Options{Mode: Analytic, Stats: &st}
	p := `[{"$match":{"value":{"$gte":7}}},{"$project":{"value":1,"_id":0}},{"$skip":5},{"$limit":3}]`
	got := e.mustAgg(coll, p, o)
	if len(got) != 3 {
		t.Fatalf("got %v", ejsonList(got))
	}
	all := e.mustAgg(coll, `[{"$match":{"value":{"$gte":7}}},{"$count":"n"}]`, Options{})
	if len(all) != 1 || int(all[0].Lookup("n").Int32()) != n {
		t.Fatalf("count = %v, want %d", ejsonList(all), n)
	}
	sameDocs(t, "rows", e.mustAgg(coll, `[{"$match":{"value":{"$gt":6}}},{"$group":{"_id":null,"n":{"$sum":1},"s":{"$sum":"$value"}}}]`, Options{}),
		e.mustAgg(coll, `[{"$match":{"value":{"$gt":6}}},{"$group":{"_id":null,"n":{"$sum":1},"s":{"$sum":"$value"}}}]`, rowsPlain))
	runFlush(t, e, coll, p, o)
	// One part decodes to 4096 times and values, 64 KiB.
	if peak := st.LastMemPeak.Load(); peak < tscodec.MaxPartRows*16 {
		t.Errorf("LastMemPeak = %d, below one decoded part", peak)
	}
}

// runFlush runs pipeline through Run.Next, which flushes Stats.
func runFlush(t testing.TB, e *tsEnv, coll *catalog.Collection, pipeline string, o Options) []bson.Raw {
	t.Helper()
	p, err := e.q.PlanPipeline(coll, pipe(t, pipeline), o)
	if err != nil {
		t.Fatal(err)
	}
	run, err := p.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	docs, _, err := run.Next(-1, 0)
	if err != nil {
		t.Fatal(err)
	}
	return docs
}

// TestTSReadThroughTransaction reads inside EXEC: the transaction's own
// rows of an existing entity are visible through its reader, head rows
// first and parts second (design 5.1).
func TestTSReadThroughTransaction(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.txn", sensorOpts())
	e.insert(c, sensorDoc(t, tsBase, "a", 1), sensorDoc(t, tsBase+1000, "a", 2))
	e.seal(coll)
	unlock := e.st.Lock(append([]store.LockKey{catalog.CollLock(c.Coll.ID, false)}, c.LockKeys([]bson.Raw{sensorDoc(t, 0, "a", 0)})...))
	defer unlock()
	txn := e.st.BeginIndexed()
	defer txn.Discard()
	state := command.NewTxnState()
	now := e.clock.Now()
	w := &tsstore.WriteCtx{Txn: txn, Reader: txn, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
	if _, errs := c.Insert(w, []bson.Raw{sensorDoc(t, tsBase+500, "a", 9)}, true); len(errs) > 0 {
		t.Fatal(errs)
	}
	got := ejsonList(rowDocs(e.rows(coll, Find{Sort: ej(t, `{"t":1}`)}, Options{Reader: txn})))
	if len(got) != 3 || !strings.Contains(got[1], `"v":{"$numberDouble":"9.0"}`) {
		t.Errorf("rows through the transaction = %v", got)
	}
	if n, err := e.q.Count(coll, nil, Options{Reader: txn}); err != nil || n != 3 {
		t.Errorf("Count through the transaction = %d, %v", n, err)
	}
	if n, err := e.q.Count(coll, nil, Options{}); err != nil || n != 2 {
		t.Errorf("Count outside it = %d, %v", n, err)
	}
}

// TestTSRowScanSuspendResume reads a row plan in small batches with a
// suspend after each, as a cursor does, and moves it to a lease half way:
// the batches add up to one full read.
func TestTSRowScanSuspendResume(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.cur", sensorOpts())
	var docs []bson.Raw
	for i := range 1500 {
		docs = append(docs, sensorDoc(t, tsBase+int64(i)*97_000, []string{"a", "b", "c"}[i%3], float64(i)))
	}
	e.insert(c, docs[:900]...)
	e.seal(coll)
	e.insert(c, docs[900:]...)
	full := ejsonList(rowDocs(e.rows(coll, Find{Filter: ej(t, `{"v":{"$ne":3}}`)}, Options{})))
	if len(full) != 1499 {
		t.Fatalf("full read: %d rows", len(full))
	}
	p, err := e.q.PlanFind(coll, Find{Filter: ej(t, `{"v":{"$ne":3}}`)}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	run, err := p.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	var got []string
	for i := 0; ; i++ {
		batch, done, err := run.Next(37, 0)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ejsonList(batch)...)
		if done {
			break
		}
		run.Suspend()
		if i == 10 {
			lease, err := e.st.Lease("cursor", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			defer e.st.Release(lease)
			run.SetReader(e.st.At(lease))
		}
	}
	if !slices.Equal(got, full) {
		t.Fatalf("batched read: %d rows, full %d", len(got), len(full))
	}
}
