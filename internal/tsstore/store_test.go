package tsstore

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// env is one store, catalog and tsstore in a temporary directory, on the
// engine NILDB_TEST_ENGINE names, with an adjustable clock.
type env struct {
	t     testing.TB
	dir   string
	fsync string
	clock *config.OffsetClock
	cfg   *config.Config
	st    *store.Store
	cat   *catalog.Catalog
	ts    *Store
}

func storeConfig(dir, fsync string, clock *config.OffsetClock) store.Config {
	// The ts family has four 32 MiB memtables; a smaller write buffer
	// budget stalls RocksDB writers on large batches.
	wb := int64(160 << 20)
	return store.Config{
		Dir:                 dir,
		Engine:              store.TestEngine(),
		BlockCacheBytes:     8 << 20,
		AnalyticsCacheBytes: 4 << 20,
		WriteBufferBytes:    wb,
		Fsync:               fsync,
		Clock:               clock.Now,
	}
}

// quietConfig keeps the background jobs asleep: tests run them by hand.
func quietConfig(clock *config.OffsetClock) *config.Config {
	cfg := config.Default()
	cfg.Clock = clock
	cfg.TSSealInterval = 24 * time.Hour
	cfg.TSRetentionInterval = 24 * time.Hour
	cfg.TSSweepInterval = 24 * time.Hour
	return &cfg
}

func newEnv(t testing.TB) *env { t.Helper(); return newEnvCfg(t, nil) }

// newEnvCfg is newEnv with mut applied to the configuration first.
func newEnvCfg(t testing.TB, mut func(*config.Config)) *env {
	t.Helper()
	if testing.Short() {
		t.Skip("opens a store")
	}
	clock := &config.OffsetClock{}
	e := &env{t: t, dir: t.TempDir(), fsync: store.FsyncNo, clock: clock, cfg: quietConfig(clock)}
	if mut != nil {
		mut(e.cfg)
	}
	e.open()
	t.Cleanup(e.close)
	return e
}

func (e *env) open() {
	e.t.Helper()
	st, err := store.Open(storeConfig(e.dir, e.fsync, e.clock))
	if err != nil {
		e.t.Fatalf("store.Open: %v", err)
	}
	e.openOn(st)
}

func (e *env) openReadOnly() {
	e.t.Helper()
	st, err := store.OpenReadOnly(storeConfig(e.dir, e.fsync, e.clock))
	if err != nil {
		e.t.Fatalf("store.OpenReadOnly: %v", err)
	}
	e.openOn(st)
}

func (e *env) openOn(st *store.Store) {
	e.t.Helper()
	cat, err := catalog.Open(st)
	if err != nil {
		st.Close()
		e.t.Fatalf("catalog.Open: %v", err)
	}
	ts, err := Open(st, cat, e.cfg)
	if err != nil {
		st.Close()
		e.t.Fatalf("tsstore.Open: %v", err)
	}
	e.st, e.cat, e.ts = st, cat, ts
}

func (e *env) close() {
	if e.ts != nil {
		e.ts.Close()
		e.ts = nil
	}
	if e.st != nil {
		e.st.Close()
		e.st = nil
	}
}

func (e *env) reopen() {
	e.t.Helper()
	e.close()
	e.open()
}

// advance moves the clock forward.
func (e *env) advance(d time.Duration) { e.clock.Advance(d) }

func (e *env) nowMS() int64 { return e.clock.Now().UnixMilli() }

// run executes one command: it takes the locks, builds the WriteCtx, runs
// fn, commits and runs the after-commit hooks, as the server does.
func (e *env) run(locks []store.LockKey, fn func(w *WriteCtx) error) error {
	e.t.Helper()
	unlock := e.st.Lock(locks)
	defer unlock()
	state := command.NewTxnState()
	now := e.clock.Now()
	w := &WriteCtx{Txn: e.st.Begin(), Reader: e.st, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
	if err := fn(w); err != nil {
		w.Txn.Discard()
		return err
	}
	if err := w.Txn.Commit(); err != nil {
		return err
	}
	state.RunAfterCommit()
	return nil
}

// redis returns the hidden collection of db 0.
func (e *env) redis() *Collection {
	e.t.Helper()
	c, err := e.ts.Redis(0)
	if err != nil {
		e.t.Fatalf("Redis(0): %v", err)
	}
	return c
}

func keyLocks(c *Collection, keys ...string) []store.LockKey {
	ls := []store.LockKey{catalog.CollLock(c.id, false)}
	for _, k := range keys {
		ls = append(ls, store.LockKey{Kind: store.LockRedis, NS: 0, Key: []byte(k)})
	}
	return ls
}

// create runs TS.CREATE key with attributes a.
func (e *env) create(key string, a Attrs) *Entity {
	e.t.Helper()
	c := e.redis()
	var ent *Entity
	if err := e.run(keyLocks(c, key), func(w *WriteCtx) error {
		var err error
		ent, err = c.CreateKey(w, 0, []byte(key), a)
		return err
	}); err != nil {
		e.t.Fatalf("CreateKey(%q): %v", key, err)
	}
	return ent
}

// add runs TS.ADD key ts v, creating the key with policy LAST when it is
// missing, and returns the error AddSample gave.
func (e *env) add(key string, ts int64, v float64, onDup DupPolicy) (AddResult, error) {
	e.t.Helper()
	c := e.redis()
	var res AddResult
	err := e.run(keyLocks(c, key), func(w *WriteCtx) error {
		ent, ok, err := c.Key(w.Reader, 0, []byte(key), w.Now.UnixMilli())
		if err != nil {
			return err
		}
		if !ok {
			if ent, err = c.CreateKey(w, 0, []byte(key), Attrs{Dup: DupLast}); err != nil {
				return err
			}
		}
		res, err = c.AddSample(w, ent, ts, v, onDup)
		return err
	})
	return res, err
}

func (e *env) mustAdd(key string, ts int64, v float64) {
	e.t.Helper()
	if _, err := e.add(key, ts, v, 0); err != nil {
		e.t.Fatalf("add %s %d %v: %v", key, ts, v, err)
	}
}

// key resolves a TS.* key of db 0.
func (e *env) key(name string) *Entity {
	e.t.Helper()
	ent, ok, err := e.redis().Key(e.st, 0, []byte(name), e.nowMS())
	if err != nil || !ok {
		e.t.Fatalf("Key(%q) = %v, %v", name, ok, err)
	}
	return ent
}

// del deletes [from, to] of key (TS.DEL).
func (e *env) del(key string, from, to int64) int64 {
	e.t.Helper()
	c := e.redis()
	var n int64
	if err := e.run(keyLocks(c, key), func(w *WriteCtx) error {
		ent, ok, err := c.Key(w.Reader, 0, []byte(key), w.Now.UnixMilli())
		if err != nil || !ok {
			return err
		}
		n, err = c.DeleteRange(w, ent, from, to)
		return err
	}); err != nil {
		e.t.Fatalf("DeleteRange(%q): %v", key, err)
	}
	return n
}

// sample is one (time, value) pair.
type sample struct {
	ts int64
	v  float64
}

// series reads key's samples in [from, to] through a fresh OLTP view.
func (e *env) series(c *Collection, ent *Entity, from, to int64) []sample {
	e.t.Helper()
	v, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		e.t.Fatal(err)
	}
	defer v.Close()
	return readSamples(e.t, v, ent, from, to)
}

func readSamples(t testing.TB, v *View, ent *Entity, from, to int64) []sample {
	t.Helper()
	var out []sample
	if err := v.Series(ent, from, to, false, []uint32{valueField}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := range b.N {
			out = append(out, sample{b.Time[i], columnFloat(&b.Cols[0], i)})
		}
		return nil
	}); err != nil {
		t.Fatalf("Series: %v", err)
	}
	return out
}

// emulate Redis commands that tsstore sees only through its key hook.

func (e *env) redisDel(db uint8, key string) {
	e.t.Helper()
	unlock := e.st.Lock([]store.LockKey{{Kind: store.LockRedis, NS: uint32(db), Key: []byte(key)}})
	defer unlock()
	e.ts.InvalidateKey(db, []byte(key))
	txn := e.st.Begin()
	mk := layout.MetaKey(nil, db, []byte(key))
	if v, ok, err := e.st.Get(store.CFMeta, mk); err == nil && ok {
		if m, err := layout.DecodeMeta(v); err == nil && m.Type.IsCollection() {
			txn.Delete(store.CFMeta, layout.VersionKey(nil, m.Version))
		}
	}
	txn.Delete(store.CFMeta, mk)
	if err := txn.Commit(); err != nil {
		e.t.Error(err)
	}
	e.ts.InvalidateKey(db, []byte(key))
}

func (e *env) redisRename(db uint8, src, dst string) {
	e.t.Helper()
	unlock := e.st.Lock([]store.LockKey{{Kind: store.LockRedis, NS: uint32(db), Key: []byte(src)}, {Kind: store.LockRedis, NS: uint32(db), Key: []byte(dst)}})
	defer unlock()
	e.ts.InvalidateKey(db, []byte(dst))
	e.ts.InvalidateKey(db, []byte(src))
	v, ok, err := e.st.Get(store.CFMeta, layout.MetaKey(nil, db, []byte(src)))
	if err != nil {
		e.t.Error(err)
		return
	}
	if !ok {
		return // RENAME of a missing key replies an error and changes nothing
	}
	m, _ := layout.DecodeMeta(v)
	txn := e.st.Begin()
	txn.Delete(store.CFMeta, layout.MetaKey(nil, db, []byte(src)))
	txn.Put(store.CFMeta, layout.MetaKey(nil, db, []byte(dst)), v)
	txn.Put(store.CFMeta, layout.VersionKey(nil, m.Version), layout.VersionEntry{ExpireMS: m.ExpireMS, DB: db, Key: []byte(dst)}.Encode(nil))
	if err := txn.Commit(); err != nil {
		e.t.Error(err)
	}
	e.ts.InvalidateKey(db, []byte(dst))
	e.ts.InvalidateKey(db, []byte(src))
}

func (e *env) redisExpire(db uint8, key string, at int64) {
	e.t.Helper()
	e.ts.InvalidateKey(db, []byte(key))
	v, ok, err := e.st.Get(store.CFMeta, layout.MetaKey(nil, db, []byte(key)))
	if err != nil || !ok {
		e.t.Fatalf("expire: %v %v", ok, err)
	}
	m, _ := layout.DecodeMeta(v)
	m.ExpireMS = at
	txn := e.st.Begin()
	txn.Put(store.CFMeta, layout.MetaKey(nil, db, []byte(key)), m.Encode(nil))
	txn.Put(store.CFMeta, layout.VersionKey(nil, m.Version), layout.VersionEntry{ExpireMS: at, DB: db, Key: []byte(key)}.Encode(nil))
	if err := txn.Commit(); err != nil {
		e.t.Fatal(err)
	}
	e.ts.InvalidateKey(db, []byte(key))
}

// redisFlushDB deletes every key of db and its version-map entries.
func (e *env) redisFlushDB(db uint8) {
	e.t.Helper()
	var dels []store.PointDelete
	it := e.st.Iter(store.CFMeta, []byte{db}, []byte{db + 1}, store.IterOpts{})
	for it.SeekToFirst(); it.Valid(); it.Next() {
		dels = append(dels, store.PointDelete{CF: store.CFMeta, Key: slices.Clone(it.Key())})
		if m, err := layout.DecodeMeta(it.Value()); err == nil && m.Type.IsCollection() {
			dels = append(dels, store.PointDelete{CF: store.CFMeta, Key: layout.VersionKey(nil, m.Version)})
		}
	}
	it.Close()
	if err := e.st.DeleteRanges(nil, dels); err != nil {
		e.t.Fatal(err)
	}
	e.ts.InvalidateDB(db)
}

// tsKeys counts the ts keys in [lo, hi).
func (e *env) tsKeys(lo, hi []byte) int {
	e.t.Helper()
	it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	n := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		n++
	}
	if err := it.Err(); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// collection creates a time-series collection.
func (e *env) collection(ns string, o catalog.TimeSeriesOptions) *Collection {
	e.t.Helper()
	coll, err := e.cat.CreateTimeSeries(ns, o)
	if err != nil {
		e.t.Fatalf("CreateTimeSeries(%q): %v", ns, err)
	}
	c, err := e.ts.Collection(coll)
	if err != nil {
		e.t.Fatal(err)
	}
	return c
}

// insert runs DOC.INSERT of docs.
func (e *env) insert(c *Collection, docs ...bson.Raw) int {
	e.t.Helper()
	var n int
	if err := e.run(append([]store.LockKey{catalog.CollLock(c.id, false)}, c.LockKeys(docs)...), func(w *WriteCtx) error {
		var errs []InsertError
		n, errs = c.Insert(w, docs, true)
		if len(errs) > 0 {
			e.t.Fatalf("Insert: %+v", errs)
		}
		return nil
	}); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func mkDoc(t testing.TB, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func dateMS(ms int64) bson.DateTime { return bson.DateTime(ms) }

// seal runs a seal pass over c, open windows included.
func (e *env) seal(c *Collection) SealStats {
	e.t.Helper()
	st, err := e.ts.Seal(c.Coll, true)
	if err != nil {
		e.t.Fatalf("Seal: %v", err)
	}
	return st
}

// headRows counts c's head keys.
func (e *env) headRows(c *Collection) int {
	lo, hi := layout.TSHeadBounds(c.id)
	return e.tsKeys(lo, hi)
}

func u32(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }

var nan = math.NaN()

func TestOpenEmptyAndRedisCollection(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	if !c.redis || c.db != 0 || c.Coll.NS != "0.__ts" {
		t.Fatalf("Redis(0) = %+v", c.Coll)
	}
	if e.st.LayoutMarker() != layout.LayoutMarker2 {
		t.Errorf("layout marker %q after the first time-series collection", e.st.LayoutMarker())
	}
	c2, _ := e.ts.Redis(0)
	if c2 != c {
		t.Error("a second Redis(0) returned another collection")
	}
	if n, ok := c.Fields().ID("value"); !ok || n != valueField {
		t.Errorf("Fields().ID(value) = %d, %v", n, ok)
	}
}

func TestAddThenRead(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	base := e.nowMS()
	for i := range 10 {
		e.mustAdd("k", base+int64(i)*1000, float64(i))
	}
	ent := e.key("k")
	got := e.series(c, ent, minTime, maxTime)
	if len(got) != 10 || got[3] != (sample{base + 3000, 3}) {
		t.Fatalf("series = %v", got)
	}
	if ts, v, ok := ent.Last(); !ok || ts != base+9000 || v != 9 {
		t.Errorf("Last = %d %v %v", ts, v, ok)
	}
	st := e.seal(c)
	if st.Rows != 10 || st.Parts != 1 {
		t.Errorf("seal = %+v", st)
	}
	if got2 := e.series(c, ent, minTime, maxTime); !slices.Equal(got, got2) {
		t.Fatalf("after seal %v, before %v", got2, got)
	}
	if n := e.headRows(c); n != 0 {
		t.Errorf("%d head rows after the seal", n)
	}
	e.reopen()
	c = e.redis()
	ent = e.key("k")
	if got2 := e.series(c, ent, minTime, maxTime); !slices.Equal(got, got2) {
		t.Fatalf("after reopen %v, before %v", got2, got)
	}
	if ts, v, ok := ent.Last(); !ok || ts != base+9000 || v != 9 {
		t.Errorf("Last after reopen = %d %v %v", ts, v, ok)
	}
}
