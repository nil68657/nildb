package redis

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/testutil"
)

// hookLog records key-hook calls and the after-commit work each call
// queues.
type hookLog struct {
	mu sync.Mutex
	ev []string
}

func (l *hookLog) add(s string) {
	l.mu.Lock()
	l.ev = append(l.ev, s)
	l.mu.Unlock()
}

func (l *hookLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	ev := l.ev
	l.ev = nil
	return ev
}

// hook returns a key hook that logs "db:key" (key "<nil>" for a flush),
// fails the call if c.State is nil, and queues an after-commit entry
// "after db:key". For a flush it also logs whether probe, a meta key the
// test wrote, was already gone when the hook ran.
func (l *hookLog) hook(probe []byte) func(c *command.Ctx, db uint8, key []byte) {
	return func(c *command.Ctx, db uint8, key []byte) {
		name := string(key)
		if key == nil {
			name = "<nil>"
		}
		ev := fmt.Sprintf("%d:%s", db, name)
		if c.State == nil {
			l.add(ev + " without State")
			return
		}
		if key == nil {
			_, ok, err := c.Store.Get(store.CFMeta, probe)
			ev += fmt.Sprintf(" probe-gone=%v err=%v", !ok, err)
		}
		l.add(ev)
		c.State.AfterCommit(func() { l.add("after " + ev) })
	}
}

func spawnWithHook(t *testing.T, fn func(c *command.Ctx, db uint8, key []byte)) *testutil.Env {
	t.Helper()
	if testing.Short() {
		t.Skip("opens RocksDB")
	}
	return testutil.Spawn(t, nil, func(r *command.Registry, _ *testutil.Env) error {
		if fn == nil {
			return Register(r)
		}
		return Register(r, WithKeyHook(fn))
	})
}

func wantLog(t *testing.T, l *hookLog, want ...string) {
	t.Helper()
	if got := l.take(); !slices.Equal(got, want) {
		t.Errorf("key hook log\n got %q\nwant %q", got, want)
	}
}

// both returns the hook entry ev and the after-commit entry it queues.
func both(ev string) []string { return []string{ev, "after " + ev} }

func TestKeyHookCalls(t *testing.T) {
	l := &hookLog{}
	e := spawnWithHook(t, l.hook(layout.MetaKey(nil, 0, []byte("p"))))
	c := dial(t, e, 2)

	c.is(okr, "SET", "a", "1")
	wantLog(t, l, both("0:a")...)
	c.is(okr, "SET", "a", "2")
	wantLog(t, l, both("0:a")...)
	c.is(in(1), "EXPIRE", "a", "100")
	wantLog(t, l, both("0:a")...)
	c.is(in(1), "PERSIST", "a")
	wantLog(t, l, both("0:a")...)
	c.is(okr, "RENAME", "a", "b")
	wantLog(t, l, "0:b", "0:a", "after 0:b", "after 0:a")
	c.is(in(1), "DEL", "b")
	wantLog(t, l, both("0:b")...)
	c.is(okr, "SET", "u", "1")
	l.take()
	c.is(in(1), "UNLINK", "u")
	wantLog(t, l, both("0:u")...)
	c.is(in(1), "HSET", "h", "f", "v")
	wantLog(t, l, both("0:h")...)
	c.is(okr, "SET", "m", "1")
	l.take()
	c.is(in(1), "MOVE", "m", "3")
	wantLog(t, l, "3:m", "0:m", "after 3:m", "after 0:m")

	// Reads and writes that leave the metadata alone call nothing.
	c.is(c.null(), "GET", "m")
	c.is(in(0), "DEL", "missing")
	c.is(in(0), "EXPIRE", "missing", "10")
	wantLog(t, l)

	c.is(okr, "SET", "p", "1")
	l.take()
	c.is(okr, "FLUSHDB")
	wantLog(t, l, both("0:<nil> probe-gone=true err=<nil>")...)
	c.is(okr, "SET", "p", "1")
	l.take()
	c.is(okr, "FLUSHALL")
	wantLog(t, l, both("255:<nil> probe-gone=true err=<nil>")...)

	// Inside EXEC the hooks fire before the commit and the after-commit
	// work runs once EXEC has committed.
	c.is(okr, "MULTI")
	c.is(st("QUEUED"), "SET", "x", "1")
	c.is(st("QUEUED"), "DEL", "x")
	c.is(ar(okr, in(1)), "EXEC")
	wantLog(t, l, "0:x", "0:x", "after 0:x", "after 0:x")
}

// TestKeyHookBeforeCommit: the hook of a metadata write or delete runs
// before the commit, so the live store still shows the old state.
func TestKeyHookBeforeCommit(t *testing.T) {
	l := &hookLog{}
	e := spawnWithHook(t, func(c *command.Ctx, db uint8, key []byte) {
		_, ok, err := c.Store.Get(store.CFMeta, layout.MetaKey(nil, db, key))
		l.add(fmt.Sprintf("%s live=%v err=%v", key, ok, err))
	})
	c := dial(t, e, 2)
	c.is(okr, "SET", "k", "1")
	c.is(in(1), "DEL", "k")
	wantLog(t, l, "k live=false err=<nil>", "k live=true err=<nil>")
}

// TestKeyHookPerRegistry runs three servers in one binary: two with their
// own hooks and one without. Each hook sees only its own server.
func TestKeyHookPerRegistry(t *testing.T) {
	la, lc := &hookLog{}, &hookLog{}
	a := spawnWithHook(t, la.hook(nil))
	b := spawnWithHook(t, nil)
	c := spawnWithHook(t, lc.hook(nil))

	dial(t, b, 2).is(okr, "SET", "k", "1")
	dial(t, b, 2).is(okr, "FLUSHALL")
	wantLog(t, la)
	wantLog(t, lc)

	dial(t, a, 2).is(okr, "SET", "k", "1")
	wantLog(t, la, both("0:k")...)
	wantLog(t, lc)

	dial(t, c, 2).is(in(0), "DEL", "k")
	dial(t, c, 2).is(okr, "SET", "k", "1")
	wantLog(t, la)
	wantLog(t, lc, both("0:k")...)
}

// TestKeyHookWithoutState: a handler run with a hand-built Ctx, which has
// no State, calls no hook.
func TestKeyHookWithoutState(t *testing.T) {
	e := spawnWithHook(t, nil)
	called := false
	r := command.NewRegistry()
	if err := Register(r, WithKeyHook(func(*command.Ctx, uint8, []byte) { called = true })); err != nil {
		t.Fatal(err)
	}
	spec, rep := r.Resolve([][]byte{[]byte("set"), []byte("k"), []byte("v")})
	if rep != nil {
		t.Fatalf("resolve: %v", rep)
	}
	txn := e.Store.Begin()
	defer txn.Discard()
	c := &command.Ctx{Store: e.Store, Txn: txn, Now: time.Now(), Cfg: e.Cfg, Spec: spec}
	spec.Run(c, [][]byte{[]byte("set"), []byte("k"), []byte("v")})
	if txn.Len() == 0 {
		t.Fatal("SET wrote nothing")
	}
	if called {
		t.Error("the hook ran for a Ctx without State")
	}
}

// putTimeSeries writes the raw metadata and version-map entry of a TS.*
// key, as internal/tsstore will.
func putTimeSeries(t *testing.T, e *testutil.Env, db uint8, key string) uint64 {
	t.Helper()
	ver := e.Store.VersionGen().Next(time.Now())
	txn := e.Store.Begin()
	txn.Put(store.CFMeta, layout.MetaKey(nil, db, []byte(key)), layout.Meta{Type: layout.TTimeSeries, Version: ver}.Encode(nil))
	txn.Put(store.CFMeta, layout.VersionKey(nil, ver), layout.VersionEntry{DB: db, Key: []byte(key)}.Encode(nil))
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	return ver
}

// versionOwner returns the key the version map names for ver, or "" when
// the entry is gone.
func versionOwner(t *testing.T, e *testutil.Env, ver uint64) string {
	t.Helper()
	v, ok, err := e.Store.Get(store.CFMeta, layout.VersionKey(nil, ver))
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return ""
	}
	ve, err := layout.DecodeVersionEntry(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(ve.Key)
}

func TestTimeSeriesKeyInGenericCommands(t *testing.T) {
	l := &hookLog{}
	e := spawnWithHook(t, l.hook(layout.MetaKey(nil, 0, []byte("ts4"))))
	c := dial(t, e, 2)
	ver := putTimeSeries(t, e, 0, "ts")

	c.is(st("TSDB-TYPE"), "TYPE", "ts")
	c.is(in(1), "EXISTS", "ts")
	c.is(er("ERR MOVE is not supported for time series keys"), "MOVE", "ts", "1")
	c.is(st("TSDB-TYPE"), "TYPE", "ts")
	c.is(er("WRONGTYPE Operation against a key holding the wrong kind of value"), "GET", "ts")
	c.is(er("WRONGTYPE Operation against a key holding the wrong kind of value"), "HSET", "ts", "f", "v")
	wantLog(t, l)

	c.is(okr, "RENAME", "ts", "ts2")
	wantLog(t, l, "0:ts2", "0:ts", "after 0:ts2", "after 0:ts")
	c.is(st("TSDB-TYPE"), "TYPE", "ts2")
	c.is(st("none"), "TYPE", "ts")
	if owner := versionOwner(t, e, ver); owner != "ts2" {
		t.Errorf("after RENAME the version map names %q, want ts2", owner)
	}
	c.is(in(1), "EXPIRE", "ts2", "100")
	c.is(in(1), "PERSIST", "ts2")
	c.is(st("TSDB-TYPE"), "TYPE", "ts2")
	c.is(in(1), "DEL", "ts2")
	if owner := versionOwner(t, e, ver); owner != "" {
		t.Errorf("after DEL the version map still names %q", owner)
	}

	// SET over a time series replaces it and drops its version entry.
	ver = putTimeSeries(t, e, 0, "ts3")
	l.take()
	c.is(okr, "SET", "ts3", "x")
	wantLog(t, l, both("0:ts3")...)
	c.is(st("string"), "TYPE", "ts3")
	if owner := versionOwner(t, e, ver); owner != "" {
		t.Errorf("after SET the version map still names %q", owner)
	}

	// FLUSHDB finds the time series by its collection layout and drops
	// its version entry with the rest.
	ver = putTimeSeries(t, e, 0, "ts4")
	l.take()
	c.is(okr, "FLUSHDB")
	wantLog(t, l, both("0:<nil> probe-gone=true err=<nil>")...)
	if owner := versionOwner(t, e, ver); owner != "" {
		t.Errorf("after FLUSHDB the version map still names %q", owner)
	}
}
