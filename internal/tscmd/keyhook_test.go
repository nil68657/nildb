package tscmd

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/command"
	goredis "github.com/redis/go-redis/v9"
)

// The key hook keeps tsstore's name cache current across the generic
// Redis commands (design 4.4). Each case fills the cache with TS.GET
// first, so a stale mapping would show.
func TestKeyHookKeepsCacheCurrent(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	fill := func(t *testing.T, key string) {
		t.Helper()
		mustOK(t, c, "TS.ADD", key, 1, 1, "LABELS", "l", "x")
		mustOK(t, c, "TS.GET", key)
	}
	t.Run("DEL", func(t *testing.T) {
		fill(t, "k")
		if n := mustOK(t, c, "DEL", "k"); n != int64(1) {
			t.Fatalf("DEL %v", n)
		}
		mustErr(t, c, errNoKey, "TS.GET", "k")
		// The next TS.ADD creates a new, empty series.
		mustOK(t, c, "TS.ADD", "k", 5, 5)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "k", "-", "+")); !eqSamples(s, [][2]float64{{5, 5}}) {
			t.Fatalf("after DEL and TS.ADD %v", s)
		}
	})
	t.Run("UNLINK", func(t *testing.T) {
		fill(t, "u")
		mustOK(t, c, "UNLINK", "u")
		mustErr(t, c, errNoKey, "TS.GET", "u")
	})
	t.Run("RENAME", func(t *testing.T) {
		fill(t, "r1")
		mustErr(t, c, errNoKey, "TS.GET", "r2x") // a miss on the destination name
		mustOK(t, c, "TS.CREATE", "r2x")
		mustOK(t, c, "TS.GET", "r2x")
		mustOK(t, c, "RENAME", "r1", "r2x")
		mustErr(t, c, errNoKey, "TS.GET", "r1")
		g := mustOK(t, c, "TS.GET", "r2x").([]any)
		if g[0] != int64(1) {
			t.Fatalf("TS.GET after RENAME %v", g)
		}
		// The labels moved with the data.
		if keys := mustOK(t, c, "TS.QUERYINDEX", "l=x").([]any); !slices.Contains(keys, any("r2x")) || slices.Contains(keys, any("r1")) {
			t.Fatalf("TS.QUERYINDEX after RENAME %v", keys)
		}
	})
	t.Run("EXPIRE", func(t *testing.T) {
		fill(t, "e")
		mustOK(t, c, "PEXPIRE", "e", 50)
		env.Clock.Advance(time.Second)
		mustErr(t, c, errNoKey, "TS.GET", "e")
		fill(t, "p")
		mustOK(t, c, "PEXPIRE", "p", 50)
		mustOK(t, c, "PERSIST", "p")
		env.Clock.Advance(time.Second)
		mustOK(t, c, "TS.GET", "p")
	})
	t.Run("SET over the key", func(t *testing.T) {
		fill(t, "s")
		mustOK(t, c, "SET", "s", "v")
		mustErr(t, c, errNotTSKey, "TS.GET", "s")
		mustErr(t, c, errNotTSKey, "TS.ADD", "s", 2, 2)
		if v := mustOK(t, c, "GET", "s"); v != "v" {
			t.Fatalf("GET %v", v)
		}
	})
	t.Run("FLUSHDB and FLUSHALL", func(t *testing.T) {
		fill(t, "f")
		mustOK(t, c, "FLUSHDB")
		mustErr(t, c, errNoKey, "TS.GET", "f")
		fill(t, "f")
		mustOK(t, c, "FLUSHALL")
		mustErr(t, c, errNoKey, "TS.GET", "f")
		mustOK(t, c, "TS.ADD", "f", 9, 9)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "f", "-", "+")); !eqSamples(s, [][2]float64{{9, 9}}) {
			t.Fatalf("after FLUSHALL %v", s)
		}
	})
}

// A TS.GET loop racing DEL never leaves a cached mapping once DEL has
// replied: the TS.ADD that follows creates a new series.
func TestKeyHookGetRacingDel(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	reader := env.Client(t, 2)
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			do(t, reader, "TS.GET", "k")
		}
	}()
	for i := range 200 {
		mustOK(t, c, "TS.ADD", "k", 1000+i, i)
		mustOK(t, c, "DEL", "k")
		mustOK(t, c, "TS.ADD", "k", 1, i)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "k", "-", "+")); !eqSamples(s, [][2]float64{{1, float64(i)}}) {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("round %d: the new series holds %v", i, s)
		}
		mustOK(t, c, "DEL", "k")
	}
	stop.Store(true)
	wg.Wait()
}

func TestKeyHookUnit(t *testing.T) {
	env := spawn(t, nil)
	hook := KeyHook(env.ts)
	// No Ctx state: invalidation only, nothing queued.
	hook(&command.Ctx{DB: 0}, 0, []byte("x"))
	hook(&command.Ctx{DB: 0}, 0, nil)
	// A database with no TS.* collection returns before touching the
	// overlay.
	st := command.NewTxnState()
	c := &command.Ctx{DB: 3, State: st}
	hook(c, 3, []byte("k"))
	if _, ok := stateOverlay(c); ok {
		t.Fatal("a database without TS.* keys recorded the key")
	}
	// Once <db>.__ts exists the key is recorded and invalidated again
	// after the commit.
	cl := env.Client(t, 2)
	mustOK(t, cl, "TS.CREATE", "k")
	c = &command.Ctx{DB: 0, State: st}
	hook(c, 0, []byte("k"))
	if !hookSaw(c, 0, []byte("k")) {
		t.Fatal("the hook did not record the key")
	}
	if hookSaw(c, 0, []byte("other")) {
		t.Fatal("hookSaw reports a key the hook never saw")
	}
	ran := 0
	st.AfterCommit(func() { ran++ })
	st.RunAfterCommit()
	if ran != 1 {
		t.Fatal("after-commit queue did not run")
	}
	// A flush queues an after-commit invalidation of the database.
	st2 := command.NewTxnState()
	hook(&command.Ctx{DB: 0, State: st2}, 255, nil)
	st2.RunAfterCommit()
}

// Lead decision 4: SCAN TYPE compares type names ignoring ASCII case on
// both sides, so TSDB-TYPE matches a time-series key.
func TestScanTypeTSDB(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "ts1")
		mustOK(t, c, "TS.ADD", "ts2", 1, 1)
		mustOK(t, c, "SET", "str", "v")
		mustOK(t, c, "HSET", "h", "f", "v")
		if v := mustOK(t, c, "TYPE", "ts1"); v != "TSDB-TYPE" {
			t.Fatalf("TYPE %v", v)
		}
		for _, name := range []string{"TSDB-TYPE", "tsdb-type", "Tsdb-Type"} {
			r := mustOK(t, c, "SCAN", 0, "TYPE", name, "COUNT", 100).([]any)
			var keys []string
			for _, k := range r[1].([]any) {
				keys = append(keys, k.(string))
			}
			slices.Sort(keys)
			if r[0] != "0" || !slices.Equal(keys, []string{"ts1", "ts2"}) {
				t.Fatalf("SCAN 0 TYPE %s: %v", name, r)
			}
		}
		// The lowercase names keep working, and ignore case too.
		for _, name := range []string{"string", "STRING"} {
			r := mustOK(t, c, "SCAN", 0, "TYPE", name, "COUNT", 100).([]any)
			if keys := r[1].([]any); len(keys) != 1 || keys[0] != "str" {
				t.Fatalf("SCAN 0 TYPE %s: %v", name, r)
			}
		}
		// Redis commands on a time-series key keep their codes.
		mustErr(t, c, "WRONGTYPE Operation against a key holding the wrong kind of value", "GET", "ts1")
		mustErr(t, c, "ERR MOVE is not supported for time series keys", "MOVE", "ts1", 1)
	})
}
