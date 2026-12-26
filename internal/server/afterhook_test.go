package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/server"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/testutil"
)

// hookEnv is a server with the fake string commands and the HK.* commands
// below, which queue after-commit hooks that record what they saw.
type hookEnv struct {
	*testutil.Env
	mu     sync.Mutex
	events []string
	states []*command.TxnState

	// HK.BLOCK's hook closes started, waits for release, then sets
	// blockDone.
	started   chan struct{}
	release   chan struct{}
	blockDone atomic.Bool
}

func (h *hookEnv) record(ev string) {
	h.mu.Lock()
	h.events = append(h.events, ev)
	h.mu.Unlock()
}

// take returns the recorded events and forgets them.
func (h *hookEnv) take() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	ev := h.events
	h.events = nil
	return ev
}

type hookValueKey struct{}

func spawnHooks(t *testing.T) *hookEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("opens RocksDB")
	}
	h := &hookEnv{started: make(chan struct{}), release: make(chan struct{})}
	w, ro := command.Write, command.ReadOnly
	put := func(c *command.Ctx, key string) []byte {
		mk := layout.MetaKey(nil, c.DB, []byte(key))
		c.Txn.Put(store.CFMeta, mk, layout.Meta{Type: layout.TString, Payload: []byte("v")}.Encode(nil))
		return mk
	}
	specs := []command.Spec{
		// HK.WRITE key: writes key and queues three hooks, each of which
		// reports whether the write is visible in the live store.
		{Name: "hk.write", Arity: 2, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1, Run: func(c *command.Ctx, args [][]byte) resp.Reply {
			key := string(args[1])
			mk := put(c, key)
			for i := range 3 {
				c.State.AfterCommit(func() {
					_, ok, err := c.Store.Get(store.CFMeta, mk)
					h.record(fmt.Sprintf("%s%d committed=%v err=%v", key, i, ok, err))
				})
			}
			return resp.OK()
		}},
		// HK.READ: writes nothing and queues one hook.
		{Name: "hk.read", Arity: 1, Flags: ro, Run: func(c *command.Ctx, _ [][]byte) resp.Reply {
			c.State.AfterCommit(func() { h.record("read") })
			return resp.OK()
		}},
		// HK.FAIL key: a Put and then a Merge outside default, which makes
		// the commit fail.
		{Name: "hk.fail", Arity: 2, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1, Run: func(c *command.Ctx, args [][]byte) resp.Reply {
			mk := put(c, string(args[1]))
			c.Txn.Merge(store.CFMeta, mk, layout.AppendCount(nil, 1))
			c.State.AfterCommit(func() { h.record("fail") })
			return resp.OK()
		}},
		// HK.PANIC: queues a hook and panics.
		{Name: "hk.panic", Arity: 1, Flags: w, Run: func(c *command.Ctx, _ [][]byte) resp.Reply {
			c.State.AfterCommit(func() { h.record("panic") })
			panic("boom")
		}},
		// HK.HOOKPANIC key: writes key and queues a hook that panics.
		{Name: "hk.hookpanic", Arity: 2, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1, Run: func(c *command.Ctx, args [][]byte) resp.Reply {
			put(c, string(args[1]))
			c.State.AfterCommit(func() { panic("hook boom") })
			return resp.OK()
		}},
		// HK.BLOCK key: writes key; its hook blocks until the test
		// releases it.
		{Name: "hk.block", Arity: 2, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1, Run: func(c *command.Ctx, args [][]byte) resp.Reply {
			put(c, string(args[1]))
			c.State.AfterCommit(func() {
				close(h.started)
				<-h.release
				h.blockDone.Store(true)
			})
			return resp.OK()
		}},
		// HK.STATE: records c.State.
		{Name: "hk.state", Arity: 1, Flags: ro, Run: func(c *command.Ctx, _ [][]byte) resp.Reply {
			h.mu.Lock()
			h.states = append(h.states, c.State)
			h.mu.Unlock()
			return resp.OK()
		}},
		// HK.SETV value and HK.GETV pass a value through c.State.
		{Name: "hk.setv", Arity: 2, Flags: ro, Run: func(c *command.Ctx, args [][]byte) resp.Reply {
			c.State.SetValue(hookValueKey{}, string(args[1]))
			return resp.OK()
		}},
		{Name: "hk.getv", Arity: 1, Flags: ro, Run: func(c *command.Ctx, _ [][]byte) resp.Reply {
			if v, ok := c.State.Value(hookValueKey{}).(string); ok {
				return resp.Bulk([]byte(v))
			}
			return resp.Null()
		}},
	}
	h.Env = testutil.Spawn(t, nil, func(r *command.Registry, _ *testutil.Env) error {
		r.Register(server.FakeStringCommands()...)
		r.Register(specs...)
		return nil
	})
	return h
}

func wantEvents(t *testing.T, h *hookEnv, want ...string) {
	t.Helper()
	if got := h.take(); !slices.Equal(got, want) {
		t.Fatalf("hook events\n got %q\nwant %q", got, want)
	}
}

func TestAfterCommitOnceInOrder(t *testing.T) {
	h := spawnHooks(t)
	c := h.TCP(t)
	do(t, c, ok, "HK.WRITE", "a")
	wantEvents(t, h, "a0 committed=true err=<nil>", "a1 committed=true err=<nil>", "a2 committed=true err=<nil>")

	do(t, c, ok, "MULTI")
	do(t, c, queued, "HK.WRITE", "x")
	do(t, c, queued, "HK.WRITE", "y")
	do(t, c, "*2\r\n"+ok+ok, "EXEC")
	wantEvents(t, h,
		"x0 committed=true err=<nil>", "x1 committed=true err=<nil>", "x2 committed=true err=<nil>",
		"y0 committed=true err=<nil>", "y1 committed=true err=<nil>", "y2 committed=true err=<nil>")
}

func TestAfterCommitWithoutWrites(t *testing.T) {
	h := spawnHooks(t)
	c := h.TCP(t)
	do(t, c, ok, "HK.READ")
	wantEvents(t, h, "read")
	do(t, c, ok, "MULTI")
	do(t, c, queued, "HK.READ")
	do(t, c, queued, "HK.READ")
	do(t, c, "*2\r\n"+ok+ok, "EXEC")
	wantEvents(t, h, "read", "read")
}

func TestAfterCommitSkippedOnFailure(t *testing.T) {
	h := spawnHooks(t)
	log.SetOutput(io.Discard) // the panics log a stack
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	c := h.TCP(t)
	mergeErr := "store: Merge on meta: only default has a merge operator"

	t.Run("commit error", func(t *testing.T) {
		do(t, c, "-ERR "+mergeErr+"\r\n", "HK.FAIL", "k")
		wantEvents(t, h)
		do(t, c, ok, "MULTI")
		do(t, c, queued, "HK.WRITE", "a")
		do(t, c, queued, "HK.FAIL", "b")
		do(t, c, "-ERR EXEC commit failed: "+mergeErr+"\r\n", "EXEC")
		wantEvents(t, h)
	})
	t.Run("handler panic", func(t *testing.T) {
		do(t, c, "-ERR internal error in 'hk.panic': boom\r\n", "HK.PANIC")
		wantEvents(t, h)
		do(t, c, ok, "MULTI")
		do(t, c, queued, "HK.WRITE", "a")
		do(t, c, queued, "HK.PANIC")
		do(t, c, "-ERR internal error in 'hk.panic': boom\r\n", "EXEC")
		wantEvents(t, h)
	})
	t.Run("discarded EXEC", func(t *testing.T) {
		do(t, c, ok, "MULTI")
		do(t, c, queued, "HK.WRITE", "a")
		if got := string(c.Do("NOSUCH")); got[0] != '-' {
			t.Fatalf("unknown command replied %q", got)
		}
		do(t, c, "-EXECABORT Transaction discarded because of previous errors.\r\n", "EXEC")
		wantEvents(t, h)

		other := h.TCP(t)
		do(t, c, ok, "WATCH", "w")
		do(t, other, ok, "SET", "w", "1")
		do(t, c, ok, "MULTI")
		do(t, c, queued, "HK.WRITE", "a")
		do(t, c, nullArr, "EXEC")
		wantEvents(t, h)

		do(t, c, ok, "MULTI")
		do(t, c, queued, "HK.WRITE", "a")
		do(t, c, ok, "DISCARD")
		wantEvents(t, h)
	})
}

// TestHookPanicStillTouchesWatchers: a hook that panics after a commit
// gets the internal-error reply, and the watchers of the committed key
// are still touched.
func TestHookPanicStillTouchesWatchers(t *testing.T) {
	h := spawnHooks(t)
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	watcher, writer := h.TCP(t), h.TCP(t)
	do(t, watcher, ok, "WATCH", "k")
	do(t, writer, "-ERR internal error in 'hk.hookpanic': hook boom\r\n", "HK.HOOKPANIC", "k")
	do(t, watcher, ok, "MULTI")
	do(t, watcher, queued, "GET", "k")
	do(t, watcher, nullArr, "EXEC")
	do(t, writer, bulk("v"), "GET", "k")
}

func TestTxnStateSharedByExec(t *testing.T) {
	h := spawnHooks(t)
	c := h.TCP(t)
	do(t, c, ok, "HK.STATE")
	do(t, c, ok, "HK.STATE")
	do(t, c, ok, "MULTI")
	do(t, c, queued, "HK.STATE")
	do(t, c, queued, "HK.STATE")
	do(t, c, "*2\r\n"+ok+ok, "EXEC")
	h.mu.Lock()
	s := h.states
	h.mu.Unlock()
	if len(s) != 4 || slices.Contains(s, nil) {
		t.Fatalf("states %v", s)
	}
	if s[0] == s[1] {
		t.Error("two autocommit commands shared a TxnState")
	}
	if s[2] != s[3] {
		t.Error("two commands of one EXEC got different TxnStates")
	}
	if s[2] == s[0] || s[2] == s[1] {
		t.Error("EXEC reused an autocommit TxnState")
	}

	do(t, c, ok, "HK.SETV", "hello")
	do(t, c, "$-1\r\n", "HK.GETV")
	do(t, c, ok, "MULTI")
	do(t, c, queued, "HK.SETV", "hello")
	do(t, c, queued, "HK.GETV")
	do(t, c, "*2\r\n"+ok+bulk("hello"), "EXEC")
}

// TestAfterCommitBeforeUnlock: a goroutine that waits in st.Lock on the
// stripe of the running command gets the lock only after the hook has
// finished, for an autocommit command and for EXEC.
func TestAfterCommitBeforeUnlock(t *testing.T) {
	for _, mode := range []string{"autocommit", "exec"} {
		t.Run(mode, func(t *testing.T) {
			h := spawnHooks(t)
			cli := h.Client(t, 2)
			ctx := context.Background()
			replied := make(chan error, 1)
			go func() {
				if mode == "autocommit" {
					replied <- cli.Do(ctx, "HK.BLOCK", "k").Err()
					return
				}
				_, err := cli.TxPipelined(ctx, func(p redis.Pipeliner) error {
					p.Do(ctx, "HK.BLOCK", "k")
					return nil
				})
				replied <- err
			}()
			select {
			case <-h.started:
			case err := <-replied:
				t.Fatalf("HK.BLOCK replied before its hook started: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("the hook did not start")
			}

			locked := make(chan bool, 1)
			go func() {
				unlock := h.Store.Lock([]store.LockKey{{Kind: store.LockRedis, NS: 0, Key: []byte("k")}})
				locked <- h.blockDone.Load()
				unlock()
			}()
			select {
			case <-locked:
				t.Fatal("st.Lock returned while the hook was still running")
			case <-time.After(200 * time.Millisecond):
			}
			close(h.release)
			select {
			case done := <-locked:
				if !done {
					t.Error("the lock was granted before the hook finished")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("st.Lock did not return after the hook finished")
			}
			if err := <-replied; err != nil && !errors.Is(err, redis.Nil) {
				t.Fatalf("HK.BLOCK: %v", err)
			}
		})
	}
}
