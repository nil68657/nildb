package tscmd

import (
	"sync/atomic"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/tsstore"
)

// KeyHook returns the hook cmd/nildb passes to redis.WithKeyHook (design
// 4.4). internal/redis calls it whenever a command writes or deletes a
// key's metadata (DEL, UNLINK, RENAME for both names, EXPIRE, PERSIST, SET
// over a key, ...) before the commit, with key nil after FLUSHDB and db
// 255 after FLUSHALL. For a key it
//
//  1. drops tsstore's cached name mapping and bumps the key's generation
//     at once, so a concurrent cache fill that read the old metadata never
//     installs it;
//  2. records the key in the transaction's overlay, so later commands of
//     the same EXEC resolve it through the transaction's reader;
//  3. queues the same invalidation again after the commit, which runs
//     before the command unlocks, so a TS.ADD waiting on the key lock
//     finds no stale mapping.
//
// A flush invalidates the whole database at once and again after the
// command. The hook runs for every Redis write of every type, so a
// database that has never held a TS.* key returns after one catalog
// lookup: no cache entry can exist there.
func KeyHook(ts *tsstore.Store) func(c *command.Ctx, db uint8, key []byte) {
	var known [layout.NumDBs]atomic.Bool
	hasTS := func(db uint8) bool {
		if int(db) >= layout.NumDBs {
			return false
		}
		if known[db].Load() {
			return true
		}
		coll, ok := ts.Catalog().Resolve(redisNames[db])
		if !ok || coll.TimeSeries() == nil {
			return false
		}
		known[db].Store(true)
		return true
	}
	return func(c *command.Ctx, db uint8, key []byte) {
		if key == nil {
			ts.InvalidateDB(db)
			if c != nil && c.State != nil {
				c.State.AfterCommit(func() { ts.InvalidateDB(db) })
			}
			return
		}
		if !hasTS(db) {
			return
		}
		ts.InvalidateKey(db, key)
		if c == nil || c.State == nil {
			return
		}
		ov := overlayOf(c)
		if ov.keys == nil {
			ov.keys = make(map[hookKey]struct{})
		}
		k := string(key)
		ov.keys[hookKey{db, k}] = struct{}{}
		c.State.AfterCommit(func() { ts.InvalidateKey(db, []byte(k)) })
	}
}
