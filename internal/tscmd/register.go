// Package tscmd implements the RedisTimeSeries commands over tsstore
// (docs/design/aliasing-and-timeseries.md sections 4.2 to 4.4, 5.7 to 5.9
// and 9.3): the 18 TS.* commands with Redis 8.10 reply shapes in RESP2 and
// RESP3, compaction rules, NIL.TSADMIN, the "timeseries" INFO section, the
// TS.MRANGE admission queue and the Redis key hook that keeps tsstore's
// name cache current.
//
// A TS.* key is a Redis key of type TTimeSeries whose samples live in the
// hidden collection <db>.__ts. Every command that writes a head key takes
// that collection's lock shared, then its key locks (design 4.3), and
// writes through one tsstore.WriteCtx, so its rows and its cache changes
// commit together.
package tscmd

import (
	"fmt"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tsstore"
)

// redisNames are catalog.RedisNS(db) for every database.
var redisNames = func() (out [layout.NumDBs]string) {
	for db := range out {
		out[db] = catalog.RedisNS(uint8(db))
	}
	return out
}()

// handlers holds what the commands of one Register call share.
type handlers struct {
	cfg *config.Config
	ts  *tsstore.Store
	adm *admission
	// known[db] is set once <db>.__ts is known to exist, so reads skip the
	// catalog lookup that keeps them from creating it.
	known [layout.NumDBs]atomic.Bool
}

// Register adds the TS.* commands, NIL.TSADMIN and the "timeseries" INFO
// section. command.Registry.Register panics on a name registered twice;
// Register turns that into an error.
func Register(r *command.Registry, info command.InfoRegistrar, cfg *config.Config, ts *tsstore.Store) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("tscmd: register: %v", p)
		}
	}()
	h := &handlers{cfg: cfg, ts: ts, adm: newAdmission(cfg)}
	r.Register(h.specs()...)
	if info != nil {
		info.RegisterInfoSection("timeseries", h.info)
	}
	return nil
}

func (h *handlers) specs() []command.Spec {
	const (
		group = "timeseries"
		since = "1.1.0"
	)
	w, ro := command.Write, command.ReadOnly
	return []command.Spec{
		{Name: "ts.create", Arity: -2, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1,
			Keys: h.writeKeys(parseCreate), Group: group, Since: since,
			Summary: "Creates a time series.", Run: h.create},
		{Name: "ts.alter", Arity: -2, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1,
			Keys: h.writeKeys(parseAlter), Group: group, Since: since,
			Summary: "Changes the retention, chunk size, duplicate policy, IGNORE or labels of a time series.", Run: h.alter},
		{Name: "ts.add", Arity: -4, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1,
			Keys: h.writeKeys(parseAdd), Group: group, Since: since,
			Summary: "Appends a sample to a time series, creating it when missing.", Run: h.add},
		{Name: "ts.madd", Arity: -4, Flags: w, FirstKey: 1, LastKey: -1, KeyStep: 3,
			Keys: h.writeKeys(parseMadd), Group: group, Since: since,
			Summary: "Appends samples to one or more existing time series.", Run: h.madd},
		{Name: "ts.incrby", Arity: -3, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1,
			Keys: h.writeKeys(parseIncr), Group: group, Since: since,
			Summary: "Adds to the newest sample's value, at its timestamp or a later one.", Run: h.incrby},
		{Name: "ts.decrby", Arity: -3, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1,
			Keys: h.writeKeys(parseIncr), Group: group, Since: since,
			Summary: "Subtracts from the newest sample's value, at its timestamp or a later one.", Run: h.decrby},
		{Name: "ts.del", Arity: 4, Flags: w, FirstKey: 1, LastKey: 1, KeyStep: 1,
			Keys: h.writeKeys(parseDel), Group: group, Since: since,
			Summary: "Deletes the samples between two timestamps.", Run: h.del},
		{Name: "ts.createrule", Arity: -6, Flags: w, FirstKey: 1, LastKey: 2, KeyStep: 1,
			Keys: h.writeKeys(parseCreateRule), Group: group, Since: since,
			Summary: "Creates a compaction rule from a source series to a destination series.", Run: h.createRule},
		{Name: "ts.deleterule", Arity: 3, Flags: w, FirstKey: 1, LastKey: 2, KeyStep: 1,
			Keys: h.writeKeys(parseDeleteRule), Group: group, Since: since,
			Summary: "Deletes a compaction rule.", Run: h.deleteRule},
		{Name: "ts.get", Arity: -2, Flags: ro | command.Fast, FirstKey: 1, LastKey: 1, KeyStep: 1, Group: group, Since: since,
			Summary: "Returns the newest sample of a time series.", Run: h.get},
		{Name: "ts.mget", Arity: -3, Flags: ro, Group: group, Since: since,
			Summary: "Returns the newest sample of every time series a filter matches.", Run: h.mget},
		{Name: "ts.range", Arity: -4, Flags: ro, FirstKey: 1, LastKey: 1, KeyStep: 1, Group: group, Since: since,
			Summary: "Returns samples or aggregated buckets between two timestamps, oldest first.", Run: h.rangeCmd(false)},
		{Name: "ts.revrange", Arity: -4, Flags: ro, FirstKey: 1, LastKey: 1, KeyStep: 1, Group: group, Since: since,
			Summary: "Returns samples or aggregated buckets between two timestamps, newest first.", Run: h.rangeCmd(true)},
		{Name: "ts.mrange", Arity: -5, Flags: ro, Group: group, Since: since,
			Summary: "Runs TS.RANGE over every time series a filter matches.", Run: h.mrange(false)},
		{Name: "ts.mrevrange", Arity: -5, Flags: ro, Group: group, Since: since,
			Summary: "Runs TS.REVRANGE over every time series a filter matches.", Run: h.mrange(true)},
		{Name: "ts.info", Arity: -2, Flags: ro, FirstKey: 1, LastKey: 1, KeyStep: 1, Group: group, Since: since,
			Summary: "Returns a time series' counts, attributes, labels and rules.", Run: h.infoCmd},
		{Name: "ts.queryindex", Arity: -2, Flags: ro, Group: group, Since: since,
			Summary: "Returns the keys of every time series a filter matches.", Run: h.queryIndex},
		{Name: "ts.querylabels", Arity: -2, Flags: ro, Group: group, Since: since,
			Summary: "Returns the label names, or one label's values, of the time series a filter matches.", Run: h.queryLabels},
		h.adminSpec(),
	}
}

// writeCmd is what a write command's KeysFunc hands its handler: the
// hidden collection and the parsed arguments.
type writeCmd struct {
	coll *tsstore.Collection
	args any
}

// parseFunc parses a write command's arguments and returns them with the
// keys it locks.
type parseFunc func(args [][]byte) (parsed any, keys [][]byte, err error)

// writeKeys returns the KeysFunc of a write command. It parses first, so
// a malformed command creates nothing, then ensures <db>.__ts exists and
// locks it shared before the command's keys (design 4.3): the seal fence
// holds only while every writer of a head key holds that lock until its
// commit.
func (h *handlers) writeKeys(parse parseFunc) command.KeysFunc {
	return func(kc *command.KeyCtx, args [][]byte) ([]store.LockKey, any, error) {
		p, keys, err := parse(args)
		if err != nil {
			return nil, nil, command.Fail(toReply(err))
		}
		coll, err := h.ts.Redis(kc.DB)
		if err != nil {
			return nil, nil, command.Fail(storeErr(err))
		}
		h.known[kc.DB].Store(true)
		lk := make([]store.LockKey, 0, len(keys)+1)
		lk = append(lk, catalog.CollLock(coll.Coll.ID, false))
		for _, k := range keys {
			lk = append(lk, store.LockKey{Kind: store.LockRedis, NS: uint32(kc.DB), Key: k})
		}
		return lk, &writeCmd{coll: coll, args: p}, nil
	}
}

// prepared returns the collection and parsed arguments of a write
// command. A Ctx built without the executor has no Parsed value; the
// command then parses here and runs without locks.
func (h *handlers) prepared(c *command.Ctx, args [][]byte, parse parseFunc) (*writeCmd, resp.Reply) {
	if wc, ok := c.Parsed.(*writeCmd); ok {
		return wc, nil
	}
	p, _, err := parse(args)
	if err != nil {
		return nil, toReply(err)
	}
	coll, err := h.ts.Redis(c.DB)
	if err != nil {
		return nil, storeErr(err)
	}
	return &writeCmd{coll: coll, args: p}, nil
}

// readColl returns <db>.__ts, or nil when the database has no TS.* key.
// It never creates the collection, so a read on a store without time
// series writes nothing, and a read-only store answers.
func (h *handlers) readColl(db uint8) (*tsstore.Collection, error) {
	if int(db) >= layout.NumDBs {
		return nil, nil
	}
	if !h.known[db].Load() {
		coll, ok := h.ts.Catalog().Resolve(redisNames[db])
		if !ok || coll.TimeSeries() == nil {
			return nil, nil
		}
		h.known[db].Store(true)
	}
	return h.ts.Redis(db)
}

// keyReader is the reader a key lookup goes through: nil (tsstore's name
// cache over the live store) for a plain command, the transaction's
// reader inside EXEC or for a key the key hook saw in this transaction
// (design 4.4, 5.1).
func keyReader(c *command.Ctx, key []byte) store.Reader {
	if c.InExec || hookSaw(c, c.DB, key) {
		return c.Reader()
	}
	return nil
}

// lookup resolves an existing TS.* key for a read or for a write that
// does not create: "TSDB: the key does not exist" when it is missing,
// "TSDB: the key is not a TSDB key" when it has another type.
func (h *handlers) lookup(c *command.Ctx, coll *tsstore.Collection, key []byte) (*tsstore.Entity, error) {
	if coll == nil {
		// No TS.* key exists in this database; tell a missing key from a
		// key of another type.
		m, ok, err := liveMeta(c, key)
		switch {
		case err != nil:
			return nil, err
		case !ok:
			return nil, fail(errNoKey)
		case m.Type != layout.TTimeSeries:
			return nil, fail(errNotTSKey)
		}
		return nil, fail(errNoKey)
	}
	e, ok, err := coll.Key(keyReader(c, key), c.DB, key, c.NowMS())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fail(errNoKey)
	}
	return e, nil
}

// liveMeta reads key's metadata through the command's reader; an expired
// entry reads as absent.
func liveMeta(c *command.Ctx, key []byte) (layout.Meta, bool, error) {
	v, ok, err := c.Reader().Get(store.CFMeta, layout.MetaKey(nil, c.DB, key))
	if err != nil || !ok {
		return layout.Meta{}, false, err
	}
	m, err := layout.DecodeMeta(v)
	if err != nil {
		return layout.Meta{}, false, err
	}
	if m.Expired(c.NowMS()) {
		return layout.Meta{}, false, nil
	}
	return m, true, nil
}

// readView starts the view a read command uses: the transaction's reader
// inside EXEC (design 5.1), otherwise a command-scoped snapshot with tail
// copies.
func readView(c *command.Ctx, coll *tsstore.Collection, o tsstore.ReadOpts) (*tsstore.View, error) {
	var r store.Reader
	if c.InExec {
		r = c.Reader()
	}
	return coll.NewView(r, o)
}
