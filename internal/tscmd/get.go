package tscmd

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.GET key [LATEST] replies the newest sample as [ts, value], or [] for
// a series with no sample (design 5.9). Outside EXEC the sample comes from
// the entity cache, so a lastpoint read touches no key. Inside EXEC it is
// read through the transaction, so a TS.ADD queued earlier in the same
// EXEC is seen (design 5.1). LATEST on a rule destination reports the
// open bucket, aggregated from the source so far.

func (h *handlers) get(c *command.Ctx, args [][]byte) resp.Reply {
	latest := false
	for _, a := range args[2:] {
		if !kw(a, "LATEST") {
			return resp.ErrSyntax
		}
		latest = true
	}
	coll, err := h.readColl(c.DB)
	if err != nil {
		return toReply(err)
	}
	e, err := h.lookup(c, coll, args[1])
	if err != nil {
		return toReply(err)
	}
	s, err := lastSample(c, coll, e, latest, nil)
	if err != nil {
		return toReply(err)
	}
	return reply(s)
}

// lastSample is the sample TS.GET and TS.MGET report for e. view is the
// command's view when it has one; lastSample starts its own otherwise and
// only when it needs one.
func lastSample(c *command.Ctx, coll *tsstore.Collection, e *tsstore.Entity, latest bool, view *tsstore.View) (sampleNode, error) {
	var s sampleNode
	own := false
	if view == nil && (c.InExec || latest) {
		v, err := readView(c, coll, tsstore.ReadOpts{})
		if err != nil {
			return s, err
		}
		view, own = v, true
	}
	if own {
		defer view.Close()
	}
	if c.InExec {
		ts, v, ok, err := newest(view, e)
		if err != nil {
			return s, err
		}
		s = sampleNode{ts: ts, v: v, has: ok}
	} else {
		s.ts, s.v, s.has = e.Last()
	}
	if latest {
		ts, v, ok, err := latestOf(c, coll, view, e)
		if err != nil {
			return s, err
		}
		if ok && (!s.has || ts > s.ts) {
			s = sampleNode{ts: ts, v: v, has: true}
		}
	}
	return s, nil
}
