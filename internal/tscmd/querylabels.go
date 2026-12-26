package tscmd

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.QUERYLABELS LABELS | VALUES label [FILTER expr ...] replies the
// distinct label names, or the distinct values of one label, of the
// series the filter matches, or of every series without FILTER (Redis
// 8.10, L6 F26): an array in RESP2, a set in RESP3, sorted bytewise.

func (h *handlers) queryLabels(c *command.Ctx, args [][]byte) resp.Reply {
	var name []byte
	i := 2
	switch {
	case kw(args[1], "LABELS"):
	case kw(args[1], "VALUES"):
		if len(args) < 3 {
			return resp.ErrArity("ts.querylabels")
		}
		name, i = args[2], 3
	default:
		return resp.Err(errSubtype)
	}
	var f []tsstore.Matcher
	if i < len(args) {
		if !kw(args[i], "FILTER") {
			return resp.ErrSyntax
		}
		if i+1 == len(args) {
			return resp.Err(errMissingFilter)
		}
		var err error
		if f, err = parseFilter(args[i+1:]); err != nil {
			return toReply(err)
		}
	}
	coll, err := h.readColl(c.DB)
	if err != nil {
		return toReply(err)
	}
	if coll == nil {
		return reply(setNode{})
	}
	var vals [][]byte
	if name == nil {
		vals, err = coll.LabelNames(multiReader(c), c.DB, f, c.NowMS())
	} else {
		vals, err = coll.LabelValues(multiReader(c), c.DB, name, f, c.NowMS())
	}
	if err != nil {
		return toReply(err)
	}
	out := make(setNode, len(vals))
	for i, v := range vals {
		out[i] = bulkNode(v)
	}
	return reply(out)
}
