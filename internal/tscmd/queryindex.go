package tscmd

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
)

// TS.QUERYINDEX expr ... replies the keys of every series the filter
// matches: an array in RESP2, a set in RESP3 (L6 F25), in label-index
// order of entity versions.

func (h *handlers) queryIndex(c *command.Ctx, args [][]byte) resp.Reply {
	f, err := parseFilter(args[1:])
	if err != nil {
		return toReply(err)
	}
	coll, err := h.readColl(c.DB)
	if err != nil {
		return toReply(err)
	}
	if coll == nil {
		return reply(setNode{})
	}
	refs, err := coll.Query(multiReader(c), c.DB, f, c.NowMS())
	if err != nil {
		return toReply(err)
	}
	out := make(setNode, len(refs))
	for i, ref := range refs {
		out[i] = bulkNode(ref.Key)
	}
	return reply(out)
}
