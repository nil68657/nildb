package tscmd

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.ALTER key [RETENTION ms] [CHUNK_SIZE bytes] [DUPLICATE_POLICY p]
// [IGNORE maxTimeDiff maxValDiff] [LABELS [l v ...]]
//
// Only the options given change. LABELS replaces the whole label set, and
// LABELS with no pair removes every label. The encoding cannot change.
// IGNORE is accepted although the TS.ALTER page leaves it out: go-redis
// sends it (L6 F15). Raising RETENTION keeps the samples the old bound
// expired hidden (tsstore's floor, design 4.8).

type alterArgs struct {
	key  []byte
	opts createOpts
}

func parseAlter(args [][]byte) (any, [][]byte, error) {
	o, _, err := parseCreateOpts(args, 2, 0)
	if err != nil {
		return nil, nil, err
	}
	return &alterArgs{key: args[1], opts: o}, args[1:2], nil
}

func (h *handlers) alter(c *command.Ctx, args [][]byte) resp.Reply {
	wc, rep := h.prepared(c, args, parseAlter)
	if rep != nil {
		return rep
	}
	a := wc.args.(*alterArgs)
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	e, err := h.lookup(c, wc.coll, a.key)
	if err != nil {
		return toReply(err)
	}
	o := &a.opts
	next := tsstore.Attrs{
		Retention:     o.retention,
		ChunkSize:     o.chunkSize,
		Dup:           o.dup,
		IgnoreMaxTime: o.ignoreMS,
		IgnoreMaxVal:  o.ignoreVal,
		Labels:        o.labels,
	}
	oe := cw.ov.ent(e.Coll, e.Version)
	cur := *cw.attrs(e, oe)
	if err := wc.coll.AlterKey(cw.w, e, next, o.set); err != nil {
		return toReply(err)
	}
	if o.set&tsstore.AlterRetention != 0 {
		cur.Retention = next.Retention
	}
	if o.set&tsstore.AlterChunkSize != 0 {
		cur.ChunkSize = next.ChunkSize
	}
	if o.set&tsstore.AlterDup != 0 {
		cur.Dup = next.Dup
	}
	if o.set&tsstore.AlterIgnore != 0 {
		cur.IgnoreMaxTime, cur.IgnoreMaxVal = next.IgnoreMaxTime, next.IgnoreMaxVal
	}
	if o.set&tsstore.AlterLabels != 0 {
		cur.Labels = next.Labels
	}
	oe.attrs = &cur
	return resp.OK()
}
