package tscmd

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.DEL key from to deletes the samples in the closed interval and
// replies their count (design 4.9). tsstore writes one delete marker per
// window that holds data in range; the sealer applies them later. "-" and
// "+" stand for the earliest and the latest sample.
//
// A source with compaction rules may not lose samples whose bucket starts
// before its retention bound (L6 F14), and every closed bucket the delete
// touched is aggregated again: its destination sample is replaced, or
// removed when the bucket is now empty.

type delArgs struct {
	key      []byte
	from, to int64
}

func parseDel(args [][]byte) (any, [][]byte, error) {
	from, ok1 := parseRangeTS(args[2])
	to, ok2 := parseRangeTS(args[3])
	if !ok1 || !ok2 {
		return nil, nil, fail(errTimestamp)
	}
	return &delArgs{key: args[1], from: from, to: to}, args[1:2], nil
}

func (h *handlers) del(c *command.Ctx, args [][]byte) resp.Reply {
	wc, rep := h.prepared(c, args, parseDel)
	if rep != nil {
		return rep
	}
	a := wc.args.(*delArgs)
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	e, err := h.lookup(c, wc.coll, a.key)
	if err != nil {
		return toReply(err)
	}
	oe, err := cw.ent(e)
	if err != nil {
		return toReply(err)
	}
	rules, err := cw.rules(e)
	if err != nil {
		return toReply(err)
	}
	if ret := cw.attrs(e, oe).Retention; len(rules) > 0 && ret > 0 && oe.has {
		bound := oe.lastTS - ret
		for _, r := range rules {
			if a.from < bound || (tsagg.Grid{Bucket: r.Bucket, Align: r.Align}).Start(a.from) < bound {
				return resp.Err(errDelRetention)
			}
		}
	}
	n, err := wc.coll.DeleteRange(cw.w, e, a.from, a.to)
	if err != nil {
		return toReply(err)
	}
	oe.deleteRange(a.from, a.to)
	if n > 0 {
		for _, r := range rules {
			if err := cw.recompact(e, r, a.from, a.to); err != nil {
				return toReply(err)
			}
		}
	}
	return resp.Int(n)
}

// recompact aggregates again every closed bucket of rule r that a delete
// of [from, to] on src touched. The destination holds one sample per
// closed bucket, so its samples in range name the buckets to redo.
func (cw *cmdWrite) recompact(src *tsstore.Entity, r tsstore.Rule, from, to int64) error {
	if r.Current == minBucket {
		return nil
	}
	dst, err := cw.dst(r)
	if err != nil || dst == nil {
		return err
	}
	g := tsagg.Grid{Bucket: r.Bucket, Align: r.Align}
	lo := max(g.Start(from), 0)
	view, err := cw.readView()
	if err != nil {
		return err
	}
	var starts []int64
	err = view.Series(dst, lo, to, false, valueFields, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := range b.N {
			if s := g.Start(b.Time[i]); s < r.Current && (len(starts) == 0 || starts[len(starts)-1] != s) {
				starts = append(starts, s)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, s := range starts {
		if err := cw.compact(src, dst, r, s); err != nil {
			return err
		}
	}
	return nil
}
