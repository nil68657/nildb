package tscmd

import (
	"bytes"
	"math"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.CREATERULE src dst AGGREGATION agg bucket [alignTimestamp] and
// TS.DELETERULE src dst (L6 F29, F30). Both keys must exist and differ. A
// source may feed several destinations, but a destination has one source,
// a destination may not be a source and a source may not be a destination,
// so rules never chain. Only samples added after the rule are aggregated:
// the rule starts with no open bucket. TS.DELETERULE keeps the destination
// and its samples. Running the rules is add.go's job.

// minBucket is a rule's Current before its first sample.
const minBucket = math.MinInt64

type ruleArgs struct {
	src, dst      []byte
	agg           tsagg.Kind
	bucket, align int64
}

func parseCreateRule(args [][]byte) (any, [][]byte, error) {
	if len(args) > 7 || !kw(args[3], "AGGREGATION") {
		return nil, nil, &replyErr{r: resp.ErrSyntax}
	}
	agg, ok := tsagg.ParseKind(string(args[4]))
	if !ok {
		return nil, nil, fail(errAgg)
	}
	bucket, ok := resp.ParseInt(args[5])
	if !ok || bucket <= 0 {
		return nil, nil, fail(errBucket)
	}
	a := &ruleArgs{src: args[1], dst: args[2], agg: agg, bucket: bucket}
	if len(args) == 7 {
		if a.align, ok = resp.ParseInt(args[6]); !ok {
			return nil, nil, fail(errAlign)
		}
	}
	return a, args[1:3], nil
}

func parseDeleteRule(args [][]byte) (any, [][]byte, error) {
	return &ruleArgs{src: args[1], dst: args[2]}, args[1:3], nil
}

// liveSource returns the rule that feeds e, when its source still lives.
func (cw *cmdWrite) liveSource(e *tsstore.Entity) (tsstore.Rule, bool, error) {
	rule, ok, err := cw.coll.SourceOf(cw.ruleReader(), e)
	if err != nil || !ok {
		return rule, false, err
	}
	if st, seen := cw.ov.rules[ruleKey{e.Coll, rule.Src, rule.Dst}]; seen && st.deleted {
		return rule, false, nil
	}
	src, _, err := entityOf(cw.c, cw.coll, rule.Src)
	return rule, err == nil && src != nil, err
}

// liveRules returns e's rules whose destinations still live.
func (cw *cmdWrite) liveRules(e *tsstore.Entity) ([]tsstore.Rule, error) {
	rules, err := cw.rules(e)
	if err != nil {
		return nil, err
	}
	out := rules[:0]
	for _, r := range rules {
		dst, _, err := entityOf(cw.c, cw.coll, r.Dst)
		if err != nil {
			return nil, err
		}
		if dst != nil {
			out = append(out, r)
		}
	}
	return out, nil
}

func (h *handlers) createRule(c *command.Ctx, args [][]byte) resp.Reply {
	wc, rep := h.prepared(c, args, parseCreateRule)
	if rep != nil {
		return rep
	}
	a := wc.args.(*ruleArgs)
	if bytes.Equal(a.src, a.dst) {
		return resp.Err(errSameKey)
	}
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	src, err := h.lookup(c, wc.coll, a.src)
	if err != nil {
		return toReply(err)
	}
	dst, err := h.lookup(c, wc.coll, a.dst)
	if err != nil {
		return toReply(err)
	}
	if _, fed, err := cw.liveSource(src); err != nil {
		return toReply(err)
	} else if fed {
		return resp.Err(errSrcHasSrc)
	}
	if _, fed, err := cw.liveSource(dst); err != nil {
		return toReply(err)
	} else if fed {
		return resp.Err(errDstHasSrc)
	}
	if out, err := cw.liveRules(dst); err != nil {
		return toReply(err)
	} else if len(out) > 0 {
		return resp.Err(errDstHasDst)
	}
	cw.putRule(tsstore.Rule{Src: src.Version, Dst: dst.Version, Agg: uint8(a.agg), Bucket: a.bucket, Align: a.align, Current: minBucket})
	return resp.OK()
}

func (h *handlers) deleteRule(c *command.Ctx, args [][]byte) resp.Reply {
	wc, rep := h.prepared(c, args, parseDeleteRule)
	if rep != nil {
		return rep
	}
	a := wc.args.(*ruleArgs)
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	src, err := h.lookup(c, wc.coll, a.src)
	if err != nil {
		return toReply(err)
	}
	dst, err := h.lookup(c, wc.coll, a.dst)
	if err != nil {
		return toReply(err)
	}
	ok, err := cw.deleteRule(src.Version, dst.Version)
	if err != nil {
		return toReply(err)
	}
	if !ok {
		return resp.Err(errNoRule)
	}
	return resp.OK()
}
