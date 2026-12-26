package tscmd

import (
	"math"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.INCRBY and TS.DECRBY key value [TIMESTAMP ts|*] [RETENTION ms]
// [ENCODING e] [CHUNK_SIZE n] [DUPLICATE_POLICY p] [IGNORE t v]
// [LABELS l v ...]
//
// The new sample is the newest value plus or minus value, at the command
// clock or TIMESTAMP, which may not be older than the newest sample (L6
// F13). At the newest sample's own timestamp the sample is replaced
// whatever the duplicate policy. An empty series starts from 0, so
// TS.DECRBY k 5 stores -5 (provisional row P6). A missing key is created
// with the options given.

type incrArgs struct {
	key  []byte
	v    float64
	ts   []byte // nil: the command clock
	opts createOpts
}

func parseIncr(args [][]byte) (any, [][]byte, error) {
	v, ok := parseValue(args[2])
	if !ok || math.IsNaN(v) {
		return nil, nil, fail(errValue)
	}
	o, x, err := parseCreateOpts(args, 3, optEncoding|optTimestamp)
	if err != nil {
		return nil, nil, err
	}
	if x.ts != nil {
		if _, ok := parseTS(x.ts, 0); !ok {
			return nil, nil, fail(errTimestamp)
		}
	}
	return &incrArgs{key: args[1], v: v, ts: x.ts, opts: o}, args[1:2], nil
}

func (h *handlers) incrby(c *command.Ctx, args [][]byte) resp.Reply { return h.incr(c, args, 1) }
func (h *handlers) decrby(c *command.Ctx, args [][]byte) resp.Reply { return h.incr(c, args, -1) }

func (h *handlers) incr(c *command.Ctx, args [][]byte, sign float64) resp.Reply {
	wc, rep := h.prepared(c, args, parseIncr)
	if rep != nil {
		return rep
	}
	a := wc.args.(*incrArgs)
	ts := c.NowMS()
	if a.ts != nil {
		ts, _ = parseTS(a.ts, ts)
	}
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	e, err := cw.keyOrCreate(a.key, &a.opts)
	if err != nil {
		return toReply(err)
	}
	oe, err := cw.ent(e)
	if err != nil {
		return toReply(err)
	}
	base := 0.0
	var onDup tsstore.DupPolicy
	if oe.has {
		if ts < oe.lastTS {
			return resp.Err(errIncrOlder)
		}
		if math.IsNaN(oe.lastVal) {
			return resp.Err(errIncrNaN)
		}
		base = oe.lastVal
		if ts == oe.lastTS {
			onDup = tsstore.DupLast
		}
	}
	res, err := cw.add(e, ts, base+sign*a.v, onDup)
	if err != nil {
		return toReply(err)
	}
	return resp.Int(res.Stored)
}
