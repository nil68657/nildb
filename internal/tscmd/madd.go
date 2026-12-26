package tscmd

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.MADD key timestamp value [key timestamp value ...]
//
// The reply holds one slot per triple: the stored timestamp, or the error
// of that sample (a duplicate under BLOCK, a sample older than the
// retention). A malformed timestamp or value fails the whole command
// before anything is written, and so does a missing key: the TS.MADD page
// describes one error reply for it, where RedisTimeSeries' source writes
// an error into that slot (provisional row P5). On valid TSBS input no
// slot holds an error (decision A30).

type maddSlot struct {
	key, ts []byte
	v       float64
}

func parseMadd(args [][]byte) (any, [][]byte, error) {
	if (len(args)-1)%3 != 0 {
		return nil, nil, &replyErr{r: resp.ErrArity("ts.madd")}
	}
	slots := make([]maddSlot, 0, (len(args)-1)/3)
	keys := make([][]byte, 0, cap(slots))
	for i := 1; i+2 < len(args); i += 3 {
		if _, ok := parseTS(args[i+1], 0); !ok {
			return nil, nil, fail(errTimestamp)
		}
		v, ok := parseValue(args[i+2])
		if !ok {
			return nil, nil, fail(errValue)
		}
		slots = append(slots, maddSlot{key: args[i], ts: args[i+1], v: v})
		keys = append(keys, args[i])
	}
	return slots, keys, nil
}

func (h *handlers) madd(c *command.Ctx, args [][]byte) resp.Reply {
	wc, rep := h.prepared(c, args, parseMadd)
	if rep != nil {
		return rep
	}
	slots := wc.args.([]maddSlot)
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	// Resolve every key before writing anything (design 4.2 step 1).
	ents := make([]*tsstore.Entity, len(slots))
	seen := make(map[string]*tsstore.Entity)
	for i, s := range slots {
		e, ok := seen[string(s.key)]
		if !ok {
			var err error
			if e, err = h.lookup(c, wc.coll, s.key); err != nil {
				return toReply(err)
			}
			seen[string(s.key)] = e
		}
		ents[i] = e
	}
	now := c.NowMS()
	out := make([]resp.Reply, len(slots))
	for i, s := range slots {
		ts, _ := parseTS(s.ts, now)
		res, err := cw.add(ents[i], ts, s.v, 0)
		if err != nil {
			out[i] = toReply(err)
			continue
		}
		out[i] = resp.Int(res.Stored)
	}
	return resp.Array(out...)
}
