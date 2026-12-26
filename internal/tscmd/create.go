package tscmd

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
)

// TS.CREATE key [RETENTION ms] [ENCODING COMPRESSED|UNCOMPRESSED]
// [CHUNK_SIZE bytes] [DUPLICATE_POLICY p] [IGNORE maxTimeDiff maxValDiff]
// [LABELS l v ...]
//
// Options not given take the ts-* knobs (design 9.5). A bare compressed or
// uncompressed token sets the encoding, as the 2022 TSBS loader sends it.
// ENCODING and CHUNK_SIZE are reported by TS.INFO only: NilDB encodes
// every chunk and seals by time window.

type createArgs struct {
	key  []byte
	opts createOpts
}

func parseCreate(args [][]byte) (any, [][]byte, error) {
	o, _, err := parseCreateOpts(args, 2, optEncoding)
	if err != nil {
		return nil, nil, err
	}
	return &createArgs{key: args[1], opts: o}, args[1:2], nil
}

func (h *handlers) create(c *command.Ctx, args [][]byte) resp.Reply {
	wc, rep := h.prepared(c, args, parseCreate)
	if rep != nil {
		return rep
	}
	a := wc.args.(*createArgs)
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	e, err := wc.coll.CreateKey(cw.w, c.DB, a.key, a.opts.attrs(h.cfg.Knobs()))
	if err != nil {
		return toReply(err)
	}
	oe := cw.ov.ent(e.Coll, e.Version)
	oe.known, oe.has, oe.attrs = true, false, e.Attributes()
	return resp.OK()
}
