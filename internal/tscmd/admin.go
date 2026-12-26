package tscmd

import (
	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
)

// NIL.TSADMIN (design 9.4) runs tsstore's maintenance on demand:
//
//	SEAL ns|*    seals every window with head rows, the open ones too:
//	             {windows, entities, chunks, parts, rows, ms}
//	RETAIN ns|*  runs the collection TTL job: {partitions, windows, rows, ms}
//	SWEEP ns|*   runs a sweeper round: {chunks, labels, entities, ms}
//	STATS ns     {epoch, entities, windowsOpen, sealableWindows, headRows,
//	             tailBytes, parts, headerBytes, bodyBytes, partitions,
//	             watermark}
//
// ns is a time-series collection, or <db>.__ts for the TS.* keys of a
// database. The replies are maps: flat arrays in RESP2. The command is
// administrative and refused inside MULTI.

func (h *handlers) adminSpec() command.Spec {
	const (
		group = "timeseries"
		since = "1.1.0"
	)
	flags := command.Admin | command.NoMulti
	return command.Spec{
		Name: "nil.tsadmin", Flags: flags, Group: group, Since: since,
		Summary: "Seals, retains, sweeps or reports on time-series collections.",
		Subcommands: []command.Spec{
			{Name: "seal", Arity: 3, Flags: flags, Group: group, Since: since,
				Summary: "Seals every window with head rows of a collection, or of all with *.", Run: h.adminSeal},
			{Name: "retain", Arity: 3, Flags: flags, Group: group, Since: since,
				Summary: "Runs the collection TTL job now.", Run: h.adminRetain},
			{Name: "sweep", Arity: 3, Flags: flags, Group: group, Since: since,
				Summary: "Runs one sweeper round now.", Run: h.adminSweep},
			{Name: "stats", Arity: 3, Flags: flags, Group: group, Since: since,
				Summary: "Reports a time-series collection's epoch, windows, parts and sizes.", Run: h.adminStats},
		},
	}
}

// adminColl resolves NIL.TSADMIN's namespace: nil for "*" when star is
// allowed.
func (h *handlers) adminColl(ns []byte, star bool) (*catalog.Collection, resp.Reply) {
	if star && len(ns) == 1 && ns[0] == '*' {
		return nil, nil
	}
	coll, ok := h.ts.Catalog().Resolve(string(ns))
	if !ok || coll.TimeSeries() == nil {
		return nil, resp.Errorf("ERR %s is not a time-series collection", ns)
	}
	return coll, nil
}

func (h *handlers) adminSeal(c *command.Ctx, args [][]byte) resp.Reply {
	coll, rep := h.adminColl(args[2], true)
	if rep != nil {
		return rep
	}
	st, err := h.ts.Seal(coll, true)
	if err != nil {
		return storeErr(err)
	}
	return resp.Map(
		resp.Str("windows"), resp.Int(int64(st.Windows)),
		resp.Str("entities"), resp.Int(int64(st.Entities)),
		resp.Str("chunks"), resp.Int(int64(st.Chunks)),
		resp.Str("parts"), resp.Int(int64(st.Parts)),
		resp.Str("rows"), resp.Int(st.Rows),
		resp.Str("ms"), resp.Int(st.Elapsed.Milliseconds()),
	)
}

func (h *handlers) adminRetain(c *command.Ctx, args [][]byte) resp.Reply {
	coll, rep := h.adminColl(args[2], true)
	if rep != nil {
		return rep
	}
	st, err := h.ts.Retain(coll)
	if err != nil {
		return storeErr(err)
	}
	return resp.Map(
		resp.Str("partitions"), resp.Int(int64(st.Partitions)),
		resp.Str("windows"), resp.Int(int64(st.Windows)),
		resp.Str("rows"), resp.Int(st.Rows),
		resp.Str("ms"), resp.Int(st.Elapsed.Milliseconds()),
	)
}

func (h *handlers) adminSweep(c *command.Ctx, args [][]byte) resp.Reply {
	coll, rep := h.adminColl(args[2], true)
	if rep != nil {
		return rep
	}
	st, err := h.ts.Sweep(coll)
	if err != nil {
		return storeErr(err)
	}
	return resp.Map(
		resp.Str("chunks"), resp.Int(int64(st.Chunks)),
		resp.Str("labels"), resp.Int(int64(st.Labels)),
		resp.Str("entities"), resp.Int(int64(st.Entities)),
		resp.Str("ms"), resp.Int(st.Elapsed.Milliseconds()),
	)
}

func (h *handlers) adminStats(c *command.Ctx, args [][]byte) resp.Reply {
	coll, rep := h.adminColl(args[2], false)
	if rep != nil {
		return rep
	}
	tc, err := h.ts.Collection(coll)
	if err != nil {
		return storeErr(err)
	}
	st, err := tc.Stats(nil)
	if err != nil {
		return storeErr(err)
	}
	return resp.Map(
		resp.Str("epoch"), resp.Int(int64(st.Epoch)),
		resp.Str("entities"), resp.Int(int64(st.Entities)),
		resp.Str("windowsOpen"), resp.Int(int64(st.WindowsOpen)),
		resp.Str("sealableWindows"), resp.Int(int64(st.SealableWindows)),
		resp.Str("headRows"), resp.Int(st.HeadRows),
		resp.Str("tailBytes"), resp.Int(st.TailBytes),
		resp.Str("parts"), resp.Int(st.Parts),
		resp.Str("headerBytes"), resp.Int(st.HeaderBytes),
		resp.Str("bodyBytes"), resp.Int(st.BodyBytes),
		resp.Str("partitions"), resp.Int(int64(st.Partitions)),
		resp.Str("watermark"), resp.Int(st.Watermark),
	)
}
