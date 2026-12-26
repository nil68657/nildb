package tscmd

import (
	"math"
	"strings"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.INFO key [DEBUG] replies, in this order (L6 F20): totalSamples,
// memoryUsage, firstTimestamp, lastTimestamp, retentionTime, chunkCount,
// chunkSize, chunkType, duplicatePolicy, labels, sourceKey, rules,
// ignoreMaxTimeDiff, ignoreMaxValDiff. RESP2 writes a flat name and value
// array, RESP3 a map. The counts come from tsstore.Entity.Info: memoryUsage
// is the sealed header and body bytes plus the tail's bytes, chunkCount the
// sealed parts and at least 1 once the series holds a sample. DEBUG adds
// keySelfName and Chunks, one entry per stored part plus one for the
// unsealed samples.

func (h *handlers) infoCmd(c *command.Ctx, args [][]byte) resp.Reply {
	debug := false
	for _, a := range args[2:] {
		if !kw(a, "DEBUG") {
			return resp.ErrSyntax
		}
		debug = true
	}
	coll, err := h.readColl(c.DB)
	if err != nil {
		return toReply(err)
	}
	e, err := h.lookup(c, coll, args[1])
	if err != nil {
		return toReply(err)
	}
	in := e.Info()
	var attrs tsstore.Attrs
	if ov, ok := stateOverlay(c); ok {
		if oe := ov.ents[ovKey{e.Coll, e.Version}]; oe != nil && oe.attrs != nil {
			attrs = *oe.attrs
		}
	}
	if attrs.Dup == 0 {
		if a := e.Attributes(); a != nil {
			attrs = *a
		}
	}
	total := in.SealedRows + in.TailRows
	chunks := in.SealedParts
	if total > 0 {
		chunks = max(chunks, 1)
	}
	chunkType := "compressed"
	if attrs.Uncompressed {
		chunkType = "uncompressed"
	}
	var source node = nullNode{}
	r := multiReader(c)
	if rule, ok, err := coll.SourceOf(r, e); err != nil {
		return toReply(err)
	} else if ok {
		if _, name, err := entityOf(c, coll, rule.Src); err != nil {
			return toReply(err)
		} else if name != nil {
			source = bulkNode(name)
		}
	}
	rules, err := coll.Rules(r, e)
	if err != nil {
		return toReply(err)
	}
	ruleList := make(arrNode, 0, len(rules))
	ruleMap := make(mapNode, 0, 2*len(rules))
	for _, rule := range rules {
		_, name, err := entityOf(c, coll, rule.Dst)
		if err != nil {
			return toReply(err)
		}
		if name == nil {
			continue // the destination is gone; the rule drops at the next sample
		}
		agg := strNode(strings.ToUpper(tsagg.Kind(rule.Agg).String()))
		ruleList = append(ruleList, arrNode{bulkNode(name), intNode(rule.Bucket), agg, intNode(rule.Align)})
		ruleMap = append(ruleMap, bulkNode(name), arrNode{intNode(rule.Bucket), agg, intNode(rule.Align)})
	}
	labels := (labelSel{all: true}).node(attrs.Labels)
	fields := mapNode{
		strNode("totalSamples"), intNode(total),
		strNode("memoryUsage"), intNode(in.SealedBytes + in.TailBytes),
		strNode("firstTimestamp"), intNode(in.First),
		strNode("lastTimestamp"), intNode(in.Last),
		strNode("retentionTime"), intNode(attrs.Retention),
		strNode("chunkCount"), intNode(chunks),
		strNode("chunkSize"), intNode(attrs.ChunkSize),
		strNode("chunkType"), strNode(chunkType),
		strNode("duplicatePolicy"), strNode(attrs.Dup.String()),
		strNode("labels"), labels,
		strNode("sourceKey"), source,
		strNode("rules"), protoNode{r2: ruleList, r3: ruleMap},
		strNode("ignoreMaxTimeDiff"), intNode(attrs.IgnoreMaxTime),
		strNode("ignoreMaxValDiff"), valueNode(attrs.IgnoreMaxVal),
	}
	if debug {
		list, err := debugChunks(c, coll, e, in)
		if err != nil {
			return toReply(err)
		}
		fields = append(fields, strNode("keySelfName"), bulkNode(args[1]), strNode("Chunks"), list)
	}
	return reply(fields)
}

// debugChunks lists e's stored parts and one entry for its unsealed
// samples.
func debugChunks(c *command.Ctx, coll *tsstore.Collection, e *tsstore.Entity, in tsstore.EntityInfo) (arrNode, error) {
	view, err := readView(c, coll, tsstore.ReadOpts{})
	if err != nil {
		return nil, err
	}
	defer view.Close()
	var out arrNode
	chunk := func(start, end, samples, size int64) {
		bps := 0.0
		if samples > 0 {
			bps = float64(size) / float64(samples)
		}
		out = append(out, mapNode{
			strNode("startTimestamp"), intNode(start),
			strNode("endTimestamp"), intNode(end),
			strNode("samples"), intNode(samples),
			strNode("size"), intNode(size),
			strNode("bytesPerSample"), valueNode(bps),
		})
	}
	err = view.Headers(oneEntity(e.Version), 0, maxTS, func(ref *tsstore.ChunkRef) error {
		h := ref.Header
		chunk(h.MinTime, h.MaxTime, int64(h.Rows), int64(h.BodyLen)+int64(len(h.Append(nil))))
		return nil
	})
	if err != nil {
		return nil, err
	}
	if in.TailRows > 0 {
		lo, hi := int64(math.MaxInt64), int64(math.MinInt64)
		err = view.Head(oneEntity(e.Version), 0, maxTS, func(r *tsstore.HeadRow) error {
			if r.Kind == tscodec.RowSample {
				lo, hi = min(lo, r.TS), max(hi, r.TS)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if lo <= hi {
			chunk(lo, hi, in.TailRows, in.TailBytes)
		}
	}
	return out, nil
}

// oneEntity is an EntitySet of one version.
type oneEntity uint64

func (o oneEntity) Has(v uint64) bool { return uint64(o) == v }
