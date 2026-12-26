package tscmd

import (
	"bytes"
	"slices"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.MRANGE and TS.MREVRANGE from to [LATEST] [FILTER_BY_TS ts ...]
// [FILTER_BY_VALUE min max] [WITHLABELS | SELECTED_LABELS l ...]
// [COUNT n] [[ALIGN a] AGGREGATION agg[,agg...] bucket
// [BUCKETTIMESTAMP bt] [EMPTY]] FILTER expr ... [GROUPBY label REDUCE r]
// [EXCLUDEEMPTY] (design 5.8).
//
// Each matching series runs the TS.RANGE steps. RESP2 replies
// [[key, labels, samples], ...]; RESP3 a map from key to
// [labels, {aggregators: [...]}, samples]. With GROUPBY the series that
// carry the label merge per bucket timestamp through the reducer, one
// group per label value, named label=value, with the labels __reducer__
// and __source__ (the keys, comma-joined); in RESP3 a group is
// [labels, {reducers: [r]}, {sources: [keys]}, samples]. Groups come in
// bytewise order of the label value; a group's sources in the order of
// the matching series, which is entity-version order. A command first
// waits at most nildb.ts-mrange-queue-wait for one of
// nildb.ts-mrange-max-concurrent slots, then runs anyway (decision A22).
//
// Every series is read through one tsstore.Cursor over the range, in the
// entity-version order Query returns, so the series share one header
// iterator per partition and, when more than 16 of them lack a complete
// tail, one pass over the head (design 4.6 step 6).

func (h *handlers) mrange(reverse bool) command.Handler {
	return func(c *command.Ctx, args [][]byte) resp.Reply {
		var mr mrangeOpts
		q, err := parseRange(args, 1, reverse, &mr)
		if err != nil {
			return toReply(err)
		}
		f, err := parseFilter(mr.filter)
		if err != nil {
			return toReply(err)
		}
		coll, err := h.readColl(c.DB)
		if err != nil {
			return toReply(err)
		}
		if coll == nil {
			return reply(protoNode{r2: arrNode{}, r3: mapNode{}})
		}
		if !c.InExec {
			defer h.adm.acquire()()
		}
		refs, err := coll.Query(multiReader(c), c.DB, f, c.NowMS())
		if err != nil {
			return toReply(err)
		}
		view, err := readView(c, coll, tsstore.ReadOpts{Analytic: true, Bucket: h.adm.readBucket()})
		if err != nil {
			return toReply(err)
		}
		defer view.Close()
		series, err := readSeries(c, &q, &mr, coll, view, refs)
		if err != nil {
			return toReply(err)
		}
		if hook := mrangeHook.Load(); hook != nil {
			(*hook)()
		}
		if mr.hasGroup {
			return reply(groupReply(&q, &mr, series))
		}
		aggNames := make(arrNode, len(q.aggs))
		for i, k := range q.aggs {
			aggNames[i] = strNode(k.String())
		}
		meta := mapNode{strNode("aggregators"), aggNames}
		r2 := make(arrNode, 0, len(series))
		r3 := make(mapNode, 0, 2*len(series))
		for _, s := range series {
			labels := mr.labels.node(s.labels)
			r2 = append(r2, arrNode{bulkNode(s.key), labels, s.rows})
			r3 = append(r3, bulkNode(s.key), arrNode{labels, meta, s.rows})
		}
		return reply(protoNode{r2: r2, r3: r3})
	}
}

// readSeries runs q on every series of refs through one cursor of view.
// refs come from Query, in entity-version order, which is the order the
// cursor reads fastest in.
func readSeries(c *command.Ctx, q *rangeOpts, mr *mrangeOpts, coll *tsstore.Collection, view *tsstore.View, refs []tsstore.KeyRef) ([]mseries, error) {
	ents := make([]*tsstore.Entity, len(refs))
	for i, ref := range refs {
		ents[i] = ref.Entity
	}
	from, to := q.bounds()
	cu := view.Cursor(ents, from, to)
	defer cu.Close()
	series := make([]mseries, 0, len(refs))
	for _, ref := range refs {
		out, err := q.run(c, coll, view, cu, ref.Entity)
		if err != nil {
			return nil, err
		}
		if mr.excludeEmpty && out.len() == 0 {
			continue
		}
		series = append(series, mseries{key: ref.Key, labels: labelsOf(c, ref.Entity), rows: out})
	}
	return series, nil
}

// mrangeHook runs after a TS.MRANGE has read its series, while it holds
// its admission slot. admission_test.go sets it to hold slots open.
var mrangeHook atomic.Pointer[func()]

// mseries is one matching series' result.
type mseries struct {
	key    []byte
	labels []tsstore.Label
	rows   *rows
}

// mgroup is one GROUPBY group.
type mgroup struct {
	value   []byte
	sources [][]byte
	states  map[int64]*tsagg.State
}

// add merges s into the group: its key joins the sources, and each of its
// rows goes into the state of its timestamp.
func (g *mgroup) add(s *mseries) {
	g.sources = append(g.sources, s.key)
	r := s.rows
	for j, ts := range r.ts {
		st := g.states[ts]
		if st == nil {
			st = new(tsagg.State)
			g.states[ts] = st
		}
		st.Add(ts, r.v[j*r.width])
	}
}

// groupSeries merges series into one group per value of the label
// called by, in bytewise order of the value; a series without the label
// joins no group. It finds a series' group in a map keyed by the value
// (design 4.6 step 7) and sorts the groups once at the end.
func groupSeries(series []mseries, by []byte) []*mgroup {
	var groups []*mgroup
	byValue := make(map[string]*mgroup)
	for i := range series {
		s := &series[i]
		v, ok := labelValue(s.labels, by)
		if !ok {
			continue
		}
		g := byValue[string(v)]
		if g == nil {
			g = &mgroup{value: v, states: make(map[int64]*tsagg.State)}
			byValue[string(v)] = g
			groups = append(groups, g)
		}
		g.add(s)
	}
	slices.SortFunc(groups, func(a, b *mgroup) int { return bytes.Compare(a.value, b.value) })
	return groups
}

// groupReply is the GROUPBY reply: one entry per group of groupSeries,
// its samples reduced per timestamp.
func groupReply(q *rangeOpts, mr *mrangeOpts, series []mseries) node {
	groups := groupSeries(series, mr.groupBy)
	reducer := mr.reducer.String()
	r2 := make(arrNode, 0, len(groups))
	r3 := make(mapNode, 0, 2*len(groups))
	for _, g := range groups {
		name := append(append(append([]byte(nil), mr.groupBy...), '='), g.value...)
		tss := make([]int64, 0, len(g.states))
		for ts := range g.states {
			tss = append(tss, ts)
		}
		slices.Sort(tss)
		if q.reverse {
			slices.Reverse(tss)
		}
		out := &rows{width: 1}
		for _, ts := range tss {
			v, _ := g.states[ts].Result(mr.reducer)
			out.add(ts, v)
		}
		src := bytes.Join(g.sources, []byte{','})
		all := []tsstore.Label{
			{Name: mr.groupBy, Value: g.value},
			{Name: []byte("__reducer__"), Value: []byte(reducer)},
			{Name: []byte("__source__"), Value: src},
		}
		labels := mr.labels.node(all)
		sources := make(arrNode, len(g.sources))
		for i, k := range g.sources {
			sources[i] = bulkNode(k)
		}
		r2 = append(r2, arrNode{bulkNode(name), labels, out})
		r3 = append(r3, bulkNode(name), arrNode{
			labels,
			mapNode{strNode("reducers"), arrNode{strNode(reducer)}},
			mapNode{strNode("sources"), sources},
			out,
		})
	}
	return protoNode{r2: r2, r3: r3}
}
