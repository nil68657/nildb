package query

import (
	"fmt"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tsstore"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Time-series plans (design sections 5.2 to 5.6). A plan over a
// collection whose TimeSeries() is set reads through the attached
// tsstore. Its leading $match is split (ts_split.go); then:
//
//   - an eligible $group or a $count runs on blocks (block_group.go),
//     answering parts from their headers where design 5.3 allows;
//   - [{$sort: {<time>: -1}}, {$group ... $first}] runs as the lastpoint
//     rewrite (ts_lastpoint.go);
//   - anything else reads rows (ts_unpack.go), filters them, and runs the
//     remaining stages as an ordinary plan does.
//
// EXPLAIN says plan "timeseries", the executor ("block", "headers" or
// "rows"), the workers with the reason when there is one, and bounds lines
// for the time range, the entities the meta filter keeps and the
// partitions the range spans.

type tsKind uint8

const (
	tsRows tsKind = iota
	tsBlock
	tsLastpoint
)

// tsPlan is a plan over one time-series collection.
type tsPlan struct {
	e     *Engine
	c     *tsstore.Collection
	o     Options
	tso   catalog.TimeSeriesOptions
	redis bool
	split *tsSplit
	kind  tsKind
	bg    *bgSpec
	lp    *lpSpec

	exec    string
	workers int
	why     string
}

func errNoTS(ns string) error {
	return &doc.Error{Code: doc.CodeBadValue, Msg: fmt.Sprintf("time-series collection %s cannot be read: the server has no time-series store attached", ns)}
}

// now is the time a plan whose Options.Now is zero reads at: the store's
// clock, which NIL.DEBUG CLOCK-ADVANCE moves.
func (e *Engine) now() time.Time {
	if c := e.st.Clock(); c != nil {
		return c()
	}
	return time.Now()
}

// newTSPlan splits filter for a plan over coll.
func (e *Engine) newTSPlan(coll *catalog.Collection, filter bson.Raw, o Options) (*tsPlan, error) {
	ts := e.TimeSeries()
	if ts == nil {
		return nil, errNoTS(coll.NS)
	}
	c, err := ts.Collection(coll)
	if err != nil {
		return nil, err
	}
	if o.Now.IsZero() {
		o.Now = e.now()
	}
	tso := *coll.TimeSeries()
	split, err := splitTSFilter(filter, tso)
	if err != nil {
		return nil, err
	}
	return &tsPlan{e: e, c: c, o: o, tso: tso, redis: tso.Kind == catalog.TSRedis, split: split, exec: "rows"}, nil
}

// decide picks the executor and the workers (design 5.4): one worker for
// a row plan, an OLTP command, a plan of header answers, and a plan that
// decodes bodies on RocksDB while nildb.ts-scan-io-low is yes.
func (p *tsPlan) decide() {
	k := p.e.knobs()
	switch {
	case p.kind == tsRows:
		p.exec, p.workers, p.why = "rows", 1, "rows"
		return
	case p.kind == tsLastpoint:
		p.exec, p.workers, p.why = "block", 1, "lastpoint"
		return
	}
	p.exec = "block"
	if p.split.resid == nil && p.o.allows(rewriteTSHeaders) && p.bg.headerPlan(p.tso.SpanSeconds) {
		p.exec = "headers"
	}
	switch {
	case p.o.Mode != Analytic:
		p.workers, p.why = 1, "oltp"
	case p.exec == "headers":
		p.workers, p.why = 1, "headers"
	case p.e.st.Engine() == store.EngineRocksDB && k.TSScanIOLow:
		p.workers, p.why = 1, "io-low"
	default:
		w := p.o.Workers
		if w <= 0 {
			w = k.TSAggWorkers
		}
		p.workers = max(min(w, k.TSAggWorkers+1), 1)
	}
}

// planTimeSeries plans a parsed, optimized pipeline over coll.
func (e *Engine) planTimeSeries(coll *catalog.Collection, stages []*stage, o Options) (*Plan, error) {
	if len(stages) > 0 && stages[0].geoNear != nil {
		return nil, &doc.Error{Code: doc.CodeBadValue, Msg: fmt.Sprintf("$geoNear is not supported on time-series collection %s", coll.NS)}
	}
	var filter bson.Raw
	rest := stages
	if len(rest) > 0 && rest[0].name == "$match" {
		filter, rest = rest[0].filter, rest[1:]
	}
	p, err := e.newTSPlan(coll, filter, o)
	if err != nil {
		return nil, err
	}
	var lead []string
	switch {
	case !p.split.blockOK || !o.allows(rewriteTSBlock) || len(rest) == 0:
	case rest[0].group != nil:
		if bg, ok := newBGSpec(rest[0].group, p.tso); ok {
			p.kind, p.bg = tsBlock, bg
			lead, rest = []string{"$group (block)"}, rest[1:]
		}
	case rest[0].name == "$count":
		p.kind, p.bg = tsBlock, countSpec(rest[0].count, p.tso)
		lead, rest = []string{"$count (block)"}, rest[1:]
	case len(rest) > 1 && rest[1].group != nil && p.split.resid == nil && o.allows(rewriteTSLastpoint):
		if lp, ok := newLPSpec(rest[0], rest[1].group, p.tso); ok {
			p.kind, p.lp = tsLastpoint, lp
			lead, rest = []string{"$sort", "$group (lastpoint)"}, rest[2:]
		}
	}
	if p.kind == tsRows && p.split.resid != nil {
		lead = []string{"$match"}
	}
	p.decide()
	pl, err := p.newPlan(lead)
	if err != nil {
		return nil, err
	}
	for _, st := range rest {
		pl.Stages = append(pl.Stages, st.label)
	}
	pl.build = func(x *Exec) (Operator, error) {
		op := p.source(x)
		for _, st := range rest {
			next, err := st.build(x, op)
			if err != nil {
				op.Close()
				return nil, err
			}
			op = next
		}
		return op, nil
	}
	return pl, nil
}

// tsPlanFind plans DOC.FIND on a time-series collection: rows, then sort,
// skip, limit and projection as an ordinary find runs them.
func (e *Engine) tsPlanFind(coll *catalog.Collection, f Find, o Options, m *doc.Matcher, sortSpec doc.SortSpec, proj *doc.Projection) (*Plan, error) {
	if f.Hint != "" || !emptyDoc(f.HintKey) {
		return nil, errBadHint
	}
	if nearPredicate(m.IndexablePredicates()) != nil {
		return nil, &doc.Error{Code: doc.CodeBadValue, Msg: fmt.Sprintf("$near is not supported on time-series collection %s", coll.NS)}
	}
	p, err := e.newTSPlan(coll, f.Filter, o)
	if err != nil {
		return nil, err
	}
	p.decide()
	var lead []string
	if p.split.resid != nil {
		lead = []string{"$match"}
	}
	pl, err := p.newPlan(lead)
	if err != nil {
		return nil, err
	}
	var topK int64
	if len(sortSpec) > 0 && f.Limit > 0 {
		topK = f.Skip + f.Limit
	}
	if len(sortSpec) > 0 {
		pl.Stages = append(pl.Stages, sortLabel(topK))
	}
	if f.Skip > 0 {
		pl.Stages = append(pl.Stages, fmt.Sprintf("$skip %d", f.Skip))
	}
	if f.Limit > 0 {
		pl.Stages = append(pl.Stages, fmt.Sprintf("$limit %d", f.Limit))
	}
	project := !emptyDoc(f.Project)
	if project {
		pl.Stages = append(pl.Stages, "$project")
	}
	pl.build = func(x *Exec) (Operator, error) {
		op := p.source(x)
		if len(sortSpec) > 0 {
			op = newSortOp(x, op, sortSpec, topK)
		}
		if f.Skip > 0 {
			op = &skipOp{in: op, n: f.Skip}
		}
		if f.Limit > 0 {
			op = &limitOp{in: op, n: f.Limit}
		}
		if project {
			op = &projectOp{in: op, p: proj}
		}
		return op, nil
	}
	return pl, nil
}

// source builds the plan's first operator for one run.
func (p *tsPlan) source(x *Exec) Operator {
	switch p.kind {
	case tsBlock, tsLastpoint:
		return &tsBlockOp{x: x, p: p}
	}
	return newTSRowsOp(x, p, p.split.resid)
}

// newPlan returns the Plan EXPLAIN shows, with entity counts read at plan
// time.
func (p *tsPlan) newPlan(lead []string) (*Plan, error) {
	k, n, est, err := p.planCounts()
	if err != nil {
		return nil, err
	}
	return &Plan{e: p.e, opts: p.o, Source: "timeseries", Executor: p.exec, Workers: p.workers, why: p.why,
		Bounds: []string{"time: " + p.timeText(), fmt.Sprintf("entities: %d of %d", k, n), "partitions: " + p.partitionsText()},
		Stages: lead, EstimatedRows: est}, nil
}

// planCounts returns how many entities the meta filter keeps, of how many,
// and their samples, as the plan's reader sees them now.
func (p *tsPlan) planCounts() (k, n int, est int64, err error) {
	r := p.o.Reader
	if r == nil {
		r = p.e.st
	}
	vr := r
	if vr == store.Reader(p.e.st) {
		vr = nil
	}
	v, err := p.c.NewView(vr, tsstore.ReadOpts{AsOf: p.o.Now})
	if err != nil {
		return 0, 0, 0, err
	}
	defer v.Close()
	ents, n, err := selectEntities(v, r, p.redis, false, p.tso.MetaField, p.split.meta)
	if err != nil {
		return 0, 0, 0, err
	}
	for _, te := range ents {
		est += te.e.Samples()
	}
	return len(ents), n, est, nil
}

func (p *tsPlan) timeText() string {
	if p.split.empty() {
		return "[]"
	}
	end := func(ms int64, open string) string {
		if ms <= tsMinTime || ms >= tsMaxTime {
			return open
		}
		return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
	}
	return "[" + end(p.split.from, "-inf") + ", " + end(p.split.to, "inf") + "]"
}

// partitionsText is the number of partitions the time range spans, the
// TTL clamp included, or "all" when the range has no bound.
func (p *tsPlan) partitionsText() string {
	if p.split.empty() {
		return "0"
	}
	from := p.split.from
	if e := p.tso.ExpireAfterSeconds; e > 0 {
		from = max(from, p.o.Now.UnixMilli()-e*1000)
	}
	if from > p.split.to {
		return "0"
	}
	if from <= tsMinTime || p.split.to >= tsMaxTime {
		return "all"
	}
	w := p.tso.PartitionSeconds * 1000
	return fmt.Sprint((p.c.Partition(p.split.to)-p.c.Partition(from))/w + 1)
}

// tsBlockOp is the source of a block or lastpoint plan: its first Next
// runs the whole plan and the rows it returns are the groups.
type tsBlockOp struct {
	x       *Exec
	p       *tsPlan
	rows    []Row
	pos     int
	ready   bool
	charged int64
}

func (o *tsBlockOp) Next() (Row, bool, error) {
	if !o.ready {
		o.ready = true
		var err error
		if o.p.kind == tsLastpoint {
			o.rows, o.charged, err = o.p.runLastpoint(o.x)
		} else {
			o.rows, o.charged, err = o.p.runGroup(o.x)
		}
		if err != nil {
			o.release()
			return Row{}, false, err
		}
	}
	if o.pos >= len(o.rows) {
		o.release()
		return Row{}, false, nil
	}
	r := o.rows[o.pos]
	o.rows[o.pos] = Row{}
	o.pos++
	return r, true, nil
}

func (o *tsBlockOp) release() {
	o.x.mem.Shrink(o.charged)
	o.charged = 0
	o.rows = nil
}

func (o *tsBlockOp) Suspend() {}

func (o *tsBlockOp) Close() {
	o.release()
	o.ready = true
}

// runGroup runs a block $group or $count and returns its output rows.
func (p *tsPlan) runGroup(x *Exec) ([]Row, int64, error) {
	slots, charged, err := p.blockSlots(x, p.bg)
	if err != nil {
		return nil, charged, err
	}
	rows := make([]Row, 0, len(slots))
	for _, sl := range slots {
		rows = append(rows, p.bg.slotRow(sl))
	}
	return rows, charged, nil
}

// blockSlots reads the plan's entities and folds them into sp's groups.
func (p *tsPlan) blockSlots(x *Exec, sp *bgSpec) ([]*bgSlot, int64, error) {
	rd, err := p.openRead(x, x.readParams(), sp.fieldNames(), sp.accs, tsMinTime)
	if err != nil {
		return nil, 0, err
	}
	defer rd.close()
	return p.runBlocks(x, rd, sp)
}

// tsCount is Count on a time-series collection: header row counts and
// decoded rows on blocks when the filter allows it (design A36), rows
// otherwise.
func (e *Engine) tsCount(coll *catalog.Collection, filter bson.Raw, o Options) (int64, error) {
	p, err := e.newTSPlan(coll, filter, o)
	if err != nil {
		return 0, err
	}
	x := newExec(p.o, e.st)
	x.startBatch()
	defer x.flush()
	if p.split.blockOK && o.allows(rewriteTSBlock) {
		p.kind, p.bg = tsBlock, countSpec("n", p.tso)
		p.decide()
		slots, charged, err := p.blockSlots(x, p.bg)
		x.mem.Shrink(charged)
		if err != nil || len(slots) == 0 {
			return 0, err
		}
		return slots[0].accs[0].n, nil
	}
	op := newTSRowsOp(x, p, p.split.resid)
	defer op.Close()
	var n int64
	for {
		_, ok, err := op.Next()
		if err != nil {
			return 0, err
		}
		if !ok {
			return n, nil
		}
		n++
	}
}

// tsDistinctMeta is Distinct of a meta path on a time-series collection:
// the meta values of the entities that have a row the filter keeps, read
// as a block $group by entity. ok is false when the filter needs rows.
func (e *Engine) tsDistinctMeta(coll *catalog.Collection, parts []string, filter bson.Raw, o Options, add func(bson.RawValue)) (bool, error) {
	tso := coll.TimeSeries()
	if !isMetaPath(parts[0], tso.MetaField) || !o.allows(rewriteTSBlock) {
		return false, nil
	}
	p, err := e.newTSPlan(coll, filter, o)
	if err != nil || !p.split.blockOK {
		return false, err
	}
	// {m: "$<metaField>"} keeps an entity without a meta value apart from
	// one whose meta value is null.
	sp := &bgSpec{g: &groupSpec{id: objectExpr{names: []string{"m"}, exprs: []Expr{pathExpr{parts: []string{tso.MetaField}}}}},
		stage: "distinct", o: *tso}
	sp.keyOK(sp.g.id)
	p.kind, p.bg = tsBlock, sp
	p.decide()
	x := newExec(p.o, e.st)
	x.startBatch()
	defer x.flush()
	slots, charged, err := p.blockSlots(x, sp)
	defer x.mem.Shrink(charged)
	if err != nil {
		return true, err
	}
	for _, sl := range slots {
		if v, ok := lookup(sl.id.Value, "m"); ok {
			distinctValue(v, parts[1:], add)
		}
	}
	return true, nil
}
