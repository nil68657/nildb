package cmddoc

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/query"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// WithTimeSeries connects the time-series store. Without it DOC.CREATE
// ... TIMESERIES replies errTSDisabled, and so do DOC.INSERT, DOC.DELETE
// and DOC.STATS on a time-series collection the store already holds.
func WithTimeSeries(ts *tsstore.Store) Option {
	return func(h *handlers) { h.ts = ts }
}

var errTSDisabled = resp.Err("ERR time-series collections are not enabled in this server")

// refuseRedisNS refuses a DOC.* write to <db>.__ts, the hidden collection
// of the TS.* keys (design 9.2); nil for any other namespace.
func refuseRedisNS(ns string) resp.Reply {
	db, ok := catalog.IsRedisNS(ns)
	if !ok {
		return nil
	}
	return resp.Err(fmt.Sprintf("ERR %s holds the TS.* keys of database %d; use TS.* commands, DEL or FLUSHDB", ns, db))
}

// refuseTSIndex refuses DOC.CREATEINDEX and DOC.DROPINDEX on a
// time-series collection (decision A18); nil for an ordinary one.
func refuseTSIndex(coll *catalog.Collection) resp.Reply {
	if coll.TimeSeries() == nil {
		return nil
	}
	return resp.Err("ERR indexes are not supported on time-series collection " + coll.NS + " in v1")
}

func refuseTSUpdate(op writeOp, ns string) resp.Reply {
	name := "DOC.UPDATE"
	if op == opReplace {
		name = "DOC.REPLACE"
	}
	return resp.Err("ERR " + name + " is not supported on time-series collection " + ns)
}

// writeCtx binds one command's tsstore writes to its transaction and
// after-commit hooks. A Ctx built by hand in a test has no State; the
// interfaces then stay nil, and tsstore applies its cache changes at once.
func writeCtx(c *command.Ctx) *tsstore.WriteCtx {
	w := &tsstore.WriteCtx{Txn: c.Txn, Reader: c.Reader(), Now: c.Now, Seq: c.Store.VersionGen().Next(c.Now)}
	if c.State != nil {
		w.Hooks, w.State = c.State, c.State
	}
	return w
}

// createTimeSeries is DOC.CREATE ns TIMESERIES TIMEFIELD f [METAFIELD f]
// [GRANULARITY g | BUCKETSPAN s] [EXPIREAFTERSECONDS s] (design 9.1).
// Keywords ignore ASCII case and come in any order after TIMESERIES; a
// repeated or unknown keyword, or one without its value, is a syntax
// error.
func (h *handlers) createTimeSeries(ns string, args [][]byte) resp.Reply {
	if keyword(args[0]) != "TIMESERIES" {
		return resp.ErrSyntax
	}
	if h.ts == nil {
		return errTSDisabled
	}
	var o catalog.TimeSeriesOptions
	seen := make(map[string]bool)
	for i := 1; i < len(args); i += 2 {
		kw := keyword(args[i])
		if i+1 >= len(args) || seen[kw] {
			return resp.ErrSyntax
		}
		seen[kw] = true
		v := string(args[i+1])
		switch kw {
		case "TIMEFIELD":
			o.TimeField = v
		case "METAFIELD":
			o.MetaField = v
		case "GRANULARITY":
			o.Granularity = v
			if v == "" {
				// An empty value must fail the GRANULARITY check, not
				// read as "not given".
				o.Granularity = "''"
			}
		case "BUCKETSPAN":
			o.SpanSeconds = positiveOption(args[i+1])
		case "EXPIREAFTERSECONDS":
			o.ExpireAfterSeconds = positiveOption(args[i+1])
		default:
			return resp.ErrSyntax
		}
	}
	if seen["GRANULARITY"] && seen["BUCKETSPAN"] {
		// The catalog accepts a span equal to the one GRANULARITY
		// implies; DOC.CREATE refuses the pair outright. The checks
		// before this one in design 9.1's order still come first.
		g := o
		g.SpanSeconds = 0
		if err := catalog.ValidateTimeSeries(g); err != nil {
			return errReply(err)
		}
		return errReply(&doc.Error{Code: catalog.CodeInvalidOptions, Msg: "GRANULARITY and BUCKETSPAN cannot both be given"})
	}
	if _, err := h.cat.CreateTimeSeries(ns, o); err != nil {
		return errReply(err)
	}
	return resp.OK()
}

// positiveOption reads BUCKETSPAN or EXPIREAFTERSECONDS. Zero and values
// that are not integers become -1, which catalog.ValidateTimeSeries
// refuses with the option's own text; a negative value passes through.
func positiveOption(b []byte) int64 {
	n, ok := resp.ParseInt(b)
	if !ok || n == 0 {
		return -1
	}
	return n
}

// tsStats is DOC.STATS on a time-series collection (design 9.2): the
// row count, the approximate bytes of the collection's ts range, and the
// timeseries sub-document, whose last four fields come from tsstore's
// Collection.Stats.
func (h *handlers) tsStats(c *command.Ctx, coll *catalog.Collection) resp.Reply {
	if h.ts == nil {
		return errTSDisabled
	}
	tsc, err := h.ts.Collection(coll)
	if err != nil {
		return errReply(err)
	}
	st, err := tsc.Stats(c.Reader())
	if err != nil {
		return errReply(err)
	}
	count, err := tsCount(c, tsc)
	if err != nil {
		return errReply(err)
	}
	var size int64
	lo, hi := layout.TSCollBounds(coll.ID)
	if sizes, err := c.Store.ApproxSizes(store.CFTS, [][2][]byte{{lo, hi}}); err == nil && len(sizes) == 1 {
		size = int64(sizes[0])
	}
	o := tsc.Opts
	strOrNull := func(s string) resp.Reply {
		if s == "" {
			return resp.Null()
		}
		return resp.Str(s)
	}
	expire := resp.Null()
	if o.ExpireAfterSeconds > 0 {
		expire = resp.Int(o.ExpireAfterSeconds)
	}
	return resp.Map(
		resp.Str("ns"), resp.Str(coll.NS),
		resp.Str("count"), resp.Int(count),
		resp.Str("size"), resp.Int(size),
		resp.Str("nindexes"), resp.Int(0),
		resp.Str("indexSizes"), resp.Map(),
		resp.Str("created_ms"), resp.Int(coll.Created),
		resp.Str("timeseries"), resp.Map(
			resp.Str("timeField"), resp.Str(o.TimeField),
			resp.Str("metaField"), strOrNull(o.MetaField),
			resp.Str("granularity"), strOrNull(o.Granularity),
			resp.Str("bucketSpanSeconds"), resp.Int(o.SpanSeconds),
			resp.Str("partitionSeconds"), resp.Int(o.PartitionSeconds),
			resp.Str("expireAfterSeconds"), expire,
			resp.Str("entities"), resp.Int(int64(st.Entities)),
			resp.Str("parts"), resp.Int(st.Parts),
			resp.Str("headRows"), resp.Int(st.HeadRows),
			resp.Str("watermark"), resp.Int(st.Watermark),
		),
	)
}

// tsCount counts a time-series collection's rows the way decision A36
// gives: the row count of every stored part's header, and decoded rows
// only where Series cannot answer from a header (a window with unsealed
// rows, a part the TTL clamp cuts). Rows the clamp hides and rows a
// delete marker removed are not counted. Inside EXEC the view reads
// through the transaction, so the count includes its own inserts.
//
// Every entity is read through one cursor, in the version order Entities
// gives (design 4.6 step 6): the entities share one header iterator per
// partition, and when more than 16 of them lack a complete tail, as every
// entity does inside EXEC, one pass over the head.
func tsCount(c *command.Ctx, tsc *tsstore.Collection) (int64, error) {
	var r store.Reader // nil: a command-scoped snapshot
	if c.InExec {
		r = c.Reader()
	}
	v, err := tsc.NewView(r, tsstore.ReadOpts{AsOf: c.Now})
	if err != nil {
		return 0, err
	}
	defer v.Close()
	ents, err := v.Entities()
	if err != nil {
		return 0, err
	}
	fromHeader := func(*tscodec.Header) bool { return true }
	cu := v.Cursor(ents, math.MinInt64, math.MaxInt64)
	defer cu.Close()
	var n int64
	for _, e := range ents {
		err := cu.Series(e, math.MinInt64, math.MaxInt64, false, []uint32{}, fromHeader, func(h *tscodec.Header, b *tscodec.Block) error {
			if b == nil {
				n += int64(h.Rows)
			} else {
				n += int64(b.N)
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return n, nil
}

// tsInsertArgs is DOC.INSERT on a time-series collection as its KeysFunc
// parsed it.
type tsInsertArgs struct {
	tsc     *tsstore.Collection
	docs    []bson.Raw
	ordered bool
}

// tsInsertKeys is DOC.INSERT's KeysFunc for a time-series collection
// (design 4.1). Documents are parsed once, without doc.ValidateInsert,
// which would generate an _id (decision A17). The lock set is the
// collection's shared lock plus the entity-creation stripes of every
// document that tsstore's Insert will take; a document it is sure to
// refuse takes no stripe.
func (h *handlers) tsInsertKeys(coll *catalog.Collection, args [][]byte, ordered bool) ([]store.LockKey, any, error) {
	if h.ts == nil {
		return nil, nil, command.Fail(errTSDisabled)
	}
	tsc, err := h.ts.Collection(coll)
	if err != nil {
		return nil, nil, fail(err)
	}
	p := &tsInsertArgs{tsc: tsc, ordered: ordered, docs: make([]bson.Raw, 0, len(args))}
	var lockable []bson.Raw
	for _, a := range args {
		d, err := doc.ParseEJSON(a)
		if err != nil {
			return nil, nil, fail(err)
		}
		p.docs = append(p.docs, d)
		if !tsRefused(&tsc.Opts, d) {
			lockable = append(lockable, d)
		}
	}
	keys := []store.LockKey{catalog.CollLock(coll.ID, false)}
	keys = append(keys, tsc.LockKeys(lockable)...)
	return keys, p, nil
}

// tsRefused reports a document that tsstore's Insert refuses whatever the
// store holds: more than 4,194,304 bytes, a top-level name with a leading
// '$', a '.' or a repeat, a time field that is missing or not a Date, or
// an array meta field. It must never report a document Insert would
// write, or that write would create its entity without the stripe lock.
func tsRefused(o *catalog.TimeSeriesOptions, d bson.Raw) bool {
	const maxMeasurement = 4194304
	if len(d) > maxMeasurement {
		return true
	}
	elems, err := d.Elements()
	if err != nil {
		return true
	}
	seen := make(map[string]bool, len(elems))
	haveTime := false
	for _, el := range elems {
		name := el.Key()
		if strings.HasPrefix(name, "$") || strings.IndexByte(name, '.') >= 0 || seen[name] {
			return true
		}
		seen[name] = true
		v := el.Value()
		switch {
		case name == o.TimeField:
			if v.Type != bson.TypeDateTime {
				return true
			}
			haveTime = true
		case o.MetaField != "" && name == o.MetaField:
			if v.Type == bson.TypeArray {
				return true
			}
		}
	}
	return !haveTime
}

// tsInsert writes the documents through tsstore (design 4.1) into the
// command's transaction, whose after-commit hooks update tsstore's
// caches. The reply is DOC.INSERT's {n, ids, writeErrors}: n counts the
// documents taken, a document older than the collection's TTL included
// (it is counted and not written), and ids holds each taken document's
// own _id, or null when it has none.
func (h *handlers) tsInsert(c *command.Ctx, p *tsInsertArgs) resp.Reply {
	n, ierrs := p.tsc.Insert(writeCtx(c), p.docs, p.ordered)
	refused := make(map[int]bool, len(ierrs))
	errs := make([]writeError, len(ierrs))
	for i, e := range ierrs {
		refused[e.Index] = true
		errs[i] = writeError{index: e.Index, code: e.Code, msg: e.Msg}
	}
	ids := make([]resp.Reply, 0, n)
	for i, d := range p.docs {
		if refused[i] {
			if p.ordered {
				break
			}
			continue
		}
		if id, err := d.LookupErr("_id"); err == nil {
			ids = append(ids, valueReply(id))
		} else {
			ids = append(ids, resp.Null())
		}
	}
	return insertReply(c, n, ids, errs)
}

// tsDeleteArgs is DOC.DELETE on a time-series collection as its KeysFunc
// parsed it: which entities, by meta value, and which closed time ranges.
type tsDeleteArgs struct {
	tsc    *tsstore.Collection
	meta   *doc.Matcher // nil: every entity
	ranges []timeRange  // sorted and disjoint; empty: nothing matches
}

type timeRange struct{ from, to int64 }

// tsDeleteKeys is DOC.DELETE's KeysFunc for a time-series collection
// (design 4.9): MULTI and a filter whose predicates name only the meta
// field (and its sub-paths) and the time field, under the collection's
// exclusive lock.
func (h *handlers) tsDeleteKeys(p *writeArgs) ([]store.LockKey, any, error) {
	if h.ts == nil {
		return nil, nil, command.Fail(errTSDisabled)
	}
	o := p.coll.TimeSeries()
	refusal := tsDeleteRefusal(p.coll.NS, o)
	if !p.multi {
		return nil, nil, command.Fail(refusal)
	}
	// Compiling the whole filter first gives a malformed one the usual
	// parse error.
	if _, err := query.Matcher(p.filter); err != nil {
		return nil, nil, fail(err)
	}
	sp := tsSplitter{metaField: o.MetaField, timeField: o.TimeField, ranges: []timeRange{{math.MinInt64, math.MaxInt64}}}
	if !sp.split(p.filter) {
		return nil, nil, command.Fail(refusal)
	}
	tsc, err := h.ts.Collection(p.coll)
	if err != nil {
		return nil, nil, fail(err)
	}
	a := &tsDeleteArgs{tsc: tsc, ranges: sp.ranges}
	if len(sp.meta) > 0 {
		if a.meta, err = query.Matcher(andOf(sp.meta)); err != nil {
			return nil, nil, fail(err)
		}
	}
	p.ts = a
	return []store.LockKey{catalog.CollLock(p.coll.ID, true)}, p, nil
}

func tsDeleteRefusal(ns string, o *catalog.TimeSeriesOptions) resp.Reply {
	on := o.TimeField
	if o.MetaField != "" {
		on = o.MetaField + " and " + o.TimeField
	}
	return resp.Err("ERR DOC.DELETE on time-series collection " + ns + " needs MULTI and a filter on " + on + " only")
}

// tsDelete runs DOC.DELETE on a time-series collection: one
// tsstore.DeleteRange per matching entity and time range, each writing
// delete markers that the sealer applies when it seals those windows
// again. n counts the samples deleted. Inside EXEC the view lists the
// entities that earlier commands of the same EXEC created, so their rows
// go as well as the rows that EXEC added to an existing entity.
func (h *handlers) tsDelete(c *command.Ctx, p *writeArgs) resp.Reply {
	a := p.ts
	if len(a.ranges) == 0 {
		return deleteReply(0)
	}
	v, err := a.tsc.NewView(c.Reader(), tsstore.ReadOpts{})
	if err != nil {
		return errReply(err)
	}
	ents, err := v.Entities()
	v.Close()
	if err != nil {
		return errReply(err)
	}
	var match []*tsstore.Entity
	for _, e := range ents {
		if a.meta != nil {
			ok, err := a.meta.Match(metaDoc(a.tsc.Opts.MetaField, e.Meta))
			if err != nil {
				return errReply(err)
			}
			if !ok {
				continue
			}
		}
		match = append(match, e)
	}
	w := writeCtx(c)
	var n int64
	for _, e := range match {
		for _, r := range a.ranges {
			d, err := a.tsc.DeleteRange(w, e, r.from, r.to)
			if err != nil {
				return errReply(err)
			}
			n += d
		}
	}
	return deleteReply(int(n))
}

// metaDoc is the document a meta filter is matched against: {<metaField>:
// meta}, or {} for an entity whose documents had no meta field.
func metaDoc(field string, meta bson.RawValue) bson.Raw {
	if field == "" || meta.Type == 0 {
		return emptyDoc
	}
	b := binary.LittleEndian.AppendUint32(nil, 0)
	b = append(b, byte(meta.Type))
	b = append(append(b, field...), 0)
	b = append(b, meta.Value...)
	b = append(b, 0)
	binary.LittleEndian.PutUint32(b, uint32(len(b)))
	return b
}

var emptyDoc = bson.Raw{5, 0, 0, 0, 0}

// andOf joins single-condition documents into one filter.
func andOf(conds []bson.Raw) bson.Raw {
	if len(conds) == 1 {
		return conds[0]
	}
	arr := make(bson.A, len(conds))
	for i, d := range conds {
		arr[i] = d
	}
	b, err := bson.Marshal(bson.D{{Key: "$and", Value: arr}})
	if err != nil {
		panic(err) // every element is a valid document
	}
	return b
}

// tsSplitter divides a DOC.DELETE filter into meta conditions, kept as
// documents for one matcher over entity meta values, and time
// predicates, intersected into closed ranges.
type tsSplitter struct {
	metaField, timeField string
	meta                 []bson.Raw
	ranges               []timeRange
}

// split reads one filter document; false means it names something other
// than the meta and time fields, or uses an operator on the time field
// that is not $eq, $gt, $gte, $lt, $lte or $in.
func (sp *tsSplitter) split(filter bson.Raw) bool {
	elems, err := filter.Elements()
	if err != nil {
		return false
	}
	for _, el := range elems {
		key, v := el.Key(), el.Value()
		switch {
		case key == "$comment":
		case key == "$and":
			subs, ok := subDocs(v)
			if !ok {
				return false
			}
			for _, s := range subs {
				if !sp.split(s) {
					return false
				}
			}
		case key == "$or" || key == "$nor":
			subs, ok := subDocs(v)
			if !ok {
				return false
			}
			for _, s := range subs {
				if !sp.metaOnly(s) {
					return false
				}
			}
			sp.meta = append(sp.meta, oneElem(el))
		case sp.isMeta(key):
			sp.meta = append(sp.meta, oneElem(el))
		case key == sp.timeField:
			set, ok := timeSet(v)
			if !ok {
				return false
			}
			sp.ranges = intersect(sp.ranges, set)
		default:
			return false
		}
	}
	return true
}

func (sp *tsSplitter) isMeta(path string) bool {
	m := sp.metaField
	return m != "" && (path == m || strings.HasPrefix(path, m+"."))
}

// metaOnly reports whether every condition of d names the meta field.
func (sp *tsSplitter) metaOnly(d bson.Raw) bool {
	elems, err := d.Elements()
	if err != nil {
		return false
	}
	for _, el := range elems {
		switch key := el.Key(); key {
		case "$comment":
		case "$and", "$or", "$nor":
			subs, ok := subDocs(el.Value())
			if !ok {
				return false
			}
			for _, s := range subs {
				if !sp.metaOnly(s) {
					return false
				}
			}
		default:
			if !sp.isMeta(key) {
				return false
			}
		}
	}
	return true
}

// subDocs returns the documents of a $and, $or or $nor array.
func subDocs(v bson.RawValue) ([]bson.Raw, bool) {
	if v.Type != bson.TypeArray {
		return nil, false
	}
	vals, err := bson.Raw(v.Value).Values()
	if err != nil {
		return nil, false
	}
	out := make([]bson.Raw, 0, len(vals))
	for _, x := range vals {
		if x.Type != bson.TypeEmbeddedDocument {
			return nil, false
		}
		out = append(out, bson.Raw(x.Value))
	}
	return out, true
}

// oneElem wraps one element in a document.
func oneElem(el bson.RawElement) bson.Raw {
	b := binary.LittleEndian.AppendUint32(nil, uint32(len(el)+5))
	b = append(b, el...)
	return append(b, 0)
}

// timeSet returns the times one time-field condition matches. The time
// field always holds a Date, so a comparison with any other type matches
// nothing, as MongoDB's type bracketing gives.
func timeSet(v bson.RawValue) ([]timeRange, bool) {
	if v.Type != bson.TypeEmbeddedDocument {
		return pointSet(v), true
	}
	ops, err := bson.Raw(v.Value).Elements()
	if err != nil || len(ops) == 0 || !strings.HasPrefix(ops[0].Key(), "$") {
		return nil, true // equality with a document
	}
	set := []timeRange{{math.MinInt64, math.MaxInt64}}
	for _, op := range ops {
		x := op.Value()
		ms, isDate := x.DateTimeOK()
		var s []timeRange
		switch op.Key() {
		case "$eq":
			s = pointSet(x)
		case "$in":
			vals, ok := subValues(x)
			if !ok {
				return nil, false
			}
			for _, iv := range vals {
				s = append(s, pointSet(iv)...)
			}
			s = normalize(s)
		case "$gt":
			if isDate && ms < math.MaxInt64 {
				s = []timeRange{{ms + 1, math.MaxInt64}}
			}
		case "$gte":
			if isDate {
				s = []timeRange{{ms, math.MaxInt64}}
			}
		case "$lt":
			if isDate && ms > math.MinInt64 {
				s = []timeRange{{math.MinInt64, ms - 1}}
			}
		case "$lte":
			if isDate {
				s = []timeRange{{math.MinInt64, ms}}
			}
		default:
			return nil, false
		}
		set = intersect(set, s)
	}
	return set, true
}

func pointSet(v bson.RawValue) []timeRange {
	if ms, ok := v.DateTimeOK(); ok {
		return []timeRange{{ms, ms}}
	}
	return nil
}

func subValues(v bson.RawValue) ([]bson.RawValue, bool) {
	if v.Type != bson.TypeArray {
		return nil, false
	}
	vals, err := bson.Raw(v.Value).Values()
	return vals, err == nil
}

// normalize sorts ranges and merges those that overlap or touch.
func normalize(s []timeRange) []timeRange {
	slices.SortFunc(s, func(a, b timeRange) int {
		switch {
		case a.from < b.from:
			return -1
		case a.from > b.from:
			return 1
		}
		return 0
	})
	out := s[:0]
	for _, r := range s {
		if n := len(out); n > 0 && (out[n-1].to == math.MaxInt64 || r.from <= out[n-1].to+1) {
			out[n-1].to = max(out[n-1].to, r.to)
			continue
		}
		out = append(out, r)
	}
	return out
}

// intersect returns the times both sorted, disjoint range lists hold.
func intersect(a, b []timeRange) []timeRange {
	var out []timeRange
	for i, j := 0, 0; i < len(a) && j < len(b); {
		lo, hi := max(a[i].from, b[j].from), min(a[i].to, b[j].to)
		if lo <= hi {
			out = append(out, timeRange{lo, hi})
		}
		if a[i].to < b[j].to {
			i++
		} else {
			j++
		}
	}
	return out
}
