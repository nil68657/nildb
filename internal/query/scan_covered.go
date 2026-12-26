package query

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/keyenc"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Covered index-only scans (design section 7.3). A plan over a btree index
// skips the row fetch when:
//
//  1. the index is ready, a btree and not multikey;
//  2. Matcher.CoveredBy(index fields and _id) holds;
//  3. every field the rest of the query reads is an index field or _id,
//     which non-unique keys end with and unique ones store as the value;
//  4. every value that reaches the output, through a projection, a group
//     key or $min/$max, has a type the filter fixes to one keyenc decodes
//     exactly: String, ObjectId, Bool, Date, Timestamp or BinData. keyenc
//     folds numbers (1 and 1.0 encode alike and decode as int32), so a
//     numeric value would change its BSON type; values used only by a
//     predicate, a sort, $count or {$sum: <constant>} need no such proof;
//  5. those output fields are never null or missing, which the same
//     predicate guarantees: keyenc writes both as TNull, while the fetch
//     plan leaves a missing field out.
//
// The scan decodes the fields the query reads from each key and builds a
// row of them: _id first, then index fields in key order, with null
// values left out. It runs the whole filter on that row, which by rule 2
// answers as the stored document would, so bounds wider than the filter
// (a second range on one field, a field after a range) stay correct. A
// covered projection of two or more fields writes them in index key
// order, where the fetch plan keeps the stored order.
//
// _id index plans read the doc column family, which holds whole rows, so
// they stay on docScan and docGet.

// coverNeed is what the stages after a source read from its rows.
type coverNeed struct {
	ok      bool     // false: the stages read whole documents
	paths   []string // fields read where type does not matter (sort keys)
	outputs []string // fields whose values reach the output (rules 4 and 5)
}

// coverSafe lists the keyenc type classes Decode returns unchanged.
var coverSafe = map[byte]bool{
	keyenc.TString: true, keyenc.TOID: true, keyenc.TBool: true,
	keyenc.TDate: true, keyenc.TTimestamp: true, keyenc.TBinData: true,
}

// coveredSource returns sp rewritten to an index-only scan when the plan
// qualifies, else nil. filter is the raw filter m compiled from.
func (e *Engine) coveredSource(coll *catalog.Collection, sp *srcPlan, m *doc.Matcher, filter bson.Raw, preds []doc.Predicate, need coverNeed, o Options) *srcPlan {
	c := sp.cand
	if !o.allows(rewriteCovered) || !need.ok || c == nil || c.ix == nil || c.empty ||
		c.ix.Kind != catalog.Btree || c.ix.State != catalog.Ready || c.multikey() {
		return nil
	}
	fields := c.ix.Fields()
	if !slices.Contains(fields, "_id") {
		fields = append(fields, "_id")
	}
	var read []string
	if m != nil && !m.MatchAll() {
		if !m.CoveredBy(fields) {
			return nil
		}
		read = filterPaths(filter)
	}
	read = append(read, need.paths...)
	read = append(read, need.outputs...)
	for _, f := range read {
		if !slices.Contains(fields, f) {
			return nil
		}
	}
	for _, f := range need.outputs {
		classes, known := provenClasses(preds, f)
		if !known {
			return nil
		}
		for _, cl := range classes {
			if !coverSafe[cl] {
				return nil
			}
		}
	}
	lay, ok := newCoverLayout(c.ix, read)
	if !ok {
		return nil
	}
	cov := *sp
	cov.covered = true
	id, ix, ranges, rev := coll.ID, c.ix, c.ranges, sp.rev
	cov.open = func(x *Exec, f *doc.Matcher) Operator {
		return &coveredScan{x: x, coll: id, ix: ix, ranges: ranges, reverse: rev, filter: f, lay: lay}
	}
	return &cov
}

// inclusionPaths returns the fields an inclusion projection outputs, _id
// among them unless the projection drops it. ok is false for an empty
// projection (whole documents) and for an exclusion projection.
func inclusionPaths(p bson.Raw) (paths []string, ok bool) {
	if emptyDoc(p) {
		return nil, false
	}
	ok = true
	keepID := true
	var walk func(prefix string, d []byte)
	walk = func(prefix string, d []byte) {
		it := iterDoc(d)
		for e, more := it.next(); more; e, more = it.next() {
			path := string(e.name)
			if prefix != "" {
				path = prefix + "." + path
			}
			v := e.value()
			_, isNum := numOf(v)
			switch {
			case v.Type == bson.TypeEmbeddedDocument:
				walk(path, v.Value)
			case v.Type != bson.TypeBoolean && !isNum:
				ok = false
			case path == "_id":
				keepID = truthy(v)
			case !truthy(v):
				ok = false
			default:
				paths = append(paths, path)
			}
		}
		if it.bad {
			ok = false
		}
	}
	walk("", p)
	if len(paths) == 0 && !keepID {
		ok = false
	}
	if keepID {
		paths = append(paths, "_id")
	}
	return paths, ok
}

// groupNeed is what a $group reads: the fields of its key, and of $min and
// $max over a field. Any other accumulator except $count and a $sum of a
// constant reads whole values the covered row may not hold exactly.
func groupNeed(g *groupSpec) coverNeed {
	out, ok := exprPaths(g.id, nil)
	for _, f := range g.fields {
		switch f.op {
		case "$count":
			continue
		case "$sum":
			if _, isConst := f.expr.(constExpr); isConst {
				continue
			}
		case "$min", "$max":
			if p, isPath := f.expr.(pathExpr); isPath && len(p.parts) > 0 {
				out = append(out, strings.Join(p.parts, "."))
				continue
			}
		}
		ok = false
	}
	return coverNeed{ok: ok, outputs: out}
}

// exprPaths appends the field paths e reads to out. ok is false when e
// reads the whole document ($$ROOT) or holds an expression this walk does
// not know, so that a new expression type keeps the fetch until it is
// added here.
func exprPaths(e Expr, out []string) ([]string, bool) {
	all := func(es ...Expr) ([]string, bool) {
		for _, x := range es {
			if x == nil {
				continue
			}
			var ok bool
			if out, ok = exprPaths(x, out); !ok {
				return out, false
			}
		}
		return out, true
	}
	switch e := e.(type) {
	case constExpr, removeExpr:
		return out, true
	case pathExpr:
		if len(e.parts) == 0 {
			return out, false
		}
		return append(out, strings.Join(e.parts, ".")), true
	case objectExpr:
		return all(e.exprs...)
	case arrayExpr:
		return all(e.exprs...)
	case funcExpr:
		return all(e.args...)
	case andExpr:
		return all(e...)
	case orExpr:
		return all(e...)
	case ifNullExpr:
		return all(e...)
	case condExpr:
		return all(e.ifE, e.thenE, e.elseE)
	case switchExpr:
		out, ok := all(e.cases...)
		if !ok {
			return out, false
		}
		out, ok = all(e.thens...)
		if !ok {
			return out, false
		}
		return all(e.dflt)
	case datePartExpr:
		return all(e.date, e.tz.e)
	case dateTruncExpr:
		return all(e.date, e.unit.e, e.binSize.e, e.tz.e, e.sow.e)
	case dateAddExpr:
		return all(e.date, e.unit.e, e.amount.e, e.tz.e)
	case dateDiffExpr:
		return all(e.start, e.end, e.unit.e, e.tz.e, e.sow.e)
	case dateToStringExpr:
		return all(e.date, e.format.e, e.tz.e, e.onNull)
	case strftimeExpr:
		return all(e.format, e.date, e.mods)
	}
	return out, false
}

// provenClasses returns the keyenc type classes the top-level predicates
// on field leave possible, intersected over every predicate that restricts
// it; known is false when none does. Each predicate is necessary on its
// own, and $eq, $in and the range operators (by MongoDB's type bracketing)
// match only values of their operands' classes. Null, undefined, MinKey
// and MaxKey operands restrict nothing here.
func provenClasses(preds []doc.Predicate, field string) (classes []byte, known bool) {
	for _, p := range preds {
		if p.Field != field {
			continue
		}
		switch p.Op {
		case doc.OpEq, doc.OpIn, doc.OpGt, doc.OpGte, doc.OpLt, doc.OpLte:
		default:
			continue
		}
		set, ok := classesOf(p.Values)
		if !ok {
			continue
		}
		if !known {
			classes, known = set, true
			continue
		}
		classes = slices.DeleteFunc(classes, func(c byte) bool { return !slices.Contains(set, c) })
	}
	return classes, known
}

// classesOf returns the distinct type classes of vals; ok is false when
// one of them restricts nothing.
func classesOf(vals []bson.RawValue) ([]byte, bool) {
	set := []byte{}
	for _, v := range vals {
		if nullish(v) || v.Type == bson.TypeUndefined {
			return nil, false
		}
		if c := keyenc.TypeOrder(v.Type); !slices.Contains(set, c) {
			set = append(set, c)
		}
	}
	return set, true
}

// coverLayout is how a covered scan turns one index key into a row: which
// key fields to decode (slot -1 skips one), whether _id comes from the key
// tail or value, and how the slots nest into the row document.
type coverLayout struct {
	keySlots []int
	idSlot   int // -1 when _id is not read or is an index field itself
	nslots   int
	root     coverNode
}

type coverNode struct {
	name string
	slot int // a leaf's slot; -1 for a document holding kids
	kids []*coverNode
}

// newCoverLayout plans the rows for the fields in read (a set, any order).
// ok is false when one read path is a prefix of another, which one row
// cannot hold as both a value and a document.
func newCoverLayout(ix *catalog.Index, read []string) (*coverLayout, bool) {
	lay := &coverLayout{keySlots: make([]int, len(ix.Keys)), idSlot: -1, root: coverNode{slot: -1}}
	for i := range lay.keySlots {
		lay.keySlots[i] = -1
	}
	var order []string
	if slices.Contains(read, "_id") {
		if i := slices.IndexFunc(ix.Keys, func(k catalog.Key) bool { return k.Field == "_id" }); i >= 0 {
			lay.keySlots[i] = 0
		} else {
			lay.idSlot = 0
		}
		order = append(order, "_id")
	}
	for i, k := range ix.Keys {
		if k.Field == "_id" || !slices.Contains(read, k.Field) || slices.Contains(order, k.Field) {
			continue
		}
		lay.keySlots[i] = len(order)
		order = append(order, k.Field)
	}
	lay.nslots = len(order)
	for slot, path := range order {
		for _, other := range order {
			if strings.HasPrefix(other, path+".") {
				return nil, false
			}
		}
		n := &lay.root
		parts := strings.Split(path, ".")
		for j, part := range parts {
			var kid *coverNode
			for _, k := range n.kids {
				if k.name == part {
					kid = k
				}
			}
			if kid == nil {
				kid = &coverNode{name: part, slot: -1}
				n.kids = append(n.kids, kid)
			}
			if j == len(parts)-1 {
				kid.slot = slot
			}
			n = kid
		}
	}
	return lay, true
}

// present reports whether n holds a value that is not null.
func (n *coverNode) present(vals []bson.RawValue) bool {
	if n.slot >= 0 {
		return vals[n.slot].Type != bson.TypeNull
	}
	for _, k := range n.kids {
		if k.present(vals) {
			return true
		}
	}
	return false
}

// write appends n's kids to the open document of w, leaving out nulls and
// documents with nothing in them.
func (n *coverNode) write(w *builder, vals []bson.RawValue) {
	for _, k := range n.kids {
		if !k.present(vals) {
			continue
		}
		if k.slot >= 0 {
			w.elem(k.name, vals[k.slot])
			continue
		}
		w.beginElem(bson.TypeEmbeddedDocument, k.name)
		k.write(w, vals)
		w.end()
	}
}

var emptyRow = bson.Raw{5, 0, 0, 0, 0}

// coveredScan reads index entries over sorted, disjoint key ranges and
// yields rows built from the keys alone. Each entry is charged as one
// document read, so the row cap, the bucket and the deadline behave as on
// the fetch path. Rows come out in index order (reverse order for a
// reverse scan).
type coveredScan struct {
	x       *Exec
	coll    uint32
	ix      *catalog.Index
	ranges  []keyRange
	reverse bool
	filter  *doc.Matcher
	lay     *coverLayout

	it   store.Iterator
	ri   int
	last []byte
	done bool
	vals []bson.RawValue
	w    builder
}

func (s *coveredScan) open() error {
	for s.ri < len(s.ranges) {
		r := s.ranges[s.ri]
		if s.reverse {
			r = s.ranges[len(s.ranges)-1-s.ri]
		}
		lo, hi := r.lo, r.hi
		if s.last != nil {
			if s.reverse {
				hi = s.last
			} else if next := plusByte(s.last, 0); bytes.Compare(next, lo) > 0 {
				lo = next
			}
		}
		if bytes.Compare(lo, hi) >= 0 {
			s.ri++
			s.last = nil
			continue
		}
		it, err := s.x.iter(store.CFIdx, lo, hi, false, false)
		if err != nil {
			return err
		}
		s.it = it
		if s.reverse {
			it.SeekToLast()
		} else {
			it.SeekToFirst()
		}
		return nil
	}
	s.done = true
	return nil
}

func (s *coveredScan) Next() (Row, bool, error) {
	for !s.done {
		if s.it == nil {
			if err := s.open(); err != nil {
				return Row{}, false, err
			}
			continue
		}
		if !s.it.Valid() {
			err := s.it.Err()
			s.it.Close()
			s.it = nil
			if err != nil {
				return Row{}, false, s.x.readErr(err)
			}
			s.ri++
			s.last = nil
			continue
		}
		k, v := s.it.Key(), s.it.Value()
		if err := s.x.row(len(k) + len(v)); err != nil {
			return Row{}, false, err
		}
		s.last = append(s.last[:0], k...)
		row, ok, err := s.build(k, v)
		if err != nil {
			return Row{}, false, err
		}
		if s.reverse {
			s.it.Prev()
		} else {
			s.it.Next()
		}
		if ok {
			return row, true, nil
		}
	}
	return Row{}, false, nil
}

// build decodes one entry into a row and runs the filter on it.
func (s *coveredScan) build(k, v []byte) (Row, bool, error) {
	if s.lay.nslots == 0 && s.filter == nil {
		return Row{Doc: emptyRow}, true, nil
	}
	if s.vals == nil {
		s.vals = make([]bson.RawValue, s.lay.nslots)
	}
	rest := k[4:]
	for i, key := range s.ix.Keys {
		var val bson.RawValue
		var err error
		switch slot := s.lay.keySlots[i]; {
		case slot < 0 && key.Desc:
			rest, err = keyenc.SkipDesc(rest)
		case slot < 0:
			rest, err = keyenc.Skip(rest)
		case key.Desc:
			val, rest, err = keyenc.DecodeDesc(rest)
			s.vals[slot] = val
		default:
			val, rest, err = keyenc.Decode(rest)
			s.vals[slot] = val
		}
		if err != nil {
			return Row{}, false, fmt.Errorf("query: index %s entry %x: %w", s.ix.Name, k, err)
		}
	}
	id := rest
	if s.ix.Unique {
		id = v
	}
	if s.lay.idSlot >= 0 {
		val, _, err := keyenc.Decode(id)
		if err != nil {
			return Row{}, false, fmt.Errorf("query: index %s entry %x: %w", s.ix.Name, k, err)
		}
		s.vals[s.lay.idSlot] = val
	}
	s.w.b = s.w.b[:0]
	s.w.begin()
	s.lay.root.write(&s.w, s.vals)
	d := bson.Raw(clone(s.w.end()))
	if s.filter != nil {
		ok, err := s.filter.Match(d)
		if err != nil || !ok {
			return Row{}, false, err
		}
	}
	return Row{Doc: d, ID: clone(id)}, true, nil
}

func (s *coveredScan) Suspend() {
	if s.it != nil {
		s.it.Close()
		s.it = nil
	}
}

func (s *coveredScan) Close() {
	s.Suspend()
	s.done = true
}
