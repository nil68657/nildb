package sqlfront

import "go.mongodb.org/mongo-driver/v2/bson"

// bindFrom resolves the FROM clause (design section 8.9). A single table is
// a collection, or a child table read by unwinding its parent's array. A
// join is accepted only between a table and its child table on
// <parent>._id = <child>.<parent>_id, in either order, with any aliases,
// as JOIN, INNER JOIN or LEFT [OUTER] JOIN. Every other join is refused.
func (b *binder) bindFrom(src *Source) {
	first := b.tableRef(src.Table, src.Alias)
	f := &fromClause{refs: []*tableRef{first}}
	b.from = f
	if len(src.Joins) == 0 {
		f.ns = first.table.NS
		if first.table.Parent != nil {
			b.childRef(first)
			f.array = first.array
		}
		return
	}
	if len(src.Joins) > 1 {
		b.fail(newError(msgJoin, src.Joins[1].Pos))
	}
	j := src.Joins[0]
	second := b.tableRef(j.Table, j.Alias)
	f.refs = append(f.refs, second)
	parent, child := first, second
	if first.table.Parent != nil {
		parent, child = second, first
	}
	if parent.table.Parent != nil || child.table.Parent != parent.table {
		b.fail(newError(msgJoin, j.Pos))
	}
	b.childRef(child)
	f.ns, f.array = parent.table.NS, child.array
	// A LEFT JOIN keeps the unmatched rows of its left table. Every
	// element has its parent, so only a parent on the left needs them.
	f.left = j.Kind == JoinLeft && parent == first
	eq, ok := b.bindExpr(j.On, inJoin).(*binaryNode)
	if !ok || eq.op != "=" {
		b.fail(newError(msgJoin, j.Pos))
	}
	x, okX := eq.x.(*colRef)
	y, okY := eq.y.(*colRef)
	if !okX || !okY {
		b.fail(newError(msgJoin, j.Pos))
	}
	if x.ref == child {
		x, y = y, x
	}
	if x.ref != parent || y.ref != child || x.col.Path != "_id" || x.col.ParentKey || !y.col.ParentKey {
		b.fail(newError(msgJoin, j.Pos))
	}
}

func (b *binder) tableRef(name Ident, alias *Ident) *tableRef {
	t := b.schema.FindTable(name.Name)
	if t == nil {
		b.fail(errNoSuchTable(name.Name, name.Pos))
	}
	r := &tableRef{table: t, name: name.Name}
	if alias != nil {
		r.name = alias.Name
	}
	return r
}

func (b *binder) childRef(r *tableRef) { r.child, r.array = true, r.table.ArrayPath }

// beforeUnwind reports whether a WHERE conjunct reads only parent fields,
// so it can filter documents before the $unwind: no child column other
// than the parent key, which reads the parent _id.
func (f *fromClause) beforeUnwind(n node) bool {
	if f.array == "" {
		return true
	}
	ok := true
	walk(n, func(m node) {
		if c, isCol := m.(*colRef); isCol && c.ref.child && !c.col.ParentKey {
			ok = false
		}
	})
	return ok
}

// unwindStages are the stages that turn parent documents into child rows
// (design section 8.9). An inner join keeps only parents whose field is an
// array, because $unwind passes a non-array through as one element, and
// after the unwind only elements that are documents, as nlq.Table.Rows
// does. A LEFT JOIN keeps parents without elements, whose child columns
// then read as missing.
func (f *fromClause) unwindStages() []any {
	path := "$" + f.array
	if f.left {
		return []any{bson.D{{Key: "$unwind", Value: bson.D{
			{Key: "path", Value: path},
			{Key: "preserveNullAndEmptyArrays", Value: true},
		}}}}
	}
	return []any{bson.D{{Key: "$unwind", Value: path}}}
}

// arrayTest is the pre-unwind filter of an inner join and the post-unwind
// element test.
func (f *fromClause) arrayTest() bson.E {
	return bson.E{Key: f.array, Value: bson.D{{Key: "$type", Value: "array"}}}
}

func (f *fromClause) elementTest() bson.E {
	return bson.E{Key: f.array, Value: bson.D{{Key: "$type", Value: "object"}}}
}
