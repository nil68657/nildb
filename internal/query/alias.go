package query

import (
	"strings"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/doc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Field aliases on the read path (docs/design/server-aliases.md 2.6, 2.8,
// 5 and 6). PlanFind, PlanPipeline, Count and Distinct load the
// collection's alias set once, and when it is not nil they rewrite the
// command's BSON arguments into stored paths before anything else reads
// them: the filter, sort, projection and hint key of a find, the field and
// filter of a distinct, and every path of a pipeline. The compilers, the
// planner and the per-document code then see stored paths only, so a
// query that names an alias gets the plan the same query gets with stored
// paths, and a plan keeps the resolution it compiled with for as long as
// its cursor runs.
//
// Resolution adds no error. When an argument does not parse, it is left
// as written, and the compiler that reads it next refuses it with the
// text it gives on a collection without aliases.

// resolverOf returns a resolver over coll's aliases, nil when coll is nil
// or has none. A collection without aliases costs one pointer load and a
// nil check.
func resolverOf(coll *catalog.Collection) *catalog.Resolver {
	if coll == nil {
		return nil
	}
	if a := coll.Aliases(); a != nil {
		return a.Resolver()
	}
	return nil
}

// resolveFind rewrites the filter, sort, projection and hint key of f. A
// hint given by index name stays: index names are not paths.
func resolveFind(f *Find, r *catalog.Resolver) {
	f.Filter = resolveFilter(f.Filter, r)
	f.Sort = resolveKeys(f.Sort, r)
	f.Project = resolveKeys(f.Project, r)
	f.HintKey = resolveKeys(f.HintKey, r)
}

// resolveFilter is doc.ResolveFilter that keeps filter on malformed BSON.
func resolveFilter(filter bson.Raw, r *catalog.Resolver) bson.Raw {
	if out, err := doc.ResolveFilter(filter, r); err == nil {
		return out
	}
	return filter
}

// resolveKeys is doc.ResolveKeys that keeps d on malformed BSON.
func resolveKeys(d bson.Raw, r *catalog.Resolver) bson.Raw {
	if out, err := doc.ResolveKeys(d, r); err == nil {
		return out
	}
	return d
}

// resolvePath resolves one written path, such as a distinct field or a
// $geoNear key.
func resolvePath(p string, r *catalog.Resolver) (string, bool) {
	stored, ok := r.Resolve(p)
	if !ok || stored == p {
		return p, false
	}
	return stored, true
}

// resolvePipeline rewrites a pipeline by the stage table of section 2.6.
// It walks the stages in order while the documents still carry stored
// names: $match, $sort, $limit, $skip, $unset, $unwind, $geoNear,
// $addFields, $set and a $project of flags only keep them, so resolution
// goes on after them; $group, $count, a $project with a computed field and
// any other stage write documents of their own, so every later stage stays
// as written. A name a stage writes ($addFields keys, includeArrayIndex,
// distanceField, includeLocs) hides the alias it folds to from the later
// stages. It returns pipeline itself when nothing resolves.
func resolvePipeline(pipeline bson.Raw, r *catalog.Resolver) bson.Raw {
	on := true
	out, ok := rewriteElems(pipeline, func(e elem) (bson.RawValue, bool) {
		if !on {
			return bson.RawValue{}, false
		}
		if e.typ != bson.TypeEmbeddedDocument {
			on = false // parseStages refuses it
			return bson.RawValue{}, false
		}
		it := iterDoc(e.val)
		f, ok := it.next()
		if _, more := it.next(); !ok || more {
			on = false
			return bson.RawValue{}, false
		}
		arg, changed, keep := resolveStage(string(f.name), f.value(), r)
		on = keep
		if !changed {
			return bson.RawValue{}, false
		}
		return docV(oneField(string(f.name), arg)), true
	})
	if !ok {
		return pipeline
	}
	return out
}

// resolveStage rewrites the argument of one stage. on reports whether the
// stage keeps stored names, so resolution goes on after it.
func resolveStage(name string, arg bson.RawValue, r *catalog.Resolver) (out bson.RawValue, changed, on bool) {
	isDoc := arg.Type == bson.TypeEmbeddedDocument
	switch name {
	case "$match":
		if isDoc {
			out, changed = rawDocChange(arg, resolveFilter(arg.Value, r))
		}
		return out, changed, true
	case "$sort":
		if isDoc {
			out, changed = rawDocChange(arg, resolveKeys(arg.Value, r))
		}
		return out, changed, true
	case "$limit", "$skip":
		return arg, false, true
	case "$unset":
		out, changed = resolveUnset(arg, r)
		return out, changed, true
	case "$unwind":
		out, changed = resolveUnwind(arg, r)
		return out, changed, true
	case "$geoNear":
		out, changed = resolveGeoNear(arg, r)
		return out, changed, true
	case "$addFields", "$set":
		if !isDoc {
			return arg, false, true
		}
		out, changed = resolveValues(arg.Value, r)
		hideKeys(arg.Value, r)
		return out, changed, true
	case "$project":
		if !isDoc {
			return arg, false, false
		}
		if !projectFlags(arg.Value) {
			out, changed = resolveComputedProject(arg.Value, r)
			return out, changed, false
		}
		out, changed = rawDocChange(arg, resolveKeys(arg.Value, r))
		return out, changed, true
	case "$group":
		if isDoc {
			out, changed = resolveValues(arg.Value, r)
		}
		return out, changed, false
	}
	return arg, false, false // $count and every stage parseStages refuses
}

// rawDocChange returns d as the new value of the document arg, and
// whether it is new: the doc resolvers return their input itself when
// nothing resolves.
func rawDocChange(arg bson.RawValue, d bson.Raw) (bson.RawValue, bool) {
	if len(d) == len(arg.Value) && (len(d) == 0 || &d[0] == &arg.Value[0]) {
		return arg, false
	}
	return docV(d), true
}

// resolveUnset resolves the path or the paths of $unset.
func resolveUnset(arg bson.RawValue, r *catalog.Resolver) (bson.RawValue, bool) {
	switch arg.Type {
	case bson.TypeString, bson.TypeSymbol:
		return resolvePlainString(arg, r)
	case bson.TypeArray:
		out, ok := rewriteElems(arg.Value, func(e elem) (bson.RawValue, bool) {
			return resolvePlainString(e.value(), r)
		})
		if ok {
			return bson.RawValue{Type: bson.TypeArray, Value: out}, true
		}
	}
	return arg, false
}

// resolveUnwind resolves the path of $unwind, in the short form "$p" or
// as {path: "$p"}, then hides the includeArrayIndex name. The path is read
// before the index field is written, so it resolves wherever the option
// stands in the document.
func resolveUnwind(arg bson.RawValue, r *catalog.Resolver) (bson.RawValue, bool) {
	switch arg.Type {
	case bson.TypeString, bson.TypeSymbol:
		return resolveDollarString(arg, r)
	case bson.TypeEmbeddedDocument:
		out, changed := rewriteElems(arg.Value, func(e elem) (bson.RawValue, bool) {
			if string(e.name) != "path" {
				return bson.RawValue{}, false
			}
			return resolveDollarString(e.value(), r)
		})
		if s, isStr := strOf(lookupValue(arg.Value, "includeArrayIndex")); isStr {
			r.Hide(s)
		}
		if changed {
			return docV(out), true
		}
	}
	return arg, false
}

// resolveGeoNear resolves the key path and the query filter of $geoNear,
// then hides distanceField and includeLocs.
func resolveGeoNear(arg bson.RawValue, r *catalog.Resolver) (bson.RawValue, bool) {
	if arg.Type != bson.TypeEmbeddedDocument {
		return arg, false
	}
	out, changed := rewriteElems(arg.Value, func(e elem) (bson.RawValue, bool) {
		switch string(e.name) {
		case "key":
			return resolvePlainString(e.value(), r)
		case "query":
			if e.typ == bson.TypeEmbeddedDocument {
				return rawDocChange(e.value(), resolveFilter(e.val, r))
			}
		}
		return bson.RawValue{}, false
	})
	for _, opt := range []string{"distanceField", "includeLocs"} {
		if s, isStr := strOf(lookupValue(arg.Value, opt)); isStr {
			r.Hide(s)
		}
	}
	if changed {
		return docV(out), true
	}
	return arg, false
}

// projectFlags reports a $project without computed fields, which
// parseProjectStage compiles as a find projection: every leaf, through
// nested specifications, is a boolean or a number.
func projectFlags(d []byte) bool {
	it := iterDoc(d)
	for e, ok := it.next(); ok; e, ok = it.next() {
		if !flagsOnly(e.value()) {
			return false
		}
	}
	return true
}

// flagsOnly reports a projection value parseProjectStage reads as an
// inclusion or exclusion: a boolean, a number, or a nested specification
// whose leaves all are.
func flagsOnly(v bson.RawValue) bool {
	if _, n := numOf(v); n || v.Type == bson.TypeBoolean {
		return true
	}
	return isSubSpec(v) && projectFlags(v.Value)
}

// resolveComputedProject rewrites a $project with a computed field: a key
// whose value is a flag, or a nested specification of flags, names an
// input path and resolves; any other key is an output name and stays, and
// its value is an expression (2.8). A nested specification that mixes
// flags and expressions counts as an output name, so its flags include
// paths under the name as written.
func resolveComputedProject(d []byte, r *catalog.Resolver) (bson.RawValue, bool) {
	out, ok := rewriteNamedElems(d, func(e elem) (string, bson.RawValue, bool) {
		v := e.value()
		if !flagsOnly(v) {
			nv, changed := resolveExpr(v, r)
			return string(e.name), nv, changed
		}
		if len(e.name) > 0 && e.name[0] == '$' {
			return "", bson.RawValue{}, false
		}
		stored, changed := resolvePath(string(e.name), r)
		return stored, v, changed
	})
	if !ok {
		return docV(d), false
	}
	return docV(out), true
}

// resolveValues rewrites every value of d as an expression and keeps the
// keys: the output names of $addFields, $set and $group.
func resolveValues(d []byte, r *catalog.Resolver) (bson.RawValue, bool) {
	out, ok := rewriteElems(d, func(e elem) (bson.RawValue, bool) {
		return resolveExpr(e.value(), r)
	})
	if !ok {
		return docV(d), false
	}
	return docV(out), true
}

// hideKeys hides the alias each top-level key of d folds to: the fields an
// $addFields or $set stage writes.
func hideKeys(d []byte, r *catalog.Resolver) {
	it := iterDoc(d)
	for e, ok := it.next(); ok; e, ok = it.next() {
		r.Hide(string(e.name))
	}
}

// resolveExpr rewrites the field paths of an aggregation expression as
// compileExpr reads it (section 2.8): "$p" becomes "$" + the stored path,
// "$$ROOT.p" and "$$CURRENT.p" resolve p, {$literal: v} stays, an
// operator document {$op: arg} keeps $op and rewrites arg, a plain
// document keeps its keys and rewrites its values, and an array rewrites
// its elements. changed is false when nothing resolves.
func resolveExpr(v bson.RawValue, r *catalog.Resolver) (bson.RawValue, bool) {
	switch v.Type {
	case bson.TypeString:
		s, ok := strOf(v)
		if !ok || len(s) < 2 || s[0] != '$' {
			return v, false
		}
		if s[1] != '$' {
			return resolveDollarString(v, r)
		}
		name, rest, dotted := strings.Cut(s[2:], ".")
		if !dotted || (name != "ROOT" && name != "CURRENT") {
			return v, false // $$NOW, $$REMOVE, bare $$ROOT and $$CURRENT
		}
		stored, changed := resolvePath(rest, r)
		if !changed {
			return v, false
		}
		return strV("$$" + name + "." + stored), true
	case bson.TypeArray:
		out, ok := rewriteElems(v.Value, func(e elem) (bson.RawValue, bool) {
			return resolveExpr(e.value(), r)
		})
		if ok {
			return bson.RawValue{Type: bson.TypeArray, Value: out}, true
		}
	case bson.TypeEmbeddedDocument:
		it := iterDoc(v.Value)
		first, ok := it.next()
		if !ok {
			return v, false
		}
		if len(first.name) == 0 || first.name[0] != '$' {
			return resolveValues(v.Value, r)
		}
		if _, more := it.next(); more || string(first.name) == "$literal" {
			return v, false // compileObject refuses the first; $literal is a value
		}
		arg, changed := resolveExpr(first.value(), r)
		if changed {
			return docV(oneField(string(first.name), arg)), true
		}
	}
	return v, false
}

// resolveDollarString resolves "$p", the path form of compileExpr and of
// $unwind; "$$..." and strings without the '$' stay.
func resolveDollarString(v bson.RawValue, r *catalog.Resolver) (bson.RawValue, bool) {
	s, ok := strOf(v)
	if !ok || len(s) < 2 || s[0] != '$' || s[1] == '$' {
		return v, false
	}
	stored, changed := resolvePath(s[1:], r)
	if !changed {
		return v, false
	}
	return strOfType(v.Type, "$"+stored), true
}

// resolvePlainString resolves a string that is a path without the '$':
// a $unset entry or the $geoNear key.
func resolvePlainString(v bson.RawValue, r *catalog.Resolver) (bson.RawValue, bool) {
	s, ok := strOf(v)
	if !ok {
		return v, false
	}
	stored, changed := resolvePath(s, r)
	if !changed {
		return v, false
	}
	return strOfType(v.Type, stored), true
}

// strOfType returns s as a value of type t, String or Symbol, which strOf
// reads alike.
func strOfType(t bson.Type, s string) bson.RawValue {
	v := strV(s)
	v.Type = t
	return v
}

// lookupValue returns the first element called name in d, or the zero
// value.
func lookupValue(d []byte, name string) bson.RawValue {
	v, _ := lookup(d, name)
	return v
}

// rewriteElems copies the document or array d, replacing the value of
// each element f changes. ok is false, and out nil, when f changes nothing
// or d does not parse.
func rewriteElems(d []byte, f func(e elem) (bson.RawValue, bool)) (out []byte, ok bool) {
	return rewriteNamedElems(d, func(e elem) (string, bson.RawValue, bool) {
		v, changed := f(e)
		if !changed {
			return "", v, false
		}
		return string(e.name), v, true
	})
}

// rewriteNamedElems is rewriteElems for a callback that may rename the
// element too. Elements before the first change are copied as one slice;
// nothing is allocated when f changes no element.
func rewriteNamedElems(d []byte, f func(e elem) (name string, v bson.RawValue, changed bool)) (out []byte, ok bool) {
	var w builder
	started := false
	pos := 4 // offset of the next element in d
	it := iterDoc(d)
	for e, more := it.next(); more; e, more = it.next() {
		name, v, changed := f(e)
		switch {
		case changed && !started:
			started = true
			w.b = make([]byte, 0, len(d)+64)
			w.begin()
			w.rawElem(d[4:pos])
			w.elem(name, v)
		case changed:
			w.elem(name, v)
		case started:
			w.rawElem(e.raw)
		}
		pos += len(e.raw)
	}
	if it.bad || !started {
		return nil, false
	}
	return w.end(), true
}
