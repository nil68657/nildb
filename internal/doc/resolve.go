package doc

import (
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Names maps a path written in a command to the stored path it stands for.
// catalog.Resolver implements it for a collection's field aliases
// (docs/design/server-aliases.md 2.2): it compares the first component of
// path with the alias names, ASCII case ignored, and on a match returns the
// alias's target followed by the rest of path. ok is false when path names
// no alias; stored is then ignored. A stored path is a valid dotted path
// with no NUL byte, since it becomes a BSON element name.
type Names interface {
	Resolve(path string) (stored string, ok bool)
}

// ResolveFilter rewrites the field names of a filter into stored paths. It
// rewrites the keys that Compile reads as paths: the keys without a leading
// '$' of the filter document and of every document inside $and, $or and
// $nor, at any depth. It never looks into a field's value, so operator
// operands, $elemMatch and $not bodies, geo operands and strings such as
// {note: "$city"} stay as written. Every other top-level operator
// ($comment, $alwaysTrue, ...) passes through, and so does a logical
// operator whose value Compile would refuse (a non-array, an entry that is
// not a document), for Compile to report as before.
//
// It returns filter itself, not a copy, when nothing resolves; a nil n
// returns filter without reading it. The only error is malformed BSON.
func ResolveFilter(filter bson.Raw, n Names) (bson.Raw, error) {
	if n == nil || len(filter) == 0 {
		return filter, nil
	}
	out, err := resolveFilterDoc(filter, n)
	if err != nil || out == nil {
		return filter, err
	}
	return out, nil
}

// ResolveKeys rewrites the top-level keys of a sort, projection, hint or
// index key pattern document into stored paths and leaves every value
// alone: {addr: {zip: 1}} becomes {"address.home": {zip: 1}}, which
// CompileProjection reads as address.home.zip, and {loc: "2dsphere"} keeps
// its value. Keys that start with '$', such as a $natural hint, pass
// through. Like ResolveFilter, it returns d itself when nothing resolves
// or n is nil, and fails only on malformed BSON.
func ResolveKeys(d bson.Raw, n Names) (bson.Raw, error) {
	if n == nil || len(d) == 0 {
		return d, nil
	}
	out, err := rewriteDoc(d, func(e elem) (string, bson.RawValue, bool, error) {
		return resolveName(e, n)
	})
	if err != nil || out == nil {
		return d, err
	}
	return out, nil
}

// resolveName resolves the name of e when it does not start with '$'.
func resolveName(e elem, n Names) (string, bson.RawValue, bool, error) {
	if len(e.name) > 0 && e.name[0] == '$' {
		return "", missing, false, nil
	}
	name := string(e.name)
	stored, ok := n.Resolve(name)
	if !ok || stored == name {
		return "", missing, false, nil
	}
	return stored, e.value(), true, nil
}

// resolveFilterDoc returns d with its field names resolved, or nil when
// nothing in it resolves.
func resolveFilterDoc(d []byte, n Names) ([]byte, error) {
	return rewriteDoc(d, func(e elem) (string, bson.RawValue, bool, error) {
		if len(e.name) == 0 || e.name[0] != '$' {
			return resolveName(e, n)
		}
		switch string(e.name) {
		case "$and", "$or", "$nor":
		default:
			return "", missing, false, nil
		}
		if e.typ != bson.TypeArray {
			return "", missing, false, nil
		}
		arr, err := rewriteDoc(e.val, func(x elem) (string, bson.RawValue, bool, error) {
			if x.typ != bson.TypeEmbeddedDocument {
				return "", missing, false, nil
			}
			sub, err := resolveFilterDoc(x.val, n)
			if err != nil || sub == nil {
				return "", missing, false, err
			}
			return string(x.name), docValue(sub), true, nil
		})
		if err != nil || arr == nil {
			return "", missing, false, err
		}
		return string(e.name), bson.RawValue{Type: bson.TypeArray, Value: arr}, true, nil
	})
}

// rewriteDoc copies the document or array d, replacing each element for
// which f reports a change with f's name and value. It returns nil, and
// allocates nothing, when f changes no element. The elements before the
// first change are copied as one slice.
func rewriteDoc(d []byte, f func(e elem) (name string, v bson.RawValue, changed bool, err error)) ([]byte, error) {
	var w builder
	started := false
	pos := 4 // offset of the next element in d
	it := newIter(d)
	for {
		e, ok := it.next()
		if !ok {
			break
		}
		name, v, changed, err := f(e)
		if err != nil {
			return nil, err
		}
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
	if err := it.err(); err != nil {
		return nil, err
	}
	if !started {
		return nil, nil
	}
	return w.end(), nil
}
