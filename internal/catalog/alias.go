package catalog

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Field aliases (docs/design/server-aliases.md). An alias gives a stored
// field path a second name that commands may use in any ASCII letter
// case. It names the first field of a path written in a command: with
// addr -> address.home, "ADDR.zip" resolves to "address.home.zip". The
// collection record keeps the aliases in ADD order; Collection holds the
// decoded set behind an atomic pointer, so a command on a collection
// without aliases pays one pointer load and a nil check.
//
// No stored top-level field may fold to an alias name: DOC.ALIAS ADD scans
// the collection first, and inserts and replacements check each document
// with CheckDoc. The first alias of a store raises the layout marker to
// layout.LayoutMarker3 in the batch that records it, so a phase 1 binary
// refuses the directory instead of answering alias queries with no rows.

// Limits of server-aliases.md section 2.1 and the code of W3 (section 4.6).
const (
	MaxAliases      = 256  // aliases per collection
	MaxAliasNameLen = 64   // bytes of an alias name
	MaxAliasPathLen = 1024 // bytes of a target path

	// CodeConflictingOperation is MongoDB's ConflictingOperationInProgress,
	// the code of AliasesChanged.
	CodeConflictingOperation = 117
)

// Alias is one field alias.
type Alias struct {
	Name string // as given to DOC.ALIAS ADD
	Path string // the stored path
}

// Aliases is a collection's alias set. A value never changes; AddAlias
// and DropAlias publish a new one. Methods accept a nil receiver, which is
// the set of a collection without aliases.
type Aliases struct {
	list   []Alias        // ADD order
	byFold map[string]int // folded name -> index in list

	// lens has bit n-1 set when some alias name is n bytes long, and
	// firsts bit c when some folded name starts with byte c. find skips
	// the fold and the map probe for a name that misses either.
	lens   uint64
	firsts [4]uint64
}

// newAliases returns the set of list, which must already satisfy the rules
// of section 2.1, or nil for an empty list. It keeps list.
func newAliases(list []Alias) *Aliases {
	if len(list) == 0 {
		return nil
	}
	a := &Aliases{list: list, byFold: make(map[string]int, len(list))}
	for i, al := range list {
		f := foldASCII(al.Name)
		a.byFold[f] = i
		a.lens |= 1 << (len(f) - 1)
		a.firsts[f[0]/64] |= 1 << (f[0] % 64)
	}
	return a
}

// mayHold reports whether a may hold an alias of n bytes whose folded
// form starts with c.
func (a *Aliases) mayHold(n int, c byte) bool {
	c = lowerASCII(c)
	return a.lens&(1<<(n-1)) != 0 && a.firsts[c/64]&(1<<(c%64)) != 0
}

// with returns a new set holding a's aliases and al last.
func (a *Aliases) with(al Alias) *Aliases {
	var list []Alias
	if a != nil {
		list = make([]Alias, 0, len(a.list)+1)
		list = append(list, a.list...)
	}
	return newAliases(append(list, al))
}

// without returns a new set holding a's aliases except the one at index i,
// or nil when none remain.
func (a *Aliases) without(i int) *Aliases {
	list := make([]Alias, 0, len(a.list)-1)
	list = append(list, a.list[:i]...)
	return newAliases(append(list, a.list[i+1:]...))
}

// List returns a copy of the aliases in ADD order.
func (a *Aliases) List() []Alias {
	if a == nil {
		return nil
	}
	return slices.Clone(a.list)
}

// Len returns the number of aliases.
func (a *Aliases) Len() int {
	if a == nil {
		return 0
	}
	return len(a.list)
}

// Lookup returns the alias whose name equals name with ASCII case ignored.
func (a *Aliases) Lookup(name string) (Alias, bool) {
	if i, ok := a.find(name); ok {
		return a.list[i], true
	}
	return Alias{}, false
}

// find returns the index of the alias name folds to. It folds into a stack
// buffer, so it allocates nothing.
func (a *Aliases) find(name string) (int, bool) {
	if a == nil || len(name) == 0 || len(name) > MaxAliasNameLen || !a.mayHold(len(name), name[0]) {
		return 0, false
	}
	upper := false
	for i := 0; i < len(name); i++ {
		if c := name[i]; 'A' <= c && c <= 'Z' {
			upper = true
			break
		}
	}
	if !upper {
		i, ok := a.byFold[name]
		return i, ok
	}
	var buf [MaxAliasNameLen]byte
	for i := 0; i < len(name); i++ {
		buf[i] = lowerASCII(name[i])
	}
	i, ok := a.byFold[string(buf[:len(name)])]
	return i, ok
}

// findBytes is find for a key read from BSON.
func (a *Aliases) findBytes(name []byte) (int, bool) {
	if a == nil || len(name) == 0 || len(name) > MaxAliasNameLen || !a.mayHold(len(name), name[0]) {
		return 0, false
	}
	var buf [MaxAliasNameLen]byte
	for i, c := range name {
		buf[i] = lowerASCII(c)
	}
	i, ok := a.byFold[string(buf[:len(name)])]
	return i, ok
}

// CheckDoc returns W1 for the first top-level name of d that folds to an
// alias, or nil. ns names the collection in the text. A document that does
// not parse gets "malformed BSON document"; the insert path validates
// documents before it calls CheckDoc, so that reply never reaches a
// client.
func (a *Aliases) CheckDoc(ns string, d bson.Raw) error {
	if a == nil {
		return nil
	}
	length, _, ok := bsoncore.ReadLength(d)
	if !ok || length < 5 || int(length) > len(d) || d[length-1] != 0 {
		return errMalformedDoc
	}
	rem := d[4 : length-1] // the elements, without the trailing NUL
	for len(rem) > 0 {
		t := bsoncore.Type(rem[0])
		var key []byte
		if key, rem, ok = bsoncore.ReadKeyBytes(rem[1:]); !ok {
			return errMalformedDoc
		}
		if _, rem, ok = bsoncore.ReadValue(rem, t); !ok {
			return errMalformedDoc
		}
		if i, ok := a.findBytes(key); ok {
			return aliasError("top-level field '%s' matches alias '%s' of %s, which stands for '%s'; write the stored path instead",
				key, a.list[i].Name, ns, a.list[i].Path)
		}
	}
	return nil
}

// CheckNames returns W2 for the first of names whose first field folds to
// an alias, or nil. names are update paths, or their first fields as
// doc.Update.TopLevelNames returns them; the text quotes the name as
// given.
func (a *Aliases) CheckNames(ns string, names []string) error {
	if a == nil {
		return nil
	}
	for _, n := range names {
		if i, ok := a.find(firstField(n)); ok {
			return aliasError("update path '%s' starts with alias '%s' of %s, which stands for '%s'; updates take stored paths in v1",
				n, a.list[i].Name, ns, a.list[i].Path)
		}
	}
	return nil
}

// Resolver returns a new view of a for one command, or nil for a nil set.
func (a *Aliases) Resolver() *Resolver {
	if a == nil {
		return nil
	}
	return &Resolver{set: a}
}

// Resolver is one command's view of an alias set: it implements doc.Names,
// records the aliases it resolved for EXPLAIN, and hides names that a
// pipeline stage writes. One goroutine uses it. Methods accept a nil
// receiver: Resolve returns (path, false), Hide does nothing, Used returns
// nil.
type Resolver struct {
	set    *Aliases
	hidden [MaxAliases / 64]uint64 // bit i: alias i is hidden
	seen   [MaxAliases / 64]uint64 // bit i: alias i is in used
	used   []Alias                 // first-use order
}

// Resolve maps a path written in a command to the stored path it stands
// for (section 2.2). When the first field of path folds to an alias that
// no Hide call has hidden, it returns the alias's path followed by the rest
// of path byte for byte, and true. Otherwise it returns path and false.
func (r *Resolver) Resolve(path string) (string, bool) {
	if r == nil {
		return path, false
	}
	first, rest := path, ""
	if i := strings.IndexByte(path, '.'); i >= 0 {
		first, rest = path[:i], path[i:]
	}
	i, ok := r.set.find(first)
	if !ok || r.hidden[i/64]&(1<<(i%64)) != 0 {
		return path, false
	}
	al := r.set.list[i]
	if r.seen[i/64]&(1<<(i%64)) == 0 {
		r.seen[i/64] |= 1 << (i % 64)
		r.used = append(r.used, al)
	}
	if rest == "" {
		return al.Path, true
	}
	return al.Path + rest, true
}

// Hide makes the alias that the first field of name folds to resolve to
// nothing for the rest of the command. A pipeline stage that writes an
// output field calls it with the field's name (section 2.6).
func (r *Resolver) Hide(name string) {
	if r == nil {
		return
	}
	if i, ok := r.set.find(firstField(name)); ok {
		r.hidden[i/64] |= 1 << (i % 64)
	}
}

// Used returns the aliases Resolve has resolved, in first-use order. The
// slice must not be modified.
func (r *Resolver) Used() []Alias {
	if r == nil {
		return nil
	}
	return r.used
}

// Aliases returns the collection's alias set, nil when it has none.
func (c *Collection) Aliases() *Aliases { return c.aliases.Load() }

// AliasesChanged is W3: the alias set of ns changed between parsing a
// write and taking its locks.
func AliasesChanged(ns string) error {
	return &doc.Error{Code: CodeConflictingOperation,
		Msg: "the aliases of " + ns + " changed while the command waited for its locks; send it again"}
}

// AliasHidesField is E9: a stored top-level field of ns folds to the alias
// name. The caller finds the field with the scan of section 4.2 step 3.
func AliasHidesField(ns, name, field string) error {
	return aliasError("alias '%s' would hide the top-level field '%s' that documents of %s hold", name, field, ns)
}

// ValidateAlias runs the checks of section 4.2 step 2 against coll's
// current aliases, indexes and time-series options, in this order: name
// syntax (E3), _id (E4), path syntax (E5), a path that starts with the
// name itself (E6b), an alias with the same folded name (E8, or exists
// when its path is path), the limit (E12), a path that starts with another
// alias (E6), the name folding to the first field of another alias's path
// (E7), the time and meta fields (E10) and index key paths (E11). Before
// all of them it refuses the hidden <db>.__ts with cmddoc's E2 text. exists
// reports a same-name, same-path alias, which ADD answers with +OK.
func ValidateAlias(coll *Collection, name, path string) (exists bool, err error) {
	ns := coll.NS
	if ts := coll.TimeSeries(); ts != nil && ts.Kind == TSRedis {
		db, _ := IsRedisNS(ns)
		return false, aliasError("%s holds the TS.* keys of database %d; use TS.* commands, DEL or FLUSHDB", ns, db)
	}
	if !validAliasName(name) {
		return false, aliasError("alias names are 1 to %d ASCII letters, digits and underscores and do not start with a digit: '%s'", MaxAliasNameLen, name)
	}
	fold := foldASCII(name)
	if fold == "_id" {
		return false, aliasError("_id cannot be an alias")
	}
	if !validAliasPath(path) {
		return false, aliasError("alias path is invalid: '%s'", path)
	}
	if foldASCII(firstField(path)) == fold {
		return false, aliasError("alias '%s' cannot point to a path that starts with its own name: '%s'", name, path)
	}
	set := coll.Aliases()
	if old, ok := set.Lookup(name); ok {
		if old.Path == path {
			return true, nil
		}
		return false, aliasError("alias '%s' of %s already stands for '%s'", old.Name, ns, old.Path)
	}
	if set.Len() >= MaxAliases {
		return false, aliasError("%s has %d aliases, the most a collection can have", ns, MaxAliases)
	}
	if other, ok := set.Lookup(firstField(path)); ok {
		return false, aliasError("alias path '%s' starts with alias '%s'; an alias cannot point to another alias", path, other.Name)
	}
	for _, o := range set.List() {
		if foldASCII(firstField(o.Path)) == fold {
			return false, aliasError("alias '%s' would hide the first field of alias '%s', which stands for '%s'", name, o.Name, o.Path)
		}
	}
	if ts := coll.TimeSeries(); ts != nil {
		if foldASCII(ts.TimeField) == fold {
			return false, aliasError("alias '%s' would hide '%s', the time field of %s", name, ts.TimeField, ns)
		}
		if ts.MetaField != "" && foldASCII(ts.MetaField) == fold {
			return false, aliasError("alias '%s' would hide '%s', the meta field of %s", name, ts.MetaField, ns)
		}
	}
	for _, ix := range coll.Indexes() {
		for _, k := range ix.Keys {
			if foldASCII(firstField(k.Field)) == fold {
				return false, aliasError("alias '%s' would hide '%s', which index '%s' of %s reads", name, k.Field, ix.Name, ns)
			}
		}
	}
	return false, nil
}

// AddAlias validates the alias again under the catalog's DDL mutex, writes
// coll's record with it (and layout.LayoutMarker3 when the store's level
// is below 3) in one batch, and publishes the new set. added is false when
// the same alias already exists. The caller holds coll's exclusive lock
// and has found no stored top-level field that folds to name.
func (c *Catalog) AddAlias(coll *Collection, name, path string) (added bool, err error) {
	c.ddl.Lock()
	defer c.ddl.Unlock()
	if err := c.checkLive(coll); err != nil {
		return false, err
	}
	exists, err := ValidateAlias(coll, name, path)
	if err != nil || exists {
		return false, err
	}
	set := coll.Aliases().with(Alias{Name: name, Path: path})
	txn := c.begin()
	txn.Put(store.CFDefault, layout.CollKey(coll.NS), encodeRecord(coll, set))
	if c.st.LayoutLevel() < 3 {
		// server-aliases.md 3.2: the record must never be durable
		// without the marker that makes a phase 1 binary refuse it.
		txn.Put(store.CFDefault, layout.LayoutMarkerKey, []byte(layout.LayoutMarker3))
	}
	if err := txn.Commit(); err != nil {
		return false, err
	}
	coll.aliases.Store(set)
	return true, nil
}

// DropAlias removes the alias that name folds to, rewriting coll's record
// and publishing the new set. ok is false when there is none. The layout
// marker stays where it is. The caller holds coll's exclusive lock.
func (c *Catalog) DropAlias(coll *Collection, name string) (dropped Alias, ok bool, err error) {
	c.ddl.Lock()
	defer c.ddl.Unlock()
	if err := c.checkLive(coll); err != nil {
		return Alias{}, false, err
	}
	cur := coll.Aliases()
	i, found := cur.find(name)
	if !found {
		return Alias{}, false, nil
	}
	set := cur.without(i)
	txn := c.begin()
	txn.Put(store.CFDefault, layout.CollKey(coll.NS), encodeRecord(coll, set))
	if err := txn.Commit(); err != nil {
		return Alias{}, false, err
	}
	coll.aliases.Store(set)
	return cur.list[i], true, nil
}

// errMalformedDoc is doc's text for BSON that does not parse.
var errMalformedDoc = &doc.Error{Code: doc.CodeBadValue, Msg: "malformed BSON document"}

// aliasError returns a code 2 (BadValue) error, the code of every alias
// refusal except W3.
func aliasError(format string, a ...any) error {
	return &doc.Error{Code: doc.CodeBadValue, Msg: fmt.Sprintf(format, a...)}
}

// validAliasName reports whether name matches [A-Za-z_][A-Za-z0-9_]{0,63}.
func validAliasName(name string) bool {
	if len(name) == 0 || len(name) > MaxAliasNameLen {
		return false
	}
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case c == '_', 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z':
		case '0' <= c && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// validAliasPath reports whether p is a target of section 2.1: 1 to 1,024
// bytes of valid UTF-8 without NUL, empty components or components that
// start with '$'.
func validAliasPath(p string) bool {
	if len(p) == 0 || len(p) > MaxAliasPathLen || !utf8.ValidString(p) || strings.IndexByte(p, 0) >= 0 {
		return false
	}
	for comp := range strings.SplitSeq(p, ".") {
		if comp == "" || comp[0] == '$' {
			return false
		}
	}
	return true
}

// firstField returns the part of path before its first '.'.
func firstField(path string) string {
	if i := strings.IndexByte(path, '.'); i >= 0 {
		return path[:i]
	}
	return path
}

func lowerASCII(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

// foldASCII lowers ASCII A-Z and leaves every other byte alone, which is
// SQLite's sqlite3StrICmp rule (section 2.1, S3).
func foldASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; 'A' <= c && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				b[j] = lowerASCII(b[j])
			}
			return string(b)
		}
	}
	return s
}
