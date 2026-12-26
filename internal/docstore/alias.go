package docstore

import (
	"errors"
	"fmt"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// The stored-name scan of DOC.ALIAS ADD (server-aliases.md 4.2 step 3).
// No stored top-level field may fold to an alias name, so before
// catalog.AddAlias publishes an alias on an ordinary collection, the
// handler reads every document once under the collection's exclusive
// lock and refuses the alias (E9, catalog.AliasHidesField) when one
// holds such a field. Insert refuses later documents with such a name
// (W1), so the scan and the insert check together keep stored data free
// of names a query could confuse with an alias.

// errStoredRow reports a stored document that does not parse.
var errStoredRow = errors.New("stored document does not parse")

// FindTopLevelName scans coll's documents on live state for a top-level
// field whose name equals name with ASCII case ignored, and returns the
// first one found in _id order, spelled as stored. Nested fields and
// values never match, and bytes outside A-Z compare exactly, as alias
// lookup folds them (server-aliases.md 2.1). The scan reads committed
// state, unflushed memtables included, with the analytical read profile.
// The caller holds coll's exclusive lock, so no write to coll is in
// flight. A dropped collection gives catalog.ErrCollectionDropped.
func (d *Store) FindTopLevelName(coll *catalog.Collection, name string) (field string, found bool, err error) {
	if coll.Dropped() {
		return "", false, catalog.ErrCollectionDropped
	}
	if name == "" {
		return "", false, nil
	}
	lo, hi := layout.IDBounds(coll.ID)
	it := d.st.Iter(store.CFDoc, lo, hi, store.IterOpts{Readahead: 2 << 20})
	defer it.Close()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		key, ok, err := topLevelFold(it.Value(), name)
		if err != nil {
			_, ks := layout.SplitDocKey(it.Key())
			return "", false, fmt.Errorf("docstore: %s, document with _id key %x: %w", coll.NS, ks, err)
		}
		if ok {
			return string(key), true, nil
		}
	}
	return "", false, it.Err()
}

// topLevelFold returns the first top-level key of row that equals name
// with ASCII A-Z folded. It walks the keys without decoding values.
func topLevelFold(row []byte, name string) ([]byte, bool, error) {
	length, _, ok := bsoncore.ReadLength(row)
	if !ok || length < 5 || int(length) > len(row) || row[length-1] != 0 {
		return nil, false, errStoredRow
	}
	rem := row[4 : length-1] // the elements, without the trailing NUL
	for len(rem) > 0 {
		t := bsoncore.Type(rem[0])
		var key []byte
		if key, rem, ok = bsoncore.ReadKeyBytes(rem[1:]); !ok {
			return nil, false, errStoredRow
		}
		if _, rem, ok = bsoncore.ReadValue(rem, t); !ok {
			return nil, false, errStoredRow
		}
		if equalFoldASCII(key, name) {
			return key, true, nil
		}
	}
	return nil, false, nil
}

// equalFoldASCII reports whether b and s are equal once ASCII A-Z are
// lowered in both. strings.EqualFold would also match non-ASCII forms
// such as U+212A (Kelvin sign) to "k", which alias lookup never does.
func equalFoldASCII(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range len(b) {
		if lowerASCII(b[i]) != lowerASCII(s[i]) {
			return false
		}
	}
	return true
}

func lowerASCII(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}
