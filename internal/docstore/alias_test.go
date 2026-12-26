package docstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// openEnv is newEnv for tests and benchmarks alike.
func openEnv(tb testing.TB) *env {
	tb.Helper()
	if testing.Short() {
		tb.Skip("opens a store")
	}
	st, err := store.Open(store.Config{
		Dir:                 tb.TempDir(),
		Engine:              store.TestEngine(),
		BlockCacheBytes:     8 << 20,
		AnalyticsCacheBytes: 4 << 20,
		WriteBufferBytes:    32 << 20,
		Fsync:               store.FsyncNo,
	})
	if err != nil {
		tb.Fatalf("store.Open: %v", err)
	}
	tb.Cleanup(func() { st.Close() })
	cat, err := catalog.Open(st)
	if err != nil {
		tb.Fatalf("catalog.Open: %v", err)
	}
	return &env{st: st, cat: cat, ds: New(st, cat)}
}

// addAlias runs steps 3 and 4 of DOC.ALIAS ADD (server-aliases.md 4.2)
// under c's exclusive lock: the stored-name scan, then catalog.AddAlias.
func (e *env) addAlias(c *catalog.Collection, name, path string) (bool, error) {
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
	defer unlock()
	return e.addAliasLocked(c, name, path)
}

func (e *env) addAliasLocked(c *catalog.Collection, name, path string) (bool, error) {
	field, found, err := e.ds.FindTopLevelName(c, name)
	if err != nil {
		return false, err
	}
	if found {
		return false, catalog.AliasHidesField(c.NS, name, field)
	}
	return e.cat.AddAlias(c, name, path)
}

func (e *env) mustAddAlias(t testing.TB, c *catalog.Collection, name, path string) {
	t.Helper()
	if added, err := e.addAlias(c, name, path); err != nil || !added {
		t.Fatalf("add alias %s -> %s: %v, %v", name, path, added, err)
	}
}

func (e *env) dropAlias(c *catalog.Collection, name string) (catalog.Alias, bool, error) {
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
	defer unlock()
	return e.cat.DropAlias(c, name)
}

// find runs FindTopLevelName under c's exclusive lock.
func (e *env) find(t *testing.T, c *catalog.Collection, name string) (string, bool) {
	t.Helper()
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
	defer unlock()
	field, found, err := e.ds.FindTopLevelName(c, name)
	if err != nil {
		t.Fatalf("FindTopLevelName(%q): %v", name, err)
	}
	return field, found
}

func (e *env) deleteErr(c *catalog.Collection, old bson.Raw) error {
	unlock := e.lockWrite(c, old.Lookup("_id"), old)
	defer unlock()
	txn := e.st.Begin()
	if err := e.ds.Delete(txn, c, old); err != nil {
		txn.Discard()
		return err
	}
	return txn.Commit()
}

func marshal(tb testing.TB, d bson.D) bson.Raw {
	tb.Helper()
	raw, err := bson.Marshal(d)
	if err != nil {
		tb.Fatal(err)
	}
	return raw
}

// w1 is the W1 text of server-aliases.md 4.6 for the alias city ->
// address.city of ns.
func w1(field, ns string) string {
	return "ERR top-level field '" + field + "' matches alias 'city' of " + ns + ", which stands for 'address.city'; write the stored path instead"
}

// TestInsertAliasCheck covers W1 in Insert: a top-level name that folds
// to an alias is refused before anything reaches the Txn (insertErr fails
// on a non-empty Txn), wherever it sits in the document, and the same
// document goes in once the alias is dropped.
func TestInsertAliasCheck(t *testing.T) {
	e := newEnv(t)
	plain := e.coll(t, "test.plain")
	e.insert(t, plain, `{"_id": 1, "City": "Austin"}`) // no aliases, no check

	c := e.coll(t, "test.people")
	e.mustAddAlias(t, c, "city", "address.city")
	e.mustAddAlias(t, c, "zip", "address.zip")
	for _, tc := range []struct{ ejson, field string }{
		{`{"_id": 1, "City": "Austin"}`, "City"},
		{`{"_id": 1, "CITY": "Austin"}`, "CITY"},
		{`{"_id": 1, "city": "Austin"}`, "city"},
		{`{"_id": 1, "name": "Ann", "address": {"city": "Austin"}, "cItY": 1}`, "cItY"},
	} {
		err := e.insertErr(c, parse(t, tc.ejson))
		wantErrText(t, err, 2, w1(tc.field, "test.people"))
		if got, want := Message(err), strings.TrimPrefix(w1(tc.field, "test.people"), "ERR "); got != want {
			t.Errorf("writeError msg %q, want %q", got, want)
		}
	}
	err := e.insertErr(c, parse(t, `{"_id": 1, "Zip": "78701", "City": "Austin"}`))
	wantErrText(t, err, 2, "ERR top-level field 'Zip' matches alias 'zip' of test.people, which stands for 'address.zip'; write the stored path instead")

	accepted := []string{
		`{"_id": 2, "address": {"city": "Austin", "zip": "78701"}}`,
		`{"_id": 3, "cityx": 1}`,
		`{"_id": 4, "cit": 1}`,
		`{"_id": 5, "note": "City"}`,
		`{"_id": 6, "meta": {"City": 1}}`,
		`{"_id": 7, "tags": ["City", {"City": 1}]}`,
	}
	for _, js := range accepted {
		e.insert(t, c, js)
	}
	if n := count(t, e, c); n != int64(len(accepted)) {
		t.Fatalf("count %d, want %d", n, len(accepted))
	}

	dropped, ok, err := e.dropAlias(c, "CITY")
	if err != nil || !ok || dropped.Name != "city" {
		t.Fatalf("DropAlias(CITY) = %+v, %v, %v", dropped, ok, err)
	}
	e.insert(t, c, `{"_id": 1, "City": "Austin"}`)
	_, err = e.addAlias(c, "city", "address.city")
	wantErrText(t, err, 2, "ERR alias 'city' would hide the top-level field 'City' that documents of test.people hold")
	if c.Aliases().Len() != 1 {
		t.Errorf("%d aliases after the refused ADD, want 1 (zip)", c.Aliases().Len())
	}
}

// TestFindTopLevelName covers the stored-name scan: ASCII folding only,
// top-level names only, the first match in _id order, live state
// (memtable rows and tombstones over flushed rows), no other collection's
// rows, and the errors.
func TestFindTopLevelName(t *testing.T) {
	e := newEnv(t)
	c := e.coll(t, "test.scan")
	other := e.coll(t, "test.other")
	if f, ok := e.find(t, c, "city"); ok {
		t.Fatalf("empty collection: found %q", f)
	}
	e.insert(t, other, `{"_id": 1, "City": 1}`)
	rows := []bson.Raw{
		marshal(t, bson.D{{Key: "_id", Value: 1}, {Key: "address", Value: bson.D{{Key: "city", Value: "Austin"}, {Key: "City", Value: "x"}}}}),
		marshal(t, bson.D{{Key: "_id", Value: 2}, {Key: "note", Value: "City"}, {Key: "tags", Value: bson.A{"City", bson.D{{Key: "City", Value: 1}}}}}),
		// U+212A KELVIN SIGN: strings.EqualFold matches it to "k", alias
		// lookup does not.
		marshal(t, bson.D{{Key: "_id", Value: 3}, {Key: "Kind", Value: 1}}),
	}
	for _, r := range rows {
		if err := e.insertErr(c, r); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.EqualFold("Kind", "kind") {
		t.Fatal("strings.EqualFold no longer folds U+212A; the case below tests nothing")
	}
	for _, name := range []string{"city", "City", "kind", "Kind", "address.city", ""} {
		if f, ok := e.find(t, c, name); ok {
			t.Errorf("find(%q) = %q, want no match", name, f)
		}
	}
	if err := e.st.Flush(store.CFDoc); err != nil {
		t.Fatal(err)
	}
	d4 := e.insert(t, c, `{"_id": 4, "name": "x", "CiTy": 1}`) // in the memtable
	for _, tc := range []struct{ name, want string }{
		{"city", "CiTy"}, {"CITY", "CiTy"}, {"name", "name"}, {"NAME", "name"}, {"note", "note"}, {"_ID", "_id"},
	} {
		if f, ok := e.find(t, c, tc.name); !ok || f != tc.want {
			t.Errorf("find(%q) = %q, %v, want %q", tc.name, f, ok, tc.want)
		}
	}
	for _, name := range []string{"cit", "cityx", "cities"} {
		if f, ok := e.find(t, c, name); ok {
			t.Errorf("find(%q) = %q, want no match", name, f)
		}
	}
	d0 := e.insert(t, c, `{"_id": 0, "CITY": 1}`)
	if f, ok := e.find(t, c, "city"); !ok || f != "CITY" {
		t.Errorf("find(city) = %q, %v, want CITY, the lower _id", f, ok)
	}
	if err := e.st.Flush(store.CFDoc); err != nil {
		t.Fatal(err)
	}
	// Tombstones in the memtable hide the flushed rows.
	for _, d := range []bson.Raw{d0, d4} {
		if err := e.deleteErr(c, d); err != nil {
			t.Fatal(err)
		}
	}
	if f, ok := e.find(t, c, "city"); ok {
		t.Errorf("find(city) after the deletes = %q", f)
	}

	// A stored row that does not parse fails the scan.
	bad := e.coll(t, "test.bad")
	txn := e.st.Begin()
	txn.Put(store.CFDoc, layout.DocKey(nil, bad.ID, []byte{0x10}), []byte{9, 0, 0, 0, 0})
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.ds.FindTopLevelName(bad, "city"); err == nil || !strings.Contains(err.Error(), "test.bad") || !errors.Is(err, errStoredRow) {
		t.Errorf("corrupt row: %v", err)
	}

	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
	if err := e.ds.DropCollection(c); err != nil {
		t.Fatal(err)
	}
	unlock()
	if _, _, err := e.ds.FindTopLevelName(c, "city"); !errors.Is(err, catalog.ErrCollectionDropped) {
		t.Errorf("dropped collection: %v", err)
	}
}

// TestAliasAddRacesInserts runs the ADD protocol (scan, then AddAlias,
// under the exclusive lock) and DROP against concurrent inserts and
// deletes of documents with a top-level City. Every refused insert gets
// W1, and whenever the alias is present no stored document holds a
// top-level name that folds to it.
func TestAliasAddRacesInserts(t *testing.T) {
	e := newEnv(t)
	c := e.coll(t, "race.people")
	const writers, perWriter, cycles = 4, 120, 60
	docs := make([][]bson.Raw, writers)
	for w := range docs {
		for i := range perWriter {
			field := "v"
			if i%2 == 0 {
				field = "City"
			}
			id := w*perWriter + i
			docs[w] = append(docs[w], marshal(t, bson.D{{Key: "_id", Value: id}, {Key: field, Value: id}}))
		}
	}
	e.mustAddAlias(t, c, "city", "address.city")

	var mu sync.Mutex
	var failures []string
	fail := func(format string, a ...any) {
		mu.Lock()
		failures = append(failures, fmt.Sprintf(format, a...))
		mu.Unlock()
	}
	var refused, adds, hidden int
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for _, d := range docs[w] {
				err := e.insertErr(c, d)
				if err != nil {
					if Code(err) != 2 || err.Error() != w1("City", c.NS) {
						fail("insert %v: %v", d, err)
					}
					mu.Lock()
					refused++
					mu.Unlock()
					continue
				}
				if _, err := d.LookupErr("City"); err == nil {
					// Delete it again, so a later ADD can pass its scan.
					if err := e.deleteErr(c, d); err != nil {
						fail("delete %v: %v", d, err)
					}
				}
			}
		})
	}
	wg.Go(func() {
		for range cycles {
			unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
			if c.Aliases().Len() > 0 {
				if f, found, err := e.ds.FindTopLevelName(c, "city"); err != nil || found {
					fail("alias present and the scan found %q, %v", f, err)
				}
				if _, ok, err := e.cat.DropAlias(c, "city"); err != nil || !ok {
					fail("DropAlias: %v, %v", ok, err)
				}
			} else {
				added, err := e.addAliasLocked(c, "city", "address.city")
				switch {
				case added:
					adds++
				case err != nil && strings.HasPrefix(err.Error(), "ERR alias 'city' would hide the top-level field 'City'"):
					hidden++
				default:
					fail("ADD: %v, %v", added, err)
				}
			}
			unlock()
			runtime.Gosched()
		}
	})
	wg.Wait()
	for _, f := range failures {
		t.Error(f)
	}
	t.Logf("%d inserts refused with W1; %d ADDs passed the scan, %d met a stored City", refused, adds, hidden)
}

// BenchmarkInsertAliases times Insert of a 10-field document (the
// document of catalog's BenchmarkCheckDoc) on a collection with 0 and 16
// aliases, none of which matches its fields (server-aliases.md 10). Each
// iteration copies the document and sets its _id; every BuildBatch
// documents the Txn commits with the timer stopped, so the numbers cover
// Insert's own work: the alias check, the _id probe and the Puts.
func BenchmarkInsertAliases(b *testing.B) {
	names := []string{"city", "zip", "street", "country", "phone", "mail", "first", "last", "age", "plan",
		"seats", "owner", "region", "tier", "since", "notes"}
	fields := []string{"_id", "hostname", "Region_Code", "datacenter", "rack", "os", "arch", "team", "service", "usage_user"}
	d := make(bson.D, 0, len(fields))
	for i, f := range fields {
		d = append(d, bson.E{Key: f, Value: int64(i)})
	}
	tmpl := marshal(b, d)
	const idOff = 4 + 1 + len("_id") + 1 // length, type byte, key, NUL
	if tmpl[4] != byte(bson.TypeInt64) || string(tmpl[5:idOff]) != "_id\x00" {
		b.Fatalf("template does not start with an int64 _id: % x", tmpl[:idOff])
	}
	for _, n := range []int{0, 16} {
		b.Run(fmt.Sprintf("aliases=%d", n), func(b *testing.B) {
			e := openEnv(b)
			c, _, err := e.cat.Ensure("bench.c")
			if err != nil {
				b.Fatal(err)
			}
			for _, name := range names[:n] {
				e.mustAddAlias(b, c, name, "profile."+name)
			}
			if c.Aliases().Len() != n {
				b.Fatalf("%d aliases, want %d", c.Aliases().Len(), n)
			}
			txn := e.st.Begin()
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				row := bytes.Clone(tmpl)
				binary.LittleEndian.PutUint64(row[idOff:], uint64(i))
				if err := e.ds.Insert(txn, c, row); err != nil {
					b.Fatal(err)
				}
				if (i+1)%BuildBatch == 0 {
					b.StopTimer()
					if err := txn.Commit(); err != nil {
						b.Fatal(err)
					}
					txn = e.st.Begin()
					b.StartTimer()
				}
			}
			b.StopTimer()
			if err := txn.Commit(); err != nil {
				b.Fatal(err)
			}
			if got, err := e.cat.Count(c); err != nil || got != int64(b.N) {
				b.Fatalf("count %d, %v, want %d", got, err, b.N)
			}
		})
	}
}

// BenchmarkFindTopLevelName times the stored-name scan of DOC.ALIAS ADD
// over 20,000 flushed 10-field documents, none of which holds the name,
// so every scan reads the whole collection. It reports ns per document,
// the figure server-aliases.md 10 estimates at about 0.3 µs.
func BenchmarkFindTopLevelName(b *testing.B) {
	const docs = 20000
	e := openEnv(b)
	c, _, err := e.cat.Ensure("bench.scan")
	if err != nil {
		b.Fatal(err)
	}
	fields := []string{"_id", "hostname", "Region_Code", "datacenter", "rack", "os", "arch", "team", "service", "usage_user"}
	txn := e.st.Begin()
	for i := range docs {
		d := make(bson.D, 0, len(fields))
		for j, f := range fields {
			v := any(int64(j))
			if j == 0 {
				v = int64(i)
			}
			d = append(d, bson.E{Key: f, Value: v})
		}
		if err := e.ds.Insert(txn, c, marshal(b, d)); err != nil {
			b.Fatal(err)
		}
		if (i+1)%BuildBatch == 0 {
			if err := txn.Commit(); err != nil {
				b.Fatal(err)
			}
			txn = e.st.Begin()
		}
	}
	if err := txn.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := e.st.Flush(store.CFDoc); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		if f, found, err := e.ds.FindTopLevelName(c, "city"); err != nil || found {
			b.Fatalf("scan: %q, %v, %v", f, found, err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/docs, "ns/doc")
}
