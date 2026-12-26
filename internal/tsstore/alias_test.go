package tsstore

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// foldEqualASCII reports whether a and b are equal with ASCII A-Z folded,
// the rule of alias lookup.
func foldEqualASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}
		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

// addAliasLocked runs steps 3 and 4 of DOC.ALIAS ADD on a time-series
// collection (server-aliases.md 4.2): look for a dictionary name that
// folds to the alias, then catalog.AddAlias. The caller holds c's
// exclusive lock.
func (e *env) addAliasLocked(c *Collection, name, path string) (bool, error) {
	for _, f := range c.FieldNames() {
		if foldEqualASCII(f, name) {
			return false, catalog.AliasHidesField(c.Coll.NS, name, f)
		}
	}
	return e.cat.AddAlias(c.Coll, name, path)
}

func (e *env) addAlias(c *Collection, name, path string) (bool, error) {
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.id, true)})
	defer unlock()
	return e.addAliasLocked(c, name, path)
}

func (e *env) dropAlias(c *Collection, name string) (catalog.Alias, bool, error) {
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.id, true)})
	defer unlock()
	return e.cat.DropAlias(c.Coll, name)
}

// insertAll runs DOC.INSERT of docs and returns what Insert returned.
func (e *env) insertAll(c *Collection, docs []bson.Raw, ordered bool) (int, []InsertError, error) {
	var n int
	var errs []InsertError
	err := e.run(append([]store.LockKey{catalog.CollLock(c.id, false)}, c.LockKeys(docs)...), func(w *WriteCtx) error {
		n, errs = c.Insert(w, docs, ordered)
		return nil
	})
	return n, errs, err
}

// tsW1 is the W1 text of server-aliases.md 4.6, as a writeError msg, for
// the alias host -> m.host of ns.
func tsW1(field, ns string) string {
	return "top-level field '" + field + "' matches alias 'host' of " + ns + ", which stands for 'm.host'; write the stored path instead"
}

// TestInsertAliasCheck covers W1 in the inserter: a refused document gets
// code 2 and the W1 text at its index under ORDERED no and yes, also when
// it is older than the TTL, and adds nothing to the field dictionary. The
// same document goes in once the alias is dropped, and ADD then meets its
// field through FieldNames (E9).
func TestInsertAliasCheck(t *testing.T) {
	e := newEnv(t)
	c := e.collection("al.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m", ExpireAfterSeconds: 3600})
	if added, err := e.addAlias(c, "host", "m.host"); err != nil || !added {
		t.Fatalf("add alias host: %v, %v", added, err)
	}
	now := e.nowMS()
	old := now - 2*3600_000 // past the TTL
	docs := []bson.Raw{
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: bson.D{{Key: "host", Value: "a"}}}, {Key: "v", Value: 1}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: bson.D{{Key: "host", Value: "a"}}}, {Key: "Host", Value: 2}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "v", Value: 3}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(old)}, {Key: "HOST", Value: 4}}),
		mkDoc(t, bson.D{{Key: "v", Value: 5}, {Key: "t", Value: dateMS(now)}, {Key: "host", Value: 6}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(old)}, {Key: "v", Value: 7}}), // counted, not written
	}
	for _, tc := range []struct {
		ordered bool
		n       int
		refused []int
		field   []string
		rows    int // head rows after the insert
	}{
		{false, 3, []int{1, 3, 4}, []string{"Host", "HOST", "host"}, 2},
		{true, 1, []int{1}, []string{"Host"}, 3},
	} {
		n, errs, err := e.insertAll(c, docs, tc.ordered)
		if err != nil {
			t.Fatal(err)
		}
		if n != tc.n || len(errs) != len(tc.refused) {
			t.Fatalf("ordered %v: n %d, errs %+v", tc.ordered, n, errs)
		}
		for i, er := range errs {
			want := InsertError{Index: tc.refused[i], Code: 2, Msg: tsW1(tc.field[i], "al.m")}
			if er != want {
				t.Errorf("ordered %v: error %d is %+v, want %+v", tc.ordered, i, er, want)
			}
		}
		if rows := e.headRows(c); rows != tc.rows {
			t.Errorf("ordered %v: %d head rows, want %d", tc.ordered, rows, tc.rows)
		}
	}
	if got := c.FieldNames(); !slices.Equal(got, []string{"v"}) {
		t.Errorf("FieldNames %q, want [v]: a refused document adds no name", got)
	}

	if dropped, ok, err := e.dropAlias(c, "HOST"); err != nil || !ok || dropped.Name != "host" {
		t.Fatalf("DropAlias(HOST) = %+v, %v, %v", dropped, ok, err)
	}
	if n, errs, err := e.insertAll(c, docs[1:2], true); err != nil || n != 1 || len(errs) != 0 {
		t.Fatalf("after the DROP: n %d, errs %+v, %v", n, errs, err)
	}
	if got := c.FieldNames(); !slices.Equal(got, []string{"v", "Host"}) {
		t.Errorf("FieldNames %q, want [v Host]", got)
	}
	_, err := e.addAlias(c, "host", "m.host")
	if err == nil || err.Error() != "ERR alias 'host' would hide the top-level field 'Host' that documents of al.m hold" {
		t.Errorf("ADD over a stored Host: %v", err)
	}
	if c.Coll.Aliases() != nil {
		t.Errorf("aliases %+v after the refused ADD", c.Coll.Aliases().List())
	}
}

// TestFieldNamesAfterRestart checks FieldNames lists the dictionary in id
// order, without the time and meta fields, before and after a restart.
func TestFieldNamesAfterRestart(t *testing.T) {
	e := newEnv(t)
	c := e.collection("fn.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	if got := c.FieldNames(); len(got) != 0 {
		t.Fatalf("new collection: FieldNames %q", got)
	}
	now := e.nowMS()
	e.insert(c,
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now)}, {Key: "m", Value: "a"}, {Key: "cpu", Value: 1.5}, {Key: "mem", Value: 2}}),
		mkDoc(t, bson.D{{Key: "mem", Value: 3}, {Key: "t", Value: dateMS(now + 1)}, {Key: "Disk_IO", Value: 4}, {Key: "_id", Value: 5}, {Key: "m", Value: "b"}}),
		mkDoc(t, bson.D{{Key: "t", Value: dateMS(now + 2)}, {Key: "ünï", Value: 1}}),
	)
	want := []string{"cpu", "mem", "Disk_IO", "_id", "ünï"}
	if got := c.FieldNames(); !slices.Equal(got, want) {
		t.Fatalf("FieldNames %q, want %q", got, want)
	}
	e.reopen()
	coll, ok := e.cat.Resolve("fn.m")
	if !ok {
		t.Fatal("fn.m is gone after the restart")
	}
	c, err := e.ts.Collection(coll)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.FieldNames(); !slices.Equal(got, want) {
		t.Errorf("after the restart: FieldNames %q, want %q", got, want)
	}
	if got := e.redis().FieldNames(); !slices.Equal(got, []string{"value"}) {
		t.Errorf("TS.* collection: FieldNames %q, want [value]", got)
	}
}

// TestAliasAddRacesTSInserts runs ADD (FieldNames, then AddAlias, under
// the exclusive lock) and DROP against concurrent inserts, half of which
// carry a top-level Host. Every refused insert gets W1, and whenever the
// alias is present the dictionary holds no name that folds to it.
func TestAliasAddRacesTSInserts(t *testing.T) {
	e := newEnv(t)
	c := e.collection("race.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	if added, err := e.addAlias(c, "host", "m.host"); err != nil || !added {
		t.Fatalf("add alias host: %v, %v", added, err)
	}
	const writers, perWriter, cycles = 4, 100, 50
	now := e.nowMS()
	docs := make([][]bson.Raw, writers)
	for w := range docs {
		for i := range perWriter {
			field := "v"
			if i%2 == 1 {
				field = "Host"
			}
			docs[w] = append(docs[w], mkDoc(t, bson.D{{Key: "t", Value: dateMS(now + int64(i))}, {Key: "m", Value: bson.D{{Key: "host", Value: fmt.Sprint(w)}}}, {Key: field, Value: i}}))
		}
	}
	var mu sync.Mutex
	var failures []string
	fail := func(format string, a ...any) {
		mu.Lock()
		failures = append(failures, fmt.Sprintf(format, a...))
		mu.Unlock()
	}
	var refused, adds, hidden int
	var wg sync.WaitGroup
	// The first DROP waits for writer 0's first 10 inserts, so some
	// inserts meet the alias before the dictionary gets a Host.
	warm := make(chan struct{})
	for w := range writers {
		wg.Go(func() {
			for i, d := range docs[w] {
				if w == 0 && i == 10 {
					close(warm)
				}
				n, errs, err := e.insertAll(c, []bson.Raw{d}, true)
				switch {
				case err != nil:
					fail("insert: %v", err)
				case n == 1 && len(errs) == 0:
				case n == 0 && len(errs) == 1 && errs[0] == InsertError{Index: 0, Code: 2, Msg: tsW1("Host", c.Coll.NS)}:
					mu.Lock()
					refused++
					mu.Unlock()
				default:
					fail("insert: n %d, errs %+v", n, errs)
				}
			}
		})
	}
	wg.Go(func() {
		<-warm
		for range cycles {
			unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.id, true)})
			if c.Coll.Aliases() != nil {
				for _, f := range c.FieldNames() {
					if foldEqualASCII(f, "host") {
						fail("alias present and the dictionary holds %q", f)
					}
				}
				if _, ok, err := e.cat.DropAlias(c.Coll, "host"); err != nil || !ok {
					fail("DropAlias: %v, %v", ok, err)
				}
			} else {
				added, err := e.addAliasLocked(c, "host", "m.host")
				switch {
				case added:
					adds++
				case err != nil && strings.HasPrefix(err.Error(), "ERR alias 'host' would hide the top-level field 'Host'"):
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
	t.Logf("%d inserts refused with W1; %d ADDs passed the dictionary check, %d met Host", refused, adds, hidden)
}
