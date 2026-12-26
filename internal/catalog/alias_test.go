package catalog

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var _ doc.Names = (*Resolver)(nil)

// aliasColl returns a collection that was never recorded, holding list as
// its aliases, for the checks that need no store.
func aliasColl(ns string, ts *TimeSeriesOptions, list ...Alias) *Collection {
	c := &Collection{ID: 7, NS: ns, ts: ts}
	c.aliases.Store(newAliases(list))
	return c
}

func mustAddAlias(t *testing.T, cat *Catalog, coll *Collection, name, path string) {
	t.Helper()
	added, err := cat.AddAlias(coll, name, path)
	if err != nil || !added {
		t.Fatalf("AddAlias(%s, %q, %q) = %v, %v", coll.NS, name, path, added, err)
	}
}

func wantAliases(t *testing.T, coll *Collection, want ...Alias) {
	t.Helper()
	if got := coll.Aliases().List(); !slices.Equal(got, want) {
		t.Fatalf("%s aliases %v, want %v", coll.NS, got, want)
	}
}

func TestAliasNameAndPathRules(t *testing.T) {
	long := strings.Repeat("a", MaxAliasNameLen)
	for _, n := range []string{"a", "A", "_", "_x", "city", "City_2", "x9", long, "id", "ID", "_id_", "__id"} {
		if !validAliasName(n) {
			t.Errorf("validAliasName(%q) = false", n)
		}
	}
	for _, n := range []string{"", "9a", "0", "a.b", "$a", "a-b", "a b", "ä", "a\x00", long + "a", "é"} {
		if validAliasName(n) {
			t.Errorf("validAliasName(%q) = true", n)
		}
	}
	longPath := strings.Repeat("p", MaxAliasPathLen)
	for _, p := range []string{"a", "address.city", "tags.0", "ä.ü", "_id", "a.b.c", "City", "a$", longPath} {
		if !validAliasPath(p) {
			t.Errorf("validAliasPath(%q) = false", p)
		}
	}
	for _, p := range []string{"", ".a", "a.", "a..b", "$a", "a.$b", "a\x00b", "\xff", longPath + "p"} {
		if validAliasPath(p) {
			t.Errorf("validAliasPath(%q) = true", p)
		}
	}
}

// TestValidateAliasTexts walks the DDL refusals of server-aliases.md 4.6
// in the check order of 4.2 step 2. Each case also breaks every later
// rule it can, so a wrong order shows as a wrong text.
func TestValidateAliasTexts(t *testing.T) {
	ts := &TimeSeriesOptions{Kind: TSCollection, TimeField: "Time", MetaField: "labels", SpanSeconds: 3600, PartitionSeconds: day}
	coll := aliasColl("m.cpu", ts,
		Alias{Name: "City", Path: "address.city"},
		Alias{Name: "host", Path: "tags.hostname"},
		Alias{Name: "loc", Path: "Geo.point"})
	coll.setIndexes([]*Index{{ID: 9, Name: "Region.code_1", Kind: Btree, Keys: []Key{{Field: "Region.code"}}}})
	cases := []struct {
		name, path string
		want       string
	}{
		{"9city", "$bad", "alias names are 1 to 64 ASCII letters, digits and underscores and do not start with a digit: '9city'"},
		{"a.b", "x", "alias names are 1 to 64 ASCII letters, digits and underscores and do not start with a digit: 'a.b'"},
		{"_ID", "$bad", "_id cannot be an alias"},
		{"_id", "x", "_id cannot be an alias"},
		{"zip", "a..b", "alias path is invalid: 'a..b'"},
		{"zip", "", "alias path is invalid: ''"},
		{"zip", "ZIP.code", "alias 'zip' cannot point to a path that starts with its own name: 'ZIP.code'"},
		{"city", "city", "alias 'city' cannot point to a path that starts with its own name: 'city'"},
		{"CITY", "host.x", "alias 'City' of m.cpu already stands for 'address.city'"},
		{"zip", "HOST.zip", "alias path 'HOST.zip' starts with alias 'host'; an alias cannot point to another alias"},
		{"geo", "time", "alias 'geo' would hide the first field of alias 'loc', which stands for 'Geo.point'"},
		{"Tags", "Time", "alias 'Tags' would hide the first field of alias 'host', which stands for 'tags.hostname'"},
		{"time", "labels", "alias 'time' would hide 'Time', the time field of m.cpu"},
		{"LABELS", "t", "alias 'LABELS' would hide 'labels', the meta field of m.cpu"},
		{"region", "r", "alias 'region' would hide 'Region.code', which index 'Region.code_1' of m.cpu reads"},
	}
	for _, c := range cases {
		exists, err := ValidateAlias(coll, c.name, c.path)
		if exists {
			t.Errorf("ValidateAlias(%q, %q) reports an existing alias", c.name, c.path)
			continue
		}
		wantCode(t, err, doc.CodeBadValue, c.want)
		if got := err.Error(); got != "ERR "+c.want {
			t.Errorf("Error() = %q", got)
		}
	}
	for _, ok := range []struct{ name, path string }{{"zip", "address.zip"}, {"cityx", "address.city"}, {"ci", "c"}} {
		if exists, err := ValidateAlias(coll, ok.name, ok.path); exists || err != nil {
			t.Errorf("ValidateAlias(%q, %q) = %v, %v", ok.name, ok.path, exists, err)
		}
	}
	// The same folded name with the same path exists, whatever its case.
	for _, n := range []string{"City", "city", "CITY"} {
		if exists, err := ValidateAlias(coll, n, "address.city"); !exists || err != nil {
			t.Errorf("ValidateAlias(%q, address.city) = %v, %v; want an existing alias", n, exists, err)
		}
	}
	// The limit comes after E8 and before E6.
	full := make([]Alias, MaxAliases)
	for i := range full {
		full[i] = Alias{Name: "a" + strconv.Itoa(i), Path: "p" + strconv.Itoa(i)}
	}
	big := aliasColl("m.big", nil, full...)
	_, err := ValidateAlias(big, "zz", "A0.x")
	wantCode(t, err, doc.CodeBadValue, "m.big has 256 aliases, the most a collection can have")
	_, err = ValidateAlias(big, "A7", "q")
	wantCode(t, err, doc.CodeBadValue, "alias 'a7' of m.big already stands for 'p7'")
	if exists, err := ValidateAlias(big, "A7", "p7"); !exists || err != nil {
		t.Errorf("ValidateAlias on a full set, existing alias = %v, %v", exists, err)
	}
	// The hidden collection of TS.* keys takes no aliases.
	_, err = ValidateAlias(aliasColl(RedisNS(4), &redisOpts), "x", "y")
	wantCode(t, err, doc.CodeBadValue, "4.__ts holds the TS.* keys of database 4; use TS.* commands, DEL or FLUSHDB")
}

func TestOtherAliasTexts(t *testing.T) {
	err := AliasesChanged("shop.users")
	wantCode(t, err, CodeConflictingOperation, "the aliases of shop.users changed while the command waited for its locks; send it again")
	if CodeConflictingOperation != 117 {
		t.Errorf("CodeConflictingOperation = %d", CodeConflictingOperation)
	}
	err = AliasHidesField("shop.users", "city", "City")
	wantCode(t, err, doc.CodeBadValue, "alias 'city' would hide the top-level field 'City' that documents of shop.users hold")
}

// TestResolveRule is the table of server-aliases.md 2.2.
func TestResolveRule(t *testing.T) {
	set := newAliases([]Alias{
		{Name: "city", Path: "address.city"},
		{Name: "addr", Path: "address.home"},
		{Name: "id", Path: "_id"},
		{Name: "tags", Path: "meta.tags"},
		{Name: "Zip", Path: "address.zip"},
	})
	cases := []struct {
		in, want string
		ok       bool
	}{
		{"city", "address.city", true},
		{"City", "address.city", true},
		{"CITY", "address.city", true},
		{"address.city", "address.city", false},
		{"x.city", "x.city", false},
		{"addr.zip", "address.home.zip", true},
		{"ADDR.zip", "address.home.zip", true},
		{"addr.ZIP", "address.home.ZIP", true},
		{"id", "_id", true},
		{"Id.n", "_id.n", true},
		{"tags.0", "meta.tags.0", true},
		{"cityx", "cityx", false},
		{"ci", "ci", false},
		{"zip", "address.zip", true},
		{"ZIP", "address.zip", true},
		{"", "", false},
		{".city", ".city", false},
		{"city.", "address.city.", true},
		{"ćity", "ćity", false},
		{strings.Repeat("c", MaxAliasNameLen+1), strings.Repeat("c", MaxAliasNameLen+1), false},
	}
	r := set.Resolver()
	for _, c := range cases {
		got, ok := r.Resolve(c.in)
		if got != c.want || ok != c.ok {
			t.Errorf("Resolve(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
	for _, n := range []string{"city", "CITY", "cItY"} {
		if a, ok := set.Lookup(n); !ok || a.Name != "city" {
			t.Errorf("Lookup(%q) = %v, %v", n, a, ok)
		}
	}
	if a, ok := set.Lookup("zIP"); !ok || a != (Alias{Name: "Zip", Path: "address.zip"}) {
		t.Errorf("Lookup(zIP) = %v, %v; the name keeps its case", a, ok)
	}
	if _, ok := set.Lookup("cityx"); ok {
		t.Error("Lookup(cityx) found an alias")
	}
}

func TestManyAliasesPerPath(t *testing.T) {
	_, cat := open(t)
	coll := mustCreate(t, cat, "a.users")
	mustAddAlias(t, cat, coll, "city", "address.city")
	mustAddAlias(t, cat, coll, "town", "address.city")
	mustAddAlias(t, cat, coll, "Ort", "address.city")
	r := coll.Aliases().Resolver()
	for _, n := range []string{"city", "TOWN", "ort"} {
		if got, ok := r.Resolve(n); !ok || got != "address.city" {
			t.Errorf("Resolve(%q) = %q, %v", n, got, ok)
		}
	}
	wantAliases(t, coll, Alias{"city", "address.city"}, Alias{"town", "address.city"}, Alias{"Ort", "address.city"})
}

func TestAddAliasIdempotentAndDrop(t *testing.T) {
	st, cat := open(t)
	coll := mustCreate(t, cat, "a.users")
	mustAddAlias(t, cat, coll, "City", "address.city")
	before := coll.Aliases()
	for _, n := range []string{"City", "city", "CITY"} {
		added, err := cat.AddAlias(coll, n, "address.city")
		if err != nil || added {
			t.Fatalf("AddAlias(%q) again = %v, %v; want false, nil", n, added, err)
		}
	}
	if coll.Aliases() != before {
		t.Fatal("a repeated ADD published a new set")
	}
	_, err := cat.AddAlias(coll, "CITY", "x.city")
	wantCode(t, err, doc.CodeBadValue, "alias 'City' of a.users already stands for 'address.city'")
	mustAddAlias(t, cat, coll, "zip", "address.zip")

	if a, ok, err := cat.DropAlias(coll, "nope"); ok || err != nil || a != (Alias{}) {
		t.Fatalf("DropAlias(nope) = %v, %v, %v", a, ok, err)
	}
	a, ok, err := cat.DropAlias(coll, "cITy")
	if err != nil || !ok || a != (Alias{"City", "address.city"}) {
		t.Fatalf("DropAlias(cITy) = %v, %v, %v", a, ok, err)
	}
	wantAliases(t, coll, Alias{"zip", "address.zip"})
	if _, ok, _ := cat.DropAlias(coll, "city"); ok {
		t.Fatal("a second DROP found the alias")
	}
	if _, ok, err := cat.DropAlias(coll, "ZIP"); !ok || err != nil {
		t.Fatalf("DropAlias(ZIP) = %v, %v", ok, err)
	}
	if coll.Aliases() != nil {
		t.Fatalf("after the last DROP Aliases() = %v, want nil", coll.Aliases().List())
	}
	// The record no longer has an aliases sub-document, and the marker
	// stays at 3.
	v, ok, err := st.Get(store.CFDefault, layout.CollKey(coll.NS))
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err := bson.Raw(v).LookupErr("aliases"); err == nil {
		t.Fatalf("record %v still holds aliases", bson.Raw(v))
	}
	wantMarker(t, st, layout.LayoutMarker3)
	// The name is free again, with another path.
	mustAddAlias(t, cat, coll, "city", "home.city")
	wantAliases(t, coll, Alias{"city", "home.city"})
}

// TestAliasMarker checks server-aliases.md 3.2: the first alias writes
// nildb-layout-3 in the batch that records it, from -1 and from -2; later
// ADD and DROP batches leave the marker alone; and the time-series
// creation batches on a -3 store keep -3.
func TestAliasMarker(t *testing.T) {
	t.Run("from -1", func(t *testing.T) {
		st, cat := open(t)
		batches := recordBatches(st, cat)
		coll := mustCreate(t, cat, "m.users")
		wantMarker(t, st, layout.LayoutMarker)
		mustAddAlias(t, cat, coll, "city", "address.city")
		log := batches()
		if len(log) != 2 {
			t.Fatalf("%d batches, want 2", len(log))
		}
		first := log[1]
		if v, ok := first.value(store.CFDefault, layout.LayoutMarkerKey); !ok || string(v) != layout.LayoutMarker3 {
			t.Fatalf("the first alias batch writes the marker %q (%v), want %q", v, ok, layout.LayoutMarker3)
		}
		v, ok := first.value(store.CFDefault, layout.CollKey("m.users"))
		if !ok {
			t.Fatal("the first alias batch holds no collection record")
		}
		if got, err := decodeCollection("m.users", v); err != nil || !slices.Equal(got.Aliases().List(), []Alias{{"city", "address.city"}}) {
			t.Fatalf("the batch's record decodes to %v, %v", got, err)
		}
		wantMarker(t, st, layout.LayoutMarker3)
		if st.LayoutLevel() != 3 {
			t.Fatalf("LayoutLevel() = %d", st.LayoutLevel())
		}

		mustAddAlias(t, cat, coll, "zip", "address.zip")
		if _, ok, err := cat.DropAlias(coll, "zip"); !ok || err != nil {
			t.Fatal(ok, err)
		}
		other := mustCreate(t, cat, "m.other")
		mustAddAlias(t, cat, other, "city", "c")
		for i, b := range batches()[2:] {
			if _, ok := b.value(store.CFDefault, layout.LayoutMarkerKey); ok {
				t.Errorf("batch %d after the first alias wrote the marker", i+2)
			}
		}

		// Time series on a -3 store keep -3.
		n := len(batches())
		if _, err := cat.CreateTimeSeries("m.cpu", TimeSeriesOptions{TimeField: "t"}); err != nil {
			t.Fatal(err)
		}
		if _, created, err := cat.EnsureTimeSeries(RedisNS(0), redisOpts); err != nil || !created {
			t.Fatal(created, err)
		}
		log = batches()
		if len(log) != n+2 {
			t.Fatalf("%d batches, want %d", len(log), n+2)
		}
		for _, b := range log[n:] {
			if v, ok := b.value(store.CFDefault, layout.LayoutMarkerKey); ok {
				t.Errorf("a time-series batch on a -3 store wrote the marker %q", v)
			}
		}
		wantMarker(t, st, layout.LayoutMarker3)
	})
	t.Run("from -2", func(t *testing.T) {
		dir := t.TempDir()
		st, cat := openAt(t, dir)
		batches := recordBatches(st, cat)
		cpu, err := cat.CreateTimeSeries("m.cpu", TimeSeriesOptions{TimeField: "ts", MetaField: "tags"})
		if err != nil {
			t.Fatal(err)
		}
		wantMarker(t, st, layout.LayoutMarker2)
		mustAddAlias(t, cat, cpu, "host", "tags.hostname")
		log := batches()
		if v, ok := log[len(log)-1].value(store.CFDefault, layout.LayoutMarkerKey); !ok || string(v) != layout.LayoutMarker3 {
			t.Fatalf("the first alias batch on a -2 store writes the marker %q (%v)", v, ok)
		}
		wantMarker(t, st, layout.LayoutMarker3)
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		st2, cat2 := openAt(t, dir)
		wantMarker(t, st2, layout.LayoutMarker3)
		c2, _ := cat2.Resolve("m.cpu")
		if c2.TimeSeries() == nil || *c2.TimeSeries() != *cpu.TimeSeries() {
			t.Fatalf("reopened options %+v", c2.TimeSeries())
		}
		wantAliases(t, c2, Alias{"host", "tags.hostname"})
	})
}

func TestAliasRecordRoundTrip(t *testing.T) {
	ts := &TimeSeriesOptions{Kind: TSCollection, TimeField: "t", MetaField: "m", Granularity: "seconds", SpanSeconds: 3600, PartitionSeconds: day}
	list := []Alias{{"zeta", "z.ä"}, {"Alpha", "a"}, {"mid_1", "x.0.y"}, {"id", "_id"}}
	for _, opts := range []*TimeSeriesOptions{nil, ts} {
		c := aliasColl("d.c", opts, list...)
		got, err := decodeCollection("d.c", encodeCollection(c))
		if err != nil {
			t.Fatalf("round trip: %v", err)
		}
		if !slices.Equal(got.Aliases().List(), list) {
			t.Errorf("aliases %v, want %v in ADD order", got.Aliases().List(), list)
		}
		if (got.TimeSeries() == nil) != (opts == nil) || (opts != nil && *got.TimeSeries() != *opts) {
			t.Errorf("options %+v, want %+v", got.TimeSeries(), opts)
		}
	}
	// No aliases: no sub-document and a nil set.
	plain := aliasColl("d.p", nil)
	raw := bson.Raw(encodeCollection(plain))
	if _, err := raw.LookupErr("aliases"); err == nil {
		t.Errorf("record without aliases holds %v", raw)
	}
	if got, err := decodeCollection("d.p", raw); err != nil || got.Aliases() != nil {
		t.Errorf("decode without aliases = %v, %v", got, err)
	}
}

func TestDecodeAliasesCorrupt(t *testing.T) {
	rec := func(aliases any) []byte {
		return mustMarshal(bson.D{{Key: "coll_id", Value: int64(7)}, {Key: "created_ms", Value: int64(1)}, {Key: "aliases", Value: aliases}})
	}
	tooMany := make(bson.D, MaxAliases+1)
	for i := range tooMany {
		tooMany[i] = bson.E{Key: "a" + strconv.Itoa(i), Value: "p"}
	}
	cases := map[string][]byte{
		"not a document":      rec("x"),
		"array":               rec(bson.A{"a"}),
		"empty":               rec(bson.D{}),
		"too many":            rec(tooMany),
		"bad name":            rec(bson.D{{Key: "9a", Value: "p"}}),
		"dotted name":         rec(bson.D{{Key: "a.b", Value: "p"}}),
		"_id name":            rec(bson.D{{Key: "_Id", Value: "p"}}),
		"path not a string":   rec(bson.D{{Key: "a", Value: int32(1)}}),
		"bad path":            rec(bson.D{{Key: "a", Value: "x..y"}}),
		"dollar path":         rec(bson.D{{Key: "a", Value: "x.$y"}}),
		"names fold alike":    rec(bson.D{{Key: "city", Value: "p"}, {Key: "City", Value: "q"}}),
		"same name twice":     rec(bson.D{{Key: "city", Value: "p"}, {Key: "city", Value: "p"}}),
		"path starts with it": rec(bson.D{{Key: "city", Value: "City.x"}}),
		"chain":               rec(bson.D{{Key: "a", Value: "x"}, {Key: "b", Value: "A.y"}}),
		"chain backwards":     rec(bson.D{{Key: "b", Value: "A.y"}, {Key: "a", Value: "x"}}),
	}
	for name, v := range cases {
		if c, err := decodeCollection("d.c", v); err == nil {
			t.Errorf("%s: decodeCollection accepted it: %v", name, c.Aliases().List())
		} else if !errors.Is(err, layout.ErrCorrupt) || !strings.HasPrefix(err.Error(), "catalog: ") || !strings.Contains(err.Error(), "aliases") {
			t.Errorf("%s: error %v", name, err)
		}
	}
	full := make(bson.D, MaxAliases)
	for i := range full {
		full[i] = bson.E{Key: "a" + strconv.Itoa(i), Value: "p"}
	}
	if c, err := decodeCollection("d.c", rec(full)); err != nil || c.Aliases().Len() != MaxAliases {
		t.Errorf("256 aliases: %v", err)
	}
}

// TestAliasesBelowLevel3 checks that catalog.Open refuses a record with
// aliases in a store whose marker is below nildb-layout-3: the record could
// only get there without the batch that raises the marker.
func TestAliasesBelowLevel3(t *testing.T) {
	for _, marker := range []string{layout.LayoutMarker, layout.LayoutMarker2} {
		dir := t.TempDir()
		st, cat := openAt(t, dir)
		coll := mustCreate(t, cat, "d.users")
		txn := st.Begin()
		if marker == layout.LayoutMarker2 {
			txn.Put(store.CFDefault, layout.LayoutMarkerKey, []byte(marker))
		}
		txn.Put(store.CFDefault, layout.CollKey(coll.NS), encodeRecord(coll, newAliases([]Alias{{"city", "address.city"}})))
		if err := txn.Commit(); err != nil {
			t.Fatal(err)
		}
		_, err := Open(st)
		want := fmt.Sprintf(`collection "d.users" has aliases but the layout marker is %q`, marker)
		if !errors.Is(err, layout.ErrCorrupt) || !strings.Contains(err.Error(), want) {
			t.Errorf("Open at %s: %v", marker, err)
		}
		// Raising the marker makes the same record valid.
		txn = st.Begin()
		txn.Put(store.CFDefault, layout.LayoutMarkerKey, []byte(layout.LayoutMarker3))
		if err := txn.Commit(); err != nil {
			t.Fatal(err)
		}
		cat2, err := Open(st)
		if err != nil {
			t.Fatalf("Open at -3: %v", err)
		}
		c2, _ := cat2.Resolve("d.users")
		wantAliases(t, c2, Alias{"city", "address.city"})
	}
}

func TestAliasesReopen(t *testing.T) {
	dir := t.TempDir()
	st, cat := openAt(t, dir)
	users := mustCreate(t, cat, "r.users")
	cpu, err := cat.CreateTimeSeries("r.cpu", TimeSeriesOptions{TimeField: "ts", MetaField: "tags"})
	if err != nil {
		t.Fatal(err)
	}
	mustCreate(t, cat, "r.none")
	mustAddAlias(t, cat, users, "zip", "address.zip")
	mustAddAlias(t, cat, users, "City", "address.city")
	mustAddAlias(t, cat, users, "id", "_id")
	if _, ok, err := cat.DropAlias(users, "ZIP"); !ok || err != nil {
		t.Fatal(ok, err)
	}
	mustAddAlias(t, cat, users, "Zip", "home.zip")
	mustAddAlias(t, cat, cpu, "host", "tags.hostname")
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, cat2 := openAt(t, dir)
	wantMarker(t, st2, layout.LayoutMarker3)
	u2, _ := cat2.Resolve("r.users")
	wantAliases(t, u2, Alias{"City", "address.city"}, Alias{"id", "_id"}, Alias{"Zip", "home.zip"})
	c2, _ := cat2.Resolve("r.cpu")
	wantAliases(t, c2, Alias{"host", "tags.hostname"})
	if n2, _ := cat2.Resolve("r.none"); n2.Aliases() != nil {
		t.Errorf("r.none gained aliases %v", n2.Aliases().List())
	}
	if err := st2.Close(); err != nil {
		t.Fatal(err)
	}

	// A read-only open resolves the aliases it loaded and refuses to change
	// them.
	ro, err := store.OpenReadOnly(testConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	rocat, err := Open(ro)
	if err != nil {
		t.Fatal(err)
	}
	wantMarker(t, ro, layout.LayoutMarker3)
	ru, _ := rocat.Resolve("r.users")
	if got, ok := ru.Aliases().Resolver().Resolve("CITY.x"); !ok || got != "address.city.x" {
		t.Errorf("read-only Resolve(CITY.x) = %q, %v", got, ok)
	}
	before := ru.Aliases()
	if added, err := rocat.AddAlias(ru, "street", "address.street"); err == nil || added {
		t.Errorf("AddAlias on a read-only store = %v, %v", added, err)
	}
	if _, ok, err := rocat.DropAlias(ru, "city"); err == nil || ok {
		t.Errorf("DropAlias on a read-only store = %v, %v", ok, err)
	}
	if ru.Aliases() != before {
		t.Error("a failed ADD or DROP published a new set")
	}
}

// TestAliasesOnTimeSeriesAndIndexes checks E10 and E11 against collections
// the catalog recorded, and that a dropped collection refuses ADD and DROP
// with E13.
func TestAliasesOnTimeSeriesAndIndexes(t *testing.T) {
	_, cat := open(t)
	cpu, err := cat.CreateTimeSeries("e.cpu", TimeSeriesOptions{TimeField: "timestamp", MetaField: "Tags"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = cat.AddAlias(cpu, "Timestamp", "x")
	wantCode(t, err, doc.CodeBadValue, "alias 'Timestamp' would hide 'timestamp', the time field of e.cpu")
	_, err = cat.AddAlias(cpu, "tags", "x")
	wantCode(t, err, doc.CodeBadValue, "alias 'tags' would hide 'Tags', the meta field of e.cpu")
	mustAddAlias(t, cat, cpu, "time", "timestamp")
	mustAddAlias(t, cat, cpu, "host", "Tags.hostname")
	if got, ok := cpu.Aliases().Resolver().Resolve("TIME"); !ok || got != "timestamp" {
		t.Errorf("Resolve(TIME) = %q, %v", got, ok)
	}

	users := mustCreate(t, cat, "e.users")
	mustAdd(t, cat, users, btree("", Key{Field: "Email.addr"}))
	_, err = cat.AddAlias(users, "email", "contact.email")
	wantCode(t, err, doc.CodeBadValue, "alias 'email' would hide 'Email.addr', which index 'Email.addr_1' of e.users reads")
	keys, _, err := cat.EnsureTimeSeries(RedisNS(0), redisOpts)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cat.AddAlias(keys, "x", "y")
	wantCode(t, err, doc.CodeBadValue, "0.__ts holds the TS.* keys of database 0; use TS.* commands, DEL or FLUSHDB")

	d, err := cat.DropCollection(users)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cat.AddAlias(users, "zip", "address.zip")
	if err != ErrCollectionDropped {
		t.Errorf("AddAlias on a dropped collection: %v", err)
	}
	if _, _, err := cat.DropAlias(users, "zip"); err != ErrCollectionDropped {
		t.Errorf("DropAlias on a dropped collection: %v", err)
	}
	cat.AbortDrop(d)
}

func TestCheckDocAndNames(t *testing.T) {
	set := newAliases([]Alias{{"city", "address.city"}, {"Zip", "address.zip"}})
	d := func(keys ...string) bson.Raw {
		e := bson.D{}
		for _, k := range keys {
			e = append(e, bson.E{Key: k, Value: int32(1)})
		}
		return mustMarshal(e)
	}
	if err := set.CheckDoc("c.u", d("_id", "address", "cityx", "ci", "x.city")); err != nil {
		t.Errorf("CheckDoc without a hit: %v", err)
	}
	err := set.CheckDoc("c.u", d("_id", "name", "City", "zip"))
	wantCode(t, err, doc.CodeBadValue, "top-level field 'City' matches alias 'city' of c.u, which stands for 'address.city'; write the stored path instead")
	err = set.CheckDoc("c.u", d("ZIP"))
	wantCode(t, err, doc.CodeBadValue, "top-level field 'ZIP' matches alias 'Zip' of c.u, which stands for 'address.zip'; write the stored path instead")
	if err := set.CheckDoc("c.u", d()); err != nil {
		t.Errorf("CheckDoc({}) = %v", err)
	}
	for _, bad := range []bson.Raw{nil, {5, 0, 0, 0}, {6, 0, 0, 0, 0x10, 0}, {12, 0, 0, 0, 0x10, 'a', 0, 1, 0, 0, 0, 1}} {
		wantCode(t, set.CheckDoc("c.u", bad), doc.CodeBadValue, "malformed BSON document")
	}

	if err := set.CheckNames("c.u", []string{"address", "address.city", "cityx", "x"}); err != nil {
		t.Errorf("CheckNames without a hit: %v", err)
	}
	err = set.CheckNames("c.u", []string{"a", "CITY.n"})
	wantCode(t, err, doc.CodeBadValue, "update path 'CITY.n' starts with alias 'city' of c.u, which stands for 'address.city'; updates take stored paths in v1")
	err = set.CheckNames("c.u", []string{"zip"})
	wantCode(t, err, doc.CodeBadValue, "update path 'zip' starts with alias 'Zip' of c.u, which stands for 'address.zip'; updates take stored paths in v1")

	var none *Aliases
	if none.CheckDoc("c.u", d("City")) != nil || none.CheckNames("c.u", []string{"city"}) != nil {
		t.Error("a nil set refused a name")
	}
}

func TestResolverHideAndUsed(t *testing.T) {
	set := newAliases([]Alias{{"city", "address.city"}, {"Zip", "address.zip"}, {"id", "_id"}})
	r := set.Resolver()
	if r.Used() != nil {
		t.Fatalf("a new Resolver has used %v", r.Used())
	}
	for _, p := range []string{"zip", "x", "CITY.a", "ZIP", "city"} {
		r.Resolve(p)
	}
	if got := r.Used(); !slices.Equal(got, []Alias{{"Zip", "address.zip"}, {"city", "address.city"}}) {
		t.Fatalf("Used() = %v, want first-use order without repeats", got)
	}
	r.Hide("City.total") // a stage wrote City.total: city now names that output
	r.Hide("unknown")
	if got, ok := r.Resolve("city"); ok || got != "city" {
		t.Errorf("Resolve(city) after Hide = %q, %v", got, ok)
	}
	if got, ok := r.Resolve("CITY.x"); ok || got != "CITY.x" {
		t.Errorf("Resolve(CITY.x) after Hide = %q, %v", got, ok)
	}
	if got, ok := r.Resolve("zip"); !ok || got != "address.zip" {
		t.Errorf("Resolve(zip) after hiding city = %q, %v", got, ok)
	}
	if got := r.Used(); len(got) != 2 {
		t.Errorf("Used() after Hide = %v", got)
	}
	// Each Resolver starts with nothing hidden or used.
	if got, ok := set.Resolver().Resolve("city"); !ok || got != "address.city" {
		t.Errorf("a new Resolver: Resolve(city) = %q, %v", got, ok)
	}
	// The last of 256 aliases sits in the last bitmap word.
	full := make([]Alias, MaxAliases)
	for i := range full {
		full[i] = Alias{Name: "a" + strconv.Itoa(i), Path: "p" + strconv.Itoa(i)}
	}
	rf := newAliases(full).Resolver()
	rf.Hide("A255")
	if _, ok := rf.Resolve("a255"); ok {
		t.Error("a255 resolves after Hide")
	}
	if got, ok := rf.Resolve("a254"); !ok || got != "p254" {
		t.Errorf("Resolve(a254) = %q, %v", got, ok)
	}
}

func TestNilAliases(t *testing.T) {
	var a *Aliases
	if a.Len() != 0 || a.List() != nil {
		t.Errorf("nil set: Len %d, List %v", a.Len(), a.List())
	}
	if _, ok := a.Lookup("x"); ok {
		t.Error("nil set: Lookup found an alias")
	}
	r := a.Resolver()
	if r != nil {
		t.Fatalf("nil set: Resolver() = %v, want nil", r)
	}
	if got, ok := r.Resolve("city.x"); ok || got != "city.x" {
		t.Errorf("nil Resolver: Resolve = %q, %v", got, ok)
	}
	r.Hide("city")
	if r.Used() != nil {
		t.Error("nil Resolver: Used() is not nil")
	}
	// A nil *Resolver in a doc.Names is not a nil interface; ResolveFilter
	// walks the filter and gives back the same slice.
	f := mustMarshal(bson.D{{Key: "city", Value: "x"}, {Key: "$or", Value: bson.A{bson.D{{Key: "zip", Value: int32(1)}}}}})
	got, err := doc.ResolveFilter(f, r)
	if err != nil || len(got) != len(f) || &got[0] != &f[0] {
		t.Errorf("doc.ResolveFilter with a nil Resolver = %v, %v; want the input slice", got, err)
	}
	if c := (&Collection{}); c.Aliases() != nil {
		t.Error("a new Collection has aliases")
	}
}

func TestResolveAndCheckDocAllocations(t *testing.T) {
	set := newAliases([]Alias{{"city", "address.city"}, {"zip", "address.zip"}})
	d := mustMarshal(bson.D{{Key: "_id", Value: int32(1)}, {Key: "Name", Value: "x"}, {Key: "address", Value: bson.D{{Key: "city", Value: "y"}}}})
	if n := testing.AllocsPerRun(100, func() { _ = set.CheckDoc("c.u", d) }); n != 0 {
		t.Errorf("CheckDoc without a hit allocates %v times", n)
	}
	r := set.Resolver()
	r.Resolve("City") // the first use appends to Used
	if n := testing.AllocsPerRun(100, func() {
		r.Resolve("CITY")
		r.Resolve("Name.first")
	}); n != 0 {
		t.Errorf("Resolve of a whole alias and of a miss allocates %v times", n)
	}
}

// TestAliasesRace runs readers against ADD and DROP: every set a reader
// loads is whole, with List, Len, Lookup and Resolve agreeing. Run it with
// -race.
func TestAliasesRace(t *testing.T) {
	_, cat := open(t)
	coll := mustCreate(t, cat, "race.users")
	var stop atomic.Bool
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				set := coll.Aliases()
				list := set.List()
				if len(list) != set.Len() {
					t.Errorf("List has %d aliases, Len %d", len(list), set.Len())
					return
				}
				r := set.Resolver()
				for _, a := range list {
					if got, ok := set.Lookup(strings.ToUpper(a.Name)); !ok || got != a {
						t.Errorf("Lookup(%s) = %v, %v", a.Name, got, ok)
						return
					}
					if p, ok := r.Resolve(a.Name + ".x"); !ok || p != a.Path+".x" {
						t.Errorf("Resolve(%s.x) = %q, %v", a.Name, p, ok)
						return
					}
					// Pairs go in and out together: n<i> and m<i>.
					if strings.HasPrefix(a.Name, "n") {
						if _, ok := set.Lookup("m" + a.Name[1:]); !ok {
							t.Errorf("set holds %s without its pair", a.Name)
							return
						}
					}
				}
			}
		}()
	}
	for i := range 200 {
		s := strconv.Itoa(i % 20)
		if i%40 < 20 {
			mustAddAlias(t, cat, coll, "m"+s, "pm."+s)
			mustAddAlias(t, cat, coll, "n"+s, "pn."+s)
		} else {
			if _, ok, err := cat.DropAlias(coll, "n"+s); !ok || err != nil {
				t.Fatal(ok, err)
			}
			if _, ok, err := cat.DropAlias(coll, "m"+s); !ok || err != nil {
				t.Fatal(ok, err)
			}
		}
	}
	stop.Store(true)
	wg.Wait()
}

// BenchmarkCheckDoc times the insert-path check of server-aliases.md
// section 10: a 10-field document against 16 aliases.
func BenchmarkCheckDoc(b *testing.B) {
	names := []string{"city", "zip", "street", "country", "phone", "mail", "first", "last", "age", "plan",
		"seats", "owner", "region", "tier", "since", "notes"}
	list := make([]Alias, len(names))
	for i, n := range names {
		list[i] = Alias{Name: n, Path: "profile." + n}
	}
	set := newAliases(list)
	fields := []string{"_id", "hostname", "Region_Code", "datacenter", "rack", "os", "arch", "team", "service", "usage_user"}
	doc10 := func(last string) bson.Raw {
		d := make(bson.D, 0, len(fields))
		for i, f := range fields {
			if i == len(fields)-1 && last != "" {
				f = last
			}
			d = append(d, bson.E{Key: f, Value: int64(i)})
		}
		return mustMarshal(d)
	}
	b.Run("no match", func(b *testing.B) {
		d := doc10("")
		b.ReportAllocs()
		for b.Loop() {
			if set.CheckDoc("bench.c", d) != nil {
				b.Fatal("refused")
			}
		}
	})
	b.Run("tenth field matches", func(b *testing.B) {
		d := doc10("Region")
		b.ReportAllocs()
		for b.Loop() {
			if set.CheckDoc("bench.c", d) == nil {
				b.Fatal("accepted")
			}
		}
	})
}
