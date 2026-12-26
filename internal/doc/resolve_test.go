package doc

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	kt "github.com/nil68657/nildb/internal/keyenc/keyenctest"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// aliasNames resolves paths as catalog.Resolver does: the first component,
// ASCII case folded, names an alias, and the rest of the path follows the
// alias's target byte for byte. Keys are folded alias names.
type aliasNames map[string]string

// foldASCII lowers ASCII A-Z and returns s itself when it has none.
func foldASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if c := b[j]; c >= 'A' && c <= 'Z' {
					b[j] = c + 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

func (a aliasNames) Resolve(path string) (string, bool) {
	first, rest, dotted := strings.Cut(path, ".")
	target, ok := a[foldASCII(first)]
	if !ok {
		return path, false
	}
	if dotted {
		return target + "." + rest, true
	}
	return target, true
}

// ptrNames is a pointer Names whose Resolve accepts a nil receiver, as
// catalog.Resolver's does. A nil *ptrNames in a Names is not a nil Names.
type ptrNames struct{ m aliasNames }

func (p *ptrNames) Resolve(path string) (string, bool) {
	if p == nil {
		return path, false
	}
	return p.m.Resolve(path)
}

var testAliases = aliasNames{
	"city":  "address.city",
	"addr":  "address.home",
	"id":    "_id",
	"tags":  "meta.tags",
	"loc":   "place.loc",
	"lines": "items",
}

func sameSlice(a, b []byte) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

func TestResolveFilter(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"top-level keys, every case", `{"city": "Austin", "City": "Boston", "CITY": "Chicago"}`,
			`{"address.city": "Austin", "address.city": "Boston", "address.city": "Chicago"}`},
		{"order and neighbours kept", `{"n": 1, "city": "a", "z": {"$gt": 2}}`,
			`{"n": 1, "address.city": "a", "z": {"$gt": 2}}`},
		{"first component only", `{"addr.zip": 1, "ADDR.ZIP": 2, "address.city": 3, "x.city": 4}`,
			`{"address.home.zip": 1, "address.home.ZIP": 2, "address.city": 3, "x.city": 4}`},
		{"alias of _id", `{"id": 5, "Id.n": 1}`, `{"_id": 5, "_id.n": 1}`},
		{"numeric component", `{"tags.0": "x"}`, `{"meta.tags.0": "x"}`},
		{"nested logical operators",
			`{"$or": [{"city": "a"}, {"n": 1}, {"$and": [{"addr.zip": 1}, {"$nor": [{"Tags": "x"}, {"m": 2}]}]}]}`,
			`{"$or": [{"address.city": "a"}, {"n": 1}, {"$and": [{"address.home.zip": 1}, {"$nor": [{"meta.tags": "x"}, {"m": 2}]}]}]}`},
		{"logical entry after unchanged ones", `{"$and": [{"n": 1}, {"m": 2}, {"city": 3}]}`,
			`{"$and": [{"n": 1}, {"m": 2}, {"address.city": 3}]}`},
		{"$not body untouched", `{"city": {"$not": {"$in": ["city", "$city"]}}}`,
			`{"address.city": {"$not": {"$in": ["city", "$city"]}}}`},
		{"object $elemMatch body untouched", `{"lines": {"$elemMatch": {"city": "a", "addr": {"$gt": 1}, "$or": [{"tags": 1}]}}}`,
			`{"items": {"$elemMatch": {"city": "a", "addr": {"$gt": 1}, "$or": [{"tags": 1}]}}}`},
		{"value $elemMatch", `{"tags": {"$elemMatch": {"$gt": 1, "$lt": 9}}}`,
			`{"meta.tags": {"$elemMatch": {"$gt": 1, "$lt": 9}}}`},
		{"$near operand untouched",
			`{"loc": {"$near": {"$geometry": {"type": "Point", "coordinates": [1, 2]}}, "$maxDistance": 10}}`,
			`{"place.loc": {"$near": {"$geometry": {"type": "Point", "coordinates": [1, 2]}}, "$maxDistance": 10}}`},
		{"$geoWithin operand untouched", `{"LOC": {"$geoWithin": {"$centerSphere": [[0, 0], 1]}}}`,
			`{"place.loc": {"$geoWithin": {"$centerSphere": [[0, 0], 1]}}}`},
		{"$comment passes through", `{"$comment": "city", "city": 1}`, `{"$comment": "city", "address.city": 1}`},
		{"other top-level operators pass through", `{"$alwaysTrue": 1, "$expr": {"$eq": ["$city", 1]}, "city": 1}`,
			`{"$alwaysTrue": 1, "$expr": {"$eq": ["$city", 1]}, "address.city": 1}`},
		{"string values stay", `{"city": "$city", "n": "city"}`, `{"address.city": "$city", "n": "city"}`},
		{"regex value", `{"city": {"$regex": "^A", "$options": "i"}}`, `{"address.city": {"$regex": "^A", "$options": "i"}}`},
		{"logical operator Compile refuses: not an array", `{"$and": {"city": 1}, "city": 1}`,
			`{"$and": {"city": 1}, "address.city": 1}`},
		{"logical operator Compile refuses: entry not a document", `{"$or": [1, {"city": 1}, "city"]}`,
			`{"$or": [1, {"address.city": 1}, "city"]}`},
		{"logical operator spelled in another case is not one", `{"$AND": [{"city": 1}]}`, `{"$AND": [{"city": 1}]}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := ejson(t, c.in)
			want := ejson(t, c.want)
			got, err := ResolveFilter(in, testAliases)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got  %s\nwant %s", FormatEJSON(got), FormatEJSON(want))
			}
			if c.in == c.want && !sameSlice(got, in) {
				t.Fatal("unchanged filter came back as a copy")
			}
			if c.in != c.want && sameSlice(got, in) {
				t.Fatal("rewritten filter shares the input slice")
			}
		})
	}
}

func TestResolveFilterUnchangedReturnsInput(t *testing.T) {
	for _, s := range []string{
		`{}`,
		`{"cityx": 1, "ci": 2, "address.city": 3, "x.city": 4}`,
		`{"note": "$city", "n": {"$in": ["city"]}}`,
		`{"$comment": "city"}`,
		`{"$or": [{"n": 1}, {"$and": [{"m": 2}]}]}`,
		`{"lines2": {"$elemMatch": {"city": 1}}}`,
	} {
		in := ejson(t, s)
		got, err := ResolveFilter(in, testAliases)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		if !sameSlice(got, in) {
			t.Errorf("%s: got a copy %s", s, FormatEJSON(got))
		}
	}
}

func TestResolveNilNames(t *testing.T) {
	in := ejson(t, `{"city": 1, "$or": [{"addr": 2}]}`)
	var typedNil *ptrNames
	for _, n := range []Names{nil, typedNil} {
		got, err := ResolveFilter(in, n)
		if err != nil || !sameSlice(got, in) {
			t.Errorf("ResolveFilter with %T: %v, copy %v", n, err, !sameSlice(got, in))
		}
		got, err = ResolveKeys(in, n)
		if err != nil || !sameSlice(got, in) {
			t.Errorf("ResolveKeys with %T: %v, copy %v", n, err, !sameSlice(got, in))
		}
	}
	// A nil Names does not read the input at all.
	junk := bson.Raw{1, 2, 3}
	if got, err := ResolveFilter(junk, nil); err != nil || !sameSlice(got, junk) {
		t.Errorf("ResolveFilter(junk, nil): %v", err)
	}
	if got, err := ResolveKeys(junk, nil); err != nil || !sameSlice(got, junk) {
		t.Errorf("ResolveKeys(junk, nil): %v", err)
	}
	// A non-nil pointer resolves.
	got, err := ResolveFilter(in, &ptrNames{m: testAliases})
	if err != nil || !bytes.Equal(got, ejson(t, `{"address.city": 1, "$or": [{"address.home": 2}]}`)) {
		t.Errorf("got %s %v", FormatEJSON(got), err)
	}
}

func TestResolveMalformed(t *testing.T) {
	// {"0": <doc whose only element has no name terminator>} as the $and array.
	bad := []byte{7, 0, 0, 0, byte(bson.TypeInt32), 'a', 0}
	arr := buildDoc([]string{"0"}, []bson.RawValue{{Type: bson.TypeEmbeddedDocument, Value: bad}})
	filter := buildDoc([]string{"city", "$and"}, []bson.RawValue{int32Value(1), {Type: bson.TypeArray, Value: arr}})
	if _, err := Compile(filter, nil); err != errMalformed {
		t.Fatalf("Compile: %v", err)
	}
	for _, d := range []bson.Raw{filter, {6, 0, 0, 0, 1, 0}, {5, 0, 0, 0, 1}} {
		if _, err := ResolveFilter(d, testAliases); err != errMalformed {
			t.Errorf("ResolveFilter(%x): %v", []byte(d), err)
		}
	}
	for _, d := range []bson.Raw{{6, 0, 0, 0, 1, 0}, {5, 0, 0, 0, 1}} {
		if _, err := ResolveKeys(d, testAliases); err != errMalformed {
			t.Errorf("ResolveKeys(%x): %v", []byte(d), err)
		}
	}
}

// TestResolveFilterCompiles checks that a resolved filter compiles to the
// predicates and matches of the same filter written with stored paths.
func TestResolveFilterCompiles(t *testing.T) {
	aliased := ejson(t, `{"city": "Austin", "$or": [{"addr.zip": {"$gte": 700}}, {"tags": "red"}], "id": {"$in": [1, 2]}}`)
	stored := ejson(t, `{"address.city": "Austin", "$or": [{"address.home.zip": {"$gte": 700}}, {"meta.tags": "red"}], "_id": {"$in": [1, 2]}}`)
	resolved, err := ResolveFilter(aliased, testAliases)
	if err != nil {
		t.Fatal(err)
	}
	ma, err := Compile(resolved, nil)
	if err != nil {
		t.Fatal(err)
	}
	ms, err := Compile(stored, nil)
	if err != nil {
		t.Fatal(err)
	}
	pa, ps := ma.IndexablePredicates(), ms.IndexablePredicates()
	if len(pa) != len(ps) {
		t.Fatalf("predicates %v vs %v", pa, ps)
	}
	for i := range pa {
		if predString(pa[i]) != predString(ps[i]) {
			t.Errorf("predicate %d: %s vs %s", i, predString(pa[i]), predString(ps[i]))
		}
	}
	docs := []string{
		`{"_id": 1, "address": {"city": "Austin", "home": {"zip": 701}}}`,
		`{"_id": 2, "address": {"city": "Austin", "home": {"zip": 1}}, "meta": {"tags": ["red"]}}`,
		`{"_id": 2, "address": {"city": "Austin", "home": {"zip": 1}}, "meta": {"tags": ["blue"]}}`,
		`{"_id": 3, "address": {"city": "Austin", "home": {"zip": 701}}}`,
		`{"_id": 1, "city": "Austin", "addr": {"zip": 701}}`,
	}
	want := []bool{true, true, false, false, false}
	for i, s := range docs {
		d := ejson(t, s)
		a, err := ma.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		b, err := ms.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		if a != want[i] || b != want[i] {
			t.Errorf("%s: resolved %v, stored %v, want %v", s, a, b, want[i])
		}
	}
}

func TestResolveKeys(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"sort", `{"city": 1, "n": -1, "ADDR.zip": 1}`, `{"address.city": 1, "n": -1, "address.home.zip": 1}`},
		{"nested projection keeps inner names", `{"addr": {"zip": 1, "city": 1}, "City": 1, "_id": 0}`,
			`{"address.home": {"zip": 1, "city": 1}, "address.city": 1, "_id": 0}`},
		{"key pattern with string values", `{"loc": "2dsphere", "city": 1, "tags": "hashed"}`,
			`{"place.loc": "2dsphere", "address.city": 1, "meta.tags": "hashed"}`},
		{"values never resolve", `{"n": "city", "m": {"city": 1}}`, `{"n": "city", "m": {"city": 1}}`},
		{"$natural hint", `{"$natural": 1}`, `{"$natural": 1}`},
		{"empty", `{}`, `{}`},
		{"alias of _id", `{"id": 1}`, `{"_id": 1}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := ejson(t, c.in)
			got, err := ResolveKeys(in, testAliases)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, ejson(t, c.want)) {
				t.Fatalf("got %s want %s", FormatEJSON(got), c.want)
			}
			if (c.in == c.want) != sameSlice(got, in) {
				t.Fatalf("in == want is %v but sameSlice is %v", c.in == c.want, sameSlice(got, in))
			}
		})
	}
}

// TestResolveKeysCompiles checks that resolved sort and projection specs
// compile to what the stored paths compile to.
func TestResolveKeysCompiles(t *testing.T) {
	sortSpec, err := ResolveKeys(ejson(t, `{"CITY": -1, "addr.zip": 1}`), testAliases)
	if err != nil {
		t.Fatal(err)
	}
	s, err := ParseSort(sortSpec)
	if err != nil {
		t.Fatal(err)
	}
	if len(s) != 2 || s[0].Field != "address.city" || !s[0].Desc || s[1].Field != "address.home.zip" || s[1].Desc {
		t.Fatalf("sort %v", s)
	}

	proj, err := ResolveKeys(ejson(t, `{"addr": {"zip": 1}, "city": 1, "_id": 0}`), testAliases)
	if err != nil {
		t.Fatal(err)
	}
	pa, err := CompileProjection(proj)
	if err != nil {
		t.Fatal(err)
	}
	ps, err := CompileProjection(ejson(t, `{"address.home.zip": 1, "address.city": 1, "_id": 0}`))
	if err != nil {
		t.Fatal(err)
	}
	d := ejson(t, `{"_id": 1, "address": {"city": "Austin", "home": {"zip": 701, "street": "Main"}, "state": "TX"}, "city": "x"}`)
	ga, err := pa.Apply(d)
	if err != nil {
		t.Fatal(err)
	}
	gs, err := ps.Apply(d)
	if err != nil {
		t.Fatal(err)
	}
	want := ejson(t, `{"address": {"city": "Austin", "home": {"zip": 701}}}`)
	if !bytes.Equal(ga, gs) || !bytes.Equal(ga, want) {
		t.Fatalf("resolved %s, stored %s, want %s", FormatEJSON(ga), FormatEJSON(gs), FormatEJSON(want))
	}

	// An alias and its stored path in one spec give the key twice, which
	// CompileProjection refuses as it refuses the stored path written twice.
	dup, err := ResolveKeys(ejson(t, `{"city": 1, "address.city": 1}`), testAliases)
	if err != nil {
		t.Fatal(err)
	}
	_, errA := CompileProjection(dup)
	_, errS := CompileProjection(ejson(t, `{"address.city": 1, "address.city": 1}`))
	if errA == nil || errS == nil || errA.Error() != errS.Error() {
		t.Fatalf("resolved %v, stored %v", errA, errS)
	}
}

func TestTopLevelNames(t *testing.T) {
	cases := []struct {
		update string
		want   []string
	}{
		{`{"$set": {"a": 1}}`, []string{"a"}},
		{`{"$setOnInsert": {"b.c": 1}}`, []string{"b"}},
		{`{"$unset": {"c": ""}}`, []string{"c"}},
		{`{"$inc": {"d.0": 1}}`, []string{"d"}},
		{`{"$mul": {"e": 2}}`, []string{"e"}},
		{`{"$min": {"f": 1}}`, []string{"f"}},
		{`{"$max": {"g": 1}}`, []string{"g"}},
		{`{"$currentDate": {"h": true, "h2": {"$type": "timestamp"}}}`, []string{"h", "h2"}},
		{`{"$push": {"i": {"$each": [{"city": 1}], "$sort": {"city": 1}}}}`, []string{"i"}},
		{`{"$addToSet": {"j": {"$each": [1, 2]}}}`, []string{"j"}},
		{`{"$pop": {"k": -1}}`, []string{"k"}},
		{`{"$pull": {"l": {"city": "x"}}}`, []string{"l"}},
		{`{"$pullAll": {"m": [1]}}`, []string{"m"}},
		{`{"$rename": {"n": "o.p"}}`, []string{"n", "o"}},
		{`{"$rename": {"q.r": "q.s"}}`, []string{"q"}},
		{`{"$set": {"x.y": 1, "a": 2, "x.z": 3}, "$inc": {"b": 1}, "$rename": {"c": "a2"}}`, []string{"x", "a", "b", "c", "a2"}},
		{`{"$set": {"b": 1}, "$inc": {"a": 1}}`, []string{"b", "a"}},
		{`{"$set": {"City": 1, "city": 2}}`, []string{"City", "city"}},
		{`{"$set": {"10": 1, "9": 2}}`, []string{"10", "9"}},
		{`{"$set": {}}`, nil},
		{`{"a": 1, "b": {"c": 2}}`, nil},
		{`{}`, nil},
	}
	for _, c := range cases {
		u, err := CompileUpdate(ejson(t, c.update))
		if err != nil {
			t.Fatalf("%s: %v", c.update, err)
		}
		got := u.TopLevelNames()
		if !slices.Equal(got, c.want) || (c.want == nil) != (got == nil) {
			t.Errorf("%s: got %q want %q", c.update, got, c.want)
		}
	}
}

func TestTopLevelNamesCallerOwnsSlice(t *testing.T) {
	u, err := CompileUpdate(kt.DocRaw(kt.F("$set", kt.Doc(kt.F("a", kt.Int32(1)), kt.F("b", kt.Int32(2))))))
	if err != nil {
		t.Fatal(err)
	}
	first := u.TopLevelNames()
	first[0] = "changed"
	if got := u.TopLevelNames(); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("got %q", got)
	}
	// The update still applies after the names were read.
	out, _, err := u.Apply(kt.DocRaw(kt.F("_id", kt.Int32(1))), nil, fixtureNow)
	if err != nil || !bytes.Equal(out, kt.DocRaw(kt.F("_id", kt.Int32(1)), kt.F("a", kt.Int32(1)), kt.F("b", kt.Int32(2)))) {
		t.Fatalf("apply: %s %v", FormatEJSON(out), err)
	}
}

// BenchmarkResolveFilter times one filter rewrite against 16 aliases: four
// keys, two of which resolve, and the same filter with no alias in it.
func BenchmarkResolveFilter(b *testing.B) {
	names := aliasNames{}
	for k, v := range testAliases {
		names[k] = v
	}
	for i := 0; len(names) < 16; i++ {
		names["f"+itoa(i)] = "stored.f" + itoa(i)
	}
	for _, c := range []struct{ name, filter string }{
		{"resolves", `{"city": "Austin", "n": {"$gt": 5}, "addr.zip": {"$in": [1, 2]}, "status": "open"}`},
		{"none", `{"address.city": "Austin", "n": {"$gt": 5}, "address.home.zip": {"$in": [1, 2]}, "status": "open"}`},
	} {
		f, err := ParseEJSON([]byte(c.filter))
		if err != nil {
			b.Fatal(err)
		}
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ResolveFilter(f, names); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
