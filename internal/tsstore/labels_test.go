package tsstore

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/store"
)

func TestParseFilter(t *testing.T) {
	for _, tc := range []struct {
		in   []string
		want []Matcher
		err  error
	}{
		{[]string{"a=b"}, []Matcher{{Name: []byte("a"), Op: MatchEq, Values: [][]byte{[]byte("b")}}}, nil},
		{[]string{"a=b", "c!=d"}, []Matcher{{Name: []byte("a"), Op: MatchEq, Values: [][]byte{[]byte("b")}}, {Name: []byte("c"), Op: MatchNe, Values: [][]byte{[]byte("d")}}}, nil},
		{[]string{"a=(x,y)", "b!=(z)"}, []Matcher{{Name: []byte("a"), Op: MatchIn, Values: [][]byte{[]byte("x"), []byte("y")}}, {Name: []byte("b"), Op: MatchNotIn, Values: [][]byte{[]byte("z")}}}, nil},
		{[]string{"a=b", "c=", "d!="}, []Matcher{{Name: []byte("a"), Op: MatchEq, Values: [][]byte{[]byte("b")}}, {Name: []byte("c"), Op: MatchAbsent}, {Name: []byte("d"), Op: MatchPresent}}, nil},
		{[]string{`a="x y"`}, []Matcher{{Name: []byte("a"), Op: MatchEq, Values: [][]byte{[]byte("x y")}}}, nil},
		{[]string{`a=("x,y",z)`}, []Matcher{{Name: []byte("a"), Op: MatchIn, Values: [][]byte{[]byte("x,y"), []byte("z")}}}, nil},
		{[]string{"a!=b"}, nil, ErrNoMatcher},
		{[]string{"a="}, nil, ErrNoMatcher},
		{[]string{"ab"}, nil, ErrFilter},
		{[]string{"=b"}, nil, ErrFilter},
		{[]string{"a=()"}, nil, ErrFilter},
		{[]string{`a="x`}, nil, ErrFilter},
	} {
		var in [][]byte
		for _, s := range tc.in {
			in = append(in, []byte(s))
		}
		got, err := ParseFilter(in)
		if err != tc.err {
			t.Errorf("%q: err %v, want %v", tc.in, err, tc.err)
			continue
		}
		if fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%q: %v, want %v", tc.in, got, tc.want)
		}
	}
}

// queryPlans returns Query as a caller outside EXEC runs it, and the
// leapfrog over the store's label index entries (intersect), which readers
// inside EXEC take. Since B2 (labelIndex) Query reads its lists from
// memory for the store's own reader, so a test of the leapfrog names it.
func queryPlans(c *Collection, e *env) []struct {
	name string
	run  func(f []Matcher) ([]KeyRef, error)
} {
	return []struct {
		name string
		run  func(f []Matcher) ([]KeyRef, error)
	}{
		{"Query", func(f []Matcher) ([]KeyRef, error) { return c.Query(e.st, 0, f, e.nowMS()) }},
		{"leapfrog", func(f []Matcher) ([]KeyRef, error) {
			refs, _, err := c.queryPlan(e.st, 0, f, e.nowMS(), false)
			return refs, err
		}},
	}
}

// TestQueryAgainstBruteForce runs random filters with all six operators
// over 5,000 random label sets and compares Query and the leapfrog with a
// direct match.
func TestQueryAgainstBruteForce(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	rng := rand.New(rand.NewPCG(3, 9))
	names := []string{"region", "Region", "host", "dc", "a\x00"}
	vals := []string{"eu", "EU", "us", "x", "", "\xffz"}
	sets := map[string][]Label{}
	const n = 5000
	var keys []string
	for i := range n {
		keys = append(keys, fmt.Sprintf("s%04d", i))
	}
	for b := 0; b < n; b += 500 {
		if err := e.run(keyLocks(c, keys[b:b+500]...), func(w *WriteCtx) error {
			for _, k := range keys[b : b+500] {
				var ls []Label
				for _, nm := range names {
					if rng.IntN(3) > 0 {
						ls = append(ls, Label{Name: []byte(nm), Value: []byte(vals[rng.IntN(len(vals)-1)])})
					}
				}
				sets[k] = ls
				if _, err := c.CreateKey(w, 0, []byte(k), Attrs{Labels: ls}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	randVal := func() []byte { return []byte(vals[rng.IntN(len(vals))]) }
	for q := range 300 {
		var f []Matcher
		f = append(f, Matcher{Name: []byte(names[rng.IntN(len(names))]), Op: MatchEq, Values: [][]byte{randVal()}})
		if rng.IntN(2) == 0 {
			f[0] = Matcher{Name: f[0].Name, Op: MatchIn}
			for range 1 + rng.IntN(5) {
				f[0].Values = append(f[0].Values, randVal())
			}
		}
		for range rng.IntN(3) {
			m := Matcher{Name: []byte(names[rng.IntN(len(names))]), Op: MatchOp(rng.IntN(6) + 1)}
			switch m.Op {
			case MatchEq, MatchNe:
				m.Values = [][]byte{randVal()}
			case MatchIn, MatchNotIn:
				m.Values = [][]byte{randVal(), randVal()}
			}
			f = append(f, m)
		}
		var want []string
		for _, k := range keys {
			a := &Attrs{Labels: sets[k]}
			if matchAll(f, a) {
				want = append(want, k)
			}
		}
		for _, p := range queryPlans(c, e) {
			refs, err := p.run(f)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, r := range refs {
				got = append(got, string(r.Key))
			}
			for i := 1; i < len(refs); i++ {
				if refs[i-1].Entity.Version >= refs[i].Entity.Version {
					t.Fatalf("%s, query %d %v: version %d after %d", p.name, q, f, refs[i].Entity.Version, refs[i-1].Entity.Version)
				}
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("%s, query %d %v: %d keys, brute force %d", p.name, q, f, len(got), len(want))
			}
		}
	}
	names2, err := c.LabelNames(e.st, 0, nil, e.nowMS())
	if err != nil || len(names2) != len(names) {
		t.Errorf("LabelNames = %q, %v", names2, err)
	}
	f, _ := ParseFilter([][]byte{[]byte("host=eu")})
	vs, err := c.LabelValues(e.st, 0, []byte("region"), f, e.nowMS())
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{}
	for _, k := range keys {
		a := &Attrs{Labels: sets[k]}
		if hv, ok := a.label([]byte("host")); ok && bytes.Equal(hv, []byte("eu")) {
			if rv, ok := a.label([]byte("region")); ok {
				want[string(rv)] = true
			}
		}
	}
	if len(vs) != len(want) {
		t.Errorf("LabelValues = %q, want %v", vs, want)
	}
}

// TestMatchSemantics pins the six operators on absent labels.
func TestMatchSemantics(t *testing.T) {
	a := &Attrs{Labels: []Label{{Name: []byte("x"), Value: []byte("1")}}}
	for _, tc := range []struct {
		m    Matcher
		want bool
	}{
		{Matcher{Name: []byte("x"), Op: MatchEq, Values: [][]byte{[]byte("1")}}, true},
		{Matcher{Name: []byte("y"), Op: MatchEq, Values: [][]byte{[]byte("1")}}, false},
		{Matcher{Name: []byte("y"), Op: MatchNe, Values: [][]byte{[]byte("1")}}, true},
		{Matcher{Name: []byte("x"), Op: MatchNotIn, Values: [][]byte{[]byte("2")}}, true},
		{Matcher{Name: []byte("y"), Op: MatchNotIn, Values: [][]byte{[]byte("2")}}, true},
		{Matcher{Name: []byte("y"), Op: MatchAbsent}, true},
		{Matcher{Name: []byte("x"), Op: MatchAbsent}, false},
		{Matcher{Name: []byte("x"), Op: MatchPresent}, true},
		{Matcher{Name: []byte("X"), Op: MatchPresent}, false},
	} {
		if got := tc.m.match(a); got != tc.want {
			t.Errorf("%v: %v, want %v", tc.m, got, tc.want)
		}
	}
}

// tsbsLabels returns the 12 labels of host h's key for field f of
// tsbsFields (size_test.go): TSBS's ten cpu tags with their value counts
// (9 regions, 3 datacenters per region, 100 racks, ...), then measurement
// and fieldname, as the RedisTimeSeries fork of TSBS writes them.
func tsbsLabels(h, f int) []Label {
	regions := []string{"us-east-1", "us-west-1", "us-west-2", "eu-west-1", "eu-central-1",
		"ap-southeast-1", "ap-southeast-2", "ap-northeast-1", "sa-east-1"}
	l := func(name, value string) Label { return Label{Name: []byte(name), Value: []byte(value)} }
	region := regions[h%len(regions)]
	return []Label{
		l("hostname", "host_"+strconv.Itoa(h)),
		l("region", region),
		l("datacenter", region+string(rune('a'+h%3))),
		l("rack", strconv.Itoa(h%100)),
		l("os", []string{"Ubuntu16.10", "Ubuntu16.04LTS", "Ubuntu15.10"}[h%3]),
		l("arch", []string{"x64", "x86"}[h%2]),
		l("team", []string{"SF", "NYC", "LON", "CHI"}[h%4]),
		l("service", strconv.Itoa(h%20)),
		l("service_version", strconv.Itoa(h%2)),
		l("service_environment", []string{"production", "staging", "test"}[h%3]),
		l("measurement", "cpu"),
		l("fieldname", tsbsFields[f]),
	}
}

// loadTSBSKeys creates hosts × 10 TS.* keys with tsbsLabels, host by host
// in the order the fork's loader first meets them, 1,000 keys per commit.
func loadTSBSKeys(e *env, hosts int) {
	e.t.Helper()
	c := e.redis()
	type key struct {
		name string
		h, f int
	}
	var keys []key
	for h := range hosts {
		for f, field := range tsbsFields {
			keys = append(keys, key{fmt.Sprintf("{host_%d}_cpu_%s", h, field), h, f})
		}
	}
	for b := 0; b < len(keys); b += 1000 {
		batch := keys[b:min(b+1000, len(keys))]
		names := make([]string, len(batch))
		for i, k := range batch {
			names[i] = k.name
		}
		if err := e.run(keyLocks(c, names...), func(w *WriteCtx) error {
			for _, k := range batch {
				if _, err := c.CreateKey(w, 0, []byte(k.name), Attrs{Labels: tsbsLabels(k.h, k.f)}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			e.t.Fatal(err)
		}
	}
}

// leapfrogBound is the most index entries intersect reads for posting
// lists of the given sizes, each the merge of subs[i] pairs' lists, when
// no value extends another with a NUL. Every entry is read at most once,
// so the shortest list S costs at most |S|. Every other list moves at
// most once per pass of the cycle, at most |S|+1 passes, after its first
// positioning, and a move lands on at most two entries per pair (a Next,
// then a Seek when the Next falls short).
func leapfrogBound(sizes, subs []int) int {
	s := slices.Index(sizes, slices.Min(sizes))
	n := sizes[s]
	for i := range sizes {
		if i != s {
			n += min(sizes[i], (2*(sizes[s]+1)+1)*subs[i])
		}
	}
	return n
}

// permutations returns every order of xs.
func permutations(xs []string) [][]string {
	if len(xs) <= 1 {
		return [][]string{slices.Clone(xs)}
	}
	var out [][]string
	for i := range xs {
		rest := append(slices.Clone(xs[:i]), xs[i+1:]...)
		for _, p := range permutations(rest) {
			out = append(out, append([]string{xs[i]}, p...))
		}
	}
	return out
}

// TestQueryWorkFollowsShortestList checks the leapfrog of
// ts-performance-phase2.md 4.1 on the TSBS label shape at 4,000 series:
// the fork's three filter shapes, with their matchers in every order,
// return what a direct match returns, in version order, and read no more
// index entries than leapfrogBound gives, nor than 4.1's bar of 40 for a
// single host. The phase 1 plan read all 4,000 entries of measurement=cpu
// for each of them. It runs the leapfrog through queryPlan, since Query
// itself reads the in-memory lists for the store's reader.
func TestQueryWorkFollowsShortestList(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	const hosts = 400
	loadTSBSKeys(e, hosts)
	eight := []int{1, 50, 99, 150, 201, 260, 333, 399}
	var eightNames, allNames []string
	for _, h := range eight {
		eightNames = append(eightNames, "host_"+strconv.Itoa(h))
	}
	for h := range hosts {
		allNames = append(allNames, "host_"+strconv.Itoa(h))
	}
	for _, tc := range []struct {
		name  string
		exprs []string
		sizes []int // posting list size of each matcher, in exprs order
		subs  []int // listed values of each matcher
		max   int   // 4.1's bar, where it sets one
	}{
		{"single-groupby-1-1-1", []string{"measurement=cpu", "fieldname=usage_user", "hostname=host_7"},
			[]int{hosts * 10, hosts, 10}, []int{1, 1, 1}, 40},
		{"cpu-max-all-1", []string{"measurement=cpu", "hostname=host_7"},
			[]int{hosts * 10, 10}, []int{1, 1}, 40},
		{"cpu-max-all-8", []string{"measurement=cpu", "hostname=(" + strings.Join(eightNames, ",") + ")"},
			[]int{hosts * 10, 80}, []int{1, 8}, 0},
		{"eight hosts alone", []string{"hostname=(" + strings.Join(eightNames, ",") + ")"},
			[]int{80}, []int{8}, 0},
		{"every host", []string{"fieldname=usage_user", "hostname=(" + strings.Join(allNames, ",") + ")"},
			[]int{hosts, hosts * 10}, []int{1, hosts}, 0},
	} {
		bound := leapfrogBound(tc.sizes, tc.subs)
		idx := make([]string, len(tc.exprs))
		for i := range idx {
			idx[i] = strconv.Itoa(i)
		}
		for _, order := range permutations(idx) {
			var exprs [][]byte
			for _, o := range order {
				i, _ := strconv.Atoi(o)
				exprs = append(exprs, []byte(tc.exprs[i]))
			}
			f, err := ParseFilter(exprs)
			if err != nil {
				t.Fatal(err)
			}
			refs, w, err := c.queryPlan(e.st, 0, f, e.nowMS(), false)
			if err != nil {
				t.Fatal(err)
			}
			if w.seeks == 0 {
				t.Fatalf("%s: the leapfrog made no seek", tc.name)
			}
			var got, want []string
			for i, r := range refs {
				got = append(got, string(r.Key))
				if i > 0 && refs[i-1].Entity.Version >= r.Entity.Version {
					t.Errorf("%s, matchers in order %v: version %d after %d", tc.name, order, r.Entity.Version, refs[i-1].Entity.Version)
				}
			}
			for h := range hosts {
				for fi, field := range tsbsFields {
					if matchAll(f, &Attrs{Labels: tsbsLabels(h, fi)}) {
						want = append(want, fmt.Sprintf("{host_%d}_cpu_%s", h, field))
					}
				}
			}
			slices.Sort(got)
			slices.Sort(want)
			if len(want) == 0 || !slices.Equal(got, want) {
				t.Errorf("%s, matchers in order %v: %d keys, want %d", tc.name, order, len(got), len(want))
			}
			if w.entries > bound || tc.max > 0 && w.entries > tc.max {
				t.Errorf("%s, matchers in order %v: read %d index entries, bound %d, bar %d", tc.name, order, w.entries, bound, tc.max)
			}
			t.Logf("%s, matchers in order %v: %d entries, %d seeks, bound %d", tc.name, order, w.entries, w.seeks, bound)
		}
	}
}

// TestQueryNULValues runs filters whose posting lists share a prefix with
// the entries of other pairs: values that extend a value with a NUL,
// names that extend a name with one, and ("a", "\xff\x00") and
// ("a\x00", "\xff"), which share a key (layout.SplitTSLabelKey). It also
// runs a repeated value in l=(x,x) and a repeated matcher. Each filter
// runs through Query and through the leapfrog.
func TestQueryNULValues(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	sets := map[string][][2]string{
		"k0": {{"a", "x"}, {"g", "1"}},
		"k1": {{"a", "x\x00"}, {"g", "1"}},
		"k2": {{"a", "x\x00y"}, {"g", "1"}},
		"k3": {{"a", "x\x00\xff"}, {"g", "1"}},
		"k4": {{"a\x00", "\xff"}, {"g", "1"}},
		"k5": {{"a", "\xff\x00"}, {"g", "1"}},
		"k6": {{"a", "x"}, {"g", "2"}},
		"k7": {{"a\x00", "x"}, {"g", "1"}},
		"k8": {{"g", "1"}},
	}
	attrs := map[string]*Attrs{}
	var keys []string
	for k := range sets {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		a := &Attrs{}
		for _, nv := range sets[k] {
			a.Labels = append(a.Labels, Label{Name: []byte(nv[0]), Value: []byte(nv[1])})
		}
		attrs[k] = a
		e.create(k, *a)
	}
	for _, tc := range []struct {
		m    []Matcher
		want []string
	}{
		{[]Matcher{eqMatcher("a", "x"), eqMatcher("g", "1")}, []string{"k0"}},
		{[]Matcher{eqMatcher("g", "1"), eqMatcher("a", "x")}, []string{"k0"}},
		{[]Matcher{eqMatcher("a", "x")}, []string{"k0", "k6"}},
		{[]Matcher{inMatcher("a", "x", "x"), eqMatcher("g", "1")}, []string{"k0"}},
		{[]Matcher{eqMatcher("a", "x"), eqMatcher("a", "x"), eqMatcher("g", "1")}, []string{"k0"}},
		{[]Matcher{eqMatcher("a", "x\x00"), eqMatcher("g", "1")}, []string{"k1"}},
		{[]Matcher{inMatcher("a", "x\x00", "x\x00y", "x"), eqMatcher("g", "1")}, []string{"k0", "k1", "k2"}},
		{[]Matcher{eqMatcher("a", "\xff\x00"), eqMatcher("g", "1")}, []string{"k5"}},
		{[]Matcher{eqMatcher("a\x00", "\xff"), eqMatcher("g", "1")}, []string{"k4"}},
		{[]Matcher{eqMatcher("a\x00", "x"), eqMatcher("g", "1")}, []string{"k7"}},
		{[]Matcher{eqMatcher("a", "x"), eqMatcher("g", "3")}, nil},
		{[]Matcher{eqMatcher("a", "nope"), eqMatcher("g", "1")}, nil},
		{[]Matcher{{Name: []byte("a"), Op: MatchIn}, eqMatcher("g", "1")}, nil},
		{[]Matcher{eqMatcher("g", "1"), {Name: []byte("a"), Op: MatchAbsent}}, []string{"k4", "k7", "k8"}},
	} {
		var brute []string
		for _, k := range keys {
			if matchAll(tc.m, attrs[k]) {
				brute = append(brute, k)
			}
		}
		for _, p := range queryPlans(c, e) {
			refs, err := p.run(tc.m)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, r := range refs {
				got = append(got, string(r.Key))
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) || !slices.Equal(brute, tc.want) {
				t.Errorf("%s, %v: got %q, brute force %q, want %q", p.name, tc.m, got, brute, tc.want)
			}
		}
	}
}

func eqMatcher(name, value string) Matcher {
	return Matcher{Name: []byte(name), Op: MatchEq, Values: [][]byte{[]byte(value)}}
}

func inMatcher(name string, values ...string) Matcher {
	m := Matcher{Name: []byte(name), Op: MatchIn}
	for _, v := range values {
		m.Values = append(m.Values, []byte(v))
	}
	return m
}

// TestQueryInsideExec checks that a query through a transaction's indexed
// reader, as TS.MRANGE inside EXEC runs, intersects the label entries the
// transaction wrote and deleted (a TS.CREATE and a TS.ALTER LABELS), that
// a query outside it sees the committed entries only, and that both agree
// after the commit.
func TestQueryInsideExec(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	labels := func(m, h string) Attrs {
		return Attrs{Labels: []Label{{Name: []byte("m"), Value: []byte(m)}, {Name: []byte("h"), Value: []byte(h)}}}
	}
	e.create("a", labels("cpu", "1"))
	e.create("b", labels("cpu", "2"))
	e.create("c", labels("mem", "2"))
	query := func(r store.Reader, exprs ...string) []string {
		t.Helper()
		var in [][]byte
		for _, x := range exprs {
			in = append(in, []byte(x))
		}
		f, err := ParseFilter(in)
		if err != nil {
			t.Fatal(err)
		}
		refs, err := c.Query(r, 0, f, e.nowMS())
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, ref := range refs {
			out = append(out, string(ref.Key))
		}
		return out
	}
	check := func(what string, got []string, want ...string) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("%s: %q, want %q", what, got, want)
		}
	}

	b := e.key("b")
	unlock := e.st.Lock(keyLocks(c, "b", "n"))
	state := command.NewTxnState()
	txn := e.st.BeginIndexed()
	now := e.clock.Now()
	w := &WriteCtx{Txn: txn, Reader: txn, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
	if _, err := c.CreateKey(w, 0, []byte("n"), labels("cpu", "2")); err != nil {
		t.Fatal(err)
	}
	if err := c.AlterKey(w, b, labels("cpu", "3"), AlterLabels); err != nil {
		t.Fatal(err)
	}
	check("inside, h=2", query(txn, "m=cpu", "h=2"), "n")
	check("inside, h=3", query(txn, "h=3", "m=cpu"), "b")
	check("inside, h=(1,2,3)", query(txn, "m=cpu", "h=(1,2,3)"), "a", "b", "n")
	check("outside, h=2", query(nil, "m=cpu", "h=2"), "b")
	check("outside, h=3", query(nil, "m=cpu", "h=3"))
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	state.RunAfterCommit()
	unlock()
	check("after, h=2", query(nil, "m=cpu", "h=2"), "n")
	check("after, h=3", query(nil, "h=3", "m=cpu"), "b")
	check("after, h=2 any m", query(nil, "h=2"), "c", "n")
}

// labelLists copies the lists of x, keyed by (name, value), and fails t
// when a list is empty, out of order, repeats a version, or is filed
// under other map keys than its own.
func labelLists(t *testing.T, x *labelIndex, stage string) map[[2]string][]uint64 {
	t.Helper()
	got := map[[2]string][]uint64{}
	x.mu.RLock()
	defer x.mu.RUnlock()
	for name, vals := range x.pairs {
		if len(vals) == 0 {
			t.Errorf("%s: name %q is left with no value", stage, name)
		}
		for value, pl := range vals {
			if pl.name != name || pl.value != value {
				t.Errorf("%s: the list of (%q, %q) is filed under (%q, %q)", stage, pl.name, pl.value, name, value)
			}
			if len(pl.vers) == 0 {
				t.Errorf("%s: (%q, %q) has an empty list", stage, name, value)
			}
			for i := 1; i < len(pl.vers); i++ {
				if pl.vers[i-1] >= pl.vers[i] {
					t.Errorf("%s: (%q, %q) lists %d after %d", stage, name, value, pl.vers[i], pl.vers[i-1])
				}
			}
			got[[2]string{name, value}] = slices.Clone(pl.vers)
		}
	}
	return got
}

// checkLabelIndex asserts that c's in-memory postings list exactly the
// pairs in the attributes of c's cached and pending entities.
func checkLabelIndex(t *testing.T, c *Collection, stage string) {
	t.Helper()
	c.emu.RLock()
	ents := make([]*Entity, 0, len(c.byVersion)+len(c.pending))
	for _, x := range c.byVersion {
		ents = append(ents, x)
	}
	for _, p := range c.pending {
		ents = append(ents, p.e)
	}
	c.emu.RUnlock()
	want := map[[2]string][]uint64{}
	for _, x := range ents {
		a := x.Attributes()
		if a == nil {
			continue
		}
		for _, l := range a.Labels {
			k := [2]string{string(l.Name), string(l.Value)}
			if !slices.Contains(want[k], x.Version) {
				want[k] = append(want[k], x.Version)
			}
		}
	}
	for k := range want {
		slices.Sort(want[k])
	}
	if got := labelLists(t, &c.labels, stage); !maps.EqualFunc(got, want, slices.Equal[[]uint64]) {
		t.Errorf("%s: in-memory postings %v, entity labels %v", stage, got, want)
	}
}

// checkPlans runs every filter through Query and the leapfrog and compares
// both with a direct match over live, the labels of every live key.
func checkPlans(t *testing.T, e *env, c *Collection, live map[string][]Label, filters [][]Matcher, stage string) {
	t.Helper()
	for _, f := range filters {
		var want []string
		for k, ls := range live {
			if matchAll(f, &Attrs{Labels: ls}) {
				want = append(want, k)
			}
		}
		slices.Sort(want)
		for _, p := range queryPlans(c, e) {
			refs, err := p.run(f)
			if err != nil {
				t.Fatalf("%s, %s, %v: %v", stage, p.name, f, err)
			}
			var got []string
			for _, r := range refs {
				got = append(got, string(r.Key))
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Errorf("%s, %s, %v: %q, want %q", stage, p.name, f, got, want)
			}
		}
	}
}

func mustFilter(t *testing.T, exprs ...string) []Matcher {
	t.Helper()
	var in [][]byte
	for _, x := range exprs {
		in = append(in, []byte(x))
	}
	f, err := ParseFilter(in)
	if err != nil {
		t.Fatalf("ParseFilter(%q): %v", exprs, err)
	}
	return f
}

// TestLabelIndexFollowsKeys checks that the in-memory postings (B2,
// ts-performance-phase2.md 3.4) follow every place a key's labels change:
// TS.CREATE, TS.ALTER LABELS, a sweep of keys that DEL and expiry killed,
// in one batch (removeAll's merged pass) and in a batch per key, the prune
// of a TS.CREATE whose batch was discarded, Open, and FLUSHDB. After each
// step the lists equal the labels of the cached and pending entities, and
// Query and the leapfrog both return what a direct match returns.
func TestLabelIndexFollowsKeys(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	rng := rand.New(rand.NewPCG(8, 21))
	randLabels := func() []Label {
		var ls []Label
		for _, n := range []string{"a", "b", "c"} {
			if rng.IntN(4) > 0 {
				ls = append(ls, Label{Name: []byte(n), Value: []byte(strconv.Itoa(1 + rng.IntN(3)))})
			}
		}
		return ls
	}
	var filters [][]Matcher
	for _, fs := range [][]string{
		{"a=1"}, {"a=(1,2)"}, {"a=1", "b=2"}, {"b=(2,3)", "c!=1"}, {"c=3", "a="},
		{"a=(1,2,3)", "b!="}, {"c=(3,1)", "b=(1,2)", "a=2"}, {"b=(3,3)", "a!=(1,2)"},
	} {
		filters = append(filters, mustFilter(t, fs...))
	}
	live := map[string][]Label{}
	var keys []string
	for i := range 48 {
		keys = append(keys, fmt.Sprintf("k%02d", i))
	}
	for b := 0; b < len(keys); b += 12 {
		batch := keys[b : b+12]
		if err := e.run(keyLocks(c, batch...), func(w *WriteCtx) error {
			for _, k := range batch {
				ls := randLabels()
				live[k] = ls
				if _, err := c.CreateKey(w, 0, []byte(k), Attrs{Labels: ls}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	checkLabelIndex(t, c, "after TS.CREATE")
	checkPlans(t, e, c, live, filters, "after TS.CREATE")

	// TS.ALTER LABELS on every third key, to new labels or to none.
	for i, k := range keys {
		if i%3 != 0 {
			continue
		}
		ls := randLabels()
		if i%9 == 0 {
			ls = nil
		}
		ent := e.key(k)
		if err := e.run(keyLocks(c, k), func(w *WriteCtx) error {
			return c.AlterKey(w, ent, Attrs{Labels: ls}, AlterLabels)
		}); err != nil {
			t.Fatal(err)
		}
		live[k] = ls
	}
	checkLabelIndex(t, c, "after TS.ALTER")
	checkPlans(t, e, c, live, filters, "after TS.ALTER")

	sweep := func(stage string, dead ...string) {
		t.Helper()
		vers := map[string]uint64{}
		for i, k := range dead {
			vers[k] = e.key(k).Version
			if i%2 == 0 {
				e.redisDel(0, k)
			} else {
				e.redisExpire(0, k, e.nowMS()-1)
			}
			delete(live, k)
		}
		checkPlans(t, e, c, live, filters, stage+", before the sweep")
		st, err := e.ts.Sweep(c.Coll)
		if err != nil || st.Entities != len(dead) {
			t.Fatalf("%s: Sweep = %+v, %v; want %d entities", stage, st, err, len(dead))
		}
		for k, v := range vers {
			if c.entity(v) != nil {
				t.Errorf("%s: %s is still cached", stage, k)
			}
		}
		checkLabelIndex(t, c, stage)
		checkPlans(t, e, c, live, filters, stage)
	}
	sweep("one sweep batch", keys[1:9]...)
	old := sweepBatchKeys
	sweepBatchKeys = 1
	t.Cleanup(func() { sweepBatchKeys = old })
	sweep("a sweep batch per key", keys[9:15]...)

	// A TS.CREATE whose batch is discarded stays listed while its entity
	// is pending, and Query drops it through the version map. A sweep
	// after pendingTTL takes it out.
	errDiscard := errors.New("discard")
	var lost *Entity
	if err := e.run(keyLocks(c, "lost"), func(w *WriteCtx) error {
		var err error
		if lost, err = c.CreateKey(w, 0, []byte("lost"), Attrs{Labels: []Label{{Name: []byte("a"), Value: []byte("1")}}}); err != nil {
			return err
		}
		return errDiscard
	}); !errors.Is(err, errDiscard) {
		t.Fatalf("discarded TS.CREATE: %v", err)
	}
	if !slices.Contains(labelLists(t, &c.labels, "discarded")[[2]string{"a", "1"}], lost.Version) {
		t.Errorf("a pending key is not listed under a=1")
	}
	checkLabelIndex(t, c, "a discarded TS.CREATE")
	checkPlans(t, e, c, live, filters, "a discarded TS.CREATE")
	e.advance(pendingTTL + time.Minute)
	if _, err := e.ts.Sweep(c.Coll); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(labelLists(t, &c.labels, "pruned")[[2]string{"a", "1"}], lost.Version) {
		t.Errorf("a discarded key is still listed after pendingTTL")
	}
	checkLabelIndex(t, c, "after pendingTTL")

	before := labelLists(t, &c.labels, "before reopen")
	e.reopen()
	c = e.redis()
	if after := labelLists(t, &c.labels, "after reopen"); !maps.EqualFunc(after, before, slices.Equal[[]uint64]) {
		t.Errorf("Open rebuilt %v, want %v", after, before)
	}
	checkLabelIndex(t, c, "after reopen")
	checkPlans(t, e, c, live, filters, "after reopen")

	e.redisFlushDB(0)
	n := len(live)
	clear(live)
	checkPlans(t, e, c, live, filters, "after FLUSHDB")
	if st, err := e.ts.Sweep(c.Coll); err != nil || st.Entities != n {
		t.Fatalf("Sweep after FLUSHDB = %+v, %v; want %d entities", st, err, n)
	}
	if got := labelLists(t, &c.labels, "after FLUSHDB"); len(got) != 0 {
		t.Errorf("postings left after FLUSHDB and a sweep: %v", got)
	}
}

// TestLabelIndexKeepsCommittedKey: a TS.CREATE whose batch committed and
// whose after-commit hook never ran leaves the pending map after
// pendingTTL. Its E record exists, so its pairs stay listed and Query
// keeps returning the key, as the leapfrog does.
func TestLabelIndexKeepsCommittedKey(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	labels := func(h string) Attrs {
		return Attrs{Labels: []Label{{Name: []byte("m"), Value: []byte("cpu")}, {Name: []byte("h"), Value: []byte(h)}}}
	}
	e.create("x", labels("1"))
	unlock := e.st.Lock(keyLocks(c, "y"))
	state := command.NewTxnState()
	now := e.clock.Now()
	w := &WriteCtx{Txn: e.st.Begin(), Reader: e.st, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
	y, err := c.CreateKey(w, 0, []byte("y"), labels("2"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Txn.Commit(); err != nil {
		t.Fatal(err)
	}
	unlock()
	e.advance(pendingTTL + time.Minute)
	if _, err := e.ts.Sweep(c.Coll); err != nil {
		t.Fatal(err)
	}
	if c.entity(y.Version) != nil {
		t.Fatal("y is still pending after pendingTTL")
	}
	live := map[string][]Label{"x": labels("1").Labels, "y": labels("2").Labels}
	filters := [][]Matcher{mustFilter(t, "m=cpu"), mustFilter(t, "h=2"), mustFilter(t, "m=cpu", "h=(1,2)")}
	checkPlans(t, e, c, live, filters, "after the prune")
	e.reopen()
	c = e.redis()
	checkLabelIndex(t, c, "after reopen")
	checkPlans(t, e, c, live, filters, "after reopen")
}

// TestLabelIndexConcurrentAlter runs Query outside EXEC while one key's
// labels flip between h=1 and h=2 and other keys are created. A filter
// that both label sets satisfy finds the key in every query, since
// TS.ALTER LABELS replaces its pairs under one lock and keeps a pair both
// sets hold.
func TestLabelIndexConcurrentAlter(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	labels := func(h string) Attrs {
		return Attrs{Labels: []Label{{Name: []byte("m"), Value: []byte("cpu")}, {Name: []byte("h"), Value: []byte(h)}}}
	}
	e.create("flip", labels("1"))
	e.create("still", labels("2"))
	flip := e.key("flip")
	both := mustFilter(t, "m=cpu", "h=(1,2)")
	var wg sync.WaitGroup
	var alters atomic.Int64
	stop := make(chan struct{})
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			h := strconv.Itoa(1 + i%2)
			if err := e.run(keyLocks(c, "flip"), func(w *WriteCtx) error {
				return c.AlterKey(w, flip, labels(h), AlterLabels)
			}); err != nil {
				errs <- err
				return
			}
			alters.Add(1)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			k := fmt.Sprintf("n%05d", i)
			if err := e.run(keyLocks(c, k), func(w *WriteCtx) error {
				_, err := c.CreateKey(w, 0, []byte(k), labels("3"))
				return err
			}); err != nil {
				errs <- err
				return
			}
		}
	}()
	// At least 2,000 queries, and on until 200 alters have committed, for
	// at most 20 s.
	deadline := time.Now().Add(20 * time.Second)
	q := 0
	for ; q < 2000 || alters.Load() < 200 && time.Now().Before(deadline); q++ {
		refs, err := c.Query(nil, 0, both, e.nowMS())
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range refs {
			got = append(got, string(r.Key))
		}
		if !slices.Equal(got, []string{"flip", "still"}) {
			t.Errorf("query %d: %q, want flip and still", q, got)
			break
		}
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	t.Logf("%d queries during %d alters", q, alters.Load())
	checkLabelIndex(t, c, "after the concurrent writes")
}

// TestLabelIndexOps drives a labelIndex with random adds (new versions and
// older ones out of order), repeated adds, replaces, single removals and
// batch removals, and checks its lists against a reference after each
// step, and its intersection against a direct match every 25 steps.
func TestLabelIndexOps(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 2))
	names := []string{"a", "b", "c", "a\x00"}
	vals := []string{"1", "2", "3", "", "1\x00"}
	randLabels := func() []Label {
		var ls []Label
		for _, n := range names {
			if rng.IntN(3) > 0 {
				ls = append(ls, Label{Name: []byte(n), Value: []byte(vals[rng.IntN(len(vals))])})
			}
		}
		return ls
	}
	ref := map[uint64][]Label{}
	pick := func() (uint64, bool) {
		if len(ref) == 0 {
			return 0, false
		}
		vs := slices.Sorted(maps.Keys(ref))
		return vs[rng.IntN(len(vs))], true
	}
	var x labelIndex
	next := uint64(1000)
	for step := range 4000 {
		switch op := rng.IntN(12); {
		case op < 5:
			ver := next
			if rng.IntN(4) == 0 {
				ver = uint64(rng.IntN(1000)) // an older version, inserted in place
			}
			if _, ok := ref[ver]; ok {
				break
			}
			if ver == next {
				next += 1 + uint64(rng.IntN(3))
			}
			ls := randLabels()
			x.add(ver, ls)
			ref[ver] = ls
		case op < 6:
			if ver, ok := pick(); ok {
				x.add(ver, ref[ver])
			}
		case op < 8:
			if ver, ok := pick(); ok {
				to := randLabels()
				x.replace(ver, ref[ver], to)
				ref[ver] = to
			}
		case op < 9:
			if ver, ok := pick(); ok {
				x.remove(ver, ref[ver])
				delete(ref, ver)
			}
		default:
			var dels []labelDel
			for range rng.IntN(30) {
				if ver, ok := pick(); ok && !slices.ContainsFunc(dels, func(d labelDel) bool { return d.ver == ver }) {
					dels = append(dels, labelDel{ver: ver, labels: ref[ver]})
				}
			}
			x.removeAll(dels)
			for _, d := range dels {
				delete(ref, d.ver)
			}
		}
		want := map[[2]string][]uint64{}
		for ver, ls := range ref {
			for _, l := range ls {
				k := [2]string{string(l.Name), string(l.Value)}
				want[k] = append(want[k], ver)
			}
		}
		for k := range want {
			slices.Sort(want[k])
		}
		if got := labelLists(t, &x, fmt.Sprintf("step %d", step)); !maps.EqualFunc(got, want, slices.Equal[[]uint64]) {
			t.Fatalf("step %d: lists %v, want %v", step, got, want)
		}
		if step%25 != 0 {
			continue
		}
		for range 20 {
			var f []Matcher
			for range 1 + rng.IntN(3) {
				m := Matcher{Name: []byte(names[rng.IntN(len(names))]), Op: MatchEq, Values: [][]byte{[]byte(vals[rng.IntN(len(vals))])}}
				if rng.IntN(2) == 0 {
					m.Op = MatchIn
					m.Values = nil
					for range rng.IntN(5) {
						m.Values = append(m.Values, []byte(vals[rng.IntN(len(vals))]))
					}
				}
				f = append(f, m)
			}
			var brute []uint64
			for ver, ls := range ref {
				if slices.ContainsFunc(f, func(m Matcher) bool {
					return !slices.ContainsFunc(ls, func(l Label) bool {
						return bytes.Equal(l.Name, m.Name) && slices.ContainsFunc(m.Values, func(v []byte) bool { return bytes.Equal(v, l.Value) })
					})
				}) {
					continue
				}
				brute = append(brute, ver)
			}
			slices.Sort(brute)
			var w labelWork
			got, err := x.intersect(f, &w)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, brute) {
				t.Fatalf("step %d, %v: intersect %v, want %v", step, f, got, brute)
			}
		}
	}
	if _, err := x.intersect([]Matcher{{Name: []byte("a"), Op: MatchNe, Values: [][]byte{[]byte("1")}}}, &labelWork{}); err != ErrNoMatcher {
		t.Errorf("intersect with no positive matcher: %v, want ErrNoMatcher", err)
	}
}

// TestSeekGE compares seekGE with a linear search.
func TestSeekGE(t *testing.T) {
	rng := rand.New(rand.NewPCG(6, 6))
	for range 2000 {
		l := make([]uint64, rng.IntN(70))
		for i := range l {
			l[i] = uint64(rng.IntN(200))
		}
		slices.Sort(l)
		l = slices.Compact(l)
		i := rng.IntN(len(l) + 1)
		v := uint64(rng.IntN(220))
		want := i
		for want < len(l) && l[want] < v {
			want++
		}
		if got := seekGE(l, i, v); got != want {
			t.Fatalf("seekGE(%v, %d, %d) = %d, want %d", l, i, v, got, want)
		}
	}
}

// labelIndexHeap returns the Go heap that build's result holds: the live
// heap after a collection, with and without it.
func labelIndexHeap(build func() *labelIndex) uint64 {
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	before := ms.HeapAlloc
	x := build()
	runtime.GC()
	runtime.ReadMemStats(&ms)
	after := ms.HeapAlloc
	runtime.KeepAlive(x)
	if after < before {
		return 0
	}
	return after - before
}

// TestLabelIndexMemory checks the memory half of B2's keep rule
// (ts-performance-phase2.md 3.7): at most 16 MiB for 40,000 series with
// TSBS's 12 labels each.
func TestLabelIndexMemory(t *testing.T) {
	const hosts = 4000
	n := labelIndexHeap(func() *labelIndex {
		x := &labelIndex{}
		ver := uint64(1 << 40)
		for h := range hosts {
			for f := range tsbsFields {
				x.add(ver, tsbsLabels(h, f))
				ver += 3
			}
		}
		return x
	})
	series := hosts * len(tsbsFields)
	t.Logf("%d series: %d bytes, %.1f per series", series, n, float64(n)/float64(series))
	if n > 16<<20 {
		t.Errorf("the postings of %d series hold %d bytes, over 16 MiB", series, n)
	}
}
