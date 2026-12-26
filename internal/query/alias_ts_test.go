package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Field aliases on a time-series collection (server-aliases.md section
// 7): aliases of the time field, the meta field and a meta sub-path
// resolve before PlanFind, PlanPipeline, Count and Distinct branch to the
// time-series plans, so they become time predicates, entity filters and
// header answers exactly as the stored names do.

// tsCounters are the Stats a time-series run moves, the INFO analytics
// chunk counters among them.
type tsCounters struct {
	rows, blocks, decoded, fromHeaders, headRows int64
}

func countersOf(st *Stats) tsCounters {
	return tsCounters{st.Rows.Load(), st.Blocks.Load(), st.ChunksDecoded.Load(), st.ChunksFromHeaders.Load(), st.HeadRows.Load()}
}

// tsAliasEnv loads four hosts of 10 s rows: four sealed hours and a fifth
// left unsealed, so plans read headers, bodies and head rows. It adds the
// aliases when -> t, meta -> tags, host -> tags.host and val -> u.
func tsAliasEnv(t *testing.T) (*tsEnv, *catalog.Collection) {
	e := newTSEnv(t)
	coll, c := e.coll("db.tsal", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "tags"})
	rnd := rand.New(rand.NewPCG(3, 4))
	rows := func(from, n int) []bson.Raw {
		var docs []bson.Raw
		for h := range 4 {
			for i := from; i < from+n; i++ {
				docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase + int64(i)*10_000)},
					{Key: "tags", Value: bson.D{{Key: "host", Value: fmt.Sprintf("h%d", h)}, {Key: "region", Value: fmt.Sprintf("r%d", h%2)}}},
					{Key: "u", Value: float64(rnd.IntN(100))}, {Key: "f", Value: rnd.Float64() * 100}}))
			}
		}
		return docs
	}
	e.insert(c, rows(0, 4*360)...)
	e.seal(coll)
	e.insert(c, rows(4*360, 360)...)
	for _, a := range []catalog.Alias{{Name: "when", Path: "t"}, {Name: "meta", Path: "tags"}, {Name: "host", Path: "tags.host"}, {Name: "val", Path: "u"}} {
		addAlias(t, e.st, e.cat, coll, a.Name, a.Path)
	}
	return e, coll
}

// tsFind runs a find to the end with Stats.
func (e *tsEnv) tsFind(coll *catalog.Collection, f Find) (*Plan, []bson.Raw, tsCounters) {
	e.t.Helper()
	var st Stats
	p, err := e.q.PlanFind(coll, f, Options{Mode: Analytic, Stats: &st})
	if err != nil {
		e.t.Fatalf("PlanFind(%s): %v", ejsonOf(f.Filter), err)
	}
	run, err := p.Start()
	if err != nil {
		e.t.Fatal(err)
	}
	docs, _, err := run.Next(-1, 0)
	if err != nil {
		e.t.Fatalf("Next: %v", err)
	}
	run.Close()
	return p, docs, countersOf(&st)
}

func (e *tsEnv) tsAgg(coll *catalog.Collection, pipeline string) (*Plan, []bson.Raw, tsCounters) {
	e.t.Helper()
	var st Stats
	p, docs, err := e.aggregate(coll, pipeline, Options{Mode: Analytic, Stats: &st})
	if err != nil {
		e.t.Fatalf("%s: %v", pipeline, err)
	}
	return p, docs, countersOf(&st)
}

func TestTSAliasesMatchStoredNames(t *testing.T) {
	e, coll := tsAliasEnv(t)
	hour := int64(3_600_000)
	d := func(ms int64) string { return aliasDate(ms) }
	check := func(name string, pa, ps *Plan, ra, rs []bson.Raw, ca, cs tsCounters, used []string) {
		t.Helper()
		if got, want := withoutAliases(t, pa), explainText(t, ps); got != want {
			t.Errorf("%s: plan with aliases\n%q\nwant the stored-name plan\n%q", name, got, want)
		}
		if got := aliasNames(pa.Aliases); !slices.Equal(got, used) {
			t.Errorf("%s: Plan.Aliases %q, want %q", name, got, used)
		}
		if ps.Aliases != nil {
			t.Errorf("%s: the stored-name plan lists aliases %v", name, ps.Aliases)
		}
		if ca != cs {
			t.Errorf("%s: counters %+v, stored names %+v", name, ca, cs)
		}
		if len(rs) == 0 {
			t.Errorf("%s: no rows", name)
		}
		sameDocs(t, name, ra, rs)
	}
	finds := []struct {
		name string
		a, s Find
		used []string
	}{
		{"time range and meta sub-path",
			Find{Filter: ej(t, `{"when": {"$gte": `+d(tsBase+hour)+`, "$lt": `+d(tsBase+3*hour)+`}, "host": "h1"}`)},
			Find{Filter: ej(t, `{"t": {"$gte": `+d(tsBase+hour)+`, "$lt": `+d(tsBase+3*hour)+`}, "tags.host": "h1"}`)},
			[]string{"when", "host"}},
		{"meta path through the meta alias, a measurement and a time sort",
			Find{Filter: ej(t, `{"meta.region": "r0", "val": {"$gt": 90}}`), Sort: ej(t, `{"when": -1}`), Limit: 5},
			Find{Filter: ej(t, `{"tags.region": "r0", "u": {"$gt": 90}}`), Sort: ej(t, `{"t": -1}`), Limit: 5},
			[]string{"meta", "val", "when"}},
		{"meta equality",
			Find{Filter: ej(t, `{"META": {"host": "h2", "region": "r0"}}`)},
			Find{Filter: ej(t, `{"tags": {"host": "h2", "region": "r0"}}`)},
			[]string{"meta"}},
		{"unsealed rows with a projection",
			Find{Filter: ej(t, `{"when": {"$gte": `+d(tsBase+4*hour)+`}}`), Project: ej(t, `{"_id": 0, "when": 1, "val": 1, "host": 1}`)},
			Find{Filter: ej(t, `{"t": {"$gte": `+d(tsBase+4*hour)+`}}`), Project: ej(t, `{"_id": 0, "t": 1, "u": 1, "tags.host": 1}`)},
			[]string{"when", "val", "host"}},
	}
	for _, tc := range finds {
		pa, ra, ca := e.tsFind(coll, tc.a)
		ps, rs, cs := e.tsFind(coll, tc.s)
		check(tc.name, pa, ps, ra, rs, ca, cs, tc.used)
	}
	pipelines := []struct {
		name, a, s string
		used       []string
		exec       string
		stage      string
	}{
		{"header answers on hour bins of the time alias",
			`[{"$match": {"when": {"$gte": ` + d(tsBase) + `, "$lt": ` + d(tsBase+4*hour) + `}}}, {"$group": {"_id": {"$dateTrunc": {"date": "$when", "unit": "hour"}}, "s": {"$sum": "$val"}, "c": {"$count": {}}}}, {"$sort": {"_id": 1}}]`,
			`[{"$match": {"t": {"$gte": ` + d(tsBase) + `, "$lt": ` + d(tsBase+4*hour) + `}}}, {"$group": {"_id": {"$dateTrunc": {"date": "$t", "unit": "hour"}}, "s": {"$sum": "$u"}, "c": {"$count": {}}}}, {"$sort": {"_id": 1}}]`,
			[]string{"when", "val"}, "headers", ""},
		{"header answers by a meta sub-path",
			`[{"$match": {"host": {"$in": ["h0", "h1"]}}}, {"$group": {"_id": "$host", "m": {"$max": "$val"}, "a": {"$avg": "$f"}}}, {"$sort": {"_id": 1}}]`,
			`[{"$match": {"tags.host": {"$in": ["h0", "h1"]}}}, {"$group": {"_id": "$tags.host", "m": {"$max": "$u"}, "a": {"$avg": "$f"}}}, {"$sort": {"_id": 1}}]`,
			[]string{"host", "val"}, "headers", ""},
		{"blocks under a measurement filter",
			`[{"$match": {"host": {"$in": ["h0", "h1"]}, "val": {"$gt": 10}}}, {"$group": {"_id": "$host", "m": {"$max": "$val"}, "a": {"$avg": "$f"}}}, {"$sort": {"_id": 1}}]`,
			`[{"$match": {"tags.host": {"$in": ["h0", "h1"]}, "u": {"$gt": 10}}}, {"$group": {"_id": "$tags.host", "m": {"$max": "$u"}, "a": {"$avg": "$f"}}}, {"$sort": {"_id": 1}}]`,
			[]string{"host", "val"}, "block", ""},
		{"lastpoint",
			`[{"$sort": {"WHEN": -1}}, {"$group": {"_id": "$host", "last": {"$first": "$val"}, "at": {"$first": "$when"}}}]`,
			`[{"$sort": {"t": -1}}, {"$group": {"_id": "$tags.host", "last": {"$first": "$u"}, "at": {"$first": "$t"}}}]`,
			[]string{"when", "host", "val"}, "block", "$group (lastpoint)"},
		{"$$ROOT of the time alias and a path through the meta alias",
			`[{"$group": {"_id": {"h": "$meta.host", "d": {"$dateTrunc": {"date": "$$ROOT.when", "unit": "hour", "binSize": 2}}}, "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`,
			`[{"$group": {"_id": {"h": "$tags.host", "d": {"$dateTrunc": {"date": "$$ROOT.t", "unit": "hour", "binSize": 2}}}, "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`,
			[]string{"meta", "when"}, "", ""},
		{"rows with a projection of flags",
			`[{"$match": {"val": {"$gt": 95}}}, {"$project": {"_id": 0, "when": 1, "host": 1, "val": 1}}, {"$sort": {"when": 1, "host": 1}}]`,
			`[{"$match": {"u": {"$gt": 95}}}, {"$project": {"_id": 0, "t": 1, "tags.host": 1, "u": 1}}, {"$sort": {"t": 1, "tags.host": 1}}]`,
			[]string{"val", "when", "host"}, "rows", ""},
	}
	for _, tc := range pipelines {
		pa, ra, ca := e.tsAgg(coll, tc.a)
		ps, rs, cs := e.tsAgg(coll, tc.s)
		check(tc.name, pa, ps, ra, rs, ca, cs, tc.used)
		if tc.exec != "" && ps.Executor != tc.exec {
			t.Errorf("%s: executor %q, want %q", tc.name, ps.Executor, tc.exec)
		}
		if tc.stage != "" && !hasStage(ps, tc.stage) {
			t.Errorf("%s: stages %q, want %s", tc.name, ps.Stages, tc.stage)
		}
		if tc.exec == "headers" && cs.fromHeaders == 0 {
			t.Errorf("%s: no part answered from its header", tc.name)
		}
		if tc.exec == "block" && tc.stage == "" && cs.decoded == 0 {
			t.Errorf("%s: no part decoded", tc.name)
		}
	}
	for _, tc := range []struct{ a, s string }{
		{`{"host": "h1"}`, `{"tags.host": "h1"}`},
		{`{"when": {"$lt": ` + d(tsBase+2*hour) + `}}`, `{"t": {"$lt": ` + d(tsBase+2*hour) + `}}`},
		{`{"val": {"$gt": 50}, "meta.region": "r1"}`, `{"u": {"$gt": 50}, "tags.region": "r1"}`},
	} {
		var sa, ss Stats
		na, err := e.q.Count(coll, ej(t, tc.a), Options{Mode: Analytic, Stats: &sa})
		if err != nil {
			t.Fatalf("Count(%s): %v", tc.a, err)
		}
		ns, err := e.q.Count(coll, ej(t, tc.s), Options{Mode: Analytic, Stats: &ss})
		if err != nil {
			t.Fatalf("Count(%s): %v", tc.s, err)
		}
		if na != ns || ns == 0 || countersOf(&sa) != countersOf(&ss) {
			t.Errorf("Count(%s) = %d (%+v), stored names %d (%+v)", tc.a, na, countersOf(&sa), ns, countersOf(&ss))
		}
	}
	for _, tc := range []struct{ fa, a, fs, s string }{
		{"host", ``, "tags.host", ``},
		{"meta.region", `{"when": {"$gte": ` + d(tsBase+3*hour) + `}}`, "tags.region", `{"t": {"$gte": ` + d(tsBase+3*hour) + `}}`},
		{"val", `{"host": "h3", "when": {"$lt": ` + d(tsBase+hour) + `}}`, "u", `{"tags.host": "h3", "t": {"$lt": ` + d(tsBase+hour) + `}}`},
		{"Meta", `{"val": {"$gte": 99}}`, "tags", `{"u": {"$gte": 99}}`},
	} {
		va, err := e.q.Distinct(coll, tc.fa, ej(t, tc.a), Options{Mode: Analytic})
		if err != nil {
			t.Fatalf("Distinct(%s): %v", tc.fa, err)
		}
		vs, err := e.q.Distinct(coll, tc.fs, ej(t, tc.s), Options{Mode: Analytic})
		if err != nil {
			t.Fatalf("Distinct(%s): %v", tc.fs, err)
		}
		if a, s := valuesText(va), valuesText(vs); a != s || len(vs) == 0 {
			t.Errorf("Distinct(%s, %s) = %s, stored names %s", tc.fa, tc.a, a, s)
		}
	}
}

// TestTSAliasesAfterDrop checks that a dropped alias of the time field no
// longer resolves: the filter then names a field no row holds.
func TestTSAliasesAfterDrop(t *testing.T) {
	e, coll := tsAliasEnv(t)
	dropAlias(t, e.st, e.cat, coll, "WHEN")
	p, rows, _ := e.tsFind(coll, Find{Filter: ej(t, `{"when": {"$gte": `+aliasDate(tsBase)+`}}`)})
	if len(rows) != 0 || p.Aliases != nil {
		t.Errorf("after DROP: %d rows, aliases %v", len(rows), p.Aliases)
	}
}
