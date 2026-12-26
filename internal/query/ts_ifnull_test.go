package query

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// $ifNull group keys on time-series collections (ts-performance-phase2.md
// 4.2 and 4.3). The SQL translator wraps every column key in
// {$ifNull: ["$<path>", null]}; a key of meta paths and constants under
// $ifNull is one value per entity, so it takes the block executor, header
// answers and the lastpoint rewrite, and gives the row plan's groups.

// ifNullData loads seven entities whose tags cover what $ifNull tells
// apart: a host, no host, a null host, scalar tags, null tags and no tags.
// Hours 0 to 2 are sealed and hour 3 stays in the head.
func ifNullData(t *testing.T, e *tsEnv) *catalog.Collection {
	t.Helper()
	coll, c := e.coll("db.ifnull", sensorOpts())
	metas := []any{
		bson.D{{Key: "host", Value: "a"}, {Key: "dc", Value: "x"}},
		bson.D{{Key: "host", Value: "b"}, {Key: "dc", Value: "y"}},
		bson.D{{Key: "dc", Value: "z"}},
		bson.D{{Key: "host", Value: nil}, {Key: "dc", Value: "x"}},
		"scalar", nil, missingT{},
	}
	hour := func(h int) []bson.Raw {
		var docs []bson.Raw
		for i := range 30 {
			for k, m := range metas {
				d := bson.D{{Key: "t", Value: bson.DateTime(tsBase + int64(h)*3_600_000 + int64(i)*120_000 + int64(k)*1000)}}
				if !isMissing(m) {
					d = append(d, bson.E{Key: "tags", Value: m})
				}
				d = append(d, bson.E{Key: "v", Value: float64(h*100 + i*3 + k)})
				docs = append(docs, mkTS(t, d))
			}
		}
		return docs
	}
	for h := range 3 {
		e.insert(c, hour(h)...)
	}
	e.seal(coll)
	e.insert(c, hour(3)...)
	return coll
}

const ifNullHost = `{"$ifNull":["$tags.host",null]}`

func TestTSIfNullKeys(t *testing.T) {
	e := newTSEnv(t)
	coll := ifNullData(t, e)
	hourKey := `{"$dateTrunc":{"date":"$t","unit":"hour"}}`
	// Hours 1 to 3: two sealed hours answered from headers, one in the head.
	window := `{"$match":{"t":{"$gte":` + dateJSON(tsBase+3_600_000) + `,"$lt":` + dateJSON(tsBase+4*3_600_000) + `}}}`
	cases := []struct {
		pipeline string
		exec     string // EXPLAIN's executor
		groups   int    // 0: not checked
	}{
		{`[{"$group":{"_id":` + ifNullHost + `,"n":{"$sum":1},"s":{"$sum":"$v"},"mx":{"$max":"$v"}}}]`, "headers", 3},
		// SQL's GROUP BY tags_host: a document key whose missing field
		// would otherwise give a group of its own.
		{`[{"$group":{"_id":{"k1":` + ifNullHost + `},"n":{"$sum":1},"a":{"$avg":"$v"}}}]`, "headers", 3},
		{`[{"$group":{"_id":{"k1":"$tags.host"},"n":{"$sum":1}}}]`, "headers", 4},
		// SQL double-groupby-all.
		{`[` + window + `,{"$group":{"_id":{"k1":` + hourKey + `,"k2":` + ifNullHost + `},"_3":{"$avg":"$v"}}},` +
			`{"$project":{"_id":0,"_1":"$_id.k1","_2":"$_id.k2","_3":1}},{"$sort":{"_1":1,"_2":1}}]`, "headers", 9},
		// a, b, z, x (the null host's dc) and none.
		{`[{"$group":{"_id":{"$ifNull":["$tags.host","$tags.dc","none"]},"n":{"$count":{}}}}]`, "headers", 5},
		{`[{"$group":{"_id":{"$ifNull":["$tags.host",{"$ifNull":["$tags.dc",{"k":"$tags"}]}]},"f":{"$first":"$v"},"l":{"$last":"$t"}}}]`, "headers", 0},
		{`[{"$group":{"_id":{"$ifNull":[{"h":"$tags.host","d":"$tags.dc"},"x"]},"mn":{"$min":"$v"}}}]`, "headers", 0},
		{`[{"$group":{"_id":{"$ifNull":[["$tags.host"],null]},"n":{"$sum":1}}}]`, "headers", 0},
		// A measurement filter keeps the block executor and rules out
		// header answers.
		{`[{"$match":{"v":{"$gt":150}}},{"$group":{"_id":{"k1":` + ifNullHost + `},"n":{"$sum":1}}}]`, "block", 3},
		{`[{"$match":{"tags.dc":"x"}},{"$group":{"_id":` + ifNullHost + `,"s":{"$sum":"$v"}}}]`, "headers", 2},
		// Outside the grammar: a $dateTrunc at any depth inside $ifNull,
		// a measurement field, the time field.
		{`[{"$group":{"_id":{"$ifNull":[` + hourKey + `,null]},"n":{"$sum":1}}}]`, "rows", 4},
		{`[{"$group":{"_id":{"$ifNull":[{"d":` + hourKey + `},null]},"n":{"$sum":1}}}]`, "rows", 4},
		{`[{"$group":{"_id":{"$ifNull":["$tags.host",` + hourKey + `]},"n":{"$sum":1}}}]`, "rows", 0},
		{`[{"$group":{"_id":{"$ifNull":["$v",null]},"n":{"$sum":1}}}]`, "rows", 0},
		{`[{"$group":{"_id":{"$ifNull":["$t",null]},"n":{"$sum":1}}}]`, "rows", 0},
	}
	for _, tc := range cases {
		want := e.mustAgg(coll, tc.pipeline, rowsPlain)
		var st Stats
		plan, got, err := e.aggregate(coll, tc.pipeline, Options{Mode: Analytic, Stats: &st})
		if err != nil {
			t.Fatalf("%s: %v", tc.pipeline, err)
		}
		if plan.Executor != tc.exec {
			t.Errorf("%s: executor %q, want %q", tc.pipeline, plan.Executor, tc.exec)
		}
		if tc.groups > 0 && len(want) != tc.groups {
			t.Errorf("%s: the row plan gives %d groups, want %d: %v", tc.pipeline, len(want), tc.groups, ejsonList(want))
		}
		sameDocs(t, tc.pipeline, got, want)
		if tc.exec == "headers" && (st.ChunksFromHeaders.Load() == 0 || st.ChunksDecoded.Load() != 0) {
			t.Errorf("%s: %d parts from headers, %d decoded", tc.pipeline, st.ChunksFromHeaders.Load(), st.ChunksDecoded.Load())
		}
		for _, o := range []Options{{Mode: Analytic, Workers: 4}, noHeaders, {}} {
			sameDocs(t, fmt.Sprintf("%s %+v", tc.pipeline, o), e.mustAgg(coll, tc.pipeline, o), want)
		}
	}
}

// TestTSIfNullKeyOK holds keyOK to the rule of 4.2 on the expressions
// themselves, and checks that a refused $ifNull leaves no $dateTrunc
// behind.
func TestTSIfNullKeyOK(t *testing.T) {
	o := sensorOpts()
	for _, tc := range []struct {
		id     string
		ok     bool
		truncs int
	}{
		{ifNullHost, true, 0},
		{`{"$ifNull":["$tags.host","$tags.dc",null]}`, true, 0},
		{`{"$ifNull":["$tags",{"$ifNull":["$tags.dc","none"]}]}`, true, 0},
		{`{"k1":` + ifNullHost + `,"k2":{"$dateTrunc":{"date":"$t","unit":"day"}}}`, true, 1},
		{`{"$ifNull":[{"$dateTrunc":{"date":"$t","unit":"day"}},null]}`, false, 0},
		{`{"$ifNull":[["$tags.host",{"$dateTrunc":{"date":"$t","unit":"day"}}],null]}`, false, 0},
		{`{"$ifNull":["$tags.host","$v"]}`, false, 0},
		{`{"$ifNull":["$tags.host",{"$toLower":"$tags.dc"}]}`, false, 0},
	} {
		g, err := parseGroup(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: ej(t, `{"_id":`+tc.id+`}`)}, &compileCtx{})
		if err != nil {
			t.Fatalf("%s: %v", tc.id, err)
		}
		s := &bgSpec{o: o}
		ok := s.keyOK(g.id)
		if ok != tc.ok || (ok && len(s.truncs) != tc.truncs) {
			t.Errorf("keyOK(%s) = %v with %d $dateTrunc parts, want %v with %d", tc.id, ok, len(s.truncs), tc.ok, tc.truncs)
		}
		if _, lp := newLPSpec(&stage{name: "$sort", sort: doc.SortSpec{{Field: "t", Desc: true}}}, g, o); lp != (tc.ok && tc.truncs == 0) {
			t.Errorf("newLPSpec with _id %s: %v", tc.id, lp)
		}
	}
}

// sqlLastpoint is what sqlfront gives for SELECT tags_host, MAX(t) AS
// last_time, v FROM ... GROUP BY tags_host ORDER BY tags_host.
const sqlLastpoint = `[{"$sort":{"t":-1}},{"$group":{"_id":{"k1":{"$ifNull":["$tags.host",null]}},"_2":{"$max":"$t"},"_b1":{"$first":"$v"}}},` +
	`{"$project":{"_id":0,"_1":"$_id.k1","_2":1,"_3":"$_b1"}},{"$sort":{"_1":1}}]`

func TestTSIfNullLastpoint(t *testing.T) {
	e := newTSEnv(t)
	coll := ifNullData(t, e)
	lastpoint := func(p string) bool {
		t.Helper()
		plan, _, err := e.aggregate(coll, p, Options{Mode: Analytic})
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		return slices.Contains(plan.Stages, "$group (lastpoint)")
	}
	for _, p := range []string{
		sqlLastpoint,
		`[{"$sort":{"t":-1}},{"$group":{"_id":` + ifNullHost + `,"t":{"$max":"$t"},"ft":{"$first":"$t"},"v":{"$first":"$v"},"dc":{"$first":"$tags.dc"}}}]`,
		`[{"$sort":{"t":-1}},{"$group":{"_id":{"$ifNull":["$tags.host","$tags.dc","none"]},"t":{"$max":"$t"}}}]`,
		`[{"$match":{"t":{"$lt":` + dateJSON(tsBase+2*3_600_000+1_800_000) + `}}},{"$sort":{"t":-1}},{"$group":{"_id":{"k1":` + ifNullHost + `},"t":{"$max":"$t"},"v":{"$first":"$v"}}},{"$sort":{"_id.k1":1}}]`,
		`[{"$match":{"tags.dc":{"$in":["x","z"]}}},{"$sort":{"t":-1}},{"$group":{"_id":null,"t":{"$max":"$t"},"v":{"$first":"$v"}}}]`,
	} {
		if !lastpoint(p) {
			t.Errorf("%s: not the lastpoint rewrite", p)
		}
		want := e.mustAgg(coll, p, rowsPlain)
		for _, o := range []Options{{Mode: Analytic}, noHeaders, {}} {
			sameDocs(t, fmt.Sprintf("%s %+v", p, o), e.mustAgg(coll, p, o), want)
		}
	}
	// $min of the time field reads the oldest row, $max of another field
	// is not that row's value, and a $dateTrunc key needs bins: row plans.
	for _, p := range []string{
		`[{"$sort":{"t":-1}},{"$group":{"_id":` + ifNullHost + `,"t":{"$min":"$t"},"v":{"$first":"$v"}}}]`,
		`[{"$sort":{"t":-1}},{"$group":{"_id":` + ifNullHost + `,"m":{"$max":"$v"},"v":{"$first":"$v"}}}]`,
		`[{"$sort":{"t":-1}},{"$group":{"_id":{"$ifNull":[{"$dateTrunc":{"date":"$t","unit":"hour"}},null]},"t":{"$max":"$t"}}}]`,
		`[{"$sort":{"t":1}},{"$group":{"_id":` + ifNullHost + `,"t":{"$max":"$t"}}}]`,
	} {
		if lastpoint(p) {
			t.Errorf("%s: took the lastpoint rewrite", p)
		}
		sameDocs(t, p, e.mustAgg(coll, p, Options{Mode: Analytic}), e.mustAgg(coll, p, rowsPlain))
	}

	// The 2026-10-20 runs failed every SQL lastpoint draw on MAXMEM: the
	// $sort held every row. The rewrite holds one slot per group. The
	// limit leaves the row scan its scratch (ts_unpack.go) and 16 KiB.
	c, err := e.ts.Collection(coll)
	if err != nil {
		t.Fatal(err)
	}
	limit := int64(tscodec.MaxPartRows*8*(c.Fields().Len()+2)) + 16<<10
	_, _, err = e.aggregate(coll, sqlLastpoint, Options{Mode: Analytic, MaxMem: limit, disable: rewriteTSLastpoint})
	if err == nil || !strings.Contains(err.Error(), "$sort exceeded memory limit") {
		t.Fatalf("the row plan under MAXMEM %d: %v, want the $sort limit error", limit, err)
	}
	_, got, err := e.aggregate(coll, sqlLastpoint, Options{Mode: Analytic, MaxMem: limit})
	if err != nil {
		t.Fatalf("the lastpoint rewrite under MAXMEM %d: %v", limit, err)
	}
	sameDocs(t, "SQL lastpoint under MAXMEM", got, e.mustAgg(coll, sqlLastpoint, rowsPlain))
	if len(got) != 3 {
		t.Errorf("SQL lastpoint gave %d rows, want 3 (a, b and NULL): %v", len(got), ejsonList(got))
	}
}
