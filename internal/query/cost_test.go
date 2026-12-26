package query

import (
	"fmt"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// costBase is the first ts of the cost fixtures: one document every 157 s,
// as in L1's 200,000-document year.
var costBase = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

func costTS(i int) string {
	return fmt.Sprintf(`{"$date": "%s"}`, costBase.Add(time.Duration(i)*157*time.Second).Format(time.RFC3339))
}

func costLoad(t testing.TB, e *tenv, ns string, n int) *catalog.Collection {
	t.Helper()
	c := e.coll(ns)
	e.index(c, btree("ts"))
	docs := make([]bson.Raw, 0, n)
	for i := range n {
		docs = append(docs, mustMarshal(t, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "ts", Value: bson.DateTime(costBase.Add(time.Duration(i) * 157 * time.Second).UnixMilli())},
			{Key: "sensor", Value: fmt.Sprintf("s%03d", i%100)},
			{Key: "v", Value: int32(i % 1000)},
		}))
	}
	e.insert(c, docs...)
	return c
}

// indexSized reports whether ApproxSizes sees any byte of c's ts index.
func indexSized(t *testing.T, e *tenv, c *catalog.Collection) bool {
	t.Helper()
	ix, ok := c.Index("ts_1")
	if !ok {
		t.Fatal("no ts_1")
	}
	lo, hi := layout.IDBounds(ix.ID)
	sizes, err := e.st.ApproxSizes(store.CFIdx, [][2][]byte{{lo, hi}})
	if err != nil {
		t.Fatal(err)
	}
	return sizes[0] > 0
}

func TestCostCheck(t *testing.T) {
	const n = 200_000
	e := newEnv(t)
	c := costLoad(t, e, "test.cost", n)
	for _, cf := range []store.CF{store.CFDoc, store.CFIdx} {
		if err := e.st.Flush(cf); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if !indexSized(t, e, c) {
		t.Fatal("ApproxSizes reports 0 bytes for a flushed index")
	}
	half := Find{Filter: ej(t, fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, costTS(n/4), costTS(3*n/4)))}
	one := Find{Filter: ej(t, fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, costTS(n/2), costTS(n/2+n/100)))}
	cases := []struct {
		name  string
		f     Find
		plan  string
		count int
	}{
		{"50% range", half, "rowscan", n / 2},
		{"1% range", one, "index", n / 100},
		{"50% range with HINT", Find{Filter: half.Filter, Hint: "ts_1"}, "index", n / 2},
		{"50% range sorted by ts", Find{Filter: half.Filter, Sort: ej(t, `{"ts": 1}`), Limit: 3}, "index", 3},
	}
	for _, tc := range cases {
		p, got := e.find(c, tc.f, Options{})
		if p.Source != tc.plan || len(got) != tc.count {
			t.Errorf("%s: plan %s (index %q, %d estimated) returned %d, want %s and %d", tc.name, p.Source, p.Index, p.EstimatedRows, len(got), tc.plan, tc.count)
		}
		t.Logf("%s: %s, estimated %d", tc.name, p.Source, p.EstimatedRows)
	}
	// The same range through a pipeline, and the check switched off.
	p, got, err := e.aggregate(c, fmt.Sprintf(`[{"$match": {"ts": {"$gte": %s, "$lt": %s}}}, {"$project": {"v": 1}}]`, costTS(n/4), costTS(3*n/4)), Options{})
	if err != nil || p.Source != "rowscan" || len(got) != n/2 {
		t.Fatalf("pipeline over 50%%: %s, %d rows, %v", p.Source, len(got), err)
	}
	if p, _ := e.find(c, half, Options{disable: rewriteCost}); p.Source != "index" {
		t.Fatalf("with the check off: %s", p.Source)
	}
	// A covered count skips the check: it reads no rows to fetch.
	cp, err := e.q.planFind(c, half, Options{}, true)
	if err != nil || cp.Source != "index" || cp.Executor != "covered" {
		t.Fatalf("covered count over 50%%: %s %q, %v", cp.Source, cp.Executor, err)
	}
	if got, err := e.q.Count(c, half.Filter, Options{}); err != nil || got != n/2 {
		t.Fatalf("count = %d, %v", got, err)
	}
}

// TestCostUnflushed checks rule A27: with the index still in memtables
// ApproxSizes reports 0, the estimate falls back to the document count,
// and the plan keeps the index. The B+ tree and pgheap engines have no
// memtable and size their trees at once, so there the check applies.
func TestCostUnflushed(t *testing.T) {
	const n = 20_000
	e := newEnv(t)
	c := costLoad(t, e, "test.cost", n)
	half := Find{Filter: ej(t, fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, costTS(n/4), costTS(3*n/4)))}
	p, got := e.find(c, half, Options{})
	want := "index"
	if indexSized(t, e, c) {
		t.Logf("engine %s sizes unflushed data", e.st.Engine())
		want = "rowscan"
	} else if p.EstimatedRows != n {
		t.Errorf("estimate %d, want the count %d", p.EstimatedRows, n)
	}
	if p.Source != want || len(got) != n/2 {
		t.Fatalf("plan %s with %d rows, want %s with %d", p.Source, len(got), want, n/2)
	}
	// Below costMinDocs the check never acts.
	small := costLoad(t, e, "test.small", costMinDocs/2)
	for _, cf := range []store.CF{store.CFDoc, store.CFIdx} {
		if err := e.st.Flush(cf); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	m := costMinDocs / 2
	p, _ = e.find(small, Find{Filter: ej(t, fmt.Sprintf(`{"ts": {"$gte": %s}}`, costTS(m/10)))}, Options{})
	if p.Source != "index" {
		t.Fatalf("%d documents: plan %s, want index", m, p.Source)
	}
}

// BenchmarkCount50 counts a 50% ts range of 200,000 flushed documents
// three ways: covered, through ts_1 with a fetch per entry, and by
// rowscan. The cost constants of cost.go come from the same shape.
func BenchmarkCount50(b *testing.B) {
	const n = 200_000
	e := newEnv(b)
	c := costLoad(b, e, "bench.count", n)
	for _, cf := range []store.CF{store.CFDoc, store.CFIdx} {
		if err := e.st.Flush(cf); err != nil {
			b.Fatal(err)
		}
	}
	filter := ej(b, fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, costTS(n/4), costTS(3*n/4)))
	for _, tc := range []struct {
		name string
		o    Options
	}{
		{"covered", Options{}},
		{"fetch", Options{disable: rewriteCovered | rewriteCost}},
		{"rowscan", Options{disable: rewriteCovered}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				got, err := e.q.Count(c, filter, tc.o)
				if err != nil || got != n/2 {
					b.Fatalf("count %d, %v", got, err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/(n/2), "ns/match")
		})
	}
}
