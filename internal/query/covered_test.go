package query

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/resp"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// coverBase is the first ts of the covered fixture; document i has ts
// coverBase + i minutes, except every tenth document (i%10 == 3), which
// has none.
var coverBase = time.Date(2025, 3, 1, 22, 0, 0, 0, time.UTC)

func coverTS(i int) string {
	return fmt.Sprintf(`{"$date": "%s"}`, coverBase.Add(time.Duration(i)*time.Minute).Format(time.RFC3339))
}

const coverN = 1200

// coverEnv loads documents stored as {_id, sensor, ts, n, tags, ok}, with
// n an int32, int64 or double by turns, tags an array for every fifth
// document (so tags_1 is multikey), and indexes {sensor: 1, ts: 1},
// {ts: 1}, {n: 1} and {tags: 1}.
func coverEnv(t *testing.T) (*tenv, *catalog.Collection) {
	e := newEnv(t)
	c := e.coll("test.cov")
	for _, spec := range []catalog.Index{btree("sensor", "ts"), btree("ts"), btree("n"), btree("tags")} {
		e.index(c, spec)
	}
	var docs []bson.Raw
	for i := range coverN {
		d := bson.D{{Key: "_id", Value: int32(i)}, {Key: "sensor", Value: fmt.Sprintf("s%02d", i%12)}}
		if i%10 != 3 {
			d = append(d, bson.E{Key: "ts", Value: bson.DateTime(coverBase.Add(time.Duration(i) * time.Minute).UnixMilli())})
		}
		switch i % 3 {
		case 0:
			d = append(d, bson.E{Key: "n", Value: int32(i % 50)})
		case 1:
			d = append(d, bson.E{Key: "n", Value: int64(i % 50)})
		default:
			d = append(d, bson.E{Key: "n", Value: float64(i % 50)})
		}
		if i%5 == 0 {
			d = append(d, bson.E{Key: "tags", Value: bson.A{fmt.Sprintf("t%d", i%3), "all"}})
		} else {
			d = append(d, bson.E{Key: "tags", Value: fmt.Sprintf("t%d", i%3)})
		}
		d = append(d, bson.E{Key: "ok", Value: i%2 == 0})
		docs = append(docs, mustMarshal(t, d))
	}
	e.insert(c, docs...)
	return e, c
}

// coveredAgg runs a pipeline covered and with the rewrites off, checks
// whether the plan ran covered, and returns both results.
func coveredAgg(t *testing.T, e *tenv, c *catalog.Collection, pipeline string, wantCovered bool) (got, want []bson.Raw) {
	t.Helper()
	p, got, err := e.aggregate(c, pipeline, Options{})
	if err != nil {
		t.Fatalf("%s: %v", pipeline, err)
	}
	if covered := p.Executor == "covered"; covered != wantCovered {
		t.Fatalf("%s: executor %q (index %q), want covered %v", pipeline, p.Executor, p.Index, wantCovered)
	}
	_, want, err = e.aggregate(c, pipeline, Options{disable: rewriteCovered | rewriteStream | rewriteCost})
	if err != nil {
		t.Fatalf("%s with the rewrites off: %v", pipeline, err)
	}
	return got, want
}

func TestCoveredCount(t *testing.T) {
	e, c := coverEnv(t)
	rng := fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, coverTS(100), coverTS(900))
	got, want := coveredAgg(t, e, c, `[{"$match": `+rng+`}, {"$count": "c"}]`, true)
	if g, w := ejsonList(got), ejsonList(want); !slices.Equal(g, w) || len(g) != 1 {
		t.Fatalf("$count covered %v, fetch %v", g, w)
	}
	filters := []string{
		rng,
		fmt.Sprintf(`{"sensor": "s03", "ts": {"$gte": %s}}`, coverTS(300)),
		`{"sensor": {"$in": ["s01", "s05"]}}`,
		`{"sensor": "s02", "_id": {"$gt": 500}}`,
		`{"n": {"$gte": 10, "$lt": 20}}`,
		`{"n": 7}`,
		fmt.Sprintf(`{"sensor": {"$in": ["s05", "s11"]}, "ts": {"$lt": %s}}`, coverTS(600)),
	}
	for _, f := range filters {
		for _, mode := range []Mode{OLTP, Analytic} {
			p, err := e.q.planFind(c, Find{Filter: ej(t, f)}, Options{Mode: mode}, true)
			if err != nil {
				t.Fatal(err)
			}
			if p.Executor != "covered" {
				t.Errorf("DOC.COUNT %s: executor %q over %q, want covered", f, p.Executor, p.Index)
			}
			n, err := e.q.Count(c, ej(t, f), Options{Mode: mode})
			if err != nil {
				t.Fatal(err)
			}
			fetch, err := e.q.Count(c, ej(t, f), Options{Mode: mode, disable: rewriteCovered | rewriteCost})
			if err != nil {
				t.Fatal(err)
			}
			if want := int64(len(brute(t, e.all(c), Find{Filter: ej(t, f)}))); n != want || fetch != want {
				t.Errorf("DOC.COUNT %s = %d covered, %d fetched, want %d", f, n, fetch, want)
			}
		}
	}
	// A filter the bounds do not express exactly keeps the fetch, and so
	// does one the chosen index does not hold: two ranges tie, and ts_1
	// wins on fewer fields.
	for _, f := range []string{`{"sensor": "s01", "ok": true}`, `{"ts": {"$exists": true}}`, `{"sensor": {"$regex": "^s0"}}`, `{"sensor": null}`,
		fmt.Sprintf(`{"sensor": {"$gt": "s04"}, "ts": {"$lt": %s}}`, coverTS(600))} {
		p, err := e.q.planFind(c, Find{Filter: ej(t, f)}, Options{}, true)
		if err != nil {
			t.Fatal(err)
		}
		if p.Executor == "covered" {
			t.Errorf("DOC.COUNT %s ran covered", f)
		}
	}
}

func TestCoveredGroup(t *testing.T) {
	e, c := coverEnv(t)
	rng := fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, coverTS(100), coverTS(900))
	for _, pl := range []string{
		`[{"$match": ` + rng + `}, {"$group": {"_id": "$ts", "c": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "hour"}}, "c": {"$sum": 1}, "lo": {"$min": "$ts"}, "hi": {"$max": "$ts"}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": null, "c": {"$count": {}}, "lo": {"$min": "$ts"}}}]`,
		`[{"$match": {"sensor": {"$gte": "s00"}, "ts": {"$gte": ` + coverTS(0) + `}}}, {"$group": {"_id": "$sensor", "c": {"$count": {}}, "last": {"$max": "$ts"}}}]`,
	} {
		got, want := coveredAgg(t, e, c, pl, true)
		if g, w := sortedEJSON(got), sortedEJSON(want); !slices.Equal(g, w) || len(g) == 0 {
			t.Fatalf("%s:\ncovered %v\n  fetch %v", pl, g, w)
		}
	}
	// Numeric values would change type, and $sum of a field reads it.
	for _, pl := range []string{
		`[{"$match": {"n": {"$gte": 0}}}, {"$group": {"_id": "$n", "c": {"$count": {}}}}]`,
		`[{"$match": {"n": {"$gte": 0}}}, {"$group": {"_id": null, "lo": {"$min": "$n"}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": null, "s": {"$sum": "$n"}}}]`,
		`[{"$match": {"sensor": "s01"}}, {"$group": {"_id": "$ts", "c": {"$count": {}}}}]`,
	} {
		got, want := coveredAgg(t, e, c, pl, false)
		if g, w := sortedEJSON(got), sortedEJSON(want); !slices.Equal(g, w) || len(g) == 0 {
			t.Fatalf("%s:\n got %v\nwant %v", pl, g, w)
		}
	}
	// The numeric group keeps its stored types: 7 arrives as int64.
	_, got, err := e.aggregate(c, `[{"$match": {"n": 7}}, {"$group": {"_id": "$n", "c": {"$count": {}}}}]`, Options{})
	if err != nil || len(got) != 1 || !strings.Contains(ejsonOf(got[0]), `"$numberLong":"7"`) {
		t.Fatalf("group by n = %v, %v", ejsonList(got), err)
	}
}

func TestCoveredFind(t *testing.T) {
	e, c := coverEnv(t)
	rng := fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, coverTS(100), coverTS(900))
	cases := []struct {
		f       Find
		covered bool
	}{
		{Find{Filter: ej(t, rng), Project: ej(t, `{"ts": 1, "_id": 0}`)}, true},
		{Find{Filter: ej(t, rng), Project: ej(t, `{"ts": 1, "_id": 0}`), Sort: ej(t, `{"ts": -1}`), Limit: 7}, true},
		{Find{Filter: ej(t, rng), Project: ej(t, `{"ts": 1, "_id": 0}`), Skip: 5, Limit: 9}, true},
		{Find{Filter: ej(t, fmt.Sprintf(`{"sensor": "s04", "ts": {"$gte": %s}}`, coverTS(0))), Project: ej(t, `{"sensor": 1, "ts": 1, "_id": 0}`)}, true},
		{Find{Filter: ej(t, fmt.Sprintf(`{"sensor": {"$in": ["s01", "s07"]}, "ts": {"$lt": %s}}`, coverTS(700))), Project: ej(t, `{"ts": 1, "_id": 0}`), Sort: ej(t, `{"sensor": 1, "ts": 1}`)}, true},
		// _id is in the output by default, and nothing fixes its type.
		{Find{Filter: ej(t, rng), Project: ej(t, `{"ts": 1}`)}, false},
		// Numeric output keeps the fetch, so n keeps its stored types.
		{Find{Filter: ej(t, `{"n": {"$gt": 5}}`), Project: ej(t, `{"n": 1, "_id": 0}`)}, false},
		// tags_1 is multikey.
		{Find{Filter: ej(t, `{"tags": "t1"}`), Project: ej(t, `{"tags": 1, "_id": 0}`)}, false},
		// An exclusion projection and a whole document read other fields.
		{Find{Filter: ej(t, rng), Project: ej(t, `{"n": 0}`)}, false},
		{Find{Filter: ej(t, rng)}, false},
		// ok is not an index field.
		{Find{Filter: ej(t, rng), Project: ej(t, `{"ts": 1, "ok": 1, "_id": 0}`)}, false},
	}
	for i, tc := range cases {
		p, got := e.find(c, tc.f, Options{})
		if covered := p.Executor == "covered"; covered != tc.covered {
			t.Errorf("case %d: executor %q over %q, want covered %v", i, p.Executor, p.Index, tc.covered)
		}
		_, fetch := e.find(c, tc.f, Options{disable: rewriteCovered | rewriteCost})
		if g, w := ejsonList(got), ejsonList(fetch); !slices.Equal(g, w) {
			t.Fatalf("case %d: covered\n %v\nfetch\n %v", i, g, w)
		}
		checkFind(t, e, c, tc.f, got)
	}
	// A multikey $count keeps the fetch too.
	p, _, err := e.aggregate(c, `[{"$match": {"tags": "t1"}}, {"$count": "c"}]`, Options{})
	if err != nil || p.Executor != "" {
		t.Fatalf("multikey $count: executor %q, %v", p.Executor, err)
	}
	if n, err := e.q.Count(c, ej(t, `{"tags": "all"}`), Options{}); err != nil || n != coverN/5 {
		t.Fatalf("multikey count = %d, %v", n, err)
	}
}

// TestCoveredMissingField is rule 5 of design section 7.3: keyenc stores a
// missing ts as null, so a projection of ts runs covered only when the
// filter rules out documents without one.
func TestCoveredMissingField(t *testing.T) {
	e, c := coverEnv(t)
	f := Find{Filter: ej(t, `{"sensor": "s03"}`), Project: ej(t, `{"sensor": 1, "ts": 1, "_id": 0}`)}
	p, got := e.find(c, f, Options{})
	if p.Executor == "covered" || p.Index != "sensor_1_ts_1" {
		t.Fatalf("without a ts predicate: executor %q over %q, want the fetch over sensor_1_ts_1", p.Executor, p.Index)
	}
	checkFind(t, e, c, f, got)
	missing := 0
	for _, d := range got {
		if _, err := d.LookupErr("ts"); err != nil {
			missing++
			if ejsonOf(d) != `{"sensor":"s03"}` {
				t.Fatalf("document without ts = %s", ejsonOf(d))
			}
		}
	}
	if missing == 0 {
		t.Fatal("no document without ts came back; the fixture should have some")
	}
	f.Filter = ej(t, fmt.Sprintf(`{"sensor": "s03", "ts": {"$gte": %s, "$lt": %s}}`, coverTS(0), coverTS(coverN)))
	p, got = e.find(c, f, Options{})
	if p.Executor != "covered" || p.Index != "sensor_1_ts_1" {
		t.Fatalf("with a ts range: executor %q over %q, want covered over sensor_1_ts_1", p.Executor, p.Index)
	}
	_, fetch := e.find(c, f, Options{disable: rewriteCovered})
	if g, w := ejsonList(got), ejsonList(fetch); !slices.Equal(g, w) || len(g) == 0 {
		t.Fatalf("covered\n %v\nfetch\n %v", g, w)
	}
	if explain := explainText(t, p); !strings.Contains(explain, "$8\r\nexecutor\r\n$7\r\ncovered\r\n") {
		t.Fatalf("EXPLAIN %q has no executor", explain)
	}
}

// explainText is a plan's EXPLAIN reply as RESP bytes.
func explainText(t *testing.T, p *Plan) string {
	t.Helper()
	var b bytes.Buffer
	w := resp.NewWriter(&b)
	w.Write(p.Explain())
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}
