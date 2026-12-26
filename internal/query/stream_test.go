package query

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/keyenc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// streamBase is the first ts of the stream fixture; document i has ts
// streamBase + 67i minutes, about 140 days for 3,000 documents.
var streamBase = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

const streamN = 3000

func streamTS(i int) string {
	return fmt.Sprintf(`{"$date": "%s"}`, streamBase.Add(time.Duration(i)*67*time.Minute).Format(time.RFC3339))
}

// streamEnv loads {_id, sensor, ts, v} documents with indexes {ts: 1} and
// {sensor: 1, ts: 1}.
func streamEnv(t *testing.T, specs ...catalog.Index) (*tenv, *catalog.Collection) {
	e := newEnv(t)
	c := e.coll("test.stream")
	if len(specs) == 0 {
		specs = []catalog.Index{btree("ts"), btree("sensor", "ts")}
	}
	for _, spec := range specs {
		e.index(c, spec)
	}
	var docs []bson.Raw
	for i := range streamN {
		docs = append(docs, mustMarshal(t, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "sensor", Value: fmt.Sprintf("s%02d", i%10)},
			{Key: "ts", Value: bson.DateTime(streamBase.Add(time.Duration(i) * 67 * time.Minute).UnixMilli())},
			{Key: "v", Value: int32(i % 97)},
		}))
	}
	e.insert(c, docs...)
	return e, c
}

func hasStage(p *Plan, label string) bool { return slices.Contains(p.Stages, label) }

// checkStream runs a pipeline, checks whether its $group streamed, and
// compares the output with the hash $group's as a set.
func checkStream(t *testing.T, e *tenv, c *catalog.Collection, pipeline string, wantStream bool) []bson.Raw {
	t.Helper()
	p, got, err := e.aggregate(c, pipeline, Options{})
	if err != nil {
		t.Fatalf("%s: %v", pipeline, err)
	}
	if streamed := hasStage(p, "$group (streaming)"); streamed != wantStream {
		t.Fatalf("%s: stages %q over %q, want streaming %v", pipeline, p.Stages, p.Index, wantStream)
	}
	hp, want, err := e.aggregate(c, pipeline, Options{disable: rewriteStream})
	if err != nil {
		t.Fatalf("%s as a hash $group: %v", pipeline, err)
	}
	if hasStage(hp, "$group (streaming)") || hp.Index != p.Index {
		t.Fatalf("%s: the hash plan streams or reads another source: %q over %q", pipeline, hp.Stages, hp.Index)
	}
	if g, w := sortedEJSON(got), sortedEJSON(want); !slices.Equal(g, w) {
		t.Fatalf("%s:\nstreaming %v\n     hash %v", pipeline, g, w)
	}
	return got
}

func TestStreamGroup(t *testing.T) {
	e, c := streamEnv(t)
	rng := fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, streamTS(200), streamTS(2800))
	for _, tc := range []struct {
		pipeline string
		index    string
	}{
		{`[{"$match": ` + rng + `}, {"$group": {"_id": "$ts", "n": {"$count": {}}, "avg": {"$avg": "$v"}}}]`, "ts_1"},
		{`[{"$match": ` + rng + `}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "hour", "binSize": 6}}, "n": {"$count": {}}, "s": {"$sum": "$v"}}}]`, "ts_1"},
		{`[{"$match": ` + rng + `}, {"$group": {"_id": {"y": {"$year": "$ts"}, "m": {"$month": "$ts"}}, "n": {"$count": {}}, "hi": {"$max": "$v"}}}]`, "ts_1"},
		{`[{"$match": ` + rng + `}, {"$group": {"_id": {"y": {"$isoWeekYear": "$ts"}, "w": {"$isoWeek": "$ts"}}, "n": {"$sum": 1}}}]`, "ts_1"},
		{`[{"$match": ` + rng + `}, {"$group": {"_id": {"$strftime": {"format": "%Y-%m", "date": "$ts"}}, "n": {"$count": {}}, "s": {"$sum": "$v"}}}]`, "ts_1"},
		{`[{"$match": ` + rng + `}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "day", "timezone": "America/New_York"}}, "n": {"$count": {}}}}]`, "ts_1"},
		{`[{"$match": {"sensor": {"$in": ["s01", "s02", "s07"]}, "ts": {"$gte": ` + streamTS(100) + `}}}, {"$group": {"_id": {"sensor": "$sensor", "d": {"$dateTrunc": {"date": "$ts", "unit": "day"}}}, "n": {"$count": {}}, "s": {"$sum": "$v"}}}]`, "sensor_1_ts_1"},
		{`[{"$match": {"sensor": "s04", "ts": {"$gte": ` + streamTS(100) + `}}}, {"$group": {"_id": {"sensor": "$sensor", "w": {"$dateTrunc": {"date": "$ts", "unit": "week", "startOfWeek": "monday"}}}, "n": {"$count": {}}}}]`, "sensor_1_ts_1"},
		{`[{"$group": {"_id": "$_id", "v": {"$first": "$v"}}}]`, ""},
	} {
		got := checkStream(t, e, c, tc.pipeline, true)
		p, _, _ := e.aggregate(c, tc.pipeline, Options{})
		if p.Index != tc.index || len(got) < 2 {
			t.Fatalf("%s: %d groups over %q, want several over %q", tc.pipeline, len(got), p.Index, tc.index)
		}
		// The stream comes out in key order.
		for i := 1; i < len(got); i++ {
			if a, b := got[i-1].Lookup("_id"), got[i].Lookup("_id"); compareKeys(a, b) >= 0 {
				t.Fatalf("%s: group %d (%s) does not follow %s", tc.pipeline, i, ejsonOf(got[i]), ejsonOf(got[i-1]))
			}
		}
	}
	// $hour or $dayOfWeek alone are not monotone in time, and {sensor, hour}
	// needs the sensor first in the order, which ts_1 does not give.
	for _, pl := range []string{
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"$hour": "$ts"}, "n": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"$dayOfWeek": "$ts"}, "n": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"sensor": "$sensor", "h": {"$hour": "$ts"}}, "n": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"h": {"$dateTrunc": {"date": "$ts", "unit": "day"}}, "sensor": "$sensor"}, "n": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"m": {"$month": "$ts"}}, "n": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "day", "binSize": {"$add": [1, 0]}}}, "n": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": {"$strftime": {"format": "%m-%Y", "date": "$ts"}}, "n": {"$count": {}}}}]`,
		// $strftime needs both ends of the range inside years 0000 to 9999.
		`[{"$match": {"ts": {"$gte": ` + streamTS(200) + `}}}, {"$group": {"_id": {"$strftime": {"format": "%Y-%m", "date": "$ts"}}, "n": {"$count": {}}}}]`,
		// Without a ts predicate nothing fixes ts to Dates.
		`[{"$match": {"sensor": {"$in": ["s01", "s02"]}}}, {"$group": {"_id": {"sensor": "$sensor", "d": {"$dateTrunc": {"date": "$ts", "unit": "day"}}}, "n": {"$count": {}}}}]`,
		`[{"$match": ` + rng + `}, {"$group": {"_id": null, "n": {"$count": {}}}}]`,
	} {
		checkStream(t, e, c, pl, false)
	}
}

// TestStreamZones checks the zone rule: America/St_Johns fell back from
// 00:01 to 23:01 of the day before on 2007-11-04, so day keys in that zone
// go back there and do not stream over a range that holds it.
func TestStreamZones(t *testing.T) {
	e, c := streamEnv(t)
	day := func(zone, from, to string, want bool) {
		t.Helper()
		pl := fmt.Sprintf(`[{"$match": {"ts": {"$gte": {"$date": "%s"}, "$lt": {"$date": "%s"}}}}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "day", "timezone": "%s"}}, "n": {"$count": {}}}}]`, from, to, zone)
		checkStream(t, e, c, pl, want)
	}
	day("America/St_Johns", "2007-11-01T00:00:00Z", "2007-11-10T00:00:00Z", false)
	day("America/St_Johns", "2025-01-01T00:00:00Z", "2025-06-01T00:00:00Z", true)
	day("America/New_York", "2007-11-01T00:00:00Z", "2007-11-10T00:00:00Z", true)
	day("Asia/Kolkata", "2025-01-01T00:00:00Z", "2025-06-01T00:00:00Z", true)
	day("+05:30", "2025-01-01T00:00:00Z", "2025-06-01T00:00:00Z", true)
	// Hour bins count fixed milliseconds and never go back.
	pl := `[{"$match": {"ts": {"$gte": {"$date": "2007-11-01T00:00:00Z"}}}}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "hour", "timezone": "America/St_Johns"}}, "n": {"$count": {}}}}]`
	checkStream(t, e, c, pl, true)
	// A date-part run in a zone is checked the same way.
	pl = `[{"$match": {"ts": {"$gte": {"$date": "2007-11-01T00:00:00Z"}, "$lt": {"$date": "2007-11-10T00:00:00Z"}}}}, {"$group": {"_id": {"y": {"$year": {"date": "$ts", "timezone": "America/St_Johns"}}, "d": {"$dayOfYear": {"date": "$ts", "timezone": "America/St_Johns"}}}, "n": {"$count": {}}}}]`
	checkStream(t, e, c, pl, false)
	if !zoneMonotone(time.UTC, streamCheckLo, streamCheckHi, nil) {
		t.Fatal("UTC is not monotone")
	}
}

func TestStreamSortAndLimit(t *testing.T) {
	e, c := streamEnv(t)
	rng := fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, streamTS(0), streamTS(streamN))
	group := `{"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "day"}}, "n": {"$count": {}}}}`

	// A following $sort {_id: 1} disappears, and the order is the sort's.
	pl := `[{"$match": ` + rng + `}, ` + group + `, {"$sort": {"_id": 1}}]`
	p, got, err := e.aggregate(c, pl, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p.Stages, []string{"$match", "$group (streaming)"}) {
		t.Fatalf("stages %q, want the $sort gone", p.Stages)
	}
	_, want, err := e.aggregate(c, pl, Options{disable: rewriteStream})
	if err != nil {
		t.Fatal(err)
	}
	if g, w := ejsonList(got), ejsonList(want); !slices.Equal(g, w) {
		t.Fatalf("streaming %v\n    hash+sort %v", g, w)
	}
	// $sort {_id: -1} stays.
	p, _, err = e.aggregate(c, `[{"$match": `+rng+`}, `+group+`, {"$sort": {"_id": -1}}]`, Options{})
	if err != nil || !hasStage(p, "$sort") {
		t.Fatalf("descending sort: stages %q, %v", p.Stages, err)
	}

	// $limit 5 stops the scan after the first row of the sixth group. The
	// plan is covered, so every index entry it reads counts as one row.
	pl = `[{"$match": ` + rng + `}, ` + group + `, {"$limit": 5}]`
	plan, err := e.q.PlanPipeline(c, pipe(t, pl), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Executor != "covered" || !hasStage(plan, "$group (streaming)") {
		t.Fatalf("executor %q, stages %q", plan.Executor, plan.Stages)
	}
	run, err := plan.Start()
	if err != nil {
		t.Fatal(err)
	}
	five, _, err := run.Next(-1, 0)
	rows := run.Rows()
	run.Close()
	if err != nil || len(five) != 5 {
		t.Fatalf("$limit 5 gave %d groups, %v", len(five), err)
	}
	var inGroups int64
	for i, d := range five {
		if ejsonOf(d) != ejsonOf(want[i]) {
			t.Fatalf("group %d = %s, want %s", i, ejsonOf(d), ejsonOf(want[i]))
		}
		inGroups += int64(d.Lookup("n").Int32())
	}
	if rows > inGroups+1 {
		t.Fatalf("read %d rows for 5 groups of %d rows", rows, inGroups)
	}

	// Through the fetch path the scan still stops, one MultiGet batch
	// past the fifth group at most.
	pl = `[{"$match": ` + rng + `}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "day"}}, "n": {"$count": {}}, "s": {"$sum": "$v"}}}, {"$limit": 5}]`
	plan, err = e.q.PlanPipeline(c, pipe(t, pl), Options{})
	if err != nil {
		t.Fatal(err)
	}
	run, err = plan.Start()
	if err != nil {
		t.Fatal(err)
	}
	five, _, err = run.Next(-1, 0)
	rows = run.Rows()
	run.Close()
	if err != nil || len(five) != 5 || plan.Executor != "" || rows > inGroups+fetchBatch {
		t.Fatalf("fetch path: %d groups, executor %q, %d rows read for groups of %d, %v", len(five), plan.Executor, rows, inGroups, err)
	}
}

// TestStreamGroupMemory checks that a streaming $group charges one group:
// grouping every document by _id with $push $$ROOT fails as a hash
// $group under a small MAXMEM and passes streaming.
func TestStreamGroupMemory(t *testing.T) {
	e, c := streamEnv(t)
	pl := `[{"$group": {"_id": "$_id", "all": {"$push": "$$ROOT"}}}]`
	_, _, err := e.aggregate(c, pl, Options{MaxMem: 64 << 10, disable: rewriteStream})
	if err == nil {
		t.Fatal("the hash $group fit in 64 KiB")
	}
	p, got, err := e.aggregate(c, pl, Options{MaxMem: 64 << 10})
	if err != nil || len(got) != streamN || !hasStage(p, "$group (streaming)") {
		t.Fatalf("streaming: %d groups, stages %q, %v", len(got), p.Stages, err)
	}
}

// TestStreamDescendingIndex streams over {ts: -1} by reading it backwards.
func TestStreamDescendingIndex(t *testing.T) {
	e, c := streamEnv(t, btree("-ts"))
	rng := fmt.Sprintf(`{"ts": {"$gte": %s, "$lt": %s}}`, streamTS(10), streamTS(2000))
	got := checkStream(t, e, c, `[{"$match": `+rng+`}, {"$group": {"_id": {"$dateTrunc": {"date": "$ts", "unit": "day"}}, "n": {"$count": {}}}}]`, true)
	if len(got) < 10 {
		t.Fatalf("%d groups", len(got))
	}
}

// TestStreamOutOfOrder feeds the operator keys that go back, which the
// planner never lets happen, and expects an error rather than a group
// emitted twice.
func TestStreamOutOfOrder(t *testing.T) {
	g, err := parseGroup(ej(t, `{"g": {"_id": "$k", "n": {"$count": {}}}}`).Lookup("g"), &compileCtx{now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	var rows []Row
	for _, k := range []int32{1, 1, 2, 1} {
		rows = append(rows, Row{Doc: mustMarshal(t, bson.D{{Key: "k", Value: k}})})
	}
	op := &streamGroupOp{x: newExec(Options{}, nil), in: &sliceOp{rows: rows}, spec: g}
	r, ok, err := op.Next()
	if err != nil || !ok || ejsonOf(r.Doc) != `{"_id":{"$numberInt":"1"},"n":{"$numberInt":"2"}}` {
		t.Fatalf("first group %s %v %v", ejsonOf(r.Doc), ok, err)
	}
	_, _, err = op.Next()
	if err == nil || err.Error() != "ERR $group (streaming): input arrived out of key order" {
		t.Fatalf("keys going back: %v", err)
	}
	op.Close()
	if op.x.mem.Used() != 0 {
		t.Fatalf("used %d after Close", op.x.mem.Used())
	}
}

// sliceOp yields fixed rows.
type sliceOp struct {
	rows []Row
	pos  int
}

func (s *sliceOp) Next() (Row, bool, error) {
	if s.pos >= len(s.rows) {
		return Row{}, false, nil
	}
	s.pos++
	return s.rows[s.pos-1], true, nil
}
func (s *sliceOp) Suspend() {}
func (s *sliceOp) Close()   {}

// compareKeys orders two group _id values by their keyenc bytes.
func compareKeys(a, b bson.RawValue) int {
	return slices.Compare(keyOf(a), keyOf(b))
}

func keyOf(v bson.RawValue) []byte {
	k, _ := keyenc.Encode(nil, v)
	return k
}
