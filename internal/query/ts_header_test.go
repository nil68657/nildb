package query

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/tsstore"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Header answers (design section 5.3): on hour-aligned bins every part
// comes from its header, no body is read, and the answers equal decoding.

// headerData loads hosts × 6 hours of 10 s rows into a sealed collection
// with an integral, a fractional and an int32 field.
func headerData(t *testing.T, e *tsEnv) *catalog.Collection {
	coll, c := e.coll("db.hdr", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "tags"})
	rnd := rand.New(rand.NewPCG(1, 2))
	var docs []bson.Raw
	for h := range 4 {
		for i := range 6 * 360 {
			docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase + int64(i)*10_000)},
				{Key: "tags", Value: bson.D{{Key: "host", Value: fmt.Sprintf("h%d", h)}}},
				{Key: "u", Value: float64(rnd.IntN(100))}, {Key: "f", Value: rnd.Float64() * 100}, {Key: "n", Value: int32(rnd.IntN(1000) - 500)}}))
		}
	}
	e.insert(c, docs...)
	e.seal(coll)
	return coll
}

func TestTSHeaderAnswers(t *testing.T) {
	e := newTSEnv(t)
	coll := headerData(t, e)
	cr := &countingReader{Reader: e.st}
	for _, p := range []string{
		`[{"$group":{"_id":{"$dateTrunc":{"date":"$t","unit":"hour"}},"c":{"$count":{}},"s":{"$sum":"$u"},"sf":{"$sum":"$f"},"sn":{"$sum":"$n"},"a":{"$avg":"$f"},"an":{"$avg":"$n"},"mn":{"$min":"$f"},"mx":{"$max":"$n"},"fi":{"$first":"$u"},"la":{"$last":"$f"},"ln":{"$last":"$n"},"mt":{"$max":"$t"}}}]`,
		`[{"$group":{"_id":{"h":"$tags.host","d":{"$dateTrunc":{"date":"$t","unit":"hour","binSize":2}}},"s":{"$sum":"$u"},"one":{"$sum":1},"x":{"$max":"$f"}}},{"$sort":{"_id":1}}]`,
		`[{"$group":{"_id":"$tags.host","s":{"$sum":"$n"},"f":{"$first":"$f"},"l":{"$last":"$t"}}}]`,
		`[{"$group":{"_id":{"$dateTrunc":{"date":"$t","unit":"day"}},"m":{"$min":"$u"}}}]`,
		`[{"$match":{"t":{"$gte":` + dateJSON(tsBase+3_600_000) + `,"$lt":` + dateJSON(tsBase+4*3_600_000) + `}}},{"$count":"n"}]`,
	} {
		var st Stats
		cr.reset()
		plan, got, err := e.aggregate(coll, p, Options{Mode: Analytic, Reader: cr, Stats: &st})
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if plan.Executor != "headers" || plan.Workers != 1 || plan.why != "headers" {
			t.Errorf("%s: executor %q, workers %d (%s)", p, plan.Executor, plan.Workers, plan.why)
		}
		if cr.bodies != 0 || st.ChunksDecoded.Load() != 0 || st.ChunksFromHeaders.Load() == 0 {
			t.Errorf("%s: %d body reads, %d decoded, %d from headers", p, cr.bodies, st.ChunksDecoded.Load(), st.ChunksFromHeaders.Load())
		}
		if len(got) == 0 {
			t.Fatalf("%s: no result", p)
		}
		sameDocs(t, p, got, e.mustAgg(coll, p, noHeaders))
		sameDocs(t, p+" rows", got, e.mustAgg(coll, p, rowsPlain))
	}
	plan, err := e.q.PlanPipeline(coll, pipe(t, `[{"$group":{"_id":null,"s":{"$sum":"$u"}}}]`), Options{Mode: Analytic})
	if err != nil {
		t.Fatal(err)
	}
	if ex := explainText(t, plan); !strings.Contains(ex, "$8\r\nexecutor\r\n$7\r\nheaders\r\n$7\r\nworkers\r\n$11\r\n1 (headers)\r\n") ||
		!strings.Contains(ex, "$10\r\ntimeseries\r\n") {
		t.Errorf("EXPLAIN = %q", ex)
	}
}

func TestTSHeaderKolkataDecodes(t *testing.T) {
	e := newTSEnv(t)
	// Low-entropy rows, so each hour seals into one part on every engine
	// (the B+ tree caps a part at 980 bytes): Kolkata's hour bins start at
	// :30 UTC, so every part straddles two bins.
	coll, c := e.coll("db.kol", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "tags"})
	var docs []bson.Raw
	for h := range 4 {
		for i := range 6 * 360 {
			docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase + int64(i)*10_000)},
				{Key: "tags", Value: bson.D{{Key: "host", Value: fmt.Sprintf("h%d", h)}}}, {Key: "u", Value: int32(i % 4)}}))
		}
	}
	e.insert(c, docs...)
	e.seal(coll)
	p := `[{"$group":{"_id":{"$dateTrunc":{"date":"$t","unit":"hour","timezone":"Asia/Kolkata"}},"s":{"$sum":"$u"},"c":{"$count":{}},"l":{"$last":"$u"}}}]`
	var st Stats
	plan, got, err := e.aggregate(coll, p, Options{Mode: Analytic, Stats: &st})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Executor != "block" {
		t.Errorf("executor %q", plan.Executor)
	}
	if st.ChunksFromHeaders.Load() != 0 || st.ChunksDecoded.Load() != 24 {
		t.Errorf("%d parts from headers, %d decoded; want 0 and one per window", st.ChunksFromHeaders.Load(), st.ChunksDecoded.Load())
	}
	sameDocs(t, p, got, e.mustAgg(coll, p, rowsPlain))
	// New York's offsets are whole hours, so its hour bins hold whole
	// windows and every part comes from its header, though EXPLAIN cannot
	// promise that for a zone.
	st = Stats{}
	p = strings.ReplaceAll(p, "Asia/Kolkata", "America/New_York")
	got = e.mustAgg(coll, p, Options{Mode: Analytic, Stats: &st})
	if st.ChunksDecoded.Load() != 0 || st.ChunksFromHeaders.Load() != 24 {
		t.Errorf("New York hour bins: %d decoded, %d from headers", st.ChunksDecoded.Load(), st.ChunksFromHeaders.Load())
	}
	sameDocs(t, p, got, e.mustAgg(coll, p, rowsPlain))
	// On the shared data, whatever the part sizes, the answers agree.
	coll = headerData(t, e)
	p = strings.ReplaceAll(p, "America/New_York", "Asia/Kolkata")
	sameDocs(t, p+" (random data)", e.mustAgg(coll, p, Options{Mode: Analytic}), e.mustAgg(coll, p, rowsPlain))
}

func TestTSHeaderRedisNaN(t *testing.T) {
	e := newTSEnv(t)
	e.redisKey("n", tsstore.Attrs{Dup: tsstore.DupLast})
	var ss [][2]float64
	for i := range 3600 {
		v := float64(i % 17)
		if i%500 == 7 {
			v = nan()
		}
		ss = append(ss, [2]float64{float64(tsBase + int64(i)*1000), v})
	}
	e.add("n", ss...)
	coll := e.redis().Coll
	e.seal(coll)
	p := `[{"$group":{"_id":null,"mn":{"$min":"$value"},"mx":{"$max":"$value"},"s":{"$sum":"$value"},"c":{"$count":{}},"f":{"$first":"$value"}}}]`
	sameDocs(t, p, e.mustAgg(coll, p, Options{Mode: Analytic}), e.mustAgg(coll, p, rowsPlain))
}
