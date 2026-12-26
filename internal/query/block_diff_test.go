package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The differential test of design section 5.4: random pipelines over the
// block executor's grammar and outside it, run through the block plan
// (on one worker and on four) and through the row plan on the same data,
// give equal results, doubles within 1e-12 relative and types identical.
// The data has late rows into sealed windows, duplicate times, delete
// markers sealed and unsealed, and head rows left unsealed.

func dateJSON(ms int64) string { return fmt.Sprintf(`{"$date":{"$numberLong":"%d"}}`, ms) }

// diffData loads the random collection and returns its time span.
func diffData(t *testing.T, e *tsEnv, rnd *rand.Rand) (*catalog.Collection, int64) {
	coll, c := e.coll("db.diff", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m"})
	const span = 3 * 86_400_000
	metas := []any{
		bson.D{{Key: "host", Value: "h0"}, {Key: "dc", Value: "x"}},
		bson.D{{Key: "host", Value: "h1"}, {Key: "dc", Value: "x"}},
		bson.D{{Key: "dc", Value: "y"}, {Key: "host", Value: "h2"}},
		bson.D{{Key: "host", Value: "h3"}, {Key: "dc", Value: "y"}},
		"scalar", nil, missingT{},
	}
	var times []int64
	doc := func() bson.Raw {
		ts := tsBase + rnd.Int64N(span)
		if len(times) > 0 && rnd.IntN(8) == 0 {
			ts = times[rnd.IntN(len(times))] // a duplicate time
		}
		times = append(times, ts)
		d := bson.D{{Key: "t", Value: bson.DateTime(ts)}}
		if m := metas[rnd.IntN(len(metas))]; !isMissing(m) {
			d = append(d, bson.E{Key: "m", Value: m})
		}
		if rnd.IntN(10) > 0 {
			v := float64(rnd.IntN(100))
			switch rnd.IntN(12) {
			case 0:
				v += 0.25
			case 1:
				v = -v / 3
			case 2:
				if rnd.IntN(4) == 0 {
					v = math.NaN()
				}
			}
			d = append(d, bson.E{Key: "v", Value: v})
		}
		switch rnd.IntN(6) {
		case 0:
		case 1:
			d = append(d, bson.E{Key: "i", Value: int64(rnd.IntN(60))})
		default:
			d = append(d, bson.E{Key: "i", Value: int32(rnd.IntN(60))})
		}
		if rnd.IntN(4) > 0 {
			d = append(d, bson.E{Key: "s", Value: []string{"a", "b", "c"}[rnd.IntN(3)]})
		}
		if rnd.IntN(3) == 0 {
			d = append(d, bson.E{Key: "d", Value: bson.DateTime(tsBase + rnd.Int64N(span))})
		}
		if rnd.IntN(3) == 0 {
			d = append(d, bson.E{Key: "b", Value: rnd.IntN(2) == 0})
		}
		return mkTS(t, d)
	}
	batch := func(n int) {
		docs := make([]bson.Raw, n)
		for i := range docs {
			docs[i] = doc()
		}
		e.insert(c, docs...)
	}
	host := func() string { return fmt.Sprintf("h%d", rnd.IntN(4)) }
	window := func() (int64, int64) {
		from := tsBase + rnd.Int64N(span)
		return from, from + rnd.Int64N(4*3_600_000)
	}
	batch(500)
	batch(300)
	e.seal(coll)
	batch(300) // late rows into sealed windows
	from, to := window()
	e.deleteMeta(c, "m", host(), from, to)
	e.seal(coll) // merges the late rows and applies the marker
	batch(200)
	from, to = window()
	e.deleteMeta(c, "m", host(), from, to) // an unsealed marker
	batch(150)
	return coll, span
}

// genPipeline draws a pipeline; eligible reports one the block executor
// should run.
func genPipeline(rnd *rand.Rand, span int64) string {
	var match []string
	if rnd.IntN(2) == 0 {
		lo := tsBase + rnd.Int64N(span)
		hi := lo + rnd.Int64N(span)
		match = append(match, fmt.Sprintf(`"t":{"$gte":%s,"$lt":%s}`, dateJSON(lo), dateJSON(hi)))
	}
	switch rnd.IntN(5) {
	case 0:
		match = append(match, `"m.host":{"$in":["h0","h2","h3"]}`)
	case 1:
		match = append(match, `"m.dc":"x"`)
	case 2:
		match = append(match, `"$or":[{"m.host":"h1"},{"m":"scalar"}]`)
	}
	measure := []string{
		`"v":{"$gt":40}`, `"i":{"$lte":30}`, `"s":"a"`, `"s":{"$in":["a","c"]}`, `"v":{"$ne":5}`,
		`"i":{"$gte":3,"$lt":50}`, `"v":{"$gte":20.5,"$lte":80}`, `"i":{"$in":[1,2,3,4,5,6,7,8,9,10,11,12]}`,
		`"s":{"$gt":"a"}`, `"v":{"$lt":{"$numberDouble":"NaN"}}`, `"v":{"$gte":{"$numberDouble":"NaN"}}`,
		// outside the block filter's grammar
		`"s":{"$exists":true}`, `"$or":[{"v":{"$gt":50}},{"s":"b"}]`, `"d":{"$gt":` + dateJSON(tsBase+span/2) + `}`,
		`"t":{"$in":[` + dateJSON(tsBase) + `]}`, `"b":true`,
	}
	for range rnd.IntN(3) {
		match = append(match, measure[rnd.IntN(len(measure))])
	}
	var stages []string
	if len(match) > 0 {
		stages = append(stages, `{"$match":{`+strings.Join(match, ",")+`}}`)
	}
	if rnd.IntN(8) == 0 {
		return `[` + strings.Join(append(stages, `{"$count":"n"}`), ",") + `]`
	}
	trunc := func() string {
		units := []string{"hour", "day", "minute", "week", "month"}
		zones := []string{"UTC", "UTC", "America/New_York", "Asia/Kolkata"}
		return fmt.Sprintf(`{"$dateTrunc":{"date":"$t","unit":"%s","binSize":%d,"timezone":"%s"}}`,
			units[rnd.IntN(len(units))], 1+rnd.IntN(2), zones[rnd.IntN(len(zones))])
	}
	keys := []func() string{
		func() string { return "null" },
		func() string { return `"x"` },
		func() string { return `"$m.host"` },
		func() string { return `"$m"` },
		trunc,
		func() string { return `{"h":"$m.host","d":` + trunc() + `}` },
		// SQL's keys (ts-performance-phase2.md 4.2)
		func() string { return `{"$ifNull":["$m.host",null]}` },
		func() string { return `{"k1":` + trunc() + `,"k2":{"$ifNull":["$m.host",null]}}` },
		func() string { return `{"$ifNull":["$m.host","$m.dc","none"]}` },
		func() string { return `"$s"` },                               // outside the grammar
		func() string { return `{"$ifNull":[` + trunc() + `,null]}` }, // outside the grammar
		func() string { return `{"$ifNull":["$m.host","$s"]}` },       // outside the grammar
	}
	accs := []string{
		`"n":{"$sum":1}`, `"c":{"$count":{}}`, `"sv":{"$sum":"$v"}`, `"si":{"$sum":"$i"}`, `"av":{"$avg":"$v"}`,
		`"ai":{"$avg":"$i"}`, `"mnv":{"$min":"$v"}`, `"mxv":{"$max":"$v"}`, `"mxi":{"$max":"$i"}`, `"mns":{"$min":"$s"}`,
		`"mxd":{"$max":"$d"}`, `"mxt":{"$max":"$t"}`, `"mnt":{"$min":"$t"}`, `"fv":{"$first":"$v"}`, `"ls":{"$last":"$s"}`,
		`"ft":{"$first":"$t"}`, `"lb":{"$last":"$b"}`, `"mxb":{"$max":"$b"}`, `"fi":{"$first":"$i"}`, `"lv":{"$last":"$v"}`,
		`"sd":{"$sum":2.5}`, `"ss":{"$sum":"$s"}`, `"q":{"$sum":"$missing"}`,
		`"p":{"$push":"$i"}`, `"x2":{"$sum":{"$multiply":["$i",2]}}`, // outside the grammar
	}
	group := `"_id":` + keys[rnd.IntN(len(keys))]()
	seen := map[int]bool{}
	for range 1 + rnd.IntN(4) {
		k := rnd.IntN(len(accs))
		if !seen[k] {
			seen[k] = true
			group += "," + accs[k]
		}
	}
	stages = append(stages, `{"$group":{`+group+`}}`)
	if rnd.IntN(3) == 0 {
		stages = append(stages, `{"$sort":{"_id":-1}}`, `{"$limit":7}`)
	}
	return `[` + strings.Join(stages, ",") + `]`
}

func TestTSBlockDifferential(t *testing.T) {
	e := newTSEnv(t)
	if err := e.cfg.Set("nildb.ts-scan-io-low", "no"); err != nil {
		t.Fatal(err)
	}
	rnd := rand.New(rand.NewPCG(11, 17))
	coll, span := diffData(t, e, rnd)
	blocks, nonEmpty := 0, 0
	var st Stats
	for i := range 250 {
		p := genPipeline(rnd, span)
		want := e.mustAgg(coll, p, Options{Mode: Analytic, disable: rewriteTSBlock | rewriteTSHeaders | rewriteTSLastpoint})
		plan, got, err := e.aggregate(coll, p, Options{Mode: Analytic, Workers: 1, Stats: &st})
		if err != nil {
			t.Fatalf("%d %s: %v", i, p, err)
		}
		if plan.Executor != "rows" {
			blocks++
		}
		if len(want) > 0 {
			nonEmpty++
		}
		sameDocs(t, fmt.Sprintf("%d %s (1 worker, %s)", i, p, plan.Executor), got, want)
		sameDocs(t, fmt.Sprintf("%d %s (4 workers)", i, p), e.mustAgg(coll, p, Options{Mode: Analytic, Workers: 4}), want)
		sameDocs(t, fmt.Sprintf("%d %s (no headers)", i, p), e.mustAgg(coll, p, Options{Mode: Analytic, disable: rewriteTSHeaders}), want)
		sameDocs(t, fmt.Sprintf("%d %s (OLTP)", i, p), e.mustAgg(coll, p, Options{}), want)
	}
	t.Logf("%d of 250 pipelines on blocks, %d with results; blocks %d, decoded %d, from headers %d, head rows %d",
		blocks, nonEmpty, st.Blocks.Load(), st.ChunksDecoded.Load(), st.ChunksFromHeaders.Load(), st.HeadRows.Load())
	if blocks < 100 || nonEmpty < 150 || st.ChunksFromHeaders.Load() == 0 || st.Blocks.Load() == 0 {
		t.Errorf("the pipelines did not exercise the block executor")
	}
	// Every pipeline again with every window sealed: header answers.
	e.seal(coll)
	var st2 Stats
	for i := range 120 {
		p := genPipeline(rnd, span)
		want := e.mustAgg(coll, p, rowsPlain)
		sameDocs(t, fmt.Sprintf("sealed %d %s", i, p), e.mustAgg(coll, p, Options{Mode: Analytic, Workers: 4, Stats: &st2}), want)
	}
	t.Logf("sealed: decoded %d, from headers %d, head rows %d", st2.ChunksDecoded.Load(), st2.ChunksFromHeaders.Load(), st2.HeadRows.Load())
	if st2.HeadRows.Load() != 0 {
		t.Errorf("%d head rows read after a full seal", st2.HeadRows.Load())
	}
}

// genLastpoint draws a pipeline of the lastpoint form, $first values
// after a $sort newest first, with the keys and the $max of the time
// field that SQL's MAX(time) with bare columns translates to (design 5.4,
// ts-performance-phase2.md 4.3). eligible is false for the shapes that
// must stay row plans.
func genLastpoint(rnd *rand.Rand, span int64) (p string, eligible bool) {
	var match []string
	switch rnd.IntN(4) {
	case 0:
		lo := tsBase + rnd.Int64N(span)
		match = append(match, fmt.Sprintf(`"t":{"$gte":%s,"$lt":%s}`, dateJSON(lo), dateJSON(lo+rnd.Int64N(span))))
	case 1:
		match = append(match, fmt.Sprintf(`"t":{"$lte":%s}`, dateJSON(tsBase+rnd.Int64N(span))))
	}
	switch rnd.IntN(4) {
	case 0:
		match = append(match, `"m.host":{"$in":["h0","h2","h3"]}`)
	case 1:
		match = append(match, `"m.dc":"x"`)
	}
	var stages []string
	if len(match) > 0 {
		stages = append(stages, `{"$match":{`+strings.Join(match, ",")+`}}`)
	}
	eligible = true
	keys := []string{`null`, `"$m.host"`, `"$m"`, `{"$ifNull":["$m.host",null]}`, `{"k1":{"$ifNull":["$m.host",null]}}`,
		`{"h":{"$ifNull":["$m.host","$m.dc","none"]},"c":"x"}`}
	key := keys[rnd.IntN(len(keys))]
	if rnd.IntN(10) == 0 {
		key, eligible = `{"$ifNull":[{"$dateTrunc":{"date":"$t","unit":"hour"}},null]}`, false
	}
	accs := []string{`"ft":{"$first":"$t"}`, `"mt":{"$max":"$t"}`, `"fv":{"$first":"$v"}`, `"fi":{"$first":"$i"}`,
		`"fs":{"$first":"$s"}`, `"fd":{"$first":"$m.dc"}`, `"fb":{"$first":"$b"}`, `"fm":{"$first":"$m"}`}
	group := `"_id":` + key
	for i, k := range rnd.Perm(len(accs))[:1+rnd.IntN(4)] {
		group += "," + accs[k]
		if i == 0 && rnd.IntN(8) == 0 {
			group += "," + []string{`"nt":{"$min":"$t"}`, `"mv":{"$max":"$v"}`, `"lv":{"$last":"$v"}`}[rnd.IntN(3)]
			eligible = false
		}
	}
	stages = append(stages, `{"$sort":{"t":-1}}`, `{"$group":{`+group+`}}`)
	if rnd.IntN(2) == 0 {
		stages = append(stages, `{"$sort":{"_id":1}}`)
	}
	return `[` + strings.Join(stages, ",") + `]`, eligible
}

// TestTSLastpointDifferential runs random lastpoint pipelines through the
// rewrite and through the row plan on the data of TestTSBlockDifferential:
// late rows into sealed windows, duplicate times, delete markers sealed
// and unsealed, and head rows left unsealed.
func TestTSLastpointDifferential(t *testing.T) {
	e := newTSEnv(t)
	rnd := rand.New(rand.NewPCG(29, 31))
	coll, span := diffData(t, e, rnd)
	run := func(stage string, n int) {
		rewritten := 0
		for i := range n {
			p, eligible := genLastpoint(rnd, span)
			want := e.mustAgg(coll, p, rowsPlain)
			plan, got, err := e.aggregate(coll, p, Options{Mode: Analytic})
			if err != nil {
				t.Fatalf("%s %d %s: %v", stage, i, p, err)
			}
			if lp := slices.Contains(plan.Stages, "$group (lastpoint)"); lp != eligible {
				t.Fatalf("%s %d %s: lastpoint rewrite %v, want %v (stages %v)", stage, i, p, lp, eligible, plan.Stages)
			} else if lp {
				rewritten++
			}
			sameDocs(t, fmt.Sprintf("%s %d %s", stage, i, p), got, want)
			sameDocs(t, fmt.Sprintf("%s %d %s (no headers)", stage, i, p), e.mustAgg(coll, p, noHeaders), want)
			sameDocs(t, fmt.Sprintf("%s %d %s (OLTP)", stage, i, p), e.mustAgg(coll, p, Options{}), want)
		}
		if rewritten < n/2 {
			t.Errorf("%s: %d of %d pipelines took the rewrite", stage, rewritten, n)
		}
	}
	run("unsealed", 150)
	e.seal(coll)
	run("sealed", 60)
}

func TestTSBlockDifferentialRedis(t *testing.T) {
	e := newTSEnv(t)
	if err := e.cfg.Set("nildb.ts-scan-io-low", "no"); err != nil {
		t.Fatal(err)
	}
	rnd := rand.New(rand.NewPCG(5, 23))
	const span = 2 * 86_400_000
	for k := range 6 {
		e.redisKey(fmt.Sprintf("k%d", k), tsstore.Attrs{Dup: tsstore.DupLast, Labels: []tsstore.Label{
			{Name: []byte("region"), Value: []byte([]string{"eu", "us"}[k%2])}, {Name: []byte("n"), Value: []byte(fmt.Sprint(k))}}})
	}
	coll := e.redis().Coll
	addSome := func(n int) {
		for k := range 6 {
			var ss [][2]float64
			for range n {
				ts := tsBase + rnd.Int64N(span)
				ss = append(ss, [2]float64{float64(ts), float64(rnd.IntN(1000)) / 4})
			}
			e.add(fmt.Sprintf("k%d", k), ss...)
		}
	}
	del := func() {
		k := fmt.Sprintf("k%d", rnd.IntN(6))
		from := tsBase + rnd.Int64N(span)
		c := e.redis()
		e.run(e.keyLocks(c, k), func(w *tsstore.WriteCtx) error {
			ent, _, err := c.Key(w.Reader, 0, []byte(k), w.Now.UnixMilli())
			if err != nil {
				return err
			}
			_, err = c.DeleteRange(w, ent, from, from+rnd.Int64N(6*3_600_000))
			return err
		})
	}
	addSome(150)
	e.seal(coll)
	addSome(100) // late rows and superseding duplicates
	del()
	e.seal(coll)
	addSome(80)
	del()
	pipelines := []string{
		`[{"$group":{"_id":"$meta.__key","n":{"$sum":1},"s":{"$sum":"$value"},"mx":{"$max":"$value"},"f":{"$first":"$value"},"l":{"$last":"$time"}}}]`,
		`[{"$match":{"meta.region":"eu"}},{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"hour"}},"a":{"$avg":"$value"},"mn":{"$min":"$value"}}}]`,
		`[{"$match":{"value":{"$gt":100}}},{"$group":{"_id":{"k":"$meta.__key","d":{"$dateTrunc":{"date":"$time","unit":"day"}}},"c":{"$count":{}}}}]`,
		`[{"$count":"n"}]`,
		`[{"$match":{"meta.__key":{"$in":["k1","k4"]},"time":{"$gte":` + dateJSON(tsBase+span/4) + `}}},{"$count":"n"}]`,
		`[{"$sort":{"time":-1}},{"$group":{"_id":"$meta.region","v":{"$first":"$value"},"k":{"$first":"$meta.__key"}}}]`,
		`[{"$sort":{"time":-1}},{"$group":{"_id":"$meta.__key","v":{"$first":"$value"},"t":{"$first":"$time"}}}]`,
		`[{"$match":{"meta.n":"3"}},{"$project":{"value":1}}]`,
		// SQL's $ifNull keys and MAX(time) with a bare column.
		`[{"$sort":{"time":-1}},{"$group":{"_id":{"k1":{"$ifNull":["$meta.region",null]}},"_2":{"$max":"$time"},"_b1":{"$first":"$value"}}},{"$sort":{"_id.k1":1}}]`,
		`[{"$sort":{"time":-1}},{"$group":{"_id":{"$ifNull":["$meta.nolabel","$meta.__key"]},"t":{"$max":"$time"},"v":{"$first":"$value"}}}]`,
		`[{"$group":{"_id":{"k1":{"$dateTrunc":{"date":"$time","unit":"hour"}},"k2":{"$ifNull":["$meta.region",null]}},"a":{"$avg":"$value"},"n":{"$sum":1}}}]`,
	}
	for round := range 2 {
		for _, p := range pipelines {
			want := e.mustAgg(coll, p, rowsPlain)
			for _, o := range []Options{{Mode: Analytic, Workers: 1}, {Mode: Analytic, Workers: 4}, noHeaders, {}} {
				sameDocs(t, fmt.Sprintf("round %d %s %+v", round, p, o.disable), e.mustAgg(coll, p, o), want)
			}
		}
		e.seal(coll)
	}
}

// TestTSRowsMatchSeries holds the scan's merge of parts, unsealed rows,
// markers and supersession to tsstore's own: per entity, the rows of
// DOC.FIND equal what View.Series reads, in the same order.
func TestTSRowsMatchSeries(t *testing.T) {
	e := newTSEnv(t)
	rnd := rand.New(rand.NewPCG(3, 9))
	coll, _ := diffData(t, e, rnd)
	c, err := e.ts.Collection(coll)
	if err != nil {
		t.Fatal(err)
	}
	check := func(stage string, cl *catalog.Collection, c *tsstore.Collection, filter bson.Raw) {
		t.Helper()
		got := map[uint64][]string{}
		for _, r := range e.rows(cl, Find{Filter: filter}, Options{}) {
			ver := binary.BigEndian.Uint64(r.ID)
			got[ver] = append(got[ver], ejsonOf(r.Doc))
		}
		v, err := c.NewView(nil, tsstore.ReadOpts{})
		if err != nil {
			t.Fatal(err)
		}
		defer v.Close()
		ents, err := v.Entities()
		if err != nil {
			t.Fatal(err)
		}
		up := &unpacker{timeField: c.Opts.TimeField, metaField: c.Opts.MetaField, dict: c.Fields(), names: map[uint32]string{}, redis: c.Opts.Kind == catalog.TSRedis}
		total := 0
		for _, ent := range ents {
			te := &tsEnt{e: ent, ver: ent.Version, meta: ent.Meta}
			if up.redis {
				vals, _ := e.st.MultiGet(store.CFMeta, [][]byte{layout.VersionKey(nil, ent.Version)})
				ve, _ := layout.DecodeVersionEntry(vals[0])
				te.meta = redisMeta(ve.Key, ent.Attributes())
			}
			var want []string
			err := v.Series(ent, tsMinTime, tsMaxTime, false, nil, nil, func(h *tscodec.Header, b *tscodec.Block) error {
				u := &tsUnit{ent: te, blk: b}
				for r := range b.N {
					want = append(want, ejsonOf(up.row(u, r).Doc))
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			total += len(want)
			if !slices.Equal(got[ent.Version], want) {
				t.Fatalf("%s: entity %d: %d rows, Series %d\nfirst got  %v\nfirst want %v", stage, ent.Version,
					len(got[ent.Version]), len(want), head(got[ent.Version]), head(want))
			}
		}
		if total == 0 {
			t.Fatalf("%s: no rows", stage)
		}
	}
	check("collection", coll, c, nil)
	e.seal(coll)
	check("collection sealed", coll, c, nil)

	for k := range 4 {
		e.redisKey(fmt.Sprintf("r%d", k), tsstore.Attrs{Dup: tsstore.DupLast})
		var ss [][2]float64
		for range 300 {
			ss = append(ss, [2]float64{float64(tsBase + rnd.Int64N(86_400_000)), float64(rnd.IntN(50))})
		}
		e.add(fmt.Sprintf("r%d", k), ss[:200]...)
	}
	rc := e.redis()
	e.seal(rc.Coll)
	for k := range 4 {
		var ss [][2]float64
		for range 100 {
			ss = append(ss, [2]float64{float64(tsBase + rnd.Int64N(86_400_000)), float64(rnd.IntN(50))})
		}
		e.add(fmt.Sprintf("r%d", k), ss...)
	}
	check("redis", rc.Coll, rc, nil)
}
