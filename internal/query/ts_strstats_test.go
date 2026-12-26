package query

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/keyenc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// String summaries in chunk headers (B3, ts-performance-phase2.md 3.5):
// parts pruned by them, parts every row of which passes a string filter
// taken as unfiltered, and $first, $last, $min and $max of a string field
// answered from them. Every answer is compared with the row plan with the
// summaries ignored.

// strPlain runs a pipeline on unpacked rows with string summaries
// ignored: the reference for every test here.
var strPlain = Options{disable: rewriteTSBlock | rewriteTSHeaders | rewriteTSLastpoint | rewriteTSStrStats}

// strOff is the block executor with string summaries ignored.
var strOff = Options{Mode: Analytic, disable: rewriteTSStrStats}

const strHosts, strHours, strRows = 3, 7, 60

var strLong = strings.Repeat("x", 70)

// strValue returns field s of row i of host h in hour w, and false when
// the row lacks it. Each hour gives a part another summary: one value; two
// values; six values, so only the range; a short minimum and long values
// whose maximum is cut; one value with half the rows missing; no column;
// strings mixed with numbers (KindBSON).
func strValue(h, w, i int) (any, bool) {
	switch w {
	case 0:
		return "cpu", true
	case 1:
		return []string{"a", "b"}[i%2], true
	case 2:
		return fmt.Sprintf("v%d", h+i%6), true
	case 3:
		if i%4 == 0 {
			return "a", true
		}
		return strLong + fmt.Sprint(i%3), true
	case 4:
		return "cpu", i%2 == 0
	case 5:
		return nil, false
	}
	if i%5 == 0 {
		return int32(i), true
	}
	return "w", true
}

// strData loads strHosts hosts × strHours sealed hourly windows.
func strData(t *testing.T, e *tsEnv, ns string) *catalog.Collection {
	t.Helper()
	coll, c := e.coll(ns, catalog.TimeSeriesOptions{TimeField: "t", MetaField: "tags"})
	var docs []bson.Raw
	for w := range strHours {
		for h := range strHosts {
			for i := range strRows {
				d := bson.D{{Key: "t", Value: bson.DateTime(tsBase + int64(w)*3_600_000 + int64(i)*60_000)},
					{Key: "tags", Value: bson.D{{Key: "host", Value: fmt.Sprintf("h%d", h)}}},
					{Key: "m", Value: "cpu"}, {Key: "v", Value: int64(w*100 + i)}}
				if v, ok := strValue(h, w, i); ok {
					d = append(d, bson.E{Key: "s", Value: v})
				}
				docs = append(docs, mkTS(t, d))
			}
		}
	}
	e.insert(c, docs...)
	e.seal(coll)
	return coll
}

// decoded runs p and returns its results and the parts it decoded and
// answered from headers.
func (e *tsEnv) decoded(coll *catalog.Collection, p string, o Options) ([]bson.Raw, int64, int64) {
	e.t.Helper()
	var st Stats
	o.Stats = &st
	got := e.mustAgg(coll, p, o)
	return got, st.ChunksDecoded.Load(), st.ChunksFromHeaders.Load()
}

func TestTSStrStatsFilters(t *testing.T) {
	e := newTSEnv(t)
	coll := strData(t, e, "db.strs")
	filters := []string{
		`{"s":"cpu"}`, `{"s":"zzz"}`, `{"s":"a"}`, `{"s":{"$ne":"cpu"}}`, `{"s":{"$ne":"w"}}`,
		`{"s":{"$in":["a","v3"]}}`, `{"s":{"$in":["zz","b"]}}`, `{"s":{"$nin":["a","b"]}}`, `{"s":{"$nin":["cpu","w"]}}`,
		`{"s":{"$gt":"v2"}}`, `{"s":{"$gte":"b"}}`, `{"s":{"$lt":"b"}}`, `{"s":{"$lte":"v1"}}`, `{"s":{"$gt":"a","$lt":"x"}}`,
		`{"s":"` + strLong + `1"}`, `{"s":{"$gt":"` + strLong + `"}}`, `{"s":{"$lt":"` + strLong + `"}}`,
		`{"s":{"$ne":5}}`, `{"s":5}`, `{"s":{"$nin":[5,"cpu"]}}`, `{"s":{"$in":[5,"w"]}}`,
		`{"m":"cpu"}`, `{"m":{"$in":["cpu","mem"]}}`, `{"m":{"$nin":["mem"]}}`, `{"m":{"$ne":"cpu"}}`, `{"m":"cpu","v":{"$gt":250}}`,
		`{"m":"cpu","s":{"$gte":"v"}}`, `{"zz":{"$nin":["a"]}}`, `{"zz":{"$ne":1}}`, `{"zz":{"$in":[1]}}`, `{"v":{"$nin":[1,2,3,101]}}`,
	}
	pipelines := []string{
		`[{"$match":%s},{"$group":{"_id":{"h":"$tags.host","d":{"$dateTrunc":{"date":"$t","unit":"hour"}}},"c":{"$count":{}},"sv":{"$sum":"$v"},` +
			`"mn":{"$min":"$s"},"mx":{"$max":"$s"},"f":{"$first":"$s"},"l":{"$last":"$s"},"fm":{"$first":"$m"}}},{"$sort":{"_id":1}}]`,
		`[{"$match":%s},{"$count":"n"}]`,
		`[{"$match":%s},{"$sort":{"t":1,"tags.host":1}},{"$project":{"_id":0,"t":1,"s":1,"v":1}}]`,
	}
	for _, f := range filters {
		for _, pp := range pipelines {
			p := fmt.Sprintf(pp, f)
			want := e.mustAgg(coll, p, strPlain)
			sameDocs(t, p, e.mustAgg(coll, p, Options{Mode: Analytic}), want)
			sameDocs(t, p+" (OLTP)", e.mustAgg(coll, p, Options{}), want)
			sameDocs(t, p+" (summaries ignored)", e.mustAgg(coll, p, strOff), want)
			sameDocs(t, p+" (no headers)", e.mustAgg(coll, p, noHeaders), want)
			sameDocs(t, p+" (rows)", e.mustAgg(coll, p, rowsPlain), want)
		}
		n, err := e.q.Count(coll, ej(t, f), Options{Mode: Analytic})
		if err != nil {
			t.Fatal(err)
		}
		want, err := e.q.Count(coll, ej(t, f), strPlain)
		if err != nil || n != want {
			t.Errorf("Count %s = %d, want %d (%v)", f, n, want, err)
		}
	}
}

// TestTSStrStatsWork counts the parts each use of the summaries saves:
// pruned parts are not decoded, parts every row of which passes the
// filter come from their headers, and string $min, $max, $first and $last
// come from the header where the summary allows.
func TestTSStrStatsWork(t *testing.T) {
	e := newTSEnv(t)
	coll := strData(t, e, "db.strwork")
	cr := &chunkCounter{Reader: e.st}
	group := `{"$group":{"_id":{"h":"$tags.host","d":{"$dateTrunc":{"date":"$t","unit":"hour"}}},%s}}`
	cases := []struct {
		name, p      string
		on, off      int // parts decoded per host, summaries used and ignored
		fromHeaders  int // parts per host from headers with summaries used
		bodiesOnRows int // bodies the row plan reads per host, summaries used
	}{
		// Pruned: exact lists, the range of hour 2, and the one value of
		// hour 4 rule "zzz" out; hour 3's cut maximum and hour 6's mixed
		// column do not; hour 5 has no s, which fails $eq.
		{"prune", `[{"$match":{"s":"zzz"}},` + fmt.Sprintf(group, `"c":{"$count":{}}`) + `]`, 2, 6, 0, 2},
		// m is "cpu" in every row: every part is unfiltered.
		{"unfiltered", `[{"$match":{"m":"cpu"}},` + fmt.Sprintf(group, `"c":{"$count":{}},"a":{"$avg":"$v"},"f":{"$first":"$m"}`) + `]`, 0, strHours, strHours, strHours},
		// $min and $max need an uncut bound: hour 3's maximum is cut and
		// hour 6 is KindBSON. Hour 5 lacks the column, which needs no
		// summary.
		{"min max", `[` + fmt.Sprintf(group, `"mn":{"$min":"$s"},"mx":{"$max":"$s"}`) + `]`, 2, 6, 5, strHours},
		// $first and $last need one value in every row: hours 0 and 5.
		{"first last", `[` + fmt.Sprintf(group, `"f":{"$first":"$s"},"l":{"$last":"$s"}`) + `]`, 5, 6, 2, strHours},
	}
	for _, tc := range cases {
		want := e.mustAgg(coll, tc.p, strPlain)
		got, dec, hdr := e.decoded(coll, tc.p, Options{Mode: Analytic})
		sameDocs(t, tc.name, got, want)
		if dec != int64(tc.on*strHosts) || hdr != int64(tc.fromHeaders*strHosts) {
			t.Errorf("%s: %d parts decoded, %d from headers; want %d and %d", tc.name, dec, hdr, tc.on*strHosts, tc.fromHeaders*strHosts)
		}
		got, dec, _ = e.decoded(coll, tc.p, strOff)
		sameDocs(t, tc.name+" (summaries ignored)", got, want)
		if dec != int64(tc.off*strHosts) {
			t.Errorf("%s, summaries ignored: %d parts decoded, want %d", tc.name, dec, tc.off*strHosts)
		}
		cr.reset()
		sameDocs(t, tc.name+" (rows)", e.mustAgg(coll, tc.p, Options{Mode: Analytic, Reader: cr, disable: rewriteTSBlock}), want)
		if b := cr.bodies.Load(); b != int64(tc.bodiesOnRows*strHosts) {
			t.Errorf("%s, row plan: %d bodies read, want %d", tc.name, b, tc.bodiesOnRows*strHosts)
		}
	}
	// EXPLAIN cannot know what the summaries will show, so a filtered
	// plan stays on the block executor.
	plan, _, err := e.aggregate(coll, cases[1].p, Options{Mode: Analytic})
	if err != nil || plan.Executor != "block" {
		t.Errorf("executor %q (%v)", plan.Executor, err)
	}
}

// TestTSStrStatsPhase1Parts: parts sealed before phase 2 carry no
// summary. Queries over them decode, and give the same answers.
func TestTSStrStatsPhase1Parts(t *testing.T) {
	e := newTSEnv(t)
	coll := strData(t, e, "db.strold")
	// Rewrite hour 0's headers as phase 1 wrote them.
	lo := append(binary.BigEndian.AppendUint32(nil, coll.ID), layout.TSChunk)
	it := e.st.Iter(store.CFTS, lo, keyenc.Next(lo), store.IterOpts{})
	txn := e.st.Begin()
	var h tscodec.Header
	n := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, kind, _, w, _, ok := layout.SplitTSChunkKey(it.Key())
		if !ok || kind != layout.ChunkHeader || w != tsBase {
			continue
		}
		if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
			t.Fatal(err)
		}
		if h.Flags&tscodec.FlagStrStats == 0 {
			t.Fatal("a sealed part with string columns has no FlagStrStats")
		}
		h.Flags &^= tscodec.FlagStrStats
		txn.Put(store.CFTS, slices.Clone(it.Key()), h.Append(nil))
		n++
	}
	it.Close()
	if err := txn.Commit(); err != nil || n != strHosts {
		t.Fatalf("rewrote %d headers: %v", n, err)
	}
	for _, tc := range []struct {
		p       string
		decoded int
	}{
		{`[{"$match":{"m":"cpu"}},{"$group":{"_id":"$tags.host","c":{"$count":{}}}}]`, 1},
		{`[{"$group":{"_id":"$tags.host","mn":{"$min":"$s"},"mx":{"$max":"$s"}}}]`, 3},
		{`[{"$match":{"s":"zzz"}},{"$count":"n"}]`, 3},
	} {
		got, dec, _ := e.decoded(coll, tc.p, Options{Mode: Analytic})
		sameDocs(t, tc.p, got, e.mustAgg(coll, tc.p, strPlain))
		if dec != int64(tc.decoded*strHosts) {
			t.Errorf("%s: %d parts decoded, want %d", tc.p, dec, tc.decoded*strHosts)
		}
	}
}

// TestTSStrStatsLastpoint: the lastpoint rewrite takes $first of a string
// field whose summary holds one value from the header of the part
// View.NewestParts found, so tsbench's doc lastpoint reads no body.
func TestTSStrStatsLastpoint(t *testing.T) {
	e := newTSEnv(t)
	coll := strData(t, e, "db.strlp")
	cr := &chunkCounter{Reader: e.st}
	for _, tc := range []struct {
		p      string
		bodies int64 // per host, summaries used
	}{
		{`[{"$sort":{"t":-1}},{"$group":{"_id":{"host":"$tags.host"},"t":{"$first":"$t"},"v":{"$first":"$v"},"m":{"$first":"$m"}}},{"$sort":{"_id.host":1}}]`, 0},
		// Hour 6's s mixes strings and numbers.
		{`[{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","m":{"$first":"$m"},"s":{"$first":"$s"}}},{"$sort":{"_id":1}}]`, 1},
		{`[{"$match":{"t":{"$lt":` + dateJSON(tsBase+5*3_600_000) + `}}},{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","s":{"$first":"$s"},"t":{"$max":"$t"}}},{"$sort":{"_id":1}}]`, 1},
		{`[{"$match":{"t":{"$lt":` + dateJSON(tsBase+1*3_600_000) + `}}},{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","s":{"$first":"$s"},"t":{"$max":"$t"}}},{"$sort":{"_id":1}}]`, 0},
	} {
		want := e.mustAgg(coll, tc.p, strPlain)
		for _, o := range []struct {
			name   string
			o      Options
			bodies int64
		}{
			{"used", Options{Mode: Analytic, Reader: cr}, tc.bodies},
			{"ignored", Options{Mode: Analytic, Reader: cr, disable: rewriteTSStrStats}, 1},
		} {
			cr.reset()
			plan, got, err := e.aggregate(coll, tc.p, o.o)
			if err != nil {
				t.Fatalf("%s: %v", tc.p, err)
			}
			if !slices.Contains(plan.Stages, "$group (lastpoint)") {
				t.Fatalf("%s: stages %v", tc.p, plan.Stages)
			}
			sameDocs(t, tc.p+" "+o.name, got, want)
			if b := cr.bodies.Load(); b != o.bodies*strHosts {
				t.Errorf("%s, summaries %s: %d bodies, want %d", tc.p, o.name, b, o.bodies*strHosts)
			}
		}
	}
}
