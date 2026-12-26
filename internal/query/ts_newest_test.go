package query

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The lastpoint rewrite reads each entity's newest window through
// View.NewestParts (ts-performance-phase2.md 3.2 and 4.3) instead of
// walking every header of the range.

// chunkCounter counts the chunk header keys the iterators of the ts
// family stop on and the chunk bodies Get reads.
type chunkCounter struct {
	store.Reader
	headers, bodies atomic.Int64
}

func (r *chunkCounter) Iter(cf store.CF, lo, hi []byte, o store.IterOpts) store.Iterator {
	it := r.Reader.Iter(cf, lo, hi, o)
	if cf != store.CFTS {
		return it
	}
	return &chunkCountIter{Iterator: it, r: r}
}

func (r *chunkCounter) Get(cf store.CF, key []byte) ([]byte, bool, error) {
	if cf == store.CFTS {
		if _, _, kind, _, _, _, ok := layout.SplitTSChunkKey(key); ok && kind == layout.ChunkBody {
			r.bodies.Add(1)
		}
	}
	return r.Reader.Get(cf, key)
}

func (r *chunkCounter) reset() { r.headers.Store(0); r.bodies.Store(0) }

type chunkCountIter struct {
	store.Iterator
	r *chunkCounter
}

func (it *chunkCountIter) note() {
	if it.Valid() {
		if _, _, kind, _, _, _, ok := layout.SplitTSChunkKey(it.Key()); ok && kind == layout.ChunkHeader {
			it.r.headers.Add(1)
		}
	}
}

func (it *chunkCountIter) Seek(k []byte)        { it.Iterator.Seek(k); it.note() }
func (it *chunkCountIter) SeekForPrev(k []byte) { it.Iterator.SeekForPrev(k); it.note() }
func (it *chunkCountIter) SeekToFirst()         { it.Iterator.SeekToFirst(); it.note() }
func (it *chunkCountIter) SeekToLast()          { it.Iterator.SeekToLast(); it.note() }
func (it *chunkCountIter) Next()                { it.Iterator.Next(); it.note() }
func (it *chunkCountIter) Prev()                { it.Iterator.Prev(); it.note() }

// TestTSLastpointNewestPartsWork counts what the rewrite reads: a header
// key per host and one per partition, whether the hosts have 4 windows or
// 48, and a body per host only when a $first needs the newest part's
// rows. The phase 1 walk read every header of the range, 384 for the
// dense collection.
func TestTSLastpointNewestPartsWork(t *testing.T) {
	e := newTSEnv(t)
	const hosts, partitions = 8, 2
	load := func(ns string, hours []int) *catalog.Collection {
		coll, c := e.coll(ns, sensorOpts())
		var docs []bson.Raw
		for _, h := range hours {
			for i := range 10 {
				for k := range hosts {
					docs = append(docs, mkTS(t, bson.D{{Key: "t", Value: bson.DateTime(tsBase + int64(h)*3_600_000 + int64(i)*60_000 + int64(k))},
						{Key: "tags", Value: bson.D{{Key: "host", Value: fmt.Sprintf("h%d", k)}}},
						{Key: "v", Value: float64(h*1000 + i*10 + k)}, {Key: "s", Value: fmt.Sprintf("s%d-%d", h, i)}}))
				}
			}
		}
		e.insert(c, docs...)
		e.seal(coll)
		return coll
	}
	var every []int
	for h := range 24 * partitions {
		every = append(every, h)
	}
	sparse := load("db.np.sparse", []int{0, 23, 24, 47})
	dense := load("db.np.dense", every)
	cr := &chunkCounter{Reader: e.st}
	o := Options{Mode: Analytic, Reader: cr}
	measure := func(coll *catalog.Collection, p string) (headers, bodies int64) {
		t.Helper()
		cr.reset()
		plan, got, err := e.aggregate(coll, p, o)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if !slices.Contains(plan.Stages, "$group (lastpoint)") {
			t.Fatalf("%s: stages %v", p, plan.Stages)
		}
		if len(got) != hosts {
			t.Fatalf("%s: %d groups, want %d", p, len(got), hosts)
		}
		sameDocs(t, p, got, e.mustAgg(coll, p, rowsPlain))
		return cr.headers.Load(), cr.bodies.Load()
	}
	for _, tc := range []struct {
		pipeline string
		bodies   int64
	}{
		{`[{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","t":{"$first":"$t"},"v":{"$first":"$v"}}}]`, 0},
		{sqlLastpointOn("tags.host", "v"), 0},
		{`[{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","t":{"$max":"$t"},"s":{"$first":"$s"}}}]`, hosts},
	} {
		hs, bs := measure(sparse, tc.pipeline)
		hd, bd := measure(dense, tc.pipeline)
		t.Logf("%s: header keys %d (4 windows per host) and %d (48), bodies %d and %d", tc.pipeline, hs, hd, bs, bd)
		if hd != hs || hd > hosts+partitions {
			t.Errorf("%s: %d header keys over 4 windows per host, %d over 48; want at most %d, the same for both",
				tc.pipeline, hs, hd, hosts+partitions)
		}
		if bs != tc.bodies || bd != tc.bodies {
			t.Errorf("%s: %d and %d bodies read, want %d", tc.pipeline, bs, bd, tc.bodies)
		}
	}
}

// sqlLastpointOn is sqlfront's translation of SELECT <key>, MAX(t), <field>
// ... GROUP BY <key> ORDER BY <key>.
func sqlLastpointOn(key, field string) string {
	return `[{"$sort":{"t":-1}},{"$group":{"_id":{"k1":{"$ifNull":["$` + key + `",null]}},"_2":{"$max":"$t"},"_b1":{"$first":"$` + field + `"}}},` +
		`{"$project":{"_id":0,"_1":"$_id.k1","_2":1,"_3":"$_b1"}},{"$sort":{"_1":1}}]`
}

// TestTSLastpointNewestEdges compares the rewrite with the row plan where
// the newest window's parts are not the answer on their own: an unsealed
// marker over all of it or part of it, markers over several windows,
// unsealed rows in a newer window, late rows into a sealed window,
// several parts in one window, duplicate times, a host with head rows
// only, and time bounds that cut the newest part or skip a host's data.
func TestTSLastpointNewestEdges(t *testing.T) {
	e := newTSEnv(t)
	coll, c := e.coll("db.np.edges", sensorOpts())
	const hourMS = 3_600_000
	at := func(h int, ms int64) int64 { return tsBase + int64(h)*hourMS + ms }
	row := func(host string, ts int64, v float64) bson.Raw {
		d := bson.D{{Key: "t", Value: bson.DateTime(ts)}, {Key: "tags", Value: bson.D{{Key: "host", Value: host}}}, {Key: "v", Value: v}}
		if int64(v)%3 == 0 {
			d = append(d, bson.E{Key: "s", Value: fmt.Sprintf("s%d", int64(v))})
		}
		return mkTS(t, d)
	}
	hours := func(host string, from, to int) []bson.Raw {
		var docs []bson.Raw
		for h := from; h <= to; h++ {
			for i := range 12 {
				docs = append(docs, row(host, at(h, int64(i)*300_000+int64(len(host))), float64(h*100+i)))
			}
		}
		return docs
	}
	var sealed []bson.Raw
	for _, host := range []string{"plain", "marked", "partial", "late", "dup", "spread"} {
		sealed = append(sealed, hours(host, 0, 5)...)
	}
	sealed = append(sealed, hours("plain", 6, 29)...)         // into the second partition
	sealed = append(sealed, hours("wiped", 3, 5)...)          // every row will be hidden
	sealed = append(sealed, hours("newer", 0, 2)...)          // unsealed rows come in hour 7
	sealed = append(sealed, hours("old", 0, 1)...)            // an older newest window
	sealed = append(sealed, hours("spread", 24, 25)...)       // a marker over its whole second day
	sealed = append(sealed, row("dup", at(5, 3_590_000), -1)) // two rows at its last time
	sealed = append(sealed, row("dup", at(5, 3_590_000), -2))
	for i := range 6000 { // more rows than one part holds
		sealed = append(sealed, row("big", at(5, int64(i)*500), float64(10_000+i)))
	}
	sealed = append(sealed, hours("big", 0, 4)...)
	e.insert(c, sealed...)
	e.seal(coll)

	e.insert(c, hours("newer", 7, 7)...)
	e.insert(c, hours("headonly", 1, 1)...)
	e.insert(c, row("late", at(5, 3_000_000), 7777), row("late", at(5, 55*60_000+4), 8888), row("late", at(2, 1), 9999))
	e.deleteMeta(c, "tags", "marked", at(5, 0), at(6, -1))
	e.deleteMeta(c, "tags", "partial", at(5, 40*60_000), at(6, -1))
	e.deleteMeta(c, "tags", "wiped", at(3, 0), at(6, -1))
	e.deleteMeta(c, "tags", "spread", at(24, 0), at(26, -1))
	e.deleteMeta(c, "tags", "big", at(5, 2000*500), at(6, -1))

	pipelines := []string{
		`[{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","t":{"$first":"$t"},"v":{"$first":"$v"},"s":{"$first":"$s"}}},{"$sort":{"_id":1}}]`,
		sqlLastpointOn("tags.host", "v"),
		sqlLastpointOn("tags.host", "s"),
		`[{"$sort":{"t":-1}},{"$group":{"_id":null,"t":{"$max":"$t"},"v":{"$first":"$v"},"h":{"$first":"$tags.host"}}}]`,
	}
	bounds := []string{
		`{"t":{"$lt":` + dateJSON(at(5, 30*60_000)) + `}}`, // cuts the newest parts of hour 5
		`{"t":{"$lt":` + dateJSON(at(5, 0)) + `}}`,
		`{"t":{"$gte":` + dateJSON(at(5, 0)) + `}}`, // leaves out the hosts that end before hour 5
		`{"t":{"$gte":` + dateJSON(at(1, 0)) + `,"$lt":` + dateJSON(at(2, 0)) + `}}`,
		`{"t":{"$gte":` + dateJSON(at(5, 50*60_000)) + `,"$lte":` + dateJSON(at(5, 55*60_000+4)) + `}}`,
		`{"tags.host":{"$in":["marked","wiped","big"]}}`,
	}
	for _, b := range bounds {
		pipelines = append(pipelines, `[{"$match":`+b+`},{"$sort":{"t":-1}},{"$group":{"_id":{"k1":{"$ifNull":["$tags.host",null]}},"_2":{"$max":"$t"},"v":{"$first":"$v"},"s":{"$first":"$s"}}},{"$sort":{"_id.k1":1}}]`)
	}
	check := func(stage string) {
		t.Helper()
		for _, p := range pipelines {
			plan, got, err := e.aggregate(coll, p, Options{Mode: Analytic})
			if err != nil {
				t.Fatalf("%s %s: %v", stage, p, err)
			}
			if !slices.Contains(plan.Stages, "$group (lastpoint)") {
				t.Errorf("%s %s: stages %v", stage, p, plan.Stages)
			}
			want := e.mustAgg(coll, p, rowsPlain)
			sameDocs(t, stage+" "+p, got, want)
			sameDocs(t, stage+" "+p+" (no headers)", e.mustAgg(coll, p, noHeaders), want)
			sameDocs(t, stage+" "+p+" (OLTP)", e.mustAgg(coll, p, Options{}), want)
		}
	}
	check("unsealed")
	// The answer the first pipeline must give for the hosts the markers
	// and late rows touch, so the comparison above is not between two
	// equal wrong answers.
	got := map[string]int64{}
	for _, d := range e.mustAgg(coll, pipelines[0], Options{Mode: Analytic}) {
		got[d.Lookup("_id").StringValue()] = d.Lookup("t").Time().UnixMilli()
	}
	for host, ts := range map[string]int64{
		"marked": at(4, 11*300_000+6), "partial": at(5, 7*300_000+7), "late": at(5, 55*60_000+4),
		"newer": at(7, 11*300_000+5), "headonly": at(1, 11*300_000+8), "old": at(1, 11*300_000+3),
		"spread": at(5, 11*300_000+6), "big": at(5, 1999*500), "plain": at(29, 11*300_000+5),
	} {
		if got[host] != ts {
			t.Errorf("host %s: newest row at %v, want %v", host, time.UnixMilli(got[host]).UTC(), time.UnixMilli(ts).UTC())
		}
	}
	if _, ok := got["wiped"]; ok {
		t.Errorf("host wiped has a group, but a marker hides all its rows")
	}
	e.seal(coll)
	check("sealed")
}

// TestTSLastpointTTL: NewestParts skips parts below the TTL clamp, so a
// host whose rows all expired has no group, and one whose newest window
// straddles the clamp keeps its newest row.
func TestTSLastpointTTL(t *testing.T) {
	e := newTSEnv(t)
	o := sensorOpts()
	o.ExpireAfterSeconds = 2 * 86_400
	coll, c := e.coll("db.np.ttl", o)
	now := e.nowMS()
	var docs []bson.Raw
	for i := range 40 {
		docs = append(docs,
			sensorDoc(t, now-3*86_400_000+int64(i)*60_000, "gone", float64(i)),
			sensorDoc(t, now-3*86_400_000+int64(i)*60_000, "kept", float64(100+i)),
			sensorDoc(t, now-2*86_400_000-20*60_000+int64(i)*60_000, "edge", float64(200+i)),
			sensorDoc(t, now-86_400_000+int64(i)*60_000, "kept", float64(300+i)))
	}
	e.insert(c, docs...)
	e.seal(coll)
	for _, p := range []string{
		`[{"$sort":{"t":-1}},{"$group":{"_id":"$tags.host","t":{"$first":"$t"},"v":{"$first":"$v"}}},{"$sort":{"_id":1}}]`,
		sqlLastpointOn("tags.host", "v"),
	} {
		plan, got, err := e.aggregate(coll, p, Options{Mode: Analytic})
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if !slices.Contains(plan.Stages, "$group (lastpoint)") {
			t.Errorf("%s: stages %v", p, plan.Stages)
		}
		sameDocs(t, p, got, e.mustAgg(coll, p, rowsPlain))
		if len(got) != 2 {
			t.Errorf("%s: %d groups, want 2 (edge and kept): %v", p, len(got), ejsonList(got))
		}
	}
}

// BenchmarkTSLastpoint times tsbench's doc and SQL lastpoint pipelines
// over 400 hosts × 12 sealed hourly windows of the ten TSBS cpu fields,
// 36 rows per host and window: both through the rewrite, and SQL also
// through the row plan, which sorts every row. It reports the chunk
// header keys and bodies each run reads.
func BenchmarkTSLastpoint(b *testing.B) {
	e := newTSEnv(b)
	coll, c := e.coll("db.np.bench", catalog.TimeSeriesOptions{TimeField: "time", MetaField: "tags"})
	const hosts, hours, perHour = 400, 12, 36
	fields := []string{"usage_user", "usage_system", "usage_idle", "usage_nice", "usage_iowait",
		"usage_irq", "usage_softirq", "usage_steal", "usage_guest", "usage_guest_nice"}
	for h := range hours {
		var docs []bson.Raw
		for i := range perHour {
			for k := range hosts {
				d := bson.D{{Key: "time", Value: bson.DateTime(tsBase + int64(h)*3_600_000 + int64(i)*100_000)},
					{Key: "tags", Value: bson.D{{Key: "hostname", Value: fmt.Sprintf("host_%d", k)}}},
					{Key: "measurement", Value: "cpu"}}
				for f, name := range fields {
					d = append(d, bson.E{Key: name, Value: float64((h*perHour + i + 7*k + 13*f) % 100)})
				}
				docs = append(docs, mkTS(b, d))
			}
		}
		e.insert(c, docs...)
	}
	e.seal(coll)
	var first, bare, cols []string
	for j, f := range fields {
		first = append(first, `"`+f+`":{"$first":"$`+f+`"}`)
		bare = append(bare, fmt.Sprintf(`"_b%d":{"$first":"$%s"}`, j+1, f))
		cols = append(cols, fmt.Sprintf(`"_%d":"$_b%d"`, j+3, j+1))
	}
	doc := `[{"$sort":{"time":-1}},{"$group":{"_id":{"hostname":"$tags.hostname"},"time":{"$first":"$time"},` +
		strings.Join(first, ",") + `,"measurement":{"$first":"$measurement"}}},{"$sort":{"_id.hostname":1}}]`
	sql := `[{"$sort":{"time":-1}},{"$group":{"_id":{"k1":{"$ifNull":["$tags.hostname",null]}},"_2":{"$max":"$time"},` +
		strings.Join(bare, ",") + `}},{"$project":{"_id":0,"_1":"$_id.k1","_2":1,` + strings.Join(cols, ",") + `}},{"$sort":{"_1":1}}]`
	cr := &chunkCounter{Reader: e.st}
	for _, bc := range []struct {
		name, pipeline string
		o              Options
	}{
		{"doc", doc, Options{Mode: Analytic, Reader: cr}},
		{"sql", sql, Options{Mode: Analytic, Reader: cr}},
		{"sql-rows", sql, Options{Mode: Analytic, Reader: cr, MaxMem: 1 << 30, disable: rewriteTSLastpoint}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			plan, got, err := e.aggregate(coll, bc.pipeline, bc.o)
			if err != nil {
				b.Fatal(err)
			}
			if lp := slices.Contains(plan.Stages, "$group (lastpoint)"); lp != (bc.o.disable == 0) || len(got) != hosts {
				b.Fatalf("stages %v, %d groups", plan.Stages, len(got))
			}
			cr.reset()
			n := 0
			for b.Loop() {
				if _, _, err := e.aggregate(coll, bc.pipeline, bc.o); err != nil {
					b.Fatal(err)
				}
				n++
			}
			b.ReportMetric(float64(cr.headers.Load())/float64(n), "headers/op")
			b.ReportMetric(float64(cr.bodies.Load())/float64(n), "bodies/op")
		})
	}
}
