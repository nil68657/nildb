package cmddoc_test

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/cmddoc"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/docstore"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/query"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/testutil"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// tsEnv is a server with the DOC.* commands and a time-series store, plus
// the catalog and store handles the tests inspect directly.
type tsEnv struct {
	*testutil.Env
	cat *catalog.Catalog
	ts  *tsstore.Store
}

// spawnTS starts a server whose DOC.* commands have WithTimeSeries. The
// query engine and tsstore close before the store: t.Cleanup runs
// last-in first-out, and Spawn registered its own Stop first.
func spawnTS(t *testing.T, mutate func(*config.Config)) *tsEnv {
	t.Helper()
	te := &tsEnv{}
	var q *query.Engine
	te.Env = testutil.Spawn(t, mutate, func(r *command.Registry, e *testutil.Env) error {
		cat, err := catalog.Open(e.Store)
		if err != nil {
			return err
		}
		ds := docstore.New(e.Store, cat)
		if err := ds.ResumeBuilds(); err != nil {
			return err
		}
		ts, err := tsstore.Open(e.Store, cat, e.Cfg)
		if err != nil {
			return err
		}
		q = query.New(e.Store, e.Cfg)
		cmddoc.Register(r, cat, ds, q, cmddoc.WithTimeSeries(ts))
		te.cat, te.ts = cat, ts
		return nil
	})
	t.Cleanup(func() {
		q.Close()
		if err := te.ts.Close(); err != nil {
			t.Errorf("tsstore close: %v", err)
		}
	})
	return te
}

func (te *tsEnv) coll(t *testing.T, ns string) *catalog.Collection {
	t.Helper()
	coll, ok := te.cat.Resolve(ns)
	if !ok {
		t.Fatalf("%s does not exist", ns)
	}
	return coll
}

// keys counts the ts keys of a coll_id.
func (te *tsEnv) keys(t *testing.T, id uint32) int {
	t.Helper()
	lo, hi := layout.TSCollBounds(id)
	it := te.Store.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	n := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterate ts keys: %v", err)
	}
	return n
}

// rows counts the samples of a collection through a tsstore view, every
// entity, every time.
func (te *tsEnv) rows(t *testing.T, ns string) int64 {
	t.Helper()
	c, err := te.ts.Collection(te.coll(t, ns))
	if err != nil {
		t.Fatal(err)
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
	var n int64
	for _, e := range ents {
		err := v.Series(e, math.MinInt64, math.MaxInt64, false, []uint32{}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
			n += int64(b.N)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return n
}

func date(ms int64) string { return fmt.Sprintf(`{"$date": {"$numberLong": "%d"}}`, ms) }

// hourAgo is the start of the hour before the current one, in ms, so a
// test's samples sit in whole windows a few hours old.
func hourAgo(k int64) int64 {
	h := time.Now().UnixMilli() / 3600000 * 3600000
	return h - k*3600000
}

func TestTSCreateOptions(t *testing.T) {
	e := spawnTS(t, nil)
	c := e.Client(t, 3)
	for _, tc := range []struct {
		args               []any
		meta, gran, expire any
		span, part         int64
	}{
		{[]any{"TIMESERIES", "TIMEFIELD", "t"}, nil, "seconds", nil, 3600, 86400},
		{[]any{"timeseries", "metafield", "m", "Granularity", "MINUTES", "timefield", "t"}, "m", "minutes", nil, 86400, 86400},
		{[]any{"TIMESERIES", "TIMEFIELD", "t", "GRANULARITY", "hours"}, nil, "hours", nil, 2592000, 2592000},
		{[]any{"TIMESERIES", "BUCKETSPAN", "60", "TIMEFIELD", "t"}, nil, nil, nil, 60, 86400},
		{[]any{"TIMESERIES", "TIMEFIELD", "t", "BUCKETSPAN", "172800"}, nil, nil, nil, 172800, 172800},
		{[]any{"TIMESERIES", "TIMEFIELD", "t", "EXPIREAFTERSECONDS", "2592000"}, nil, "seconds", int64(2592000), 3600, 100800},
		{[]any{"TIMESERIES", "TIMEFIELD", "t", "EXPIREAFTERSECONDS", "3600"}, nil, "seconds", int64(3600), 3600, 3600},
	} {
		ns := fmt.Sprintf("o.c%d", len(e.cat.List("o.")))
		if got := do(t, c, append([]any{"DOC.CREATE", ns}, tc.args...)...); got != "OK" {
			t.Fatalf("DOC.CREATE %s %v = %v", ns, tc.args, got)
		}
		ts := field(t, do(t, c, "DOC.STATS", ns), "timeseries")
		for _, f := range []struct {
			name string
			want any
		}{
			{"timeField", "t"}, {"metaField", tc.meta}, {"granularity", tc.gran},
			{"bucketSpanSeconds", tc.span}, {"partitionSeconds", tc.part}, {"expireAfterSeconds", tc.expire},
			{"entities", int64(0)}, {"parts", int64(0)}, {"headRows", int64(0)}, {"watermark", int64(0)},
		} {
			if got := field(t, ts, f.name); got != f.want {
				t.Errorf("%v: %s = %v (%T), want %v", tc.args, f.name, got, got, f.want)
			}
		}
	}
	do(t, c, "DOC.CREATE", "o.plain")
	for _, tc := range []struct {
		args []any
		want string
	}{
		{[]any{"o.e", "TIMESERIES"}, "ERR TIMEFIELD is required for a time-series collection"},
		{[]any{"o.e", "TIMESERIES", "METAFIELD", "m"}, "ERR TIMEFIELD is required for a time-series collection"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "_id"}, "ERR METAFIELD cannot be _id"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "t"}, "ERR METAFIELD cannot be the same as TIMEFIELD"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "a.b"}, "ERR time-series field names cannot contain '.' or start with '$'"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "$t"}, "ERR time-series field names cannot contain '.' or start with '$'"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m.x"}, "ERR time-series field names cannot contain '.' or start with '$'"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "GRANULARITY", "days"}, "ERR GRANULARITY must be seconds, minutes or hours"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "GRANULARITY", ""}, "ERR GRANULARITY must be seconds, minutes or hours"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "GRANULARITY", "seconds", "BUCKETSPAN", "3600"}, "ERR GRANULARITY and BUCKETSPAN cannot both be given"},
		{[]any{"o.e", "TIMESERIES", "BUCKETSPAN", "60", "TIMEFIELD", "t", "GRANULARITY", "minutes"}, "ERR GRANULARITY and BUCKETSPAN cannot both be given"},
		{[]any{"o.e", "TIMESERIES", "GRANULARITY", "days", "BUCKETSPAN", "60", "TIMEFIELD", "t"}, "ERR GRANULARITY must be seconds, minutes or hours"},
		{[]any{"o.e", "TIMESERIES", "GRANULARITY", "seconds", "BUCKETSPAN", "60"}, "ERR TIMEFIELD is required for a time-series collection"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "BUCKETSPAN", "59"}, "ERR BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "BUCKETSPAN", "0"}, "ERR BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "BUCKETSPAN", "1h"}, "ERR BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "BUCKETSPAN", "5000"}, "ERR BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "BUCKETSPAN", "2678400"}, "ERR BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "EXPIREAFTERSECONDS", "0"}, "ERR EXPIREAFTERSECONDS must be a positive integer"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "EXPIREAFTERSECONDS", "-5"}, "ERR EXPIREAFTERSECONDS must be a positive integer"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "EXPIREAFTERSECONDS", "1.5"}, "ERR EXPIREAFTERSECONDS must be a positive integer"},
		{[]any{"o.e", "TIMEFIELD", "t"}, "ERR syntax error"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD"}, "ERR syntax error"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "TIMEFIELD", "u"}, "ERR syntax error"},
		{[]any{"o.e", "TIMESERIES", "TIMEFIELD", "t", "COLOR", "red"}, "ERR syntax error"},
		{[]any{"o.c0", "TIMESERIES", "TIMEFIELD", "t"}, "ERR Collection already exists. NS: o.c0"},
		{[]any{"o.plain", "TIMESERIES", "TIMEFIELD", "t"}, "ERR Collection already exists. NS: o.plain"},
		{[]any{"o.c0"}, "ERR Collection already exists. NS: o.c0"},
		{[]any{"o.__ts", "TIMESERIES", "TIMEFIELD", "t"}, "ERR namespaces ending in .__ts are reserved for TS.* keys"},
		{[]any{"0.__ts"}, "ERR namespaces ending in .__ts are reserved for TS.* keys"},
	} {
		if msg := doErr(t, c, append([]any{"DOC.CREATE"}, tc.args...)...); msg != tc.want {
			t.Errorf("DOC.CREATE %v: %q, want %q", tc.args, msg, tc.want)
		}
	}
	if _, ok := e.cat.Resolve("o.e"); ok {
		t.Error("a refused DOC.CREATE created o.e")
	}
	if ts := e.coll(t, "o.c0").TimeSeries(); ts == nil || ts.Kind != catalog.TSCollection {
		t.Errorf("o.c0 options = %+v", ts)
	}

	// Without WithTimeSeries the server refuses time-series collections,
	// and DOC.CREATE without options is unchanged.
	plain := spawn(t, nil).Client(t, 3)
	if msg := doErr(t, plain, "DOC.CREATE", "o.x", "TIMESERIES", "TIMEFIELD", "t"); msg != "ERR time-series collections are not enabled in this server" {
		t.Errorf("without WithTimeSeries: %q", msg)
	}
	if msg := doErr(t, plain, "DOC.CREATE", "o.x", "TIMEFIELD", "t"); msg != "ERR syntax error" {
		t.Errorf("without WithTimeSeries, no TIMESERIES: %q", msg)
	}
	if got := do(t, plain, "DOC.CREATE", "o.x"); got != "OK" {
		t.Errorf("plain DOC.CREATE = %v", got)
	}
}

// insertReply splits a RESP3 DOC.INSERT reply.
func insertReply(t *testing.T, r any) (int64, []any, [][3]any) {
	t.Helper()
	var errs [][3]any
	for _, we := range field(t, r, "writeErrors").([]any) {
		errs = append(errs, [3]any{field(t, we, "index"), field(t, we, "code"), field(t, we, "errmsg")})
	}
	return field(t, r, "n").(int64), field(t, r, "ids").([]any), errs
}

func TestTSInsert(t *testing.T) {
	e := spawnTS(t, nil)
	c := e.Client(t, 3)
	do(t, c, "DOC.CREATE", "w.m", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m")
	now := time.Now().UnixMilli()
	docs := []any{
		fmt.Sprintf(`{"_id": 7, "t": %s, "m": "a", "v": 1}`, date(now)),
		`{"t": "yesterday", "m": "a", "v": 2}`,
		fmt.Sprintf(`{"t": %s, "m": {"host": "b"}, "v": 3}`, date(now+1)),
		fmt.Sprintf(`{"t": %s, "m": ["a"], "v": 4}`, date(now+2)),
		fmt.Sprintf(`{"t": %s, "m": "a", "$v": 5}`, date(now+3)),
		fmt.Sprintf(`{"t": %s, "m": "a", "a.b": 6}`, date(now+4)),
		`{"m": "a", "v": 7}`,
		fmt.Sprintf(`{"_id": "x", "t": %s, "v": 8}`, date(now+5)),
	}
	timeErr := "'t' must be present and contain a valid BSON UTC datetime value"
	n, ids, errs := insertReply(t, do(t, c, append([]any{"DOC.INSERT", "w.m"}, docs...)...))
	if n != 1 || len(ids) != 1 || ids[0] != `{"$numberInt":"7"}` || len(errs) != 1 || errs[0] != [3]any{int64(1), int64(2), timeErr} {
		t.Errorf("ORDERED yes: n %d, ids %v, writeErrors %v", n, ids, errs)
	}
	n, ids, errs = insertReply(t, do(t, c, append(append([]any{"DOC.INSERT", "w.m"}, docs...), "ORDERED", "no")...))
	wantErrs := [][3]any{
		{int64(1), int64(2), timeErr},
		{int64(3), int64(2), "'m' cannot be an array"},
		{int64(4), int64(2), "Document can't have $ prefixed field names: $v"},
		{int64(5), int64(57), "The dotted field 'a.b' in 'a.b' is not valid for storage."},
		{int64(6), int64(2), timeErr},
	}
	if n != 3 || !slices.Equal(ids, []any{`{"$numberInt":"7"}`, nil, `"x"`}) || !slices.Equal(errs, wantErrs) {
		t.Errorf("ORDERED no: n %d, ids %v, writeErrors %v", n, ids, errs)
	}
	big := strings.Repeat("x", 4194304)
	raw, err := bson.Marshal(bson.D{{Key: "t", Value: bson.DateTime(now)}, {Key: "s", Value: big}})
	if err != nil {
		t.Fatal(err)
	}
	_, _, errs = insertReply(t, do(t, c, "DOC.INSERT", "w.m", fmt.Sprintf(`{"t": %s, "s": %q}`, date(now), big)))
	if want := fmt.Sprintf("measurement is %d bytes, more than 4194304", len(raw)); len(errs) != 1 || errs[0] != [3]any{int64(0), int64(2), want} {
		t.Errorf("large measurement: %v", errs)
	}
	if msg := doErr(t, c, "DOC.INSERT", "w.m", `{"t": `); !strings.HasPrefix(msg, "ERR invalid Extended JSON") {
		t.Errorf("bad JSON: %q", msg)
	}
	st := field(t, do(t, c, "DOC.STATS", "w.m"), "timeseries")
	// Rows written: _id 7 twice (duplicates are kept), host b, _id "x".
	if got := field(t, st, "headRows"); got != int64(4) {
		t.Errorf("headRows = %v, want 4", got)
	}
	// Entities: "a", {host: b}, and no meta.
	if got := field(t, st, "entities"); got != int64(3) {
		t.Errorf("entities = %v, want 3", got)
	}
	if got := field(t, st, "watermark"); got != now+5 {
		t.Errorf("watermark = %v, want %d", got, now+5)
	}
	if got := e.rows(t, "w.m"); got != 4 {
		t.Errorf("rows = %d, want 4", got)
	}

	// A document older than the TTL counts in n and writes no key.
	do(t, c, "DOC.CREATE", "w.ttl", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m", "EXPIREAFTERSECONDS", "3600")
	if n, _, errs := insertReply(t, do(t, c, "DOC.INSERT", "w.ttl", fmt.Sprintf(`{"t": %s, "m": "a", "v": 1}`, date(now)))); n != 1 || len(errs) != 0 {
		t.Fatalf("fresh insert: n %d, writeErrors %v", n, errs)
	}
	id := e.coll(t, "w.ttl").ID
	before := e.keys(t, id)
	old := now - 2*3600*1000
	n, ids, errs = insertReply(t, do(t, c, "DOC.INSERT", "w.ttl",
		fmt.Sprintf(`{"_id": 1, "t": %s, "m": "a", "v": 2}`, date(old)),
		fmt.Sprintf(`{"t": %s, "m": "new entity", "v": 3}`, date(old))))
	if n != 2 || len(errs) != 0 || !slices.Equal(ids, []any{`{"$numberInt":"1"}`, nil}) {
		t.Errorf("expired inserts: n %d, ids %v, writeErrors %v", n, ids, errs)
	}
	if after := e.keys(t, id); after != before {
		t.Errorf("expired inserts wrote %d ts keys", after-before)
	}
	if got := field(t, field(t, do(t, c, "DOC.STATS", "w.ttl"), "timeseries"), "headRows"); got != int64(1) {
		t.Errorf("w.ttl headRows = %v, want 1", got)
	}

	// RESP2 keeps today's array shape.
	raw2 := e.TCP(t).Do("DOC.INSERT", "w.m", fmt.Sprintf(`{"t": %s, "m": "a"}`, date(now)), `{"m": "a"}`, "ORDERED", "no")
	want := "*3\r\n:1\r\n*1\r\n$-1\r\n*1\r\n*3\r\n:1\r\n:2\r\n" + bulk(timeErr)
	if string(raw2) != want {
		t.Errorf("RESP2 reply %q, want %q", raw2, want)
	}
}

func TestTSRefusals(t *testing.T) {
	e := spawnTS(t, nil)
	c := e.Client(t, 3)
	do(t, c, "DOC.CREATE", "r.m", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m")
	do(t, c, "DOC.CREATE", "r.nometa", "TIMESERIES", "TIMEFIELD", "t")
	do(t, c, "DOC.INSERT", "r.m", fmt.Sprintf(`{"t": %s, "m": "a", "x": 1}`, date(time.Now().UnixMilli())))
	if _, err := e.ts.Redis(0); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ts.Redis(15); err != nil {
		t.Fatal(err)
	}
	del := "ERR DOC.DELETE on time-series collection r.m needs MULTI and a filter on m and t only"
	d := date(time.Now().UnixMilli())
	for _, tc := range []struct {
		args []any
		want string
	}{
		{[]any{"DOC.GET", "r.m", "1"}, "ERR DOC.GET is not supported on time-series collection r.m: measurements have no _id index"},
		{[]any{"DOC.UPDATE", "r.m", `{}`, `{"$set": {"x": 2}}`}, "ERR DOC.UPDATE is not supported on time-series collection r.m"},
		{[]any{"DOC.UPDATE", "r.m", `{"m": "a"}`, `{"$set": {"x": 2}}`, "MULTI", "UPSERT"}, "ERR DOC.UPDATE is not supported on time-series collection r.m"},
		{[]any{"DOC.REPLACE", "r.m", `{}`, `{"x": 2}`}, "ERR DOC.REPLACE is not supported on time-series collection r.m"},
		{[]any{"DOC.DELETE", "r.m", `{"m": "a"}`}, del},
		{[]any{"DOC.DELETE", "r.m", `{"x": 1}`, "MULTI"}, del},
		{[]any{"DOC.DELETE", "r.m", `{"_id": 1}`, "MULTI"}, del},
		{[]any{"DOC.DELETE", "r.m", `{"m": "a", "x": 1}`, "MULTI"}, del},
		{[]any{"DOC.DELETE", "r.m", fmt.Sprintf(`{"t": {"$ne": %s}}`, d), "MULTI"}, del},
		{[]any{"DOC.DELETE", "r.m", `{"t": {"$exists": true}}`, "MULTI"}, del},
		{[]any{"DOC.DELETE", "r.m", fmt.Sprintf(`{"$or": [{"m": "a"}, {"t": %s}]}`, d), "MULTI"}, del},
		{[]any{"DOC.DELETE", "r.m", `{"$alwaysTrue": 1}`, "MULTI"}, del},
		{[]any{"DOC.DELETE", "r.m", `{"$expr": {"$eq": ["$x", 1]}}`, "MULTI"}, "ERR unsupported query operator '$expr' in v1"},
		{[]any{"DOC.DELETE", "r.m", `{"$bad": 1}`, "MULTI"}, "ERR unknown top level operator: $bad"},
		{[]any{"DOC.DELETE", "r.nometa", `{"m": "a"}`, "MULTI"}, "ERR DOC.DELETE on time-series collection r.nometa needs MULTI and a filter on t only"},
		{[]any{"DOC.CREATEINDEX", "r.m", `{"x": 1}`}, "ERR indexes are not supported on time-series collection r.m in v1"},
		{[]any{"DOC.DROPINDEX", "r.m", "x_1"}, "ERR indexes are not supported on time-series collection r.m in v1"},
		{[]any{"DOC.DROPINDEX", "r.m", "*"}, "ERR indexes are not supported on time-series collection r.m in v1"},
	} {
		if msg := doErr(t, c, tc.args...); msg != tc.want {
			t.Errorf("%v: %q, want %q", tc.args, msg, tc.want)
		}
	}
	if got := do(t, c, "DOC.INDEXES", "r.m"); len(got.([]any)) != 0 {
		t.Errorf("DOC.INDEXES = %v", got)
	}

	// Every DOC.* write to <db>.__ts is refused.
	for _, ns := range []string{"0.__ts", "15.__ts"} {
		want := fmt.Sprintf("ERR %s holds the TS.* keys of database %s; use TS.* commands, DEL or FLUSHDB", ns, strings.TrimSuffix(ns, ".__ts"))
		for _, args := range [][]any{
			{"DOC.INSERT", ns, fmt.Sprintf(`{"time": %s, "value": 1}`, d)},
			{"DOC.UPDATE", ns, `{}`, `{"$set": {"value": 2}}`, "MULTI"},
			{"DOC.REPLACE", ns, `{}`, `{"value": 2}`},
			{"DOC.DELETE", ns, `{}`, "MULTI"},
			{"DOC.DROP", ns},
			{"DOC.CREATEINDEX", ns, `{"value": 1}`},
			{"DOC.DROPINDEX", ns, "*"},
		} {
			if msg := doErr(t, c, args...); msg != want {
				t.Errorf("%v: %q, want %q", args, msg, want)
			}
		}
	}
	if _, ok := e.cat.Resolve("0.__ts"); !ok {
		t.Error("0.__ts is gone")
	}
	// DOC.COLLECTIONS leaves <db>.__ts out unless its database is named.
	if got := do(t, c, "DOC.COLLECTIONS"); !slices.Equal(got.([]any), []any{"r.m", "r.nometa"}) {
		t.Errorf("DOC.COLLECTIONS = %v", got)
	}
	if got := do(t, c, "DOC.COLLECTIONS", "0"); !slices.Equal(got.([]any), []any{"0.__ts"}) {
		t.Errorf("DOC.COLLECTIONS 0 = %v", got)
	}
	if got := do(t, c, "DOC.COLLECTIONS", "r"); !slices.Equal(got.([]any), []any{"r.m", "r.nometa"}) {
		t.Errorf("DOC.COLLECTIONS r = %v", got)
	}
}

func TestTSStats(t *testing.T) {
	e := spawnTS(t, nil)
	c := e.Client(t, 3)
	do(t, c, "DOC.CREATE", "s.m", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m")
	base := hourAgo(3)
	args := []any{"DOC.INSERT", "s.m"}
	for i := range 60 {
		args = append(args, fmt.Sprintf(`{"t": %s, "m": {"host": "h%d"}, "cpu": %d}`, date(base+int64(i)*3*60000), i%2, i))
	}
	do(t, c, args...)
	last := base + 59*3*60000
	check := func(when string, count, headRows int64, parts bool) {
		t.Helper()
		st := do(t, c, "DOC.STATS", "s.m")
		if got := field(t, st, "ns"); got != "s.m" {
			t.Errorf("%s: ns = %v", when, got)
		}
		if got := field(t, st, "count"); got != count {
			t.Errorf("%s: count = %v, want %d", when, got, count)
		}
		if got := field(t, st, "nindexes"); got != int64(0) {
			t.Errorf("%s: nindexes = %v", when, got)
		}
		if got := field(t, st, "indexSizes"); len(got.(map[any]any)) != 0 {
			t.Errorf("%s: indexSizes = %v", when, got)
		}
		if got := field(t, st, "size").(int64); got < 0 {
			t.Errorf("%s: size = %d", when, got)
		}
		if got := field(t, st, "created_ms"); got != e.coll(t, "s.m").Created {
			t.Errorf("%s: created_ms = %v", when, got)
		}
		ts := field(t, st, "timeseries")
		if got := field(t, ts, "entities"); got != int64(2) {
			t.Errorf("%s: entities = %v", when, got)
		}
		if got := field(t, ts, "headRows"); got != headRows {
			t.Errorf("%s: headRows = %v, want %d", when, got, headRows)
		}
		if got := field(t, ts, "parts").(int64); (got > 0) != parts {
			t.Errorf("%s: parts = %d", when, got)
		}
		if got := field(t, ts, "watermark"); got != last {
			t.Errorf("%s: watermark = %v, want %d", when, got, last)
		}
	}
	check("before the seal", 60, 60, false)
	sealed, err := e.ts.Seal(e.coll(t, "s.m"), true)
	if err != nil {
		t.Fatal(err)
	}
	if sealed.Rows != 60 {
		t.Errorf("Seal rows = %d", sealed.Rows)
	}
	check("after the seal", 60, 0, true)
	if got := e.rows(t, "s.m"); got != 60 {
		t.Errorf("rows = %d", got)
	}
	// A delete marker and a late row: count stays exact while sealed
	// parts and unsealed rows mix.
	do(t, c, "DOC.DELETE", "s.m", fmt.Sprintf(`{"m.host": "h0", "t": {"$lt": %s}}`, date(base+60*60000)), "MULTI")
	do(t, c, "DOC.INSERT", "s.m", fmt.Sprintf(`{"t": %s, "m": {"host": "h1"}, "cpu": 0}`, date(base+1)))
	// h0 had samples at 0, 6, ..., 54 minutes of the first hour: 10 gone.
	check("after a delete and a late row", 51, 2, true)
	if _, err := e.ts.Seal(e.coll(t, "s.m"), true); err != nil {
		t.Fatal(err)
	}
	check("after the second seal", 51, 0, true)
	if got := e.rows(t, "s.m"); got != 51 {
		t.Errorf("rows = %d", got)
	}
	// Inside MULTI the count includes the transaction's own insert.
	cmds, err := c.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Do(ctx, "DOC.INSERT", "s.m", fmt.Sprintf(`{"t": %s, "m": {"host": "h1"}, "cpu": 1}`, date(base+2)))
		p.Do(ctx, "DOC.STATS", "s.m")
		return nil
	})
	if err != nil {
		t.Fatalf("MULTI: %v", err)
	}
	if got := field(t, cmds[1].(*redis.Cmd).Val(), "count"); got != int64(52) {
		t.Errorf("DOC.STATS inside MULTI: count = %v, want 52", got)
	}
	// RESP2 gives the same fields as flat pairs.
	st2 := do(t, e.Client(t, 2), "DOC.STATS", "s.m").([]any)
	if len(st2) != 14 || st2[12] != "timeseries" || len(st2[13].([]any)) != 20 {
		t.Errorf("RESP2 DOC.STATS = %v", st2)
	}
}

func TestTSDelete(t *testing.T) {
	e := spawnTS(t, nil)
	c := e.Client(t, 3)
	do(t, c, "DOC.CREATE", "d.m", "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m")
	base := hourAgo(3)
	step := int64(20 * 60000) // ten samples per host over three windows
	at := func(i int) int64 { return base + int64(i)*step }
	args := []any{"DOC.INSERT", "d.m"}
	for _, host := range []string{"a", "b"} {
		for i := range 10 {
			args = append(args, fmt.Sprintf(`{"t": %s, "m": {"host": %q, "dc": "x"}, "v": %d}`, date(at(i)), host, i))
		}
	}
	do(t, c, args...)
	deleted := func(filter string) int64 {
		t.Helper()
		return field(t, do(t, c, "DOC.DELETE", "d.m", filter, "MULTI"), "n").(int64)
	}
	cases := []struct {
		filter string
		want   int64
	}{
		{fmt.Sprintf(`{"m.host": "a", "t": {"$gte": %s, "$lt": %s}}`, date(at(2)), date(at(5))), 3},
		{fmt.Sprintf(`{"m.host": "a", "t": {"$gte": %s, "$lt": %s}}`, date(at(2)), date(at(5))), 0},
		// Meta values are stored with object fields sorted (design A34).
		{fmt.Sprintf(`{"m": {"dc": "x", "host": "b"}, "t": %s}`, date(at(0))), 1},
		{fmt.Sprintf(`{"$and": [{"m.host": {"$in": ["a", "b"]}}, {"t": {"$in": [%s, %s, "not a date"]}}]}`, date(at(0)), date(at(9))), 3},
		{fmt.Sprintf(`{"$or": [{"m.host": "b"}, {"m.host": "zzz"}], "t": {"$gt": %s, "$lte": %s}}`, date(at(7)), date(at(8))), 1},
		{`{"t": {"$gt": 5}}`, 0},
		{fmt.Sprintf(`{"t": {"$gt": %s, "$lt": %s}}`, date(at(5)), date(at(5))), 0},
		{`{"m.host": "nobody"}`, 0},
	}
	var total int64
	for _, tc := range cases {
		if got := deleted(tc.filter); got != tc.want {
			t.Errorf("DOC.DELETE %s: n = %d, want %d", tc.filter, got, tc.want)
		}
		total += tc.want
	}
	if got := e.rows(t, "d.m"); got != 20-total {
		t.Errorf("rows = %d, want %d", got, 20-total)
	}
	if _, err := e.ts.Seal(e.coll(t, "d.m"), true); err != nil {
		t.Fatal(err)
	}
	if got := e.rows(t, "d.m"); got != 20-total {
		t.Errorf("after the seal: rows = %d, want %d", got, 20-total)
	}

	// Inside MULTI the delete sees the rows the transaction wrote.
	fresh := at(10)
	cmds, err := c.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Do(ctx, "DOC.INSERT", "d.m", fmt.Sprintf(`{"t": %s, "m": {"dc": "x", "host": "a"}, "v": 99}`, date(fresh)))
		p.Do(ctx, "DOC.DELETE", "d.m", fmt.Sprintf(`{"m.host": "a", "t": {"$gte": %s}}`, date(fresh)), "MULTI")
		return nil
	})
	if err != nil {
		t.Fatalf("MULTI: %v", err)
	}
	if got := field(t, cmds[1].(*redis.Cmd).Val(), "n"); got != int64(1) {
		t.Errorf("DOC.DELETE inside MULTI: n = %v, want 1", got)
	}
	if got := deleted(`{}`); got != 20-total {
		t.Errorf("DOC.DELETE {}: n = %d, want %d", got, 20-total)
	}
	if got := deleted(`{}`); got != 0 {
		t.Errorf("second DOC.DELETE {}: n = %d", got)
	}
	if got := e.rows(t, "d.m"); got != 0 {
		t.Errorf("rows left = %d", got)
	}
	if got := deleted(`{}`); got != 0 {
		t.Errorf("DOC.DELETE on an empty collection: %d", got)
	}
	if got := field(t, do(t, c, "DOC.DELETE", "d.none", `{}`, "MULTI"), "n"); got != int64(0) {
		t.Errorf("DOC.DELETE of a missing namespace: %v", got)
	}
}

// TestTSDrop drops a time-series collection while a goroutine runs
// tsstore.Seal over it in a loop. The drop must leave no key in its ts
// range, on every engine (design 4.8); the exact window between the
// sealer's read and its batch is TestDropDuringSeal's, in tsstore.
func TestTSDrop(t *testing.T) {
	e := spawnTS(t, nil)
	c := e.Client(t, 3)
	for round := range 4 {
		ns := fmt.Sprintf("x.r%d", round)
		do(t, c, "DOC.CREATE", ns, "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m")
		coll := e.coll(t, ns)
		base := hourAgo(30)
		for w := range 24 {
			args := []any{"DOC.INSERT", ns}
			for i := range 100 {
				args = append(args, fmt.Sprintf(`{"t": %s, "m": %d, "v": %d}`, date(base+int64(w)*3600000+int64(i)*1000), i%20, i))
			}
			do(t, c, args...)
		}
		if round%2 == 1 {
			// Half the rounds drop a collection that has parts too.
			if _, err := e.ts.Seal(coll, true); err != nil {
				t.Fatal(err)
			}
			late := []any{"DOC.INSERT", ns}
			for i := range 50 {
				late = append(late, fmt.Sprintf(`{"t": %s, "m": %d, "v": 0}`, date(base+int64(i)*60000+500), i%20))
			}
			do(t, c, late...)
		}
		var stop atomic.Bool
		var passes, sealedRows atomic.Int64
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				st, _ := e.ts.Seal(coll, true)
				sealedRows.Add(st.Rows)
				passes.Add(1)
			}
		}()
		time.Sleep(time.Duration(round) * 2 * time.Millisecond)
		if got := do(t, c, "DOC.DROP", ns); got != int64(1) {
			t.Errorf("round %d: DOC.DROP = %v", round, got)
		}
		if n := e.keys(t, coll.ID); n != 0 {
			t.Errorf("round %d: %d ts keys right after DOC.DROP", round, n)
		}
		for passes.Load() < 3 {
			time.Sleep(time.Millisecond)
		}
		stop.Store(true)
		wg.Wait()
		t.Logf("round %d: %d seal passes sealed %d rows", round, passes.Load(), sealedRows.Load())
		if n := e.keys(t, coll.ID); n != 0 {
			t.Errorf("round %d: %d ts keys after the seal loop stopped", round, n)
		}
		if _, ok := e.cat.Resolve(ns); ok {
			t.Errorf("round %d: %s still resolves", round, ns)
		}
		if got := do(t, c, "DOC.DROP", ns); got != int64(0) {
			t.Errorf("round %d: second DOC.DROP = %v", round, got)
		}
	}
	// The name can be created again and starts empty.
	do(t, c, "DOC.CREATE", "x.r0", "TIMESERIES", "TIMEFIELD", "t")
	if st := field(t, do(t, c, "DOC.STATS", "x.r0"), "timeseries"); field(t, st, "entities") != int64(0) {
		t.Errorf("recreated x.r0: %v", st)
	}
}
