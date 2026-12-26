package catalog

import (
	"bytes"
	"encoding/binary"
	"math"
	"sync"
	"testing"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

const day = 86400

// redisOpts are the options of the hidden <db>.__ts (design section 3.7).
var redisOpts = TimeSeriesOptions{Kind: TSRedis, TimeField: "time", MetaField: "meta", SpanSeconds: 3600, PartitionSeconds: day}

func TestValidateTimeSeriesRules(t *testing.T) {
	const (
		required = "TIMEFIELD is required for a time-series collection"
		metaID   = "METAFIELD cannot be _id"
		metaSame = "METAFIELD cannot be the same as TIMEFIELD"
		names    = "time-series field names cannot contain '.' or start with '$'"
		nul      = "time-series field names cannot contain a NUL byte"
		gran     = "GRANULARITY must be seconds, minutes or hours"
		both     = "GRANULARITY and BUCKETSPAN cannot both be given"
		span     = "BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it"
		ttl      = "EXPIREAFTERSECONDS must be a positive integer"
		ttlMax   = "EXPIREAFTERSECONDS must be at most 2147483647"
		part     = "time-series partition width must be a multiple of the bucket span and at most 2592000 seconds"
	)
	for _, tc := range []struct {
		o    TimeSeriesOptions
		want string
	}{
		{TimeSeriesOptions{}, required},
		{TimeSeriesOptions{MetaField: "m"}, required},
		{TimeSeriesOptions{TimeField: "t", MetaField: "_id"}, metaID},
		{TimeSeriesOptions{TimeField: "t", MetaField: "t"}, metaSame},
		{TimeSeriesOptions{TimeField: "a.b"}, names},
		{TimeSeriesOptions{TimeField: "$t"}, names},
		{TimeSeriesOptions{TimeField: ".t"}, names},
		{TimeSeriesOptions{TimeField: "t", MetaField: "m.x"}, names},
		{TimeSeriesOptions{TimeField: "t", MetaField: "$m"}, names},
		{TimeSeriesOptions{TimeField: "t\x00"}, nul},
		{TimeSeriesOptions{TimeField: "t", MetaField: "m\x00"}, nul},
		{TimeSeriesOptions{TimeField: "t", Granularity: "days"}, gran},
		{TimeSeriesOptions{TimeField: "t", Granularity: "second"}, gran},
		{TimeSeriesOptions{TimeField: "t", Granularity: "minutes", SpanSeconds: 3600}, both},
		{TimeSeriesOptions{TimeField: "t", Granularity: "seconds", SpanSeconds: -1}, both},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: -1}, span},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 59}, span},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 2592001}, span},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 7000}, span},     // divides neither way
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 90000}, span},    // more than a day, not a multiple
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 31 * day}, span}, // a multiple, too long
		{TimeSeriesOptions{TimeField: "t", ExpireAfterSeconds: -1}, ttl},
		{TimeSeriesOptions{TimeField: "t", ExpireAfterSeconds: math.MaxInt32 + 1}, ttlMax},
		{TimeSeriesOptions{TimeField: "t", PartitionSeconds: -1}, part},
		{TimeSeriesOptions{TimeField: "t", PartitionSeconds: 5400}, part},
		{TimeSeriesOptions{TimeField: "t", PartitionSeconds: 2592000 + 3600}, part},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 2 * day, PartitionSeconds: day}, part},
		{TimeSeriesOptions{TimeField: "t", Kind: TSRedis + 1}, "unknown time-series kind 3"},
		// Order: the first broken rule wins.
		{TimeSeriesOptions{MetaField: "_id", Granularity: "days"}, required},
		{TimeSeriesOptions{TimeField: "$t", MetaField: "_id"}, metaID},
		{TimeSeriesOptions{TimeField: "t", Granularity: "days", SpanSeconds: 1}, gran},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 1, ExpireAfterSeconds: -1}, span},
	} {
		wantCode(t, ValidateTimeSeries(tc.o), CodeInvalidOptions, tc.want)
	}

	for _, o := range []TimeSeriesOptions{
		{TimeField: "t"},
		{TimeField: "t", MetaField: "m"},
		{TimeField: "t", MetaField: "m", Granularity: "seconds"},
		{TimeField: "t", Granularity: "SECONDS"},
		{TimeField: "t", Granularity: "Minutes"},
		{TimeField: "t", Granularity: "hours"},
		{TimeField: "t", Granularity: "hours", SpanSeconds: 2592000},
		{TimeField: "t", SpanSeconds: 60},
		{TimeField: "t", SpanSeconds: 86400},
		{TimeField: "t", SpanSeconds: 2 * day},
		{TimeField: "t", SpanSeconds: 2592000},
		{TimeField: "t", ExpireAfterSeconds: 1},
		{TimeField: "t", ExpireAfterSeconds: math.MaxInt32},
		{TimeField: "t", PartitionSeconds: 7200},
		{TimeField: "t", PartitionSeconds: 2592000},
		{TimeField: "t", Kind: TSCollection},
		redisOpts,
	} {
		if err := ValidateTimeSeries(o); err != nil {
			t.Errorf("ValidateTimeSeries(%+v) = %v", o, err)
			continue
		}
		filled, err := fillTimeSeries(o)
		if err != nil {
			t.Errorf("fillTimeSeries(%+v) = %v", o, err)
			continue
		}
		if err := ValidateTimeSeries(filled); err != nil {
			t.Errorf("ValidateTimeSeries(filled %+v) = %v", filled, err)
		}
		if again, _ := fillTimeSeries(filled); again != filled {
			t.Errorf("filling twice: %+v, then %+v", filled, again)
		}
	}
}

func TestTimeSeriesDefaults(t *testing.T) {
	_, cat := open(t)
	for i, tc := range []struct {
		in   TimeSeriesOptions
		want TimeSeriesOptions
	}{
		{TimeSeriesOptions{TimeField: "t"},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", Granularity: "seconds", SpanSeconds: 3600, PartitionSeconds: day}},
		{TimeSeriesOptions{TimeField: "t", MetaField: "m", Granularity: "SECONDS"},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", MetaField: "m", Granularity: "seconds", SpanSeconds: 3600, PartitionSeconds: day}},
		{TimeSeriesOptions{TimeField: "t", Granularity: "minutes"},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", Granularity: "minutes", SpanSeconds: day, PartitionSeconds: day}},
		{TimeSeriesOptions{TimeField: "t", Granularity: "hours"},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", Granularity: "hours", SpanSeconds: 2592000, PartitionSeconds: 2592000}},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 60},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", SpanSeconds: 60, PartitionSeconds: day}},
		{TimeSeriesOptions{TimeField: "t", SpanSeconds: 7 * day},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", SpanSeconds: 7 * day, PartitionSeconds: 7 * day}},
		{TimeSeriesOptions{TimeField: "t", ExpireAfterSeconds: 30 * day},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", Granularity: "seconds", SpanSeconds: 3600, PartitionSeconds: 28 * 3600, ExpireAfterSeconds: 30 * day}},
		{TimeSeriesOptions{TimeField: "t", ExpireAfterSeconds: 3600},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", Granularity: "seconds", SpanSeconds: 3600, PartitionSeconds: 3600, ExpireAfterSeconds: 3600}},
		{TimeSeriesOptions{TimeField: "t", PartitionSeconds: 7200},
			TimeSeriesOptions{Kind: TSCollection, TimeField: "t", Granularity: "seconds", SpanSeconds: 3600, PartitionSeconds: 7200}},
	} {
		ns := "defaults.c" + string(rune('a'+i))
		coll, err := cat.CreateTimeSeries(ns, tc.in)
		if err != nil {
			t.Fatalf("CreateTimeSeries(%+v): %v", tc.in, err)
		}
		if got := coll.TimeSeries(); got == nil || *got != tc.want {
			t.Errorf("CreateTimeSeries(%+v).TimeSeries() = %+v, want %+v", tc.in, got, tc.want)
		}
	}
	plain := mustCreate(t, cat, "defaults.plain")
	if plain.TimeSeries() != nil {
		t.Errorf("ordinary collection: TimeSeries() = %+v, want nil", plain.TimeSeries())
	}
}

func TestDefaultPartitionSeconds(t *testing.T) {
	for _, tc := range []struct{ span, ttl, want int64 }{
		{3600, 0, day},
		{3600, 30 * day, 28 * 3600}, // TTL/25 is 28.8 h, rounded down to whole hours
		{day, 0, day},
		{60, 0, day},
		{2 * day, 0, 2 * day},
		{2592000, 0, 2592000},
		{3600, 1, 3600},                       // never below one span
		{3600, 3600 * 25 * 2, 2 * 3600},       // exactly 25 partitions per TTL
		{3600, math.MaxInt32, 2592000},        // never above 30 days
		{7 * day, math.MaxInt32, 4 * 7 * day}, // the largest multiple of the span within 30 days
		{7 * day, 0, 7 * day},                 // a span longer than a day is its own default
		{60, 25 * 61, 60},                     // rounded down to whole spans
		{0, 0, 0},                             // no span, no partition
		{-60, 0, 0},
	} {
		if got := DefaultPartitionSeconds(tc.span, tc.ttl); got != tc.want {
			t.Errorf("DefaultPartitionSeconds(%d, %d) = %d, want %d", tc.span, tc.ttl, got, tc.want)
		}
	}

	// Every span BUCKETSPAN accepts, with a range of TTLs: a multiple of the
	// span, between one span and 30 days, and accepted by ValidateTimeSeries.
	var spans []int64
	for s := int64(60); s <= 2592000; s++ {
		if day%s == 0 || s%day == 0 {
			spans = append(spans, s)
		}
	}
	for _, span := range spans {
		for _, ttl := range []int64{0, 1, 59, 3600, day, 25 * day, 30 * day, 365 * day, math.MaxInt32} {
			p := DefaultPartitionSeconds(span, ttl)
			if p%span != 0 || p < span || p > 2592000 {
				t.Fatalf("DefaultPartitionSeconds(%d, %d) = %d", span, ttl, p)
			}
			if err := ValidateTimeSeries(TimeSeriesOptions{TimeField: "t", SpanSeconds: span, PartitionSeconds: p, ExpireAfterSeconds: ttl}); err != nil {
				t.Fatalf("span %d, ttl %d, partition %d: %v", span, ttl, p, err)
			}
		}
	}
}

func TestRedisNS(t *testing.T) {
	for db := range uint8(layout.NumDBs) {
		ns := RedisNS(db)
		if got, ok := IsRedisNS(ns); !ok || got != db {
			t.Errorf("IsRedisNS(%q) = %d, %v", ns, got, ok)
		}
	}
	if RedisNS(0) != "0.__ts" || RedisNS(15) != "15.__ts" {
		t.Errorf("RedisNS(0), RedisNS(15) = %q, %q", RedisNS(0), RedisNS(15))
	}
	for _, ns := range []string{"16.__ts", "255.__ts", "00.__ts", "01.__ts", "-1.__ts", "+1.__ts",
		"a.__ts", "shop.__ts", ".__ts", "__ts", "0.__ts.x", "0.__TS", "0__ts", "0.__ts ", " 0.__ts", ""} {
		if db, ok := IsRedisNS(ns); ok {
			t.Errorf("IsRedisNS(%q) = %d, true", ns, db)
		}
	}
}

type recPut struct {
	cf       store.CF
	key, val []byte
}

// recBatch is the puts of one committed creation batch.
type recBatch []recPut

func (b recBatch) value(cf store.CF, key []byte) ([]byte, bool) {
	for _, p := range b {
		if p.cf == cf && bytes.Equal(p.key, key) {
			return p.val, true
		}
	}
	return nil, false
}

// recTxn records the puts of a batch and, on a successful commit, appends
// them to *log.
type recTxn struct {
	store.Txn
	b   recBatch
	mu  *sync.Mutex
	log *[]recBatch
}

func (t *recTxn) Put(cf store.CF, key, val []byte) {
	t.b = append(t.b, recPut{cf, bytes.Clone(key), bytes.Clone(val)})
	t.Txn.Put(cf, key, val)
}

func (t *recTxn) Commit() error {
	err := t.Txn.Commit()
	if err == nil {
		t.mu.Lock()
		*t.log = append(*t.log, t.b)
		t.mu.Unlock()
	}
	return err
}

// recordBatches makes cat's creation batches go through recTxn and
// returns the log they fill.
func recordBatches(st *store.Store, cat *Catalog) func() []recBatch {
	var mu sync.Mutex
	var log []recBatch
	cat.begin = func() store.Txn { return &recTxn{Txn: st.Begin(), mu: &mu, log: &log} }
	return func() []recBatch {
		mu.Lock()
		defer mu.Unlock()
		return append([]recBatch(nil), log...)
	}
}

func rawMarker(t *testing.T, st *store.Store) string {
	t.Helper()
	v, ok, err := st.Get(store.CFDefault, layout.LayoutMarkerKey)
	if err != nil || !ok {
		t.Fatalf("Get(layout marker) = %q, %v, %v", v, ok, err)
	}
	return string(v)
}

func wantMarker(t *testing.T, st *store.Store, want string) {
	t.Helper()
	if got := rawMarker(t, st); got != want {
		t.Fatalf("stored layout marker %q, want %q", got, want)
	}
	if got := st.LayoutMarker(); got != want {
		t.Fatalf("Store.LayoutMarker() = %q, want %q", got, want)
	}
}

func TestTimeSeriesRecordAndMarker(t *testing.T) {
	dir := t.TempDir()
	st, cat := openAt(t, dir)
	batches := recordBatches(st, cat)

	plain := mustCreate(t, cat, "m.plain")
	wantMarker(t, st, layout.LayoutMarker)

	cpuOpts := TimeSeriesOptions{TimeField: "ts", MetaField: "tags", Granularity: "minutes", ExpireAfterSeconds: 90 * day}
	cpu, err := cat.CreateTimeSeries("m.cpu", cpuOpts)
	if err != nil {
		t.Fatalf("CreateTimeSeries(m.cpu): %v", err)
	}
	wantMarker(t, st, layout.LayoutMarker2)
	log := batches()
	if len(log) != 2 {
		t.Fatalf("%d creation batches, want 2", len(log))
	}
	first := log[1]
	if v, ok := first.value(store.CFDefault, layout.CollKey("m.cpu")); !ok {
		t.Fatal("the m.cpu batch holds no collection record")
	} else if got, err := decodeCollection("m.cpu", v); err != nil || got.TimeSeries() == nil {
		t.Fatalf("the m.cpu batch's record decodes to %+v, %v", got, err)
	}
	if v, ok := first.value(store.CFDefault, layout.LayoutMarkerKey); !ok || string(v) != layout.LayoutMarker2 {
		t.Fatalf("the m.cpu batch writes the marker %q (%v), want %q in the same batch", v, ok, layout.LayoutMarker2)
	}
	if _, ok := log[0].value(store.CFDefault, layout.LayoutMarkerKey); ok {
		t.Fatal("the ordinary collection's batch wrote the layout marker")
	}

	key, created, err := cat.EnsureTimeSeries(RedisNS(3), redisOpts)
	if err != nil || !created {
		t.Fatalf("EnsureTimeSeries(%s) = %v, %v, %v", RedisNS(3), key, created, err)
	}
	log = batches()
	if _, ok := log[len(log)-1].value(store.CFDefault, layout.LayoutMarkerKey); ok {
		t.Error("a later time-series batch rewrote the layout marker")
	}
	mustCreate(t, cat, "m.after")
	wantMarker(t, st, layout.LayoutMarker2)

	want := map[string]*TimeSeriesOptions{
		"m.plain":  nil,
		"m.cpu":    cpu.TimeSeries(),
		RedisNS(3): key.TimeSeries(),
		"m.after":  nil,
	}
	ids := map[string]uint32{"m.plain": plain.ID, "m.cpu": cpu.ID, RedisNS(3): key.ID}
	wantCPU := TimeSeriesOptions{Kind: TSCollection, TimeField: "ts", MetaField: "tags", Granularity: "minutes",
		SpanSeconds: day, PartitionSeconds: 3 * day, ExpireAfterSeconds: 90 * day}
	if *cpu.TimeSeries() != wantCPU {
		t.Fatalf("m.cpu options %+v, want %+v", *cpu.TimeSeries(), wantCPU)
	}
	wantKey := redisOpts
	if *key.TimeSeries() != wantKey {
		t.Fatalf("%s options %+v, want %+v", RedisNS(3), *key.TimeSeries(), wantKey)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, cat2 := openAt(t, dir)
	wantMarker(t, st2, layout.LayoutMarker2)
	for ns, opts := range want {
		coll, ok := cat2.Resolve(ns)
		if !ok {
			t.Fatalf("reopened: %s missing", ns)
		}
		if id, ok := ids[ns]; ok && coll.ID != id {
			t.Errorf("reopened: %s has coll_id %d, want %d", ns, coll.ID, id)
		}
		switch got := coll.TimeSeries(); {
		case opts == nil && got != nil:
			t.Errorf("reopened: %s gained options %+v", ns, *got)
		case opts != nil && (got == nil || *got != *opts):
			t.Errorf("reopened: %s options %+v, want %+v", ns, got, *opts)
		}
		if !cat2.Live(coll.ID) {
			t.Errorf("reopened: coll_id %d of %s is not live", coll.ID, ns)
		}
	}
	again, created, err := cat2.EnsureTimeSeries(RedisNS(3), redisOpts)
	if err != nil || created || again.ID != key.ID {
		t.Fatalf("EnsureTimeSeries after reopen = %+v, %v, %v", again, created, err)
	}
}

func TestTimeSeriesNamespaces(t *testing.T) {
	st, cat := open(t)
	opts := TimeSeriesOptions{TimeField: "t"}
	if _, err := cat.CreateTimeSeries("ns.ts", opts); err != nil {
		t.Fatal(err)
	}
	plain := mustCreate(t, cat, "ns.plain")

	_, err := cat.CreateTimeSeries("ns.ts", opts)
	wantCode(t, err, CodeNamespaceExists, "Collection already exists. NS: ns.ts")
	_, err = cat.CreateTimeSeries("ns.plain", opts)
	wantCode(t, err, CodeNamespaceExists, "Collection already exists. NS: ns.plain")
	_, err = cat.Create("ns.ts")
	wantCode(t, err, CodeNamespaceExists, "Collection already exists. NS: ns.ts")
	if coll, created, err := cat.Ensure("ns.ts"); err != nil || created || coll.TimeSeries() == nil {
		t.Fatalf("Ensure(ns.ts) = %+v, %v, %v", coll, created, err)
	}
	_, _, err = cat.EnsureTimeSeries("ns.plain", opts)
	wantCode(t, err, CodeNamespaceExists, "ns.plain exists and is not a collection time-series collection")
	if c, ok := cat.Resolve("ns.plain"); !ok || c != plain || c.TimeSeries() != nil {
		t.Fatal("EnsureTimeSeries changed an ordinary collection")
	}

	const reserved = "namespaces ending in .__ts are reserved for TS.* keys"
	_, err = cat.CreateTimeSeries("shop.__ts", opts)
	wantCode(t, err, CodeInvalidNamespace, reserved)
	_, err = cat.CreateTimeSeries(RedisNS(0), opts)
	wantCode(t, err, CodeInvalidNamespace, reserved)
	_, err = cat.Create("shop.__ts")
	wantCode(t, err, CodeInvalidNamespace, reserved)
	_, _, err = cat.Ensure(RedisNS(1))
	wantCode(t, err, CodeInvalidNamespace, reserved)
	_, _, err = cat.EnsureTimeSeries("ns.keys", redisOpts)
	wantCode(t, err, CodeInvalidNamespace, "the TS.* keys of a database live in <db>.__ts, not ns.keys")
	_, _, err = cat.EnsureTimeSeries("16.__ts", redisOpts)
	wantCode(t, err, CodeInvalidNamespace, "the TS.* keys of a database live in <db>.__ts, not 16.__ts")
	_, err = cat.CreateTimeSeries("", opts)
	wantCode(t, err, CodeInvalidNamespace, "")
	_, err = cat.CreateTimeSeries("ns.bad", TimeSeriesOptions{TimeField: "t", Granularity: "days"})
	wantCode(t, err, CodeInvalidOptions, "GRANULARITY must be seconds, minutes or hours")
	_, _, err = cat.EnsureTimeSeries(RedisNS(2), TimeSeriesOptions{Kind: TSRedis})
	wantCode(t, err, CodeInvalidOptions, "TIMEFIELD is required for a time-series collection")
	for _, ns := range []string{"shop.__ts", RedisNS(0), RedisNS(1), RedisNS(2), "ns.keys", "16.__ts", "ns.bad"} {
		if _, ok := cat.Resolve(ns); ok {
			t.Errorf("%s was created", ns)
		}
	}

	// A Redis collection is found by EnsureTimeSeries of its own kind only.
	if _, created, err := cat.EnsureTimeSeries(RedisNS(0), redisOpts); err != nil || !created {
		t.Fatalf("EnsureTimeSeries(%s) = %v, %v", RedisNS(0), created, err)
	}
	_, _, err = cat.EnsureTimeSeries(RedisNS(0), TimeSeriesOptions{TimeField: "t"})
	wantCode(t, err, CodeNamespaceExists, "0.__ts exists and is not a collection time-series collection")
	_, err = cat.CreateTimeSeries(RedisNS(0), redisOpts)
	wantCode(t, err, CodeNamespaceExists, "Collection already exists. NS: 0.__ts")

	// An ordinary collection that an older binary recorded under a .__ts
	// name is never taken for the hidden collection.
	txn := st.Begin()
	legacy := &Collection{ID: 1000, NS: RedisNS(5)}
	txn.Put(store.CFDefault, layout.CollKey(legacy.NS), encodeCollection(legacy))
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	cat2, err := Open(st)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = cat2.EnsureTimeSeries(RedisNS(5), redisOpts)
	wantCode(t, err, CodeNamespaceExists, "5.__ts exists and is not a redis time-series collection")
}

func TestEnsureTimeSeriesConcurrent(t *testing.T) {
	dir := t.TempDir()
	st, cat := openAt(t, dir)
	const n = 16
	colls := make([]*Collection, n)
	made := make([]bool, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, created, err := cat.EnsureTimeSeries(RedisNS(0), redisOpts)
			if err != nil {
				t.Errorf("EnsureTimeSeries: %v", err)
			}
			colls[i], made[i] = c, created
		}()
	}
	wg.Wait()
	creators := 0
	for i := range n {
		if colls[i] != colls[0] {
			t.Fatal("concurrent EnsureTimeSeries calls returned different collections")
		}
		if made[i] {
			creators++
		}
	}
	if creators != 1 {
		t.Fatalf("%d calls report creating the collection, want 1", creators)
	}
	wantMarker(t, st, layout.LayoutMarker2)
	// One record and one id: the next id follows it directly.
	v, ok, err := st.Get(store.CFDefault, layout.SeqKey(layout.SeqColl))
	if err != nil || !ok || binary.BigEndian.Uint32(v) != colls[0].ID+1 {
		t.Fatalf("s/coll = %x, %v, %v; want %d", v, ok, err, colls[0].ID+1)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	_, cat2 := openAt(t, dir)
	if got := cat2.List(""); len(got) != 1 || got[0] != RedisNS(0) {
		t.Fatalf("reopened: collections %q, want [%s]", got, RedisNS(0))
	}
}

// TestTimeSeriesFailedCommit checks that a creation batch that fails
// leaves neither the record nor the marker, here on a read-only store.
func TestTimeSeriesFailedCommit(t *testing.T) {
	dir := t.TempDir()
	st, cat := openAt(t, dir)
	mustCreate(t, cat, "f.plain")
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	ro, err := store.OpenReadOnly(testConfig(dir))
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer ro.Close()
	rocat, err := Open(ro)
	if err != nil {
		t.Fatal(err)
	}
	live := rocat.LiveSet().Len()
	if _, err := rocat.CreateTimeSeries("f.cpu", TimeSeriesOptions{TimeField: "t"}); err == nil {
		t.Fatal("CreateTimeSeries on a read-only store succeeded")
	}
	if _, ok := rocat.Resolve("f.cpu"); ok {
		t.Error("the failed collection resolves")
	}
	if got := rocat.LiveSet().Len(); got != live {
		t.Errorf("LiveSet holds %d ids after the failed create, want %d", got, live)
	}
	wantMarker(t, ro, layout.LayoutMarker)
}

func TestDecodeTimeSeriesCorrupt(t *testing.T) {
	good := &Collection{ID: 7, NS: "d.c", ts: &TimeSeriesOptions{Kind: TSCollection, TimeField: "t",
		Granularity: "seconds", SpanSeconds: 3600, PartitionSeconds: day}}
	if c, err := decodeCollection(good.NS, encodeCollection(good)); err != nil || *c.TimeSeries() != *good.ts {
		t.Fatalf("round trip: %+v, %v", c, err)
	}
	for _, bad := range []TimeSeriesOptions{
		{Kind: TSCollection, TimeField: "t", SpanSeconds: 3600},                         // no partition
		{Kind: TSCollection, TimeField: "t", PartitionSeconds: day},                     // no span
		{Kind: TSCollection, SpanSeconds: 3600, PartitionSeconds: day},                  // no time field
		{Kind: TSCollection, TimeField: "t", SpanSeconds: 7000, PartitionSeconds: 7000}, // bad span
		{Kind: 9, TimeField: "t", SpanSeconds: 3600, PartitionSeconds: day},             // unknown kind
		{Kind: TSCollection, TimeField: "t", Granularity: "minutes", SpanSeconds: 3600, PartitionSeconds: day},
	} {
		c := &Collection{ID: 7, NS: "d.c", ts: &bad}
		if _, err := decodeCollection(c.NS, encodeCollection(c)); err == nil {
			t.Errorf("decodeCollection accepted %+v", bad)
		}
	}
}
