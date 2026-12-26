package query

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// Limits and workers of time-series plans (design section 5.4).

func nan() float64 { return math.NaN() }

// manyParts loads hosts constant series of n ms each and seals them.
func manyParts(t *testing.T, e *tsEnv, hosts, n int) {
	for h := range hosts {
		e.constantSeries(fmt.Sprintf("p%d", h), n)
	}
	e.seal(e.redis().Coll)
}

func TestTSRowCapStopsWithinOnePartPerWorker(t *testing.T) {
	e := newTSEnv(t)
	manyParts(t, e, 8, 4*tscodec.MaxPartRows)
	coll := e.redis().Coll
	const capRows = 5000
	for _, workers := range []int{1, 4} {
		o := Options{Mode: Analytic, MaxRows: capRows, Workers: workers, disable: rewriteTSHeaders}
		p, err := e.q.PlanPipeline(coll, pipe(t, `[{"$group":{"_id":"$meta.__key","s":{"$sum":"$value"}}}]`), o)
		if err != nil {
			t.Fatal(err)
		}
		run, err := p.Start()
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = run.Next(-1, 0)
		read := run.Rows()
		run.Close()
		if !errors.Is(err, ErrRowLimit) {
			t.Fatalf("%d workers: err %v", workers, err)
		}
		if read > capRows+int64(workers)*tscodec.MaxPartRows {
			t.Errorf("%d workers read %d rows past a cap of %d", workers, read, capRows)
		}
	}
	// With headers each part counts one row: a year of hourly headers does
	// not hit the cap that bounds decoding (design A20).
	docs := e.mustAgg(coll, `[{"$group":{"_id":null,"n":{"$sum":1}}}]`, Options{Mode: Analytic, MaxRows: 100})
	if len(docs) != 1 || docs[0].Lookup("n").Int32() != 8*4*tscodec.MaxPartRows {
		t.Errorf("header count under the cap = %v", ejsonList(docs))
	}
}

func TestTSMaxMemAndDeadline(t *testing.T) {
	e := newTSEnv(t)
	manyParts(t, e, 2, 2*tscodec.MaxPartRows)
	coll := e.redis().Coll
	_, _, err := e.aggregate(coll, `[{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"second"}},"s":{"$sum":"$value"}}}]`,
		Options{Mode: Analytic, MaxMem: 50_000})
	if err == nil || err.Error() != "ERR $group exceeded memory limit of 50000 bytes (allowDiskUse is not supported)" {
		t.Errorf("MAXMEM: %v", err)
	}
	_, _, err = e.aggregate(coll, `[{"$project":{"value":1}}]`, Options{Mode: Analytic, MaxMem: 50_000})
	if err == nil || !strings.Contains(err.Error(), "exceeded memory limit of 50000 bytes") {
		t.Errorf("MAXMEM of a row plan: %v", err)
	}
	for _, p := range []string{`[{"$group":{"_id":null,"s":{"$sum":"$value"}}}]`, `[{"$project":{"value":1}}]`} {
		plan, err := e.q.PlanPipeline(coll, pipe(t, p), Options{Mode: Analytic, Timeout: time.Nanosecond, disable: rewriteTSHeaders})
		if err != nil {
			t.Fatal(err)
		}
		run, err := plan.Start()
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		_, _, err = run.Next(-1, 0)
		run.Close()
		if !errors.Is(err, ErrTimeout) {
			t.Errorf("%s: deadline gave %v", p, err)
		}
	}
}

func TestTSWorkers(t *testing.T) {
	e := newTSEnv(t)
	manyParts(t, e, 6, 2*tscodec.MaxPartRows)
	coll := e.redis().Coll
	decode := `[{"$match":{"value":{"$gt":1}}},{"$group":{"_id":"$meta.__key","s":{"$sum":"$value"},"f":{"$first":"$time"}}}]`
	plan := func(o Options) *Plan {
		p, err := e.q.PlanPipeline(coll, pipe(t, decode), o)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	// ts-scan-io-low defaults to no (ts-performance-phase2.md section 2.2),
	// so a plan that decodes bodies gets the pool on every engine.
	if p := plan(Options{Mode: Analytic}); p.Workers != 4 || p.why != "" {
		t.Errorf("ts-scan-io-low no: workers %d (%s)", p.Workers, p.why)
	}
	if ex := explainText(t, plan(Options{Mode: Analytic})); !strings.Contains(ex, "$7\r\nworkers\r\n$1\r\n4\r\n") {
		t.Errorf("EXPLAIN %q", ex)
	}
	if err := e.cfg.Set("nildb.ts-scan-io-low", "yes"); err != nil {
		t.Fatal(err)
	}
	ioLow := plan(Options{Mode: Analytic})
	if e.st.Engine() == store.EngineRocksDB {
		if ioLow.Workers != 1 || ioLow.why != "io-low" {
			t.Errorf("RocksDB with ts-scan-io-low yes: workers %d (%s)", ioLow.Workers, ioLow.why)
		}
		if ex := explainText(t, ioLow); !strings.Contains(ex, "$7\r\nworkers\r\n$10\r\n1 (io-low)\r\n") {
			t.Errorf("EXPLAIN %q", ex)
		}
	} else if ioLow.Workers != 4 {
		t.Errorf("%s has no limiter: workers %d (%s)", e.st.Engine(), ioLow.Workers, ioLow.why)
	}
	if err := e.cfg.Set("nildb.ts-scan-io-low", "no"); err != nil {
		t.Fatal(err)
	}
	if p := plan(Options{}); p.Workers != 1 || p.why != "oltp" {
		t.Errorf("OLTP: workers %d (%s)", p.Workers, p.why)
	}
	if p := plan(Options{Mode: Analytic, Workers: 2}); p.Workers != 2 {
		t.Errorf("Workers 2: %d", p.Workers)
	}
	want := e.mustAgg(coll, decode, Options{Mode: Analytic, Workers: 1})
	sameDocs(t, "4 workers", e.mustAgg(coll, decode, Options{Mode: Analytic, Workers: 4}), want)

	// Two plans at once never hold more helper slots than the pool has.
	e.q.pool.peak.Store(0)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5 {
				if _, docs, err := e.aggregate(coll, decode, Options{Mode: Analytic, Workers: 4}); err != nil || len(docs) != len(want) {
					t.Errorf("concurrent: %v, %d docs", err, len(docs))
				}
			}
		}()
	}
	wg.Wait()
	if pk := e.q.pool.peak.Load(); pk > 4 || pk == 0 {
		t.Errorf("pool peak %d with ts-agg-workers 4", pk)
	}
	if u := e.q.pool.used.Load(); u != 0 {
		t.Errorf("%d slots still held", u)
	}
}

func TestWorkerPool(t *testing.T) {
	var p workerPool
	if n := p.take(3, 4); n != 3 {
		t.Fatalf("take 3 of 4 = %d", n)
	}
	if n := p.take(3, 4); n != 1 {
		t.Fatalf("second take = %d", n)
	}
	if n := p.take(3, 4); n != 0 {
		t.Fatalf("take from a full pool = %d", n)
	}
	p.give(1)
	if n := p.take(2, 2); n != 0 {
		t.Fatalf("take after the pool shrank below its use = %d", n)
	}
	p.give(3)
	if p.used.Load() != 0 || p.peak.Load() != 4 {
		t.Fatalf("used %d, peak %d", p.used.Load(), p.peak.Load())
	}
}
