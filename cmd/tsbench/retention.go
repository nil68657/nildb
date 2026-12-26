package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// W3 retention (design section 10.3): a collection with daily partitions
// under EXPIREAFTERSECONDS, the server clock moved forward with NIL.DEBUG
// CLOCK-ADVANCE, and NIL.TSADMIN RETAIN timed per partition while
// TS.MADD and DOC.INSERT writers run on another collection and on the
// same one.

// retentionTTL gives daily partitions: a TTL's partition is TTL/25
// rounded down to a multiple of the span (design A4), and 25 days / 25
// is one day.
const retentionTTL = 25 * 24 * 3600

type retentionConfig struct {
	addr       string
	partitions int
	scale      int
	interval   time.Duration
	ns         string
	otherNS    string
	db         int
	conns      int
	bgHosts    int
	bgEvery    time.Duration
	before     time.Duration
	seed       int64
	timeout    time.Duration
}

func addRetentionFlags(fs *flag.FlagSet, c *retentionConfig) {
	fs.StringVar(&c.addr, "addr", "127.0.0.1:6380", "NilDB address, started with --enable-debug-commands")
	fs.IntVar(&c.partitions, "partitions", 8, "daily partitions to drop; one more day is loaded and kept for the probe query")
	fs.IntVar(&c.scale, "scale", 100, "hosts of the loaded data")
	fs.DurationVar(&c.interval, "interval", 10*time.Second, "time between two rows of one host")
	fs.StringVar(&c.ns, "ns", "tsbs.cpu_ttl", "collection with EXPIREAFTERSECONDS; dropped and recreated")
	fs.StringVar(&c.otherNS, "other-ns", "tsbs.cpu_live", "collection of the second DOC.INSERT writer; dropped and recreated")
	fs.IntVar(&c.db, "db", 3, "Redis database of the TS.MADD writer's series; flushed")
	fs.IntVar(&c.conns, "conns", 8, "connections of the initial load")
	fs.IntVar(&c.bgHosts, "bg-hosts", 10, "hosts each concurrent writer writes per command")
	fs.DurationVar(&c.bgEvery, "bg-every", 5*time.Millisecond, "pause between two commands of one concurrent writer")
	fs.DurationVar(&c.before, "before", 2*time.Second, "window before each drop whose writes are the baseline")
	fs.Int64Var(&c.seed, "seed", 1, "generator seed")
	fs.DurationVar(&c.timeout, "timeout", 5*time.Minute, "read timeout of one command")
}

// dropResult is one NIL.TSADMIN RETAIN pass.
type dropResult struct {
	Partition                 int
	ServerMS, ClientMS        float64
	Partitions, Windows, Rows int64
}

// retentionResult is the W3 run.
type retentionResult struct {
	Partitions              int
	Rows                    int64
	Drops                   []dropResult
	ProbeBefore, ProbeAfter float64 // median ms of the probe query
	Before, During          map[string]latency
	Ratio                   map[string]float64 // p99 during the drops over p99 before them
	Errors                  int64
	FirstErr                string
}

func cmdRetention(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("retention", flag.ExitOnError)
	var c retentionConfig
	addRetentionFlags(fs, &c)
	fs.Parse(args)
	r, err := runRetention(ctx, c, w)
	if r != nil {
		fmt.Fprint(w, renderRetention(r))
	}
	return err
}

// phases a concurrent writer files its latencies under.
const (
	phaseIdle int32 = iota
	phaseBefore
	phaseDuring
)

// bgWriter writes current data while the drops run and keeps one
// histogram per phase. ts gives the server's current time in
// milliseconds.
type bgWriter struct {
	name   string
	hists  [3]*hist
	errors int64
	first  string
}

func runWriter(ctx context.Context, c *client, b *cmdBuilder, path string, hosts int, every time.Duration,
	phase *atomic.Int32, nowMS func() int64, wr *bgWriter) {
	for i := range wr.hists {
		wr.hists[i] = newHist()
	}
	rows := make([]row, hosts)
	last := int64(0)
	for ctx.Err() == nil {
		ts := max(nowMS(), last+1)
		last = ts
		for h := range rows {
			rows[h] = row{host: h, ts: ts}
			for f := range rows[h].vals {
				rows[h].vals[f] = int64((int(ts) + h + f) % 101)
			}
		}
		cmds, n := b.commands(rows, 0)
		p := phase.Load()
		t0 := time.Now()
		v, err := c.rdb.Do(ctx, cmds[0]...).Result()
		d := time.Since(t0)
		if err == nil {
			err = checkReply(path, v, n[0])
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			wr.errors++
			if wr.first == "" {
				wr.first = fmt.Sprintf("%s: %v", wr.name, err)
			}
		}
		wr.hists[p].record(d)
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

// median runs f n times and returns the median milliseconds.
func median(n int, f func() error) (float64, error) {
	ms := make([]float64, 0, n)
	for i := 0; i < n; i++ {
		t0 := time.Now()
		if err := f(); err != nil {
			return 0, err
		}
		ms = append(ms, float64(time.Since(t0))/1e6)
	}
	sort.Float64s(ms)
	return ms[len(ms)/2], nil
}

func runRetention(ctx context.Context, cfg retentionConfig, w io.Writer) (*retentionResult, error) {
	if cfg.partitions < 1 {
		return nil, fmt.Errorf("-partitions must be positive")
	}
	c := dial(cfg.addr, 0, cfg.conns+8, cfg.timeout, nil)
	defer c.close()
	tsc := dial(cfg.addr, cfg.db, 4, cfg.timeout, nil)
	defer tsc.close()
	res := &retentionResult{Partitions: cfg.partitions, Ratio: map[string]float64{},
		Before: map[string]latency{}, During: map[string]latency{}}

	now, err := c.serverNow(ctx)
	if err != nil {
		return nil, err
	}
	skew := now.UnixMilli() - time.Now().UnixMilli()
	const day = 24 * time.Hour
	day0 := now.Truncate(day).Add(-time.Duration(cfg.partitions+1) * day)
	restore, err := setKnobs(ctx, c, map[string]string{"nildb.ts-retention-interval": "24h"})
	if err != nil {
		return nil, err
	}
	defer restore()

	// The collection under test, the second collection, and the series.
	for _, ns := range []string{cfg.ns, cfg.otherNS} {
		ttl := int64(0)
		if ns == cfg.ns {
			ttl = retentionTTL
		}
		if err := prepare(ctx, c, loadConfig{path: "doc", ns: ns, flush: true}, ttl); err != nil {
			return nil, err
		}
	}
	bg := newGenerator(genConfig{scale: cfg.bgHosts, start: now, duration: time.Second, interval: time.Second, seed: cfg.seed})
	if _, err := tsc.do(ctx, "FLUSHDB"); err != nil {
		return nil, fmt.Errorf("FLUSHDB: %w", err)
	}
	if _, err := createKeys(ctx, tsc, bg.hosts); err != nil {
		return nil, err
	}

	// Load partitions+1 days, then seal so the partitions hold chunks.
	g := newGenerator(genConfig{scale: cfg.scale, start: day0, duration: time.Duration(cfg.partitions+1) * day,
		interval: cfg.interval, seed: cfg.seed})
	lctx, stop := context.WithCancel(ctx)
	chans := make([]chan []row, cfg.conns)
	for i := range chans {
		chans[i] = make(chan []row, 4)
	}
	var acked atomic.Int64
	go feed(lctx, g, chans, 100, 0, cfg.seed)
	sends := sendRows(lctx, c, "doc", cfg.ns, g.hosts, chans, 0, &acked, stop)
	stop()
	var errs []error
	for _, s := range sends {
		errs = append(errs, s.err)
	}
	if err := firstErr(errs); err != nil {
		return res, err
	}
	res.Rows = acked.Load() / numFields
	if _, err := c.do(ctx, "NIL.TSADMIN", "SEAL", cfg.ns); err != nil {
		return res, fmt.Errorf("NIL.TSADMIN SEAL %s: %w", cfg.ns, err)
	}
	lastDay := day0.Add(time.Duration(cfg.partitions) * day)
	probe := []string{"NIL.AGGREGATE", cfg.ns, `[{"$match":{"time":{"$gte":` + jdate(lastDay.Add(23*time.Hour).UnixMilli()) +
		`,"$lt":` + jdate(lastDay.Add(day).UnixMilli()) + `}}},{"$count":"n"}]`}
	runProbe := func() error { _, err := cursorDocs(ctx, c, probe); return err }
	if res.ProbeBefore, err = median(5, runProbe); err != nil {
		return res, fmt.Errorf("probe query: %w", err)
	}

	// Writers on the same collection, on another one, and on the series.
	var phase atomic.Int32
	var offset atomic.Int64
	defer func() {
		if back := offset.Load(); back > 0 {
			c.do(context.Background(), "NIL.DEBUG", "CLOCK-ADVANCE", strconv.FormatInt(-back, 10))
		}
	}()
	nowMS := func() int64 { return time.Now().UnixMilli() + skew + offset.Load() }
	wctx, stopWriters := context.WithCancel(ctx)
	writers := []*bgWriter{{name: "TS.MADD"}, {name: "DOC.INSERT same collection"}, {name: "DOC.INSERT other collection"}}
	var wg sync.WaitGroup
	for i, wr := range writers {
		wg.Add(1)
		go func(i int, wr *bgWriter) {
			defer wg.Done()
			switch i {
			case 0:
				runWriter(wctx, tsc, newCmdBuilder("ts", "", bg.hosts), "ts", cfg.bgHosts, cfg.bgEvery, &phase, nowMS, wr)
			case 1:
				runWriter(wctx, c, newCmdBuilder("doc", cfg.ns, bg.hosts), "doc", cfg.bgHosts, cfg.bgEvery, &phase, nowMS, wr)
			case 2:
				runWriter(wctx, c, newCmdBuilder("doc", cfg.otherNS, bg.hosts), "doc", cfg.bgHosts, cfg.bgEvery, &phase, nowMS, wr)
			}
		}(i, wr)
	}
	stopAll := func() {
		stopWriters()
		wg.Wait()
	}

	// Drop the partitions one at a time. Partition k covers
	// [day0 + k days, day0 + k+1 days) and expires once its end is TTL
	// behind the clock.
	var dropErr error
	for k := 0; k < cfg.partitions && dropErr == nil; k++ {
		target := day0.Add(time.Duration(k+1)*day + retentionTTL*time.Second + time.Second)
		cur, err := c.serverNow(ctx)
		if err != nil {
			dropErr = err
			break
		}
		if adv := target.Sub(cur).Milliseconds(); adv > 0 {
			if _, err := c.do(ctx, "NIL.DEBUG", "CLOCK-ADVANCE", strconv.FormatInt(adv, 10)); err != nil {
				dropErr = fmt.Errorf("NIL.DEBUG CLOCK-ADVANCE (start the server with --enable-debug-commands): %w", err)
				break
			}
			offset.Add(adv)
		}
		phase.Store(phaseBefore)
		select {
		case <-time.After(cfg.before):
		case <-ctx.Done():
			dropErr = ctx.Err()
		}
		phase.Store(phaseDuring)
		t0 := time.Now()
		v, err := c.do(ctx, "NIL.TSADMIN", "RETAIN", cfg.ns)
		client := float64(time.Since(t0)) / 1e6
		phase.Store(phaseIdle)
		if err != nil {
			dropErr = fmt.Errorf("NIL.TSADMIN RETAIN %s: %w", cfg.ns, err)
			break
		}
		m := fields(v)
		ms, _ := toFloat(m["ms"])
		d := dropResult{Partition: k, ServerMS: ms, ClientMS: client, Partitions: toInt(m["partitions"]),
			Windows: toInt(m["windows"]), Rows: toInt(m["rows"])}
		res.Drops = append(res.Drops, d)
		fmt.Fprintf(w, "tsbench retention: partition %d dropped in %.2f ms (server %.2f ms), %d rows\n", k, client, ms, d.Rows)
	}
	stopAll()
	for _, wr := range writers {
		b, d := wr.hists[phaseBefore], wr.hists[phaseDuring]
		res.Before[wr.name], res.During[wr.name] = b.summary(), d.summary()
		if p := b.summary().P99; p > 0 {
			res.Ratio[wr.name] = d.summary().P99 / p
		}
		res.Errors += wr.errors
		if res.FirstErr == "" {
			res.FirstErr = wr.first
		}
	}
	if dropErr != nil {
		return res, dropErr
	}
	if res.ProbeAfter, err = median(5, runProbe); err != nil {
		return res, fmt.Errorf("probe query: %w", err)
	}
	return res, nil
}
