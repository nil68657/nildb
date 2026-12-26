package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// W4 HTAP Phase T (design section 10.3, L12 (e)): TS.MADD ingest at a
// fixed offered rate over 40,000 series while an OLTP mix runs (T-A),
// plus back-to-back TS.MRANGE, lastpoint TS.MGET and NIL.AGGREGATE
// buckets (T-B), plus one held lease (T-C), and T-B with the analytic
// throttle and IO_LOW off (T-D).

type htapConfig struct {
	addr       string
	rates      []int
	phases     []string
	seconds    time.Duration
	scale      int
	perCmd     int
	conns      int
	db         int
	oltpConns  int
	oltpKeys   int
	oltpNS     string
	afterLease time.Duration
	seed       int64
	flush      bool
	poll       time.Duration
	timeout    time.Duration
}

func addHTAPFlags(fs *flag.FlagSet, c *htapConfig) (rates, phases *string) {
	fs.StringVar(&c.addr, "addr", "127.0.0.1:6380", "NilDB address")
	rates = fs.String("rate", "100000,500000,1000000", "offered TS.MADD samples per second, comma-separated")
	phases = fs.String("phase", "A,B,C,D", "phases to run, comma-separated; B, C and D are compared with A at the same rate")
	fs.DurationVar(&c.seconds, "seconds", 300*time.Second, "length of each phase")
	fs.IntVar(&c.scale, "scale", 4000, "hosts; the series are scale x 10")
	fs.IntVar(&c.perCmd, "per-cmd", 1000, "samples per TS.MADD, a multiple of 10")
	fs.IntVar(&c.conns, "conns", 16, "ingest connections")
	fs.IntVar(&c.db, "db", 2, "Redis database of the HTAP series and OLTP keys")
	fs.IntVar(&c.oltpConns, "oltp-conns", 8, "connections running the OLTP mix back to back")
	fs.IntVar(&c.oltpKeys, "oltp-keys", 10000, "keys of each OLTP type and documents of the OLTP collection")
	fs.StringVar(&c.oltpNS, "oltp-ns", "tsbench.oltp", "ordinary collection DOC.GET reads")
	fs.DurationVar(&c.afterLease, "after-lease", 10*time.Minute, "wait after T-C releases its lease before reading SST bytes")
	fs.Int64Var(&c.seed, "seed", 1, "generator seed")
	fs.BoolVar(&c.flush, "flush", true, "FLUSHDB the HTAP database and recreate the series first")
	fs.DurationVar(&c.poll, "poll", time.Second, "how often INFO rocksdb is read")
	fs.DurationVar(&c.timeout, "timeout", time.Minute, "read timeout of one command")
	return rates, phases
}

func (c *htapConfig) resolve(rates, phases string) error {
	c.rates = nil
	for _, s := range strings.Split(rates, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n <= 0 {
			return fmt.Errorf("-rate %q is not a positive integer", s)
		}
		c.rates = append(c.rates, n)
	}
	c.phases = nil
	for _, p := range strings.Split(phases, ",") {
		p = strings.ToUpper(strings.TrimSpace(p))
		if !contains([]string{"A", "B", "C", "D"}, p) {
			return fmt.Errorf("-phase %q is not A, B, C or D", p)
		}
		c.phases = append(c.phases, p)
	}
	if c.perCmd < numFields || c.perCmd%numFields != 0 {
		return fmt.Errorf("-per-cmd must be a multiple of 10")
	}
	return nil
}

// htapResult is one phase at one rate.
type htapResult struct {
	Phase             string
	Rate              int
	Offered, Achieved float64 // samples per second
	Behind            time.Duration
	MADD              latency
	ServerMADDp99us   float64
	OLTP              map[string]latency
	OLTPOps           float64 // OLTP operations per second
	Queries           map[string]latency
	Stops, Delays     int64
	MaxL0             int64
	WriteStopped      bool
	FreshChecks       int64
	FreshMisses       int64
	MRANGEWaits       int64 // INFO timeseries ts_mrange_waits during the phase
	MRANGEUnslotted   int64 // ts_mrange_unslotted: TS.MRANGE calls that ran after the 1 s wait without a slot
	Admission         int64
	PinnedBytes       int64 // T-C: ts_bytes_since_created of the lease when released
	SSTAtRelease      int64 // T-C: SST bytes of ts when the lease is released
	SSTAfter          int64 // T-C: the same after -after-lease
	Errors            int64
	FirstErr          string
}

func cmdHTAP(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("htap", flag.ExitOnError)
	var c htapConfig
	rates, phases := addHTAPFlags(fs, &c)
	fs.Parse(args)
	if err := c.resolve(*rates, *phases); err != nil {
		return err
	}
	t := &tally{}
	rs, err := runHTAP(ctx, c, t, w)
	fmt.Fprint(w, renderHTAP(rs))
	if err != nil {
		return err
	}
	for _, r := range rs {
		if r.FreshMisses > 0 || r.Admission > 0 {
			return fmt.Errorf("phase T-%s at %d/s: %d freshness misses, %d admission refusals", r.Phase, r.Rate, r.FreshMisses, r.Admission)
		}
	}
	return nil
}

// pacing is one paced TS.MADD ingest.
type pacing struct {
	rate    int // offered samples per second
	perCmd  int
	conns   int
	seconds time.Duration
}

// ingestStats is what a paced ingest measured.
type ingestStats struct {
	offered, achieved float64
	commands, samples int64
	behind            time.Duration // the worst lag of a send behind its schedule
	hist              *hist
	errors            int64
	firstErr          string
}

// paceIngest sends TS.MADD commands of p.perCmd samples on a fixed
// schedule, command i at start + i*perCmd/rate, over p.conns connections.
// Rows come from g; their timestamps advance by one tick per scale rows.
// A block of hosts always goes through the same sender, which waits for
// each reply, so every series receives its samples in time order, as the
// W1 load and the TSBS loaders send them. It stops when the schedule ends
// or ctx does.
func paceIngest(ctx context.Context, c *client, g *generator, p pacing) ingestStats {
	st := ingestStats{hist: newHist()}
	rowsPerCmd := p.perCmd / numFields
	step := time.Duration(float64(time.Second) * float64(p.perCmd) / float64(p.rate))
	total := int64(p.seconds / step)
	st.offered = float64(p.perCmd) / step.Seconds()
	type job struct {
		args []any
		due  time.Time
	}
	jobs := make([]chan job, p.conns)
	for i := range jobs {
		jobs[i] = make(chan job, 2)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	var behind atomic.Int64
	for i := 0; i < p.conns; i++ {
		wg.Add(1)
		go func(in chan job) {
			defer wg.Done()
			h := newHist()
			var cmds, samples, errs int64
			var first string
			for j := range in {
				if d := time.Until(j.due); d > 0 {
					time.Sleep(d)
				} else if lag := int64(-d); lag > behind.Load() {
					behind.Store(lag)
				}
				t0 := time.Now()
				v, err := c.rdb.Do(ctx, j.args...).Result()
				h.record(time.Since(t0))
				n := (len(j.args) - 1) / 3
				if err == nil {
					err = checkReply("ts", v, n)
				}
				if err != nil {
					errs++
					if first == "" {
						first = err.Error()
					}
					continue
				}
				cmds++
				samples += int64(n)
			}
			mu.Lock()
			st.hist.merge(h)
			st.commands += cmds
			st.samples += samples
			st.errors += errs
			if st.firstErr == "" {
				st.firstErr = first
			}
			mu.Unlock()
		}(jobs[i])
	}
	b := newCmdBuilder("ts", "", g.hosts)
	start := time.Now()
	rows := make([]row, 0, rowsPerCmd)
	var r row
	sent := int64(0)
	for sent < total && ctx.Err() == nil {
		// A server that falls behind gets no more commands once the
		// schedule is over; the shortfall shows in achieved and behind.
		if time.Since(start) >= p.seconds {
			break
		}
		rows = rows[:0]
		for len(rows) < rowsPerCmd && g.Next(&r) {
			rows = append(rows, r)
		}
		if len(rows) == 0 {
			break
		}
		due := start.Add(time.Duration(sent) * step)
		if d := time.Until(due); d > time.Millisecond {
			time.Sleep(d - time.Millisecond)
		}
		select {
		case jobs[rows[0].host/rowsPerCmd%p.conns] <- job{args: b.madd(rows, 0, numFields), due: due}:
		case <-ctx.Done():
		}
		sent++
	}
	for _, ch := range jobs {
		close(ch)
	}
	wg.Wait()
	elapsed := max(time.Since(start), time.Duration(total)*step)
	st.achieved = float64(st.samples) / elapsed.Seconds()
	st.behind = time.Duration(behind.Load())
	return st
}

// oltpMix runs GET, SET, HSET, ZADD and DOC.GET by _id back to back on n
// connections until ctx ends, and returns per-command latency, the
// operations per second, and the errors with the first of them.
func oltpMix(ctx context.Context, c *client, n, keys int, ns string, seed int64) (map[string]*hist, float64, int64, string) {
	ops := []string{"GET", "SET", "HSET", "ZADD", "DOC.GET"}
	out := map[string]*hist{}
	for _, op := range ops {
		out[op] = newHist()
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	var total, errs atomic.Int64
	var first string
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed + int64(i)))
			mine := map[string]*hist{}
			for _, op := range ops {
				mine[op] = newHist()
			}
			for j := 0; ctx.Err() == nil; j++ {
				op := ops[j%len(ops)]
				k := strconv.Itoa(r.Intn(keys))
				var args []any
				switch op {
				case "GET":
					args = []any{"GET", "oltp:s:" + k}
				case "SET":
					args = []any{"SET", "oltp:s:" + k, strconv.Itoa(j)}
				case "HSET":
					args = []any{"HSET", "oltp:h:" + k, "f", strconv.Itoa(j)}
				case "ZADD":
					args = []any{"ZADD", "oltp:z", strconv.Itoa(j), "m" + k}
				case "DOC.GET":
					args = []any{"DOC.GET", ns, k}
				}
				t0 := time.Now()
				if _, err := c.do(ctx, args...); err != nil {
					if ctx.Err() != nil {
						break
					}
					if errs.Add(1) == 1 {
						mu.Lock()
						first = op + ": " + err.Error()
						mu.Unlock()
					}
				}
				mine[op].record(time.Since(t0))
				total.Add(1)
			}
			mu.Lock()
			for op, h := range mine {
				out[op].merge(h)
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	return out, float64(total.Load()) / time.Since(start).Seconds(), errs.Load(), first
}

// prepareHTAP creates the series (with a marker key for freshness checks)
// and the OLTP data.
func prepareHTAP(ctx context.Context, c *client, cfg htapConfig, hosts []host) error {
	if cfg.flush {
		if _, err := c.do(ctx, "FLUSHDB"); err != nil {
			return fmt.Errorf("FLUSHDB: %w", err)
		}
		if _, err := createKeys(ctx, c, hosts); err != nil {
			return err
		}
		if _, err := c.do(ctx, "TS.CREATE", markerKey, "LABELS", "tsbench", "marker"); err != nil {
			return fmt.Errorf("TS.CREATE %s: %w", markerKey, err)
		}
	}
	p := c.rdb.Pipeline()
	for i := 0; i < cfg.oltpKeys; i++ {
		k := strconv.Itoa(i)
		p.Do(ctx, "SET", "oltp:s:"+k, k)
		p.Do(ctx, "HSET", "oltp:h:"+k, "f", k)
		p.Do(ctx, "ZADD", "oltp:z", k, "m"+k)
		if p.Len() >= 3000 {
			if _, err := p.Exec(ctx); err != nil {
				return fmt.Errorf("OLTP keys: %w", err)
			}
		}
	}
	if p.Len() > 0 {
		if _, err := p.Exec(ctx); err != nil {
			return fmt.Errorf("OLTP keys: %w", err)
		}
	}
	if _, err := c.do(ctx, "DOC.DROP", cfg.oltpNS); err != nil {
		return fmt.Errorf("DOC.DROP %s: %w", cfg.oltpNS, err)
	}
	for i := 0; i < cfg.oltpKeys; i += 500 {
		args := []any{"DOC.INSERT", cfg.oltpNS}
		for j := i; j < min(i+500, cfg.oltpKeys); j++ {
			args = append(args, `{"_id":`+strconv.Itoa(j)+`,"v":`+strconv.Itoa(j)+`}`)
		}
		if _, err := c.do(ctx, args...); err != nil {
			return fmt.Errorf("DOC.INSERT %s: %w", cfg.oltpNS, err)
		}
	}
	return nil
}

// markerKey is the series the freshness checks write to.
const markerKey = "tsbench_marker"

// freshness writes a marker sample and checks that TS.MRANGE, TS.MGET and
// NIL.AGGREGATE read it right after (design section 5.11: freshness 0).
// One tracker serves every phase of a run, so marker timestamps only
// grow: checks can come faster than one per millisecond, and the
// duplicate policy BLOCK refuses a second sample at one timestamp.
type freshness struct {
	c      *client
	db     int
	lastMS int64
	n      int64
}

// newFreshness starts after the marker's last sample, if it has one.
func newFreshness(ctx context.Context, c *client, db int) *freshness {
	f := &freshness{c: c, db: db}
	if v, err := c.do(ctx, "TS.GET", markerKey); err == nil {
		if a, ok := v.([]any); ok && len(a) == 2 {
			f.lastMS = toInt(a[0])
		}
	}
	return f
}

func (f *freshness) check(ctx context.Context) (checks, misses int64, err error) {
	now, err := f.c.serverNow(ctx)
	if err != nil {
		return 0, 0, err
	}
	ts := max(now.UnixMilli(), f.lastMS+1)
	f.lastMS = ts
	f.n++
	s := strconv.FormatInt(ts, 10)
	if _, err := f.c.do(ctx, "TS.ADD", markerKey, s, strconv.FormatInt(f.n, 10)); err != nil {
		return 0, 0, fmt.Errorf("TS.ADD %s: %w", markerKey, err)
	}
	seen := func(v any, mget bool) bool {
		ss, err := parseSeries(v, mget)
		if err != nil {
			return false
		}
		for _, x := range ss {
			for _, p := range x.samples {
				if p.ts == ts {
					return true
				}
			}
		}
		return false
	}
	if v, err := f.c.do(ctx, "TS.MRANGE", s, s, "FILTER", "tsbench=marker"); err != nil || !seen(v, false) {
		misses++
	}
	if v, err := f.c.do(ctx, "TS.MGET", "FILTER", "tsbench=marker"); err != nil || !seen(v, true) {
		misses++
	}
	p := `[{"$match":{"meta.__key":"` + markerKey + `","time":` + jdate(ts) + `}},{"$count":"n"}]`
	docs, err := cursorDocs(ctx, f.c, []string{"NIL.AGGREGATE", strconv.Itoa(f.db) + ".__ts", p})
	if err != nil || len(docs) != 1 || numberOf(docs[0].Lookup("n")) != 1 {
		misses++
	}
	if ctx.Err() != nil {
		return 0, 0, nil // the phase ended during the check
	}
	return 3, misses, nil
}

// queryLoop runs T-B's queries back to back until ctx ends: a freshness
// check, then single-groupby-1-1-1 and double-groupby-all as TS.MRANGE
// with 5-minute max buckets (L12 (e)), lastpoint as TS.MGET, and the same
// buckets through NIL.AGGREGATE on the hidden collection.
func queryLoop(ctx context.Context, c *client, f *freshness, db, scale int, fromMS int64, seed int64) (map[string]*hist, int64, int64, int64, string) {
	hs := map[string]*hist{}
	rec := func(name string, d time.Duration) {
		if hs[name] == nil {
			hs[name] = newHist()
		}
		hs[name].record(d)
	}
	r := rand.New(rand.NewSource(seed))
	var checks, misses, errs int64
	var first string
	note := func(err error) {
		if err != nil && ctx.Err() == nil {
			errs++
			if first == "" {
				first = err.Error()
			}
		}
	}
	nowMS := func() string {
		now, err := c.serverNow(ctx)
		if err != nil {
			return "+"
		}
		return strconv.FormatInt(now.UnixMilli(), 10)
	}
	for ctx.Err() == nil {
		n, m, err := f.check(ctx)
		checks, misses = checks+n, misses+m
		note(err)
		end := nowMS()
		host := "hostname=host_" + strconv.Itoa(r.Intn(scale))
		from := strconv.FormatInt(fromMS, 10)
		queries := []struct {
			name string
			args []string
		}{
			{"single-groupby-1-1-1", []string{"TS.MRANGE", from, end, "AGGREGATION", "max", "300000", "FILTER",
				"measurement=cpu", "fieldname=usage_user", host}},
			{"double-groupby-all", []string{"TS.MRANGE", from, end, "AGGREGATION", "max", "300000", "FILTER",
				"measurement=cpu", "GROUPBY", "hostname", "REDUCE", "max"}},
			{"lastpoint", []string{"TS.MGET", "SELECTED_LABELS", "hostname", "fieldname", "FILTER", "measurement=cpu", "hostname!="}},
			{"nil.aggregate buckets", []string{"NIL.AGGREGATE", strconv.Itoa(db) + ".__ts",
				`[{"$match":{"meta.fieldname":"usage_user","time":{"$gte":` + jdate(fromMS) + `}}},` +
					`{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"minute","binSize":5}},"max":{"$max":"$value"}}}]`,
				"BATCH", "100000"}},
		}
		for _, q := range queries {
			if ctx.Err() != nil {
				break
			}
			t0 := time.Now()
			var err error
			if q.args[0] == "NIL.AGGREGATE" {
				_, err = cursorDocs(ctx, c, q.args)
			} else {
				_, err = c.doStrings(ctx, q.args)
			}
			rec(q.name, time.Since(t0))
			note(err)
		}
	}
	return hs, checks, misses, errs, first
}

// runHTAP runs every phase at every rate.
func runHTAP(ctx context.Context, cfg htapConfig, t *tally, w io.Writer) ([]*htapResult, error) {
	pool := cfg.conns + cfg.oltpConns + 8
	c := dial(cfg.addr, cfg.db, pool, cfg.timeout, t)
	defer c.close()
	g0 := newGenerator(genConfig{scale: cfg.scale, start: time.Now(), duration: time.Second, interval: time.Second, seed: cfg.seed})
	if err := prepareHTAP(ctx, c, cfg, g0.hosts); err != nil {
		return nil, err
	}
	fresh := newFreshness(ctx, c, cfg.db)
	var out []*htapResult
	baseline := map[int]*htapResult{}
	for _, rate := range cfg.rates {
		for _, phase := range cfg.phases {
			r, err := runPhase(ctx, c, cfg, t, fresh, phase, rate)
			if r != nil {
				out = append(out, r)
				if phase == "A" {
					baseline[rate] = r
				}
				fmt.Fprintf(w, "tsbench htap: T-%s at %d/s: achieved %.0f/s, TS.MADD p99 %.2f ms, %d freshness misses\n",
					phase, rate, r.Achieved, r.MADD.P99, r.FreshMisses)
			}
			if err != nil {
				return out, err
			}
		}
	}
	return out, nil
}

// runPhase runs one phase at one rate.
func runPhase(ctx context.Context, c *client, cfg htapConfig, t *tally, fresh *freshness, phase string, rate int) (*htapResult, error) {
	res := &htapResult{Phase: phase, Rate: rate, PinnedBytes: -1, SSTAtRelease: -1, SSTAfter: -1}
	now, err := c.serverNow(ctx)
	if err != nil {
		return nil, err
	}
	// One tick writes every series once; ticks are spaced so the series
	// together receive rate samples per second.
	series := cfg.scale * numFields
	tick := time.Duration(float64(time.Second) * float64(series) / float64(rate)).Truncate(time.Millisecond)
	if tick < time.Millisecond {
		return nil, fmt.Errorf("%d samples/s over %d series needs ticks under 1 ms", rate, series)
	}
	g := newGenerator(genConfig{scale: cfg.scale, start: now, duration: cfg.seconds + time.Minute, interval: tick, seed: cfg.seed})
	if phase == "D" {
		restore, err := setKnobs(ctx, c, map[string]string{"nildb.analytics-read-bps": "0", "nildb.ts-scan-io-low": "no"})
		if err != nil {
			return nil, err
		}
		defer restore()
	}
	var lease string
	if phase == "C" {
		v, err := c.do(ctx, "NIL.SNAPSHOT", "CREATE", "TTL", "600")
		if err != nil {
			return nil, fmt.Errorf("NIL.SNAPSHOT CREATE: %w", err)
		}
		lease = fmt.Sprint(fields(v)["id"])
	}
	c.do(ctx, "CONFIG", "RESETSTAT")
	rocksBefore, _ := c.rocks(ctx)
	admissionBefore := t.admission.Load()
	tsBefore, _ := c.info(ctx, "timeseries")

	pctx, cancel := context.WithTimeout(ctx, cfg.seconds)
	defer cancel()
	pollDone := pollRocks(pctx, c, cfg.poll)
	var wg sync.WaitGroup
	var oltp map[string]*hist
	var oltpErrs int64
	var oltpFirst string
	wg.Add(1)
	go func() {
		defer wg.Done()
		oltp, res.OLTPOps, oltpErrs, oltpFirst = oltpMix(pctx, c, cfg.oltpConns, cfg.oltpKeys, cfg.oltpNS, cfg.seed)
	}()
	var qh map[string]*hist
	if phase != "A" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var errs int64
			var first string
			qh, res.FreshChecks, res.FreshMisses, errs, first = queryLoop(pctx, c, fresh, cfg.db, cfg.scale, now.UnixMilli(), cfg.seed)
			res.Errors += errs
			if res.FirstErr == "" {
				res.FirstErr = first
			}
		}()
	}
	// The ingest ends with its own schedule; pctx stops the OLTP mix and
	// the queries.
	ing := paceIngest(ctx, c, g, pacing{rate: rate, perCmd: cfg.perCmd, conns: cfg.conns, seconds: cfg.seconds})
	cancel()
	wg.Wait()
	res.MaxL0, res.WriteStopped = pollDone()
	res.Offered, res.Achieved, res.Behind = ing.offered, ing.achieved, ing.behind
	res.MADD = ing.hist.summary()
	res.Errors += ing.errors + oltpErrs
	for _, e := range []string{ing.firstErr, oltpFirst} {
		if res.FirstErr == "" {
			res.FirstErr = e
		}
	}
	res.OLTP = map[string]latency{}
	for op, h := range oltp {
		res.OLTP[op] = h.summary()
	}
	res.Queries = map[string]latency{}
	for name, h := range qh {
		res.Queries[name] = h.summary()
	}
	if cs, err := c.commandStats(ctx); err == nil {
		res.ServerMADDp99us = cs["ts.madd"].P99
	}
	if after, err := c.rocks(ctx); err == nil {
		res.Stops, res.Delays = after.Stops-rocksBefore.Stops, after.Delays-rocksBefore.Delays
	}
	res.Admission = t.admission.Load() - admissionBefore
	if tsAfter, err := c.info(ctx, "timeseries"); err == nil && tsBefore != nil {
		res.MRANGEWaits = infoInt(tsAfter, "ts_mrange_waits") - infoInt(tsBefore, "ts_mrange_waits")
		res.MRANGEUnslotted = infoInt(tsAfter, "ts_mrange_unslotted") - infoInt(tsBefore, "ts_mrange_unslotted")
	}
	if lease != "" {
		if v, err := c.do(ctx, "NIL.SNAPSHOT", "LIST"); err == nil {
			list, _ := v.([]any)
			for _, l := range list {
				if m := fields(l); fmt.Sprint(m["id"]) == lease {
					res.PinnedBytes = toInt(m["ts_bytes_since_created"])
				}
			}
		}
		res.SSTAtRelease = c.property(ctx, "rocksdb.total-sst-files-size", "ts")
		if _, err := c.do(ctx, "NIL.SNAPSHOT", "RELEASE", lease); err != nil {
			return res, fmt.Errorf("NIL.SNAPSHOT RELEASE: %w", err)
		}
		select {
		case <-time.After(cfg.afterLease):
		case <-ctx.Done():
			return res, ctx.Err()
		}
		c.do(ctx, "ROCKS.FLUSH", "CF", "ts")
		res.SSTAfter = c.property(ctx, "rocksdb.total-sst-files-size", "ts")
	}
	return res, nil
}

// setKnobs sets runtime knobs with CONFIG SET and returns a function that
// puts back the values CONFIG GET read first.
func setKnobs(ctx context.Context, c *client, knobs map[string]string) (func(), error) {
	old := map[string]string{}
	for k, v := range knobs {
		got, err := c.do(ctx, "CONFIG", "GET", k)
		if err != nil {
			return nil, fmt.Errorf("CONFIG GET %s: %w", k, err)
		}
		if prev, ok := fields(got)[k]; ok {
			old[k] = fmt.Sprint(prev)
		}
		if _, err := c.do(ctx, "CONFIG", "SET", k, v); err != nil {
			return nil, fmt.Errorf("CONFIG SET %s %s: %w", k, v, err)
		}
	}
	return func() {
		for k, v := range old {
			c.do(context.Background(), "CONFIG", "SET", k, v)
		}
	}, nil
}
