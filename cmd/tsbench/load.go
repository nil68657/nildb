// forkCommand is ported from the RedisTimeSeries fork of TSBS,
// github.com/RedisTimeSeries/tsbs at commit
// 1af2981f8f0c7882885055968ab71aa06cd9e886 (branch redistimeseries-devops),
// cmd/tsbs_load_redistimeseries/scan.go, buildCommand. Licence: MIT,
// Copyright (c) 2017-2021 Timescale, Inc. and (c) 2016 InfluxData; the full
// text is LICENSE-tsbs.txt in this directory. Modified by NilDB: it returns
// the argument vector instead of a radix action. The rest of this file is
// NilDB code.

package main

import (
	"context"
	"errors"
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

// forkCommand turns one line of the fork's data file into the command
// its 2022 loader sends: the slot is dropped, a TS.CREATE gets the
// compression token right after its key, and a TS.MADD counts (len-2)/3
// samples.
func forkCommand(line, compression string) (args []string, samples int) {
	t := strings.Split(line, " ")
	if len(t) < 2 {
		return nil, 0
	}
	switch t[1] {
	case "TS.CREATE":
		t = append([]string{t[0], t[1], t[2], compression}, t[3:]...)
	case "TS.MADD":
		samples = (len(t) - 2) / 3
	}
	return t[1:], samples
}

type loadConfig struct {
	addr     string
	path     string // ts or doc
	gen      genConfig
	perCmd   int
	conns    int
	late     float64
	db       int    // Redis database of the ts path
	ns       string // collection of the doc path
	flush    bool
	seal     bool
	sealWait time.Duration
	count    bool
	poll     time.Duration
	timeout  time.Duration
}

func addLoadFlags(fs *flag.FlagSet, c *loadConfig) {
	fs.StringVar(&c.addr, "addr", "127.0.0.1:6380", "NilDB address")
	fs.StringVar(&c.path, "path", "ts", "ts: TS.CREATE and TS.MADD as the RedisTimeSeries fork sends them; doc: DOC.INSERT of PR #173 documents")
	addGenFlags(fs, &c.gen)
	fs.IntVar(&c.perCmd, "per-cmd", 1000, "samples per command; must divide 10 or be a multiple of 10 (a document holds 10)")
	fs.IntVar(&c.conns, "conns", 32, "connections; a host's rows always use the same one")
	fs.Float64Var(&c.late, "late", 0, "fraction of rows held back 1 to 60 ticks")
	fs.IntVar(&c.db, "db", 0, "Redis database for the ts path")
	fs.StringVar(&c.ns, "ns", "tsbs.cpu", "collection for the doc path")
	fs.BoolVar(&c.flush, "flush", false, "FLUSHDB (ts) or DOC.DROP (doc) before loading; without it the target must be empty")
	fs.BoolVar(&c.seal, "seal", true, "after the load, wait for the sealer, then NIL.TSADMIN SEAL")
	fs.DurationVar(&c.sealWait, "seal-wait", 2*time.Minute, "longest wait for sealableWindows to reach 0")
	fs.BoolVar(&c.count, "count", true, "count the samples on the server after the load")
	fs.DurationVar(&c.poll, "poll", time.Second, "how often INFO rocksdb is read for L0 and write stops")
	fs.DurationVar(&c.timeout, "timeout", 5*time.Minute, "read and write timeout of one command")
}

// statsNS is the namespace NIL.TSADMIN and NIL.COUNT name for the load.
func (c loadConfig) statsNS() string {
	if c.path == "ts" {
		return strconv.Itoa(c.db) + ".__ts"
	}
	return c.ns
}

// shape returns the rows per command and, for -per-cmd below 10 on the ts
// path, the samples per command a row is split into.
func (c loadConfig) shape() (rowsPerCmd, split int, err error) {
	switch {
	case c.perCmd < 1:
		return 0, 0, fmt.Errorf("-per-cmd must be positive")
	case c.perCmd%numFields == 0:
		return c.perCmd / numFields, 0, nil
	case numFields%c.perCmd == 0:
		if c.path == "doc" {
			return 1, 0, nil // a document carries all ten samples
		}
		return 1, c.perCmd, nil
	}
	return 0, 0, fmt.Errorf("-per-cmd %d neither divides 10 nor is a multiple of it", c.perCmd)
}

// loadResult is one W1 run.
type loadResult struct {
	Path                    string
	Scale                   int
	Duration                time.Duration
	PerCmd, Conns           int
	Late                    float64
	Rows, Samples, Commands int64
	LateRows, Creates       int64
	CreateTime, Elapsed     time.Duration
	Client                  latency
	ServerP99us             float64 // INFO commandstats p99 of TS.MADD or DOC.INSERT
	Stops, Delays           int64   // write stalls during the load
	StallMicros             int64   // rocksdb.stall.micros delta, -1 without --rocks-stats
	WALBytes, CompactBytes  int64   // ROCKS.STATS deltas, -1 without --rocks-stats
	MaxL0                   int64
	WriteStopped            bool
	SSTBytes                int64         // growth of the ts column family's SST files after a flush
	SealLag                 time.Duration // until sealableWindows was 0; -1 when the wait ran out
	SealMS                  float64       // the NIL.TSADMIN SEAL reply's ms
	ServerLateRows          int64         // INFO timeseries ts_late_rows during the load; -1 when not reported
	WatermarkLagMS          int64         // INFO timeseries ts_watermark_lag_ms when the load ends; -1 when not reported
	Counted                 int64         // samples the server counts after the load; -1 not checked
	LoadAvg                 string
}

func (r *loadResult) samplesPerSec() float64 {
	if r.Elapsed <= 0 {
		return 0
	}
	return float64(r.Samples) / r.Elapsed.Seconds()
}

func (r *loadResult) bytesPerSample() float64 {
	if r.Samples == 0 || r.SSTBytes < 0 {
		return 0
	}
	return float64(r.SSTBytes) / float64(r.Samples)
}

func cmdLoad(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	var c loadConfig
	addLoadFlags(fs, &c)
	fs.Parse(args)
	r, err := runLoad(ctx, c, w)
	if r != nil {
		fmt.Fprint(w, renderLoads([]*loadResult{r}))
	}
	if err != nil {
		return err
	}
	if c.count && r.Counted != r.Samples {
		return fmt.Errorf("the server counts %d samples, %d were generated", r.Counted, r.Samples)
	}
	return nil
}

// cmdBuilder turns rows into one TS.MADD or DOC.INSERT.
type cmdBuilder struct {
	path  string
	ns    string
	hosts []host
	small [101]string // "0" to "100", the range of every generated value
	buf   []byte
}

func newCmdBuilder(path, ns string, hosts []host) *cmdBuilder {
	b := &cmdBuilder{path: path, ns: ns, hosts: hosts}
	for i := range b.small {
		b.small[i] = strconv.Itoa(i)
	}
	return b
}

func (b *cmdBuilder) value(v int64) string {
	if v >= 0 && v <= 100 {
		return b.small[v]
	}
	return strconv.FormatInt(v, 10)
}

// madd builds TS.MADD for fields [from, to) of every row.
func (b *cmdBuilder) madd(rows []row, from, to int) []any {
	args := make([]any, 0, 1+3*len(rows)*(to-from))
	args = append(args, "TS.MADD")
	for i := range rows {
		r := &rows[i]
		h := &b.hosts[r.host]
		ts := strconv.FormatInt(r.ts, 10)
		for f := from; f < to; f++ {
			args = append(args, h.keys[f], ts, b.value(r.vals[f]))
		}
	}
	return args
}

// insert builds DOC.INSERT ns with one document per row.
func (b *cmdBuilder) insert(rows []row) []any {
	args := make([]any, 0, 2+len(rows))
	args = append(args, "DOC.INSERT", b.ns)
	for i := range rows {
		b.buf = appendDoc(b.buf[:0], &b.hosts[rows[i].host], &rows[i])
		args = append(args, string(b.buf))
	}
	return args
}

// commands returns the commands that carry rows, and the samples each
// carries. split is the samples per command when one row is split.
func (b *cmdBuilder) commands(rows []row, split int) ([][]any, []int) {
	if b.path == "doc" {
		return [][]any{b.insert(rows)}, []int{len(rows) * numFields}
	}
	if split == 0 {
		return [][]any{b.madd(rows, 0, numFields)}, []int{len(rows) * numFields}
	}
	var cmds [][]any
	var n []int
	for f := 0; f < numFields; f += split {
		cmds = append(cmds, b.madd(rows, f, f+split))
		n = append(n, split*len(rows))
	}
	return cmds, n
}

// checkReply reports whether a TS.MADD or DOC.INSERT reply acknowledged
// every sample. A TS.MADD slot error fails the load, as it stops the 2022
// fork's loader (design A30).
func checkReply(path string, v any, samples int) error {
	a, ok := v.([]any)
	if !ok {
		return fmt.Errorf("unexpected reply %T", v)
	}
	if path == "doc" {
		docs := int64(samples / numFields)
		if len(a) != 3 || toInt(a[0]) != docs {
			return fmt.Errorf("DOC.INSERT of %d documents replied %v", docs, v)
		}
		if errs, _ := a[2].([]any); len(errs) > 0 {
			return fmt.Errorf("DOC.INSERT writeErrors: %v", errs)
		}
		return nil
	}
	if len(a) != samples {
		return fmt.Errorf("TS.MADD of %d samples replied %d slots", samples, len(a))
	}
	for i, x := range a {
		if err, ok := x.(error); ok {
			return fmt.Errorf("TS.MADD slot %d: %v", i, err)
		}
	}
	return nil
}

// feed sends the generator's rows, with late rows held back, to the
// connection of each row's host in batches of rowsPerCmd rows. It returns
// the number of rows it held back.
func feed(ctx context.Context, g *generator, out []chan []row, rowsPerCmd int, late float64, seed int64) int64 {
	defer func() {
		for _, ch := range out {
			close(ch)
		}
	}()
	pending := make([][]row, len(out))
	send := func(r row) bool {
		i := r.host % len(out)
		pending[i] = append(pending[i], r)
		if len(pending[i]) < rowsPerCmd {
			return true
		}
		select {
		case out[i] <- pending[i]:
		case <-ctx.Done():
			return false
		}
		pending[i] = make([]row, 0, rowsPerCmd)
		return true
	}
	const ring = 61 // a row is held 1 to 60 ticks
	held := make([][]row, ring)
	lr := rand.New(rand.NewSource(seed ^ 0x5eed1a7e))
	var cur, nLate int64
	release := func() bool {
		cur++
		for _, x := range held[cur%ring] {
			if !send(x) {
				return false
			}
		}
		held[cur%ring] = held[cur%ring][:0]
		return true
	}
	var r row
	for g.Next(&r) {
		ep := (r.ts - g.t0) / g.dt
		for cur < ep {
			if !release() {
				return nLate
			}
		}
		if late > 0 && lr.Float64() < late {
			d := 1 + int64(lr.Intn(60))
			held[(ep+d)%ring] = append(held[(ep+d)%ring], r)
			nLate++
			continue
		}
		if !send(r) {
			return nLate
		}
	}
	for i := 1; i < ring; i++ {
		if !release() {
			return nLate
		}
	}
	for i, p := range pending {
		if len(p) == 0 {
			continue
		}
		select {
		case out[i] <- p:
		case <-ctx.Done():
			return nLate
		}
	}
	return nLate
}

// sendResult is what one connection's worker measured.
type sendResult struct {
	hist              *hist
	commands, samples int64
	err               error
}

// sendRows runs one worker per channel: it turns each batch into commands,
// sends them one at a time and checks each reply. The first failure
// cancels ctx through stop. acked counts acknowledged samples as they
// come back.
func sendRows(ctx context.Context, c *client, path, ns string, hosts []host, in []chan []row, split int,
	acked *atomic.Int64, stop context.CancelFunc) []sendResult {
	res := make([]sendResult, len(in))
	var wg sync.WaitGroup
	for i := range in {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := &res[i]
			r.hist = newHist()
			b := newCmdBuilder(path, ns, hosts)
			for rows := range in[i] {
				if r.err != nil {
					continue // drain so feed never blocks
				}
				cmds, n := b.commands(rows, split)
				for j, args := range cmds {
					t0 := time.Now()
					v, err := c.rdb.Do(ctx, args...).Result()
					r.hist.record(time.Since(t0))
					if err == nil {
						err = checkReply(path, v, n[j])
					}
					if err != nil {
						r.err = fmt.Errorf("%v: %w", args[0], err)
						stop()
						break
					}
					r.commands++
					r.samples += int64(n[j])
					acked.Add(int64(n[j]))
				}
			}
		}(i)
	}
	wg.Wait()
	return res
}

// prepare empties or checks the target and, on the doc path, creates the
// time-series collection.
func prepare(ctx context.Context, c *client, cfg loadConfig, ttl int64) error {
	if cfg.path == "ts" {
		if cfg.flush {
			if _, err := c.do(ctx, "FLUSHDB"); err != nil {
				return fmt.Errorf("FLUSHDB: %w", err)
			}
		}
		v, err := c.do(ctx, "DBSIZE")
		if err != nil {
			return fmt.Errorf("DBSIZE: %w", err)
		}
		if n := toInt(v); n > 0 {
			return fmt.Errorf("database %d holds %d keys; the fork's load needs an empty one (design A30), so pass -flush or use an empty data directory", cfg.db, n)
		}
		return nil
	}
	if cfg.flush {
		if _, err := c.do(ctx, "DOC.DROP", cfg.ns); err != nil {
			return fmt.Errorf("DOC.DROP %s: %w", cfg.ns, err)
		}
	}
	args := []any{"DOC.CREATE", cfg.ns, "TIMESERIES", "TIMEFIELD", "time", "METAFIELD", "tags"}
	if ttl > 0 {
		args = append(args, "EXPIREAFTERSECONDS", strconv.FormatInt(ttl, 10))
	}
	if _, err := c.do(ctx, args...); err != nil {
		return fmt.Errorf("DOC.CREATE %s: %w", cfg.ns, err)
	}
	return nil
}

// createKeys sends TS.CREATE for every series as the fork's loader does,
// "TS.CREATE {host_0}_cpu_usage_user compressed LABELS <12 pairs>", in
// pipelines of 1,000.
func createKeys(ctx context.Context, c *client, hosts []host) (int64, error) {
	var n int64
	p := c.rdb.Pipeline()
	flush := func() error {
		cmds, err := p.Exec(ctx)
		for _, cmd := range cmds {
			if cmd.Err() != nil {
				return fmt.Errorf("TS.CREATE: %w", cmd.Err())
			}
		}
		return err
	}
	for i := range hosts {
		h := &hosts[i]
		for f := range fieldNames {
			args := []any{"TS.CREATE", h.keys[f], "compressed", "LABELS"}
			for _, s := range h.labelArgs(f) {
				args = append(args, s)
			}
			p.Do(ctx, args...)
			n++
			if n%1000 == 0 {
				if err := flush(); err != nil {
					return n, err
				}
			}
		}
	}
	if p.Len() > 0 {
		return n, flush()
	}
	return n, nil
}

// pollRocks reads INFO rocksdb every interval until ctx ends and keeps the
// largest L0 count and whether writes ever stopped.
func pollRocks(ctx context.Context, c *client, every time.Duration) func() (int64, bool) {
	var mu sync.Mutex
	var maxL0 int64
	var stopped bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				st, err := c.rocks(ctx)
				if err != nil {
					continue
				}
				mu.Lock()
				maxL0 = max(maxL0, st.MaxL0)
				stopped = stopped || st.WriteStopped
				mu.Unlock()
			}
		}
	}()
	return func() (int64, bool) {
		<-done
		mu.Lock()
		defer mu.Unlock()
		return maxL0, stopped
	}
}

// runLoad is one W1 run (design section 10.3).
func runLoad(ctx context.Context, cfg loadConfig, w io.Writer) (*loadResult, error) {
	if err := cfg.gen.check(); err != nil {
		return nil, err
	}
	if cfg.path != "ts" && cfg.path != "doc" {
		return nil, fmt.Errorf("-path must be ts or doc")
	}
	if cfg.conns < 1 {
		return nil, fmt.Errorf("-conns must be positive")
	}
	rowsPerCmd, split, err := cfg.shape()
	if err != nil {
		return nil, err
	}
	c := dial(cfg.addr, cfg.db, cfg.conns+4, cfg.timeout, nil)
	defer c.close()
	res := &loadResult{Path: cfg.path, Scale: cfg.gen.scale, Duration: cfg.gen.duration, PerCmd: cfg.perCmd,
		Conns: cfg.conns, Late: cfg.late, StallMicros: -1, WALBytes: -1, CompactBytes: -1, Counted: -1,
		SSTBytes: -1, ServerLateRows: -1, WatermarkLagMS: -1, LoadAvg: loadAverage()}
	if err := prepare(ctx, c, cfg, 0); err != nil {
		return nil, err
	}
	g := newGenerator(cfg.gen)
	if cfg.path == "ts" {
		t0 := time.Now()
		if res.Creates, err = createKeys(ctx, c, g.hosts); err != nil {
			return res, err
		}
		res.CreateTime = time.Since(t0)
	}
	c.do(ctx, "ROCKS.FLUSH", "CF", "ts")
	sstBefore := c.property(ctx, "rocksdb.total-sst-files-size", "ts")
	c.do(ctx, "CONFIG", "RESETSTAT")
	before, _ := c.rocks(ctx)
	tickBefore, haveTickers := c.rocksTickers(ctx)
	tsBefore, _ := c.info(ctx, "timeseries")

	pctx, stopPoll := context.WithCancel(ctx)
	pollDone := pollRocks(pctx, c, cfg.poll)
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	chans := make([]chan []row, cfg.conns)
	for i := range chans {
		chans[i] = make(chan []row, 4)
	}
	var acked atomic.Int64
	start := time.Now()
	fed := make(chan int64, 1)
	go func() { fed <- feed(lctx, g, chans, rowsPerCmd, cfg.late, cfg.gen.seed) }()
	sends := sendRows(lctx, c, cfg.path, cfg.ns, g.hosts, chans, split, &acked, stop)
	res.Elapsed = time.Since(start)
	res.LateRows = <-fed
	stopPoll()
	res.MaxL0, res.WriteStopped = pollDone()

	all := newHist()
	var errs []error
	for _, s := range sends {
		all.merge(s.hist)
		res.Commands += s.commands
		res.Samples += s.samples
		errs = append(errs, s.err)
	}
	res.Client = all.summary()
	res.Rows = res.Samples / numFields
	if err := firstErr(errs); err != nil {
		return res, err
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	name := map[string]string{"ts": "ts.madd", "doc": "doc.insert"}[cfg.path]
	if cs, err := c.commandStats(ctx); err == nil {
		res.ServerP99us = cs[name].P99
	}
	if after, err := c.rocks(ctx); err == nil {
		res.Stops, res.Delays = after.Stops-before.Stops, after.Delays-before.Delays
		res.MaxL0 = max(res.MaxL0, after.MaxL0)
	}
	if tickAfter, ok := c.rocksTickers(ctx); ok && haveTickers {
		res.StallMicros = tickAfter["rocksdb.stall.micros"] - tickBefore["rocksdb.stall.micros"]
		res.WALBytes = tickAfter["rocksdb.wal.bytes"] - tickBefore["rocksdb.wal.bytes"]
		res.CompactBytes = tickAfter["rocksdb.compact.write.bytes"] - tickBefore["rocksdb.compact.write.bytes"]
	}
	if tsAfter, err := c.info(ctx, "timeseries"); err == nil {
		if _, ok := tsAfter["ts_late_rows"]; ok && tsBefore != nil {
			res.ServerLateRows = infoInt(tsAfter, "ts_late_rows") - infoInt(tsBefore, "ts_late_rows")
		}
		if _, ok := tsAfter["ts_watermark_lag_ms"]; ok {
			res.WatermarkLagMS = infoInt(tsAfter, "ts_watermark_lag_ms")
		}
	}
	if cfg.seal {
		res.SealLag, res.SealMS, err = sealAfterLoad(ctx, c, cfg.statsNS(), cfg.sealWait)
		if err != nil {
			fmt.Fprintf(w, "tsbench: sealing %s: %v\n", cfg.statsNS(), err)
		}
	}
	c.do(ctx, "ROCKS.FLUSH", "CF", "ts")
	if after := c.property(ctx, "rocksdb.total-sst-files-size", "ts"); after >= 0 && sstBefore >= 0 {
		res.SSTBytes = after - sstBefore
	}
	if cfg.count {
		if res.Counted, err = countSamples(ctx, c, cfg.path, cfg.statsNS()); err != nil {
			return res, err
		}
	}
	return res, nil
}

// firstErr returns the first error that is not a cancellation, else the
// first cancellation: once one worker fails it cancels the others, whose
// errors only repeat that.
func firstErr(errs []error) error {
	var canceled error
	for _, err := range errs {
		switch {
		case err == nil:
		case errors.Is(err, context.Canceled):
			if canceled == nil {
				canceled = err
			}
		default:
			return err
		}
	}
	return canceled
}

// sealAfterLoad waits until NIL.TSADMIN STATS reports no sealable window,
// then seals the open windows with NIL.TSADMIN SEAL. lag is -1 when the
// wait ran out first.
func sealAfterLoad(ctx context.Context, c *client, ns string, wait time.Duration) (lag time.Duration, ms float64, err error) {
	start := time.Now()
	lag = -1
	for time.Since(start) < wait {
		st, err := c.tsStats(ctx, ns)
		if err != nil {
			return -1, 0, err
		}
		if st["sealableWindows"] == 0 {
			lag = time.Since(start)
			break
		}
		select {
		case <-ctx.Done():
			return -1, 0, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	v, err := c.do(ctx, "NIL.TSADMIN", "SEAL", ns)
	if err != nil {
		return lag, 0, err
	}
	f, _ := toFloat(fields(v)["ms"])
	return lag, f, nil
}

// countSamples counts what the server holds: every sample of the hidden
// collection on the ts path, documents times ten on the doc path.
func countSamples(ctx context.Context, c *client, path, ns string) (int64, error) {
	if path == "ts" {
		v, err := c.do(ctx, "NIL.COUNT", ns, "{}")
		if err != nil {
			return -1, fmt.Errorf("NIL.COUNT %s: %w", ns, err)
		}
		return toInt(v), nil
	}
	v, err := c.do(ctx, "DOC.COUNT", ns)
	if err != nil {
		return -1, fmt.Errorf("DOC.COUNT %s: %w", ns, err)
	}
	return toInt(v) * numFields, nil
}
