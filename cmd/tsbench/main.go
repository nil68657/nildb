// Command tsbench generates the TSBS cpu-only dataset and runs the
// workloads of design section 10.3 against a running NilDB over RESP:
//
//	tsbench gen       -scale N -start 2016-01-01T00:00:00Z -duration 48h -interval 10s -seed 1 [-format ts|doc] [-out file]
//	tsbench load      -addr host:port -path ts|doc -scale N -duration D -per-cmd 1|100|1000 -conns 1|10|32 -late 0|0.01|0.10
//	tsbench query     -addr ... -path ts|doc|sql|all -q <name>|all -n 100
//	tsbench retention -addr ... -partitions 8
//	tsbench htap      -addr ... -rate 100000,500000,1000000 -phase A,B,C,D -seconds 300s
//	tsbench alias     [-questions cmd/nlq-eval/questions.jsonl]
//	tsbench recovery  -server-bin bin/nildb -server-args "..." -scale N [-allow-loss]
//	tsbench compat    -nildb 127.0.0.1:6380 -redis 127.0.0.1:6391 -script file [-tsbs] [-out file]
//	tsbench all       -addr ... -label <engine> -out bench/results/<date>-<label>.md
//
// No subcommand dials port 6379 or 27017, whatever the host: on the Mac
// these benchmarks run on, Docker Desktop's Redis and MongoDB listen
// there (ts-performance-phase2.md section 5.5).
//
// W1 is load, W2 query, W3 retention, W4 htap and W5 alias. The ts path
// sends what the 2022 RedisTimeSeries fork of TSBS sends; the doc path
// sends TSBS pull request #173's documents to a time-series collection;
// the sql path compiles SQL with internal/sqlfront against the schema
// nlq.Sample infers. Only the correctness assertions (freshness 0, no
// admission refusal on a TS.* command, every sample counted) fail a run;
// throughput and latency are reported against the targets (design A32).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nil68657/nildb/internal/nlq"
	goredis "github.com/redis/go-redis/v9"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1], os.Args[2:], os.Stdout)
	stop()
	if errors.Is(err, errUsage) {
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "tsbench:", err)
		os.Exit(1)
	}
}

// subcommands maps each subcommand name to its entry point.
var subcommands = map[string]func(ctx context.Context, args []string, w io.Writer) error{
	"gen":       func(_ context.Context, args []string, _ io.Writer) error { return cmdGen(args) },
	"load":      cmdLoad,
	"query":     cmdQuery,
	"retention": cmdRetention,
	"htap":      cmdHTAP,
	"alias":     cmdAlias,
	"recovery":  cmdRecovery,
	"compat":    cmdCompat,
	"all":       cmdAll,
}

var errUsage = errors.New("unknown subcommand")

// run checks every -addr in args with checkAddrFlags, then runs the
// subcommand, so a refused port fails before any flag parsing or dial.
func run(ctx context.Context, cmd string, args []string, w io.Writer) error {
	fn, ok := subcommands[cmd]
	if !ok {
		return errUsage
	}
	if err := checkAddrFlags(args); err != nil {
		return fmt.Errorf("%s: %w", cmd, err)
	}
	return fn(ctx, args, w)
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: tsbench gen|load|query|retention|htap|alias|recovery|compat|all [flags]  (tsbench <command> -h lists the flags)")
	os.Exit(2)
}

// tally counts, across one run, the replies that fail it.
type tally struct {
	admission atomic.Int64 // "too many analytical queries" or "too many open snapshots" to a TS.* command
}

// client is a RESP2 connection pool, as the TSBS fork's radix client
// speaks RESP2. Commands are not retried, so a sample is never sent
// twice.
type client struct {
	rdb   *goredis.Client
	tally *tally
}

func dial(addr string, db, pool int, timeout time.Duration, t *tally) *client {
	rdb := goredis.NewClient(&goredis.Options{
		Addr: addr, DB: db, Protocol: 2, DisableIdentity: true,
		PoolSize: pool, MaxRetries: -1, DialTimeout: 5 * time.Second,
		ReadTimeout: timeout, WriteTimeout: timeout,
	})
	return &client{rdb: rdb, tally: t}
}

func (c *client) close() { c.rdb.Close() }

// do sends one command. A null reply is (nil, nil).
func (c *client) do(ctx context.Context, args ...any) (any, error) {
	v, err := c.rdb.Do(ctx, args...).Result()
	if errors.Is(err, goredis.Nil) {
		return nil, nil
	}
	if err != nil && c.tally != nil && isAdmission(err) {
		if name, _ := args[0].(string); strings.HasPrefix(strings.ToUpper(name), "TS.") {
			c.tally.admission.Add(1)
		}
	}
	return v, err
}

func (c *client) doStrings(ctx context.Context, args []string) (any, error) {
	vals := make([]any, len(args))
	for i, a := range args {
		vals[i] = a
	}
	return c.do(ctx, vals...)
}

// doer adapts the client to nlq.Sample.
func (c *client) doer() nlq.Doer {
	return func(ctx context.Context, args ...any) (any, error) { return c.rdb.Do(ctx, args...).Result() }
}

// isAdmission reports the two refusals a TS.* command must never get
// (design section 10.3).
func isAdmission(err error) bool {
	s := err.Error()
	return strings.Contains(s, "too many analytical queries") || strings.Contains(s, "too many open snapshots")
}

// allConfig is "tsbench all": every workload in turn, then the results
// file.
type allConfig struct {
	addr, label, out string
	gen              genConfig
	perCmd, conns    int
	sweep            time.Duration
	queries          int
	retention        retentionConfig
	htap             htapConfig
	alias            aliasConfig
	skip             map[string]bool
}

func cmdAll(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("all", flag.ExitOnError)
	var c allConfig
	fs.StringVar(&c.addr, "addr", "127.0.0.1:6380", "NilDB address, started with --enable-debug-commands (W3) and --rocks-stats (W1)")
	fs.StringVar(&c.label, "label", "", "engine name for the results file: rocksdb, lsm, btree or pgheap")
	fs.StringVar(&c.out, "out", "", "results file; bench/results/<date>-<label>.md when empty")
	addGenFlags(fs, &c.gen)
	fs.IntVar(&c.perCmd, "per-cmd", 1000, "samples per command of the full loads")
	fs.IntVar(&c.conns, "conns", 32, "connections of the full loads")
	fs.DurationVar(&c.sweep, "sweep", 10*time.Minute, "data per W1 sweep run (per-cmd 1 and 100, conns 1 and 10, late 0.01 and 0.10); 0 skips the sweep")
	fs.IntVar(&c.queries, "n", 100, "W2 draws per query")
	fs.IntVar(&c.retention.partitions, "partitions", 8, "W3 daily partitions")
	fs.IntVar(&c.retention.scale, "retention-scale", 100, "W3 hosts")
	rates := fs.String("rate", "100000,500000,1000000", "W4 offered samples per second")
	fs.DurationVar(&c.htap.seconds, "seconds", 300*time.Second, "W4 length of each phase")
	fs.IntVar(&c.htap.scale, "htap-scale", 4000, "W4 hosts (series = 10 x hosts)")
	fs.DurationVar(&c.htap.afterLease, "after-lease", 10*time.Minute, "W4 T-C wait after the lease ends")
	fs.StringVar(&c.alias.questions, "questions", "cmd/nlq-eval/questions.jsonl", "W5 gold queries")
	skip := fs.String("skip", "", "workloads to skip, comma-separated: w1,w2,w3,w4,w5")
	fs.Parse(args)
	if c.label == "" {
		return fmt.Errorf("-label is required")
	}
	c.skip = map[string]bool{}
	for _, s := range strings.Split(*skip, ",") {
		if s = strings.ToLower(strings.TrimSpace(s)); s != "" {
			c.skip[s] = true
		}
	}
	c.htap.perCmd = 1000
	if err := c.htap.resolve(*rates, "A,B,C,D"); err != nil {
		return err
	}
	res, err := runAll(ctx, c, w)
	if res == nil {
		return err
	}
	path := c.out
	if path == "" {
		path = filepath.Join("bench", "results", res.Date.Format("2006-01-02")+"-"+c.label+".md")
	}
	if mkErr := os.MkdirAll(filepath.Dir(path), 0o755); mkErr != nil {
		return errors.Join(err, mkErr)
	}
	if wErr := os.WriteFile(path, []byte(res.markdown()), 0o644); wErr != nil {
		return errors.Join(err, wErr)
	}
	fmt.Fprintf(w, "tsbench all: wrote %s\n", path)
	if err != nil {
		return err
	}
	for _, a := range res.assertions() {
		if !a.Pass {
			return fmt.Errorf("assertion failed: %s (%s)", a.Name, a.Detail)
		}
	}
	return nil
}

// runAll runs the workloads in order and returns what they measured,
// with the first error that stopped a workload.
func runAll(ctx context.Context, c allConfig, w io.Writer) (*results, error) {
	t := &tally{}
	res := &results{Label: c.label, Addr: c.addr, Date: time.Now()}
	cl := dial(c.addr, 0, 2, time.Minute, t)
	defer cl.close()
	res.Server = cl.describe(ctx)
	note := func(stage string, err error) {
		res.Notes = append(res.Notes, stage+": "+err.Error())
		fmt.Fprintf(w, "tsbench all: %s: %v\n", stage, err)
	}
	// watch reads INFO timeseries through one workload stage; the
	// returned function ends the stage and adds its row to res.Seal.
	watch := func(stage string) func() {
		end := watchSeal(ctx, cl, stage, time.Second)
		return func() { res.Seal = append(res.Seal, end()) }
	}
	base := loadConfig{addr: c.addr, gen: c.gen, perCmd: c.perCmd, conns: c.conns, ns: "tsbs.cpu", flush: true,
		seal: true, sealWait: 2 * time.Minute, count: true, poll: time.Second, timeout: 5 * time.Minute}
	if !c.skip["w1"] {
		if c.sweep > 0 {
			done := watch("W1 sweep")
			sweep := base
			sweep.gen.duration = c.sweep
			for _, path := range []string{"ts", "doc"} {
				for _, v := range []func(*loadConfig){
					func(l *loadConfig) { l.perCmd = 1 }, func(l *loadConfig) { l.perCmd = 100 },
					func(l *loadConfig) { l.conns = 1 }, func(l *loadConfig) { l.conns = 10 },
					func(l *loadConfig) { l.late = 0.01 }, func(l *loadConfig) { l.late = 0.10 },
				} {
					l := sweep
					l.path, l.db, l.ns = path, 1, "tsbs_sweep.cpu"
					v(&l)
					r, err := runLoad(ctx, l, w)
					if r != nil {
						res.Loads = append(res.Loads, r)
					}
					if err != nil {
						note("W1 sweep", err)
					}
				}
			}
			done()
		}
		for _, path := range []string{"ts", "doc"} {
			l := base
			l.path = path
			done := watch("W1 " + path)
			r, err := runLoad(ctx, l, w)
			done()
			if r != nil {
				res.Loads = append(res.Loads, r)
				fmt.Fprintf(w, "tsbench all: W1 %s: %.0f samples/s\n", path, r.samplesPerSec())
			}
			if err != nil {
				note("W1 "+path, err)
				return res, err
			}
		}
	}
	if !c.skip["w2"] {
		q := queryConfig{addr: c.addr, paths: []string{"ts", "doc", "sql"}, names: queryNames, n: c.queries,
			gen: c.gen, ns: "tsbs.cpu", timeout: 5 * time.Minute}
		done := watch("W2")
		qs, checks, err := runQueries(ctx, q, t, w)
		done()
		res.Queries, res.Checks = qs, checks
		if err != nil {
			note("W2", err)
		}
	}
	if !c.skip["w3"] {
		r := c.retention
		r.addr, r.interval, r.ns, r.otherNS, r.db, r.conns = c.addr, c.gen.interval, "tsbs.cpu_ttl", "tsbs.cpu_live", 3, 8
		r.bgHosts, r.bgEvery, r.before, r.seed, r.timeout = 10, 5*time.Millisecond, 2*time.Second, c.gen.seed, 5*time.Minute
		done := watch("W3")
		rr, err := runRetention(ctx, r, w)
		done()
		res.Retention = rr
		if err != nil {
			note("W3", err)
		}
	}
	if !c.skip["w4"] {
		h := c.htap
		h.addr, h.conns, h.db, h.oltpConns, h.oltpKeys = c.addr, 16, 2, 8, 10000
		h.oltpNS, h.seed, h.flush, h.poll, h.timeout = "tsbench.oltp", c.gen.seed, true, time.Second, time.Minute
		done := watch("W4")
		hs, err := runHTAP(ctx, h, t, w)
		done()
		res.HTAP = hs
		if err != nil {
			note("W4", err)
		}
	}
	if !c.skip["w5"] {
		a := c.alias
		a.addr, a.db, a.reps, a.run, a.cost, a.costDocs, a.costNS, a.timeout = c.addr, "shop", 2000, true, true, 200000, "tsbench.cost", 5*time.Minute
		ar, err := runAlias(ctx, a, w)
		res.Alias = ar
		if err != nil {
			note("W5", err)
		}
	}
	res.Admission = t.admission.Load()
	return res, ctx.Err()
}
