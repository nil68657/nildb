package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// The recovery run (design section 10.3): start the server, load, kill
// it with SIGKILL mid-load, start it again, and time the first PING and
// the moment NIL.TSADMIN STATS reports no sealable window. With
// -allow-loss, as for a server under --manual-wal-flush=yes, samples
// acknowledged before the kill and missing after the restart are reported
// as lost instead of failing the run (ts-performance-phase2.md 2.3, 5.6).

type recoveryConfig struct {
	serverBin    string
	serverArgs   string
	logPath      string
	load         loadConfig
	killAfter    time.Duration
	startTimeout time.Duration
	sealTimeout  time.Duration
	allowLoss    bool
}

func addRecoveryFlags(fs *flag.FlagSet, c *recoveryConfig) {
	fs.StringVar(&c.serverBin, "server-bin", "bin/nildb", "server binary")
	fs.StringVar(&c.serverArgs, "server-args", "", "server arguments, split on spaces; name an empty --dir and the --addr to use")
	fs.StringVar(&c.logPath, "server-log", "", "file for the server's output; discarded when empty")
	addLoadFlags(fs, &c.load)
	fs.DurationVar(&c.killAfter, "kill-after", 30*time.Second, "load time before the SIGKILL")
	fs.DurationVar(&c.startTimeout, "start-timeout", 10*time.Minute, "longest wait for the restarted server's first PING")
	fs.DurationVar(&c.sealTimeout, "seal-timeout", 30*time.Minute, "longest wait for sealableWindows 0 after the restart")
	fs.BoolVar(&c.allowLoss, "allow-loss", false, "report acknowledged samples the restarted server lost, and the seconds of load they make at the measured rate, instead of failing (for --manual-wal-flush=yes)")
}

// recoveryResult is one recovery run.
type recoveryResult struct {
	Acked            int64 // samples acknowledged before the kill
	KilledAfter      time.Duration
	InFlight         int64         // most samples in commands sent but not answered at the kill
	ToPing, ToSealed time.Duration // -1 when the wait ran out
	Counted          int64         // samples the restarted server counts; -1 not read
	Maint            tsMaint       // INFO timeseries once the restarted server had no sealable window
	AllowLoss        bool          // -allow-loss: a loss is reported, not failed
}

// loadRate is the acknowledged samples per second before the kill.
func (r *recoveryResult) loadRate() float64 {
	if r.KilledAfter <= 0 {
		return 0
	}
	return float64(r.Acked) / r.KilledAfter.Seconds()
}

// lost is the acknowledged samples the restarted server does not count,
// -1 when the count was not read. Counted can include samples of the
// commands in flight at the kill, which committed but whose replies the
// kill cut off, so the true loss lies between lost and lost + InFlight.
func (r *recoveryResult) lost() int64 {
	if r.Counted < 0 {
		return -1
	}
	return max(r.Acked-r.Counted, 0)
}

// lostMax is the upper bound of the loss, Acked - Counted + InFlight
// kept within 0 and Acked: at most InFlight of the counted samples can
// come from commands whose replies the kill cut off. -1 when the count
// was not read.
func (r *recoveryResult) lostMax() int64 {
	if r.Counted < 0 {
		return -1
	}
	return min(max(r.Acked-r.Counted+r.InFlight, 0), r.Acked)
}

// lostSeconds is lost as seconds of load at loadRate, -1 when either is
// unknown.
func (r *recoveryResult) lostSeconds() float64 {
	l, rate := r.lost(), r.loadRate()
	if l < 0 || rate <= 0 {
		return -1
	}
	return float64(l) / rate
}

// check fails a run whose restarted server lost acknowledged samples,
// unless allowLoss is set.
func (r *recoveryResult) check(allowLoss bool) error {
	if l := r.lost(); l > 0 && !allowLoss {
		return fmt.Errorf("the restarted server counts %d samples, %d were acknowledged before the kill (%d lost); -allow-loss reports the loss without failing",
			r.Counted, r.Acked, l)
	}
	return nil
}

// startupLogger drops go-redis's "failed to dial ... connection refused"
// lines. The pool prints one about every half second while a spawned
// server starts or replays its WAL after the kill (10 to 14 s in the
// 2026-10-30 smoke runs), and waitPing already reports a server that
// never answers. Every other line goes to the standard logger, as
// go-redis's default logger sends it.
type startupLogger struct{}

func (startupLogger) Printf(_ context.Context, format string, v ...any) {
	msg := fmt.Sprintf(format, v...)
	if strings.Contains(msg, "failed to dial") && strings.Contains(msg, "connection refused") {
		return
	}
	log.Print("redis: " + msg)
}

func cmdRecovery(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("recovery", flag.ExitOnError)
	var c recoveryConfig
	addRecoveryFlags(fs, &c)
	fs.Parse(args)
	if a := addrFromArgs(c.serverArgs); a != "" {
		if err := checkAddr("--addr in -server-args", a); err != nil {
			return err
		}
		c.load.addr = a
	}
	if err := checkAddr("-addr", c.load.addr); err != nil {
		return err
	}
	goredis.SetLogger(startupLogger{})
	r, err := runRecovery(ctx, c, w)
	if r != nil {
		fmt.Fprint(w, renderRecovery(r))
	}
	if err == nil {
		err = r.check(c.allowLoss)
	}
	return err
}

// addrFromArgs returns the value of --addr in a server argument string.
func addrFromArgs(s string) string {
	f := strings.Fields(s)
	for i, a := range f {
		if v, ok := strings.CutPrefix(a, "--addr="); ok {
			return v
		}
		if a == "--addr" && i+1 < len(f) {
			return f[i+1]
		}
	}
	return ""
}

// server is one spawned server process.
type server struct {
	cmd  *exec.Cmd
	done chan error
}

func startServer(bin, args, logPath string) (*server, error) {
	cmd := exec.Command(bin, strings.Fields(args)...)
	if logPath != "" {
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, err
		}
		cmd.Stdout, cmd.Stderr = f, f
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting %s: %w", bin, err)
	}
	s := &server{cmd: cmd, done: make(chan error, 1)}
	go func() { s.done <- cmd.Wait() }()
	return s, nil
}

// waitPing polls PING until it answers, the process exits, or the wait
// runs out; it returns the time taken, or -1.
func waitPing(ctx context.Context, c *client, s *server, limit time.Duration) (time.Duration, error) {
	start := time.Now()
	for time.Since(start) < limit {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		_, err := c.do(pctx, "PING")
		cancel()
		if err == nil {
			return time.Since(start), nil
		}
		select {
		case err := <-s.done:
			return -1, fmt.Errorf("the server exited before answering PING: %v", err)
		case <-ctx.Done():
			return -1, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return -1, nil
}

// stop sends SIGTERM and waits, then SIGKILL after 30 s.
func (s *server) stop() {
	s.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-s.done:
	case <-time.After(30 * time.Second):
		s.cmd.Process.Kill()
		<-s.done
	}
}

func runRecovery(ctx context.Context, cfg recoveryConfig, w io.Writer) (*recoveryResult, error) {
	res := &recoveryResult{ToPing: -1, ToSealed: -1, Counted: -1, AllowLoss: cfg.allowLoss,
		Maint: tsMaint{Passes: -1, Rows: -1, LastMS: -1, PeakBytes: -1, Subpasses: -1, Evictions: -1}}
	lc := cfg.load
	rowsPerCmd, split, err := lc.shape()
	if err != nil {
		return nil, err
	}
	// Each connection's worker waits for one reply at a time.
	perCmd := int64(lc.perCmd)
	if lc.path == "doc" {
		perCmd = max(perCmd, numFields) // a document carries ten samples
	}
	res.InFlight = int64(lc.conns) * perCmd
	srv, err := startServer(cfg.serverBin, cfg.serverArgs, cfg.logPath)
	if err != nil {
		return nil, err
	}
	c := dial(lc.addr, lc.db, lc.conns+4, lc.timeout, nil)
	defer c.close()
	if d, err := waitPing(ctx, c, srv, cfg.startTimeout); err != nil || d < 0 {
		srv.cmd.Process.Kill()
		<-srv.done
		return nil, fmt.Errorf("the server did not answer PING: %v", err)
	}
	if err := prepare(ctx, c, lc, 0); err != nil {
		srv.stop()
		return nil, err
	}
	g := newGenerator(lc.gen)
	if lc.path == "ts" {
		if _, err := createKeys(ctx, c, g.hosts); err != nil {
			srv.stop()
			return nil, err
		}
	}
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	chans := make([]chan []row, lc.conns)
	for i := range chans {
		chans[i] = make(chan []row, 4)
	}
	var acked atomic.Int64
	go feed(lctx, g, chans, rowsPerCmd, lc.late, lc.gen.seed)
	loaded := make(chan struct{})
	go func() {
		sendRows(lctx, c, lc.path, lc.ns, g.hosts, chans, split, &acked, stop)
		close(loaded)
	}()
	start := time.Now()
	select {
	case <-time.After(cfg.killAfter):
	case <-loaded:
		srv.stop()
		return nil, fmt.Errorf("the load finished in %v, before -kill-after; raise -scale or -duration", time.Since(start))
	}
	srv.cmd.Process.Kill() // SIGKILL
	<-srv.done
	res.KilledAfter = time.Since(start)
	stop()
	<-loaded
	res.Acked = acked.Load()
	fmt.Fprintf(w, "tsbench recovery: killed after %v with %d samples acknowledged\n", res.KilledAfter.Round(time.Millisecond), res.Acked)

	restart := time.Now()
	if srv, err = startServer(cfg.serverBin, cfg.serverArgs, cfg.logPath); err != nil {
		return res, err
	}
	defer srv.stop()
	if _, err := waitPing(ctx, c, srv, cfg.startTimeout); err != nil {
		return res, err
	}
	res.ToPing = time.Since(restart)
	for time.Since(restart) < cfg.sealTimeout {
		st, err := c.tsStats(ctx, lc.statsNS())
		if err == nil && st["sealableWindows"] == 0 {
			res.ToSealed = time.Since(restart)
			break
		}
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	if m, err := c.tsMaint(ctx); err == nil {
		res.Maint = m
	}
	n, err := countSamples(ctx, c, lc.path, lc.statsNS())
	if err != nil {
		return res, err // Counted stays -1, so no loss is reported from a failed count
	}
	res.Counted = n
	return res, nil
}
