package main

import (
	"bytes"
	"io"
	"log"
	"math"
	"strings"
	"testing"
	"time"
)

// TestRecoveryLoss checks the loss report of "tsbench recovery
// -allow-loss" from fixed results, without a server: acknowledged,
// counted and lost samples, the lost seconds at the measured rate, -1
// when the count was not read, and that check fails on a loss only
// without -allow-loss.
func TestRecoveryLoss(t *testing.T) {
	cases := []struct {
		name             string
		r                recoveryResult
		rate             float64
		lost, lostMax    int64
		lostSeconds      float64
		failsWithoutFlag bool
	}{
		{
			name: "nothing lost",
			r:    recoveryResult{Acked: 1_000_000, KilledAfter: 10 * time.Second, InFlight: 32_000, Counted: 1_000_000},
			rate: 100_000, lost: 0, lostMax: 32_000, lostSeconds: 0,
		},
		{
			// Commands in flight at the kill committed, so the server counts
			// more than it acknowledged.
			name: "in-flight commands committed",
			r:    recoveryResult{Acked: 1_000_000, KilledAfter: 10 * time.Second, InFlight: 32_000, Counted: 1_020_000},
			rate: 100_000, lost: 0, lostMax: 12_000, lostSeconds: 0,
		},
		{
			// About one second of acknowledged writes, the window
			// --manual-wal-flush=yes can lose on a process crash.
			name: "one second lost",
			r:    recoveryResult{Acked: 1_200_000, KilledAfter: 12 * time.Second, InFlight: 32_000, Counted: 1_100_000},
			rate: 100_000, lost: 100_000, lostMax: 132_000, lostSeconds: 1, failsWithoutFlag: true,
		},
		{
			name: "everything lost",
			r:    recoveryResult{Acked: 50_000, KilledAfter: 500 * time.Millisecond, InFlight: 32_000, Counted: 0},
			rate: 100_000, lost: 50_000, lostMax: 50_000, lostSeconds: 0.5, failsWithoutFlag: true,
		},
		{
			name: "count not read",
			r:    recoveryResult{Acked: 1_000_000, KilledAfter: 10 * time.Second, InFlight: 32_000, Counted: -1},
			rate: 100_000, lost: -1, lostMax: -1, lostSeconds: -1,
		},
		{
			name: "no load time",
			r:    recoveryResult{Acked: 10, KilledAfter: 0, Counted: 5},
			rate: 0, lost: 5, lostMax: 5, lostSeconds: -1, failsWithoutFlag: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := c.r
			if got := r.loadRate(); math.Abs(got-c.rate) > 1e-6 {
				t.Errorf("loadRate %v, want %v", got, c.rate)
			}
			if got := r.lost(); got != c.lost {
				t.Errorf("lost %d, want %d", got, c.lost)
			}
			if got := r.lostMax(); got != c.lostMax {
				t.Errorf("lostMax %d, want %d", got, c.lostMax)
			}
			if got := r.lostSeconds(); math.Abs(got-c.lostSeconds) > 1e-9 {
				t.Errorf("lostSeconds %v, want %v", got, c.lostSeconds)
			}
			err := r.check(false)
			if (err != nil) != c.failsWithoutFlag {
				t.Errorf("check without -allow-loss: %v, want failure %v", err, c.failsWithoutFlag)
			}
			if err != nil && !strings.Contains(err.Error(), "-allow-loss") {
				t.Errorf("the failure does not name -allow-loss: %v", err)
			}
			if err := r.check(true); err != nil {
				t.Errorf("check with -allow-loss: %v", err)
			}
		})
	}
}

// TestRenderRecovery prints the loss rows and the INFO timeseries lines,
// with n/a for what was not measured.
func TestRenderRecovery(t *testing.T) {
	r := &recoveryResult{Acked: 1_200_000, KilledAfter: 12 * time.Second, InFlight: 32_000, ToPing: 2500 * time.Millisecond,
		ToSealed: -1, Counted: 1_100_000, AllowLoss: true,
		Maint: tsMaint{Passes: 3, Rows: 900_000, LastMS: 412, PeakBytes: 54_525_952, Subpasses: 4, Evictions: -1}}
	out := renderRecovery(r)
	for _, want := range []string{
		"| acknowledged samples before the kill | 1200000 |",
		"| load rate before the kill | 100000 samples/s |",
		"| counted after the restart | 1100000 |",
		"| acknowledged samples lost, at least | 100000 |",
		"| acknowledged samples lost, at most | 132000 |",
		"| lost seconds at the load rate (from the lower bound) | 1.00 s |",
		"| loss allowed (-allow-loss) | yes |",
		"| first PING after the restart | 2.50 s |",
		"| sealableWindows 0 after the restart | not reached |",
		"| ts_seal_peak_bytes | 54525952 |",
		"| ts_seal_subpasses | 4 |",
		"| ts_tail_evictions | n/a |",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("recovery table lacks %q", want)
		}
	}
	r.Counted = -1
	out = renderRecovery(r)
	for _, want := range []string{"| counted after the restart | n/a |", "| acknowledged samples lost, at least | n/a |",
		"| lost seconds at the load rate (from the lower bound) | n/a |"} {
		if !strings.Contains(out, want) {
			t.Errorf("recovery table without a count lacks %q", want)
		}
	}
	if t.Failed() {
		t.Log(out)
	}
}

// TestRecoveryRefusesDockerPorts: the --addr inside -server-args and
// -addr are checked before the server binary starts, which would fail
// here, since the binary does not exist.
func TestRecoveryRefusesDockerPorts(t *testing.T) {
	for _, args := range [][]string{
		{"-server-bin", "/nonexistent/nildb", "-server-args", "--dir /nonexistent/d --addr 127.0.0.1:6379"},
		{"-server-bin", "/nonexistent/nildb", "-server-args", "--addr=localhost:27017 --dir /nonexistent/d"},
		{"-server-bin", "/nonexistent/nildb", "-server-args", "--dir /nonexistent/d", "-addr", "192.0.2.1:6379"},
	} {
		err := run(t.Context(), "recovery", args, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "refusing port") {
			t.Errorf("%q: %v, want a refused port", args, err)
		}
	}
	if got := addrFromArgs("--dir d --addr 127.0.0.1:6380"); got != "127.0.0.1:6380" {
		t.Errorf("addrFromArgs: %q", got)
	}
	if got := addrFromArgs("--addr=127.0.0.1:6381 --dir d"); got != "127.0.0.1:6381" {
		t.Errorf("addrFromArgs with =: %q", got)
	}
	if got := addrFromArgs("--dir d"); got != "" {
		t.Errorf("addrFromArgs without --addr: %q", got)
	}
}

// TestStartupLogger drops the pool's refused-dial lines and keeps the
// rest.
func TestStartupLogger(t *testing.T) {
	var buf bytes.Buffer
	flags, out := log.Flags(), log.Writer()
	log.SetFlags(0)
	log.SetOutput(&buf)
	defer func() { log.SetFlags(flags); log.SetOutput(out) }()
	l := startupLogger{}
	l.Printf(t.Context(), "redis: connection pool: failed to dial after %d attempts: %v", 5,
		"dial tcp 127.0.0.1:6394: connect: connection refused")
	l.Printf(t.Context(), "redis: connection pool: failed to dial after %d attempts: %v", 5, "i/o timeout")
	if got := buf.String(); got != "redis: redis: connection pool: failed to dial after 5 attempts: i/o timeout\n" {
		t.Fatalf("logged %q", got)
	}
}
