package tsstore

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/store"
)

// Environment of the child process TestCrashSealIdempotent runs.
const (
	crashDirEnv   = "NILDB_TS_CRASH_DIR"
	crashFsyncEnv = "NILDB_TS_CRASH_FSYNC"
	crashStartEnv = "NILDB_TS_CRASH_START"
	crashPointEnv = "NILDB_TS_CRASH_POINT" // where the child stops: a hook point, "recovery" or "none"
	crashArmEnv   = "NILDB_TS_CRASH_ARM"   // commands acknowledged before the child seals
)

const (
	crashKeys = 12
	crashBase = int64(1_700_000_000_000)
	crashStep = int64(60_000) // one command per minute of data time
)

func crashKey(i int) string { return fmt.Sprintf("crash%02d", i) }

// crashValue is the value command n writes, so a reader can tell which
// command a sample came from.
func crashValue(n int, k int) float64 { return float64(n*100 + k) }

// TestCrashSealIdempotent kills a child process (SIGKILL) that ingests
// TS.* samples and seals, at five points: after the epoch bump, between
// part batches, before the head range delete, inside the seal pass that
// recovery runs at Open, and ("subpass") between two sub-passes of a
// window the seal budget splits into entity ranges, after the first range
// committed and the second read the head. After each kill the parent
// reopens the store and checks that every acknowledged sample is present
// exactly once. Four kill cycles per point, under fsync always and no.
func TestCrashSealIdempotent(t *testing.T) {
	if testing.Short() {
		t.Skip("runs child processes")
	}
	points := []string{"seal:epoch", "seal:batch", "seal:delete", "recovery", "subpass"}
	for _, fsync := range []string{store.FsyncAlways, store.FsyncNo} {
		for _, point := range points {
			t.Run(fsync+"/"+point, func(t *testing.T) {
				dir := t.TempDir()
				next := 0
				for cycle := range 4 {
					acked := next - 1
					if point == "recovery" {
						// Leave unsealed windows behind, then kill the next
						// child inside the seal its Open runs.
						acked = runCrashChild(t, dir, fsync, "none", next, next+150, next+150)
						runCrashChild(t, dir, fsync, "recovery", acked+1, 0, -1)
					} else {
						acked = runCrashChild(t, dir, fsync, point, next, next+40, next+40+50)
					}
					next = checkCrashDir(t, dir, fsync, acked)
					t.Logf("cycle %d: %d commands acknowledged, %d survived", cycle, acked+1, next)
				}
			})
		}
	}
}

// runCrashChild starts the child, which writes commands from start and
// seals once it has acknowledged arm of them, and kills it once it
// reports the stop point (or, for point "none", once it acknowledged
// stopAt). It returns the last acknowledged command.
func runCrashChild(t *testing.T, dir, fsync, point string, start, arm, stopAt int) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), crashDirEnv+"="+dir, crashFsyncEnv+"="+fsync,
		crashStartEnv+"="+strconv.Itoa(start), crashPointEnv+"="+point, crashArmEnv+"="+strconv.Itoa(arm))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.AfterFunc(120*time.Second, func() { _ = cmd.Process.Kill() })
	acked, stopped := start-1, false
	sc := bufio.NewScanner(out)
	for sc.Scan() {
		line := sc.Text()
		if n, ok := strings.CutPrefix(line, "ack "); ok {
			if acked, err = strconv.Atoi(n); err != nil {
				t.Fatalf("child wrote %q", line)
			}
			if point == "none" && acked >= stopAt {
				stopped = true
				break
			}
			continue
		}
		if strings.HasPrefix(line, "at ") {
			stopped = true
			break
		}
		if line == "nothing to seal" {
			_ = cmd.Process.Kill()
			t.Fatalf("the child's recovery had no window to seal")
		}
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	deadline.Stop()
	if !stopped {
		t.Fatalf("the child (point %s) ended at command %d without reaching its stop:\n%s", point, acked, stderr.String())
	}
	return acked
}

// checkCrashDir reopens dir and checks every acknowledged command's
// samples are present once; it returns the first command not present.
func checkCrashDir(t *testing.T, dir, fsync string, acked int) int {
	t.Helper()
	clock := &config.OffsetClock{}
	st, err := store.Open(storeConfig(dir, fsync, clock))
	if err != nil {
		t.Fatalf("reopen after the kill: %v", err)
	}
	defer st.Close()
	cat, err := catalog.Open(st)
	if err != nil {
		t.Fatal(err)
	}
	ts, err := Open(st, cat, quietConfig(clock))
	if err != nil {
		t.Fatalf("tsstore.Open after the kill: %v", err)
	}
	defer ts.Close()
	c, err := ts.Redis(0)
	if err != nil {
		t.Fatal(err)
	}
	next := -1
	for k := range crashKeys {
		ent, ok, err := c.Key(st, 0, []byte(crashKey(k)), clock.Now().UnixMilli())
		if err != nil || !ok {
			if acked < 0 {
				continue
			}
			t.Fatalf("%s: %v %v", crashKey(k), ok, err)
		}
		v, err := c.NewView(nil, ReadOpts{})
		if err != nil {
			t.Fatal(err)
		}
		got := readSamples(t, v, ent, minTime, maxTime)
		v.Close()
		for i, s := range got {
			n := int((s.ts - crashBase) / crashStep)
			if s.ts != crashBase+int64(n)*crashStep || s.v != crashValue(n, k) || n != i {
				t.Fatalf("%s: sample %d is %v, want command %d's", crashKey(k), i, s, i)
			}
		}
		// Commands past the last acknowledgement the parent read may have
		// committed too; the loop above already checked they form a prefix
		// with no command twice.
		if len(got) < acked+1 {
			t.Fatalf("%s: %d samples after %d acknowledged commands", crashKey(k), len(got), acked+1)
		}
		if next >= 0 && len(got) != next {
			t.Fatalf("%s holds %d commands, another key %d: a command committed in part", crashKey(k), len(got), next)
		}
		next = len(got)
	}
	if next < 0 {
		next = 0
	}
	return next
}

// TestCrashChild is the process TestCrashSealIdempotent kills. Each
// command adds one sample to every key and prints "ack N" once it
// committed; at the stop point it prints "at <point>" and waits. Point
// "subpass" lowers the seal budget to about 13 KB, which splits every
// window of the 12 keys into entity ranges, and stops at the second
// "seal:read" of the pass.
func TestCrashChild(t *testing.T) {
	dir := os.Getenv(crashDirEnv)
	if dir == "" {
		t.Skip("runs only as the child of TestCrashSealIdempotent")
	}
	start, _ := strconv.Atoi(os.Getenv(crashStartEnv))
	arm, _ := strconv.Atoi(os.Getenv(crashArmEnv))
	point := os.Getenv(crashPointEnv)
	sealBatchEntities = 3 // so a window's parts take several batches
	nth := 1              // the run of point that stops the child
	if point == "subpass" {
		sealMemUnit = 64 // ts-seal-mem-mb 512 gives a limit of 13,107 bytes
		point, nth = "seal:read", 2
	}
	opening := true
	seen := 0
	testHook = func(p string, _ *Collection) {
		if p == point && !opening {
			seen++
		}
		stop := p == point && !opening && seen == nth ||
			point == "recovery" && opening && (p == "seal:batch" || p == "seal:delete")
		if stop {
			fmt.Printf("at %s\n", p)
			_ = os.Stdout.Sync()
			select {}
		}
	}
	clock := &config.OffsetClock{}
	st, err := store.Open(storeConfig(dir, os.Getenv(crashFsyncEnv), clock))
	if err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(st)
	if err != nil {
		t.Fatal(err)
	}
	ts, err := Open(st, cat, quietConfig(clock))
	if err != nil {
		t.Fatal(err)
	}
	opening = false
	if point == "recovery" {
		fmt.Println("nothing to seal")
		select {}
	}
	c, err := ts.Redis(0)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, st: st, cat: cat, ts: ts, clock: clock}
	for n := start; ; n++ {
		if err := e.run(keyLocks(c, crashKeysAll()...), func(w *WriteCtx) error {
			for k := range crashKeys {
				name := []byte(crashKey(k))
				ent, ok, err := c.Key(w.Reader, 0, name, w.Now.UnixMilli())
				if err != nil {
					return err
				}
				if !ok {
					if ent, err = c.CreateKey(w, 0, name, Attrs{Dup: DupLast}); err != nil {
						return err
					}
				}
				if _, err := c.AddSample(w, ent, crashBase+int64(n)*crashStep, crashValue(n, k), 0); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		fmt.Printf("ack %d\n", n)
		if n == arm && point != "none" {
			if _, err := ts.Seal(nil, true); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func crashKeysAll() []string {
	out := make([]string, crashKeys)
	for i := range out {
		out[i] = crashKey(i)
	}
	return out
}
