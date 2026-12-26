package store

import (
	"bufio"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/linxGnu/grocksdb"
	"github.com/nil68657/nildb/internal/layout"
)

// latestOptions loads the newest OPTIONS file of a RocksDB directory.
func latestOptions(t *testing.T, dir string) *grocksdb.LatestOptions {
	t.Helper()
	env := grocksdb.NewDefaultEnv()
	cache := grocksdb.NewLRUCache(1 << 20)
	t.Cleanup(func() {
		env.Destroy()
		cache.Destroy()
	})
	lo, err := grocksdb.LoadLatestOptions(dir, env, false, cache)
	if err != nil {
		t.Fatalf("LoadLatestOptions: %v", err)
	}
	t.Cleanup(lo.Destroy)
	return lo
}

// newestOptionsFile returns the path of the OPTIONS-<n> file with the
// highest n.
func newestOptionsFile(t *testing.T, dir string) string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "OPTIONS-*"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no OPTIONS file in %s: %v", dir, err)
	}
	num := func(path string) int {
		n, _ := strconv.Atoi(strings.TrimPrefix(filepath.Base(path), "OPTIONS-"))
		return n
	}
	return slices.MaxFunc(files, func(a, b string) int { return num(a) - num(b) })
}

// optionsSection returns the name=value lines of one [section] of an
// OPTIONS file.
func optionsSection(t *testing.T, path, header string) map[string]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := map[string]string{}
	in := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "[") {
			in = line == header
			continue
		}
		if k, v, ok := strings.Cut(line, "="); in && ok {
			out[k] = v
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if len(out) == 0 {
		t.Fatalf("%s has no section %s", path, header)
	}
	return out
}

// TestTSColumnFamilyOptions reads the ts options of decision A29 back from
// the OPTIONS file RocksDB writes. ROCKS.CF INFO prints only integer
// properties, so it cannot show them.
func TestTSColumnFamilyOptions(t *testing.T) {
	rocksOnly(t, "reads RocksDB's OPTIONS file")
	s := openTest(t, nil)
	txn := s.Begin()
	txn.Put(CFTS, layout.TSEpochKey(1), []byte{0, 0, 0, 1})
	commit(t, txn)
	if err := s.Flush(CFTS); err != nil {
		t.Fatal(err)
	}
	dir := s.Config().Dir
	lo := latestOptions(t, dir)
	names := lo.ColumnFamilyNames()
	i := slices.Index(names, "ts")
	if i < 0 {
		t.Fatalf("OPTIONS lists families %v, no ts", names)
	}
	ts := lo.ColumnFamilyOpts()[i]
	if c := ts.GetCompression(); c != grocksdb.ZSTDCompression {
		t.Errorf("ts compression = %v, want ZSTD", c)
	}
	if c := ts.GetBottommostCompression(); c != grocksdb.ZSTDCompression {
		t.Errorf("ts bottommost compression = %v, want ZSTD", c)
	}
	if n := ts.GetMaxWriteBufferNumber(); n != 4 {
		t.Errorf("ts max_write_buffer_number = %d, want 4", n)
	}
	if n := ts.GetWriteBufferSize(); n != 32<<20 {
		t.Errorf("ts write_buffer_size = %d, want 32 MiB", n)
	}
	if n := ts.GetPeriodicCompactionSeconds(); n != 0 {
		t.Errorf("ts periodic_compaction_seconds = %d, want 0", n)
	}
	// The loader reads per-family values: meta keeps its weekly periodic
	// compaction for its compaction filter.
	if n := lo.ColumnFamilyOpts()[slices.Index(names, "meta")].GetPeriodicCompactionSeconds(); n != periodicCompaction {
		t.Errorf("meta periodic_compaction_seconds = %d, want %d", n, periodicCompaction)
	}
	if lo.Options().IsManualWALFlush() {
		t.Error("manual_wal_flush is on by default")
	}

	path := newestOptionsFile(t, dir)
	table := optionsSection(t, path, `[TableOptions/BlockBasedTable "ts"]`)
	for k, want := range map[string]string{
		"block_size":                              "65536",
		"filter_policy":                           "ribbonfilter",
		"whole_key_filtering":                     "true",
		"cache_index_and_filter_blocks":           "true",
		"pin_l0_filter_and_index_blocks_in_cache": "true",
	} {
		if table[k] != want {
			t.Errorf("ts table option %s = %q, want %q", k, table[k], want)
		}
	}
	cf := optionsSection(t, path, `[CFOptions "ts"]`)
	for k, want := range map[string]string{
		"prefix_extractor":      "nullptr",
		"compaction_filter":     "nullptr",
		"compression":           "kZSTD",
		"compression_per_level": "",
	} {
		if cf[k] != want {
			t.Errorf("ts option %s = %q, want %q", k, cf[k], want)
		}
	}
}

// flushTime writes mib MiB of random 64 KiB values into doc, which keeps
// level 0 uncompressed, and times the flush of that memtable.
func flushTime(t *testing.T, mib int, mut func(*Config)) time.Duration {
	t.Helper()
	s := openTest(t, mut)
	val := make([]byte, 64<<10)
	txn := s.Begin()
	for i := range mib * 16 {
		rand.Read(val)
		txn.Put(CFDoc, fmt.Appendf(nil, "\x00\x00\x00\x01k%05d", i), val)
	}
	commit(t, txn)
	start := time.Now()
	if err := s.Flush(CFDoc); err != nil {
		t.Fatal(err)
	}
	return time.Since(start)
}

// TestRateLimiterKnobs shows that the mode and auto-tune settings reach
// RocksDB through the time a flush takes: a fixed 1 MiB/s limiter that
// counts writes holds a 2 MiB flush for about 2 s, one that counts reads
// only lets it through, and an auto-tuned limiter starts at half its rate.
func TestRateLimiterKnobs(t *testing.T) {
	rocksOnly(t, "the rate limiter is RocksDB's")
	limit := func(rate int64, mode string, noAutoTune bool) func(*Config) {
		return func(c *Config) {
			c.BgIOBytesPerSec, c.RateLimiterMode, c.RateLimiterNoAutoTune = rate, mode, noAutoTune
		}
	}
	writes := flushTime(t, 2, limit(1<<20, "writes-only", true))
	reads := flushTime(t, 2, limit(1<<20, "reads-only", true))
	t.Logf("2 MiB flush at 1 MiB/s: writes-only %v, reads-only %v", writes, reads)
	if writes < 1400*time.Millisecond {
		t.Errorf("a fixed 1 MiB/s writes-only limiter flushed 2 MiB in %v", writes)
	}
	if reads > writes/4 {
		t.Errorf("a reads-only limiter slowed the flush to %v (writes-only %v)", reads, writes)
	}

	fixed := flushTime(t, 2, limit(2<<20, "all-io", true))
	tuned := flushTime(t, 2, limit(2<<20, "all-io", false))
	t.Logf("2 MiB flush at 2 MiB/s: fixed %v, auto-tuned %v", fixed, tuned)
	if tuned < fixed*3/2 {
		t.Errorf("auto-tuned flush %v is not slower than the fixed %v", tuned, fixed)
	}
}

func TestManualWALFlush(t *testing.T) {
	for _, bad := range []Config{
		{Dir: "x", ManualWALFlush: true, Fsync: FsyncAlways},
		{Dir: "x", ManualWALFlush: true, Engine: EngineLSM},
		{Dir: "x", ManualWALFlush: true, Engine: EngineBTree, Fsync: FsyncNo},
		{Dir: "x", ManualWALFlush: true, Engine: EnginePgHeap},
	} {
		if _, err := bad.withDefaults(); err == nil || !strings.Contains(err.Error(), "ManualWALFlush") {
			t.Errorf("withDefaults(%+v) = %v, want a ManualWALFlush refusal", bad, err)
		}
	}
	for _, fsync := range []string{FsyncEverySec, FsyncNo} {
		if _, err := (Config{Dir: "x", ManualWALFlush: true, Fsync: fsync}).withDefaults(); err != nil {
			t.Errorf("ManualWALFlush with Fsync %s: %v", fsync, err)
		}
	}

	t.Run("reaches RocksDB", func(t *testing.T) {
		rocksOnly(t, "manual_wal_flush is RocksDB's")
		s := openTest(t, func(c *Config) { c.ManualWALFlush = true })
		txn := s.Begin()
		txn.Put(CFMeta, []byte("\x00k"), []byte("v"))
		commit(t, txn)
		wantValue(t, s, CFMeta, []byte("\x00k"), []byte("v"))
		if err := s.FlushWAL(false); err != nil {
			t.Fatal(err)
		}
		if !s.Config().ManualWALFlush {
			t.Error("Config().ManualWALFlush lost")
		}
		if err := s.Flush(CFMeta); err != nil {
			t.Fatal(err)
		}
		if !latestOptions(t, s.Config().Dir).Options().IsManualWALFlush() {
			t.Error("OPTIONS has manual_wal_flush off")
		}
	})
}

func TestRateLimiterModeValidation(t *testing.T) {
	c, err := Config{Dir: "x"}.withDefaults()
	if err != nil || c.RateLimiterMode != "all-io" || c.RateLimiterNoAutoTune || c.ManualWALFlush {
		t.Fatalf("defaults: mode %q, no auto-tune %v, manual WAL flush %v, %v", c.RateLimiterMode, c.RateLimiterNoAutoTune, c.ManualWALFlush, err)
	}
	for mode, want := range map[string]grocksdb.RateLimiterMode{
		"all-io":      grocksdb.RateLimiterModeAllIo,
		"writes-only": grocksdb.RateLimiterModeWritesOnly,
		"reads-only":  grocksdb.RateLimiterModeReadsOnly,
	} {
		c, err := Config{Dir: "x", RateLimiterMode: mode}.withDefaults()
		if err != nil || c.RateLimiterMode != mode || rateLimiterMode(c.RateLimiterMode) != want {
			t.Errorf("mode %q: %q, %v", mode, c.RateLimiterMode, err)
		}
	}
	for _, bad := range []string{"All-IO", "writes", "none"} {
		if _, err := (Config{Dir: "x", RateLimiterMode: bad}).withDefaults(); err == nil {
			t.Errorf("RateLimiterMode %q accepted", bad)
		}
	}
}
