package config

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type kind uint8

const (
	kString   kind = iota
	kBool          // yes/no
	kInt           // *int
	kInt64         // *int64
	kBytes         // *int64 with Redis memory units
	kDuration      // *time.Duration, whole seconds or a Go duration
	kFloat         // *float64, a finite number no less than 0
)

// option describes one setting: its flag name (also the nildb.* knob name
// and the config file key), how to parse it, its bounds, and whether
// CONFIG SET may change it.
type option struct {
	name    string
	usage   string
	kind    kind
	mutable bool
	secret  bool // left out of Get and KnobNames
	min     int64
	max     int64 // nanoseconds for durations
	step    int64 // when above 1, integers must be multiples of it
	oneOf   []string
	check   func(string) error             // extra check for strings
	cross   func(c *Config, v int64) error // check against other fields on Set
	ptr     func(c *Config) any            // the field
}

// options lists every setting in the order Usage prints them.
var options = []option{
	{name: "dir", usage: "data directory", kind: kString,
		ptr: func(c *Config) any { return &c.Dir }},
	{name: "engine", usage: "storage engine: rocksdb, or lsm, btree or pgheap in a binary built with -tags nilengine", kind: kString,
		oneOf: []string{EngineRocksDB, EngineLSM, EngineBTree, EnginePgHeap},
		ptr:   func(c *Config) any { return &c.Engine }},
	{name: "addr", usage: "listen address, host:port", kind: kString, check: checkAddr,
		ptr: func(c *Config) any { return &c.Addr }},
	{name: "requirepass", usage: "password for AUTH; empty disables AUTH", kind: kString, secret: true,
		ptr: func(c *Config) any { return &c.RequirePass }},
	{name: "fsync", usage: "WAL sync policy: always, everysec or no", kind: kString,
		oneOf: []string{FsyncAlways, FsyncEverySec, FsyncNo},
		ptr:   func(c *Config) any { return &c.Fsync }},
	{name: "databases", usage: "number of Redis databases (fixed at 16 in v1)", kind: kInt, min: Databases, max: Databases,
		ptr: func(c *Config) any { return &c.Databases }},
	{name: "redis-version", usage: "Redis version reported by HELLO and INFO", kind: kString, check: checkVersion,
		ptr: func(c *Config) any { return &c.RedisVersion }},
	{name: "block-cache-mb", usage: "main block cache size in MiB", kind: kInt, min: 1, max: 1 << 20,
		ptr: func(c *Config) any { return &c.BlockCacheMB }},
	{name: "analytics-cache-mb", usage: "columnar block cache size in MiB", kind: kInt, min: 1, max: 1 << 20,
		ptr: func(c *Config) any { return &c.AnalyticsCacheMB }},
	{name: "write-buffer-mb", usage: "memtable budget across all column families in MiB", kind: kInt, min: 1, max: 1 << 20,
		ptr: func(c *Config) any { return &c.WriteBufferMB }},
	{name: "bg-io-mb-per-sec", usage: "RocksDB rate limiter in MiB/s", kind: kInt, min: 1, max: 1 << 20,
		ptr: func(c *Config) any { return &c.BgIOMBPerSec }},
	{name: "max-snapshots", usage: "open snapshot leases and cursors allowed", kind: kInt, min: 1, max: math.MaxInt32,
		ptr: func(c *Config) any { return &c.MaxSnapshots }},
	{name: "lease-ttl", usage: "default snapshot lease lifetime (seconds or a duration such as 90s)", kind: kDuration,
		mutable: true, min: int64(time.Second), max: int64(24 * time.Hour), cross: checkLeaseTTL,
		ptr: func(c *Config) any { return &c.LeaseTTL }},
	{name: "lease-max", usage: "longest lease NIL.SNAPSHOT CREATE TTL accepts", kind: kDuration,
		min: int64(time.Second), max: int64(24 * time.Hour),
		ptr: func(c *Config) any { return &c.LeaseMax }},
	{name: "analytics-max-concurrent", usage: "NIL.* commands allowed to run at once", kind: kInt,
		mutable: true, min: 1, max: 1024,
		ptr: func(c *Config) any { return &c.AnalyticsMaxConcurrent }},
	{name: "analytics-queue-timeout", usage: "how long a NIL.* command waits for a slot", kind: kDuration,
		mutable: true, min: 0, max: int64(time.Hour),
		ptr: func(c *Config) any { return &c.AnalyticsQueueTimeout }},
	{name: "analytics-read-bps", usage: "bytes per second one analytical scan may read, 0 for no limit (accepts kb, mb, gb)", kind: kBytes,
		mutable: true, min: 0, max: math.MaxInt64,
		ptr: func(c *Config) any { return &c.AnalyticsReadBPS }},
	{name: "analytics-max-rows", usage: "rows one analytical command may scan", kind: kInt64,
		mutable: true, min: 1, max: math.MaxInt64,
		ptr: func(c *Config) any { return &c.AnalyticsMaxRows }},
	{name: "analytics-group-mem", usage: "default MAXMEM of NIL.AGGREGATE in bytes (accepts kb, mb, gb)", kind: kBytes,
		mutable: true, min: 1, max: math.MaxInt64,
		ptr: func(c *Config) any { return &c.AnalyticsGroupMem }},
	{name: "doc-agg-mem", usage: "default MAXMEM of DOC.AGGREGATE in bytes (accepts kb, mb, gb)", kind: kBytes,
		mutable: true, min: 1, max: math.MaxInt64,
		ptr: func(c *Config) any { return &c.DocAggMem }},
	{name: "geo-query-max-cells", usage: "covering cells per 2dsphere query", kind: kInt,
		mutable: true, min: 1, max: 1000,
		ptr: func(c *Config) any { return &c.GeoQueryMaxCells }},
	{name: "setop-max-members", usage: "members an in-memory set operation may hold", kind: kInt,
		mutable: true, min: 1, max: math.MaxInt32,
		ptr: func(c *Config) any { return &c.SetOpMaxMembers }},
	{name: "multi-queue-max", usage: "commands one MULTI may queue", kind: kInt,
		mutable: true, min: 1, max: math.MaxInt32,
		ptr: func(c *Config) any { return &c.MultiQueueMax }},
	{name: "rocks-stats", usage: "collect RocksDB statistics (ROCKS.STATS)", kind: kBool,
		ptr: func(c *Config) any { return &c.RocksStats }},
	{name: "enable-debug-commands", usage: "enable NIL.DEBUG, including CLOCK-ADVANCE", kind: kBool,
		ptr: func(c *Config) any { return &c.EnableDebugCommands }},
	{name: "readonly", usage: "serve a ROCKS.CHECKPOINT directory read-only", kind: kString,
		ptr: func(c *Config) any { return &c.ReadOnly }},
	{name: "shutdown-timeout", usage: "longest shutdown after SHUTDOWN, SIGTERM or SIGINT; past it the server logs every goroutine's stack, syncs the WAL and exits with status 2", kind: kDuration,
		min: int64(time.Second), max: int64(24 * time.Hour),
		ptr: func(c *Config) any { return &c.ShutdownTimeout }},

	// Write-path knobs, RocksDB only.
	{name: "rate-limiter-mode", usage: "I/O the RocksDB rate limiter counts: all-io, writes-only or reads-only", kind: kString,
		oneOf: []string{RateLimiterAllIO, RateLimiterWritesOnly, RateLimiterReadsOnly},
		ptr:   func(c *Config) any { return &c.RateLimiterMode }},
	{name: "rate-limiter-auto-tune", usage: "let RocksDB tune its rate limiter between 1/20 of bg-io-mb-per-sec and all of it", kind: kBool,
		ptr: func(c *Config) any { return &c.RateLimiterAutoTune }},
	{name: "manual-wal-flush", usage: "buffer the WAL in memory and write it once a second; a process crash can lose about 1 s of acknowledged writes (RocksDB, not with fsync always)", kind: kBool,
		ptr: func(c *Config) any { return &c.ManualWALFlush }},

	// Time-series knobs.
	{name: "ts-scan-io-low", usage: "read time-series data for analytical commands at low I/O priority, on one worker when bodies are decoded", kind: kBool,
		mutable: true, ptr: func(c *Config) any { return &c.TSScanIOLow }},
	{name: "ts-cache-mb", usage: "time-series entity cache and tails in MiB", kind: kInt,
		mutable: true, min: 1, max: 1 << 20,
		ptr: func(c *Config) any { return &c.TSCacheMB }},
	{name: "ts-seal-interval", usage: "how often the time-series sealer wakes", kind: kDuration,
		mutable: true, min: int64(time.Millisecond), max: int64(24 * time.Hour),
		ptr: func(c *Config) any { return &c.TSSealInterval }},
	{name: "ts-seal-grace", usage: "data time past a window's end before the window seals", kind: kDuration,
		mutable: true, min: 0, max: int64(30 * 24 * time.Hour),
		ptr: func(c *Config) any { return &c.TSSealGrace }},
	{name: "ts-seal-idle", usage: "time without writes after which a window seals", kind: kDuration,
		mutable: true, min: 0, max: int64(30 * 24 * time.Hour),
		ptr: func(c *Config) any { return &c.TSSealIdle }},
	{name: "ts-seal-mem-mb", usage: "MiB of encoded parts one seal pass may hold for a window; a larger window seals in entity-range sub-passes", kind: kInt,
		mutable: true, min: 1, max: 1 << 20,
		ptr: func(c *Config) any { return &c.TSSealMemMB }},
	{name: "ts-agg-workers", usage: "workers that all analytical commands share for time-series blocks", kind: kInt,
		mutable: true, min: 1, max: 1024,
		ptr: func(c *Config) any { return &c.TSAggWorkers }},
	{name: "ts-mrange-max-concurrent", usage: "TS.MRANGE and TS.MREVRANGE commands allowed to run at once", kind: kInt,
		mutable: true, min: 1, max: 1024,
		ptr: func(c *Config) any { return &c.TSMRangeMaxConcurrent }},
	{name: "ts-mrange-queue-wait", usage: "how long TS.MRANGE waits for a slot before it runs anyway", kind: kDuration,
		mutable: true, min: 0, max: int64(time.Hour),
		ptr: func(c *Config) any { return &c.TSMRangeQueueWait }},
	{name: "ts-retention-interval", usage: "how often expired time-series partitions are dropped", kind: kDuration,
		mutable: true, min: int64(time.Millisecond), max: int64(24 * time.Hour),
		ptr: func(c *Config) any { return &c.TSRetentionInterval }},
	{name: "ts-sweep-interval", usage: "how often the time-series sweeper runs a round", kind: kDuration,
		mutable: true, min: int64(time.Millisecond), max: int64(24 * time.Hour),
		ptr: func(c *Config) any { return &c.TSSweepInterval }},
	{name: "ts-duplicate-policy", usage: "default DUPLICATE_POLICY of new TS.* keys: block, first, last, min, max or sum", kind: kString,
		mutable: true, oneOf: []string{"block", "first", "last", "min", "max", "sum"},
		ptr: func(c *Config) any { return &c.TSDuplicatePolicy }},
	{name: "ts-retention-policy", usage: "default RETENTION of new TS.* keys in ms, 0 to keep samples forever", kind: kInt64,
		mutable: true, min: 0, max: math.MaxInt64,
		ptr: func(c *Config) any { return &c.TSRetentionPolicy }},
	{name: "ts-chunk-size-bytes", usage: "default CHUNK_SIZE that TS.INFO reports, a multiple of 8", kind: kInt64,
		mutable: true, min: 48, max: 1 << 20, step: 8,
		ptr: func(c *Config) any { return &c.TSChunkSizeBytes }},
	{name: "ts-encoding", usage: "default ENCODING that TS.INFO reports: compressed or uncompressed", kind: kString,
		mutable: true, oneOf: []string{"compressed", "uncompressed"},
		ptr: func(c *Config) any { return &c.TSEncoding }},
	{name: "ts-ignore-max-time-diff", usage: "default IGNORE max time difference of new TS.* keys in ms", kind: kInt64,
		mutable: true, min: 0, max: math.MaxInt64,
		ptr: func(c *Config) any { return &c.TSIgnoreMaxTimeDiff }},
	{name: "ts-ignore-max-val-diff", usage: "default IGNORE max value difference of new TS.* keys", kind: kFloat,
		mutable: true, ptr: func(c *Config) any { return &c.TSIgnoreMaxValDiff }},
}

func checkLeaseTTL(c *Config, v int64) error {
	if limit := loadDuration(&c.LeaseMax); time.Duration(v) > limit {
		return fmt.Errorf("argument must not exceed lease-max (%s)", formatDuration(limit))
	}
	return nil
}

// value is a parsed setting: str for strings, b for bools, n for the
// integer kinds (nanoseconds for durations) and f for floats.
type value struct {
	str string
	b   bool
	n   int64
	f   float64
}

// parse turns text into the option's value. It checks bounds but not
// cross.
func (o *option) parse(s string) (value, error) {
	var v value
	switch o.kind {
	case kString:
		if o.oneOf != nil {
			for _, w := range o.oneOf {
				if strings.EqualFold(s, w) {
					return value{str: w}, nil
				}
			}
			return v, fmt.Errorf("argument(s) must be one of the following: %s", strings.Join(o.oneOf, ", "))
		}
		if o.check != nil {
			if err := o.check(s); err != nil {
				return v, err
			}
		}
		return value{str: s}, nil
	case kBool:
		switch strings.ToLower(s) {
		case "yes", "true", "1":
			return value{b: true}, nil
		case "no", "false", "0":
			return v, nil
		}
		return v, errors.New("argument must be 'yes' or 'no'")
	case kFloat:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || !validFloat(f) {
			return v, errors.New("argument must be a number no less than 0")
		}
		if f == 0 {
			f = 0 // -0 prints as "-0"
		}
		return value{f: f}, nil
	case kInt, kInt64:
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return v, errors.New("argument couldn't be parsed into an integer")
		}
		v.n = n
	case kBytes:
		n, ok := parseMemory(s)
		if !ok {
			return v, errors.New("argument must be a memory value")
		}
		v.n = n
	case kDuration:
		d, ok := parseDuration(s)
		if !ok {
			return v, errors.New("argument must be whole seconds or a duration such as 90s or 1500ms")
		}
		v.n = int64(d)
	}
	if err := o.checkInt(v.n); err != nil {
		return value{}, err
	}
	return v, nil
}

// validFloat reports whether f is a value a kFloat option holds: finite
// and no less than 0 (NaN fails the comparison).
func validFloat(f float64) bool { return f >= 0 && !math.IsInf(f, 1) }

// checkInt checks a parsed integer against the option's bounds and step.
func (o *option) checkInt(n int64) error {
	if o.min == o.max && n != o.min {
		return fmt.Errorf("argument must be %d", o.min)
	}
	if n < o.min || n > o.max {
		if o.kind == kDuration {
			return fmt.Errorf("argument must be between %s and %s inclusive",
				formatDuration(time.Duration(o.min)), formatDuration(time.Duration(o.max)))
		}
		return fmt.Errorf("argument must be between %d and %d inclusive", o.min, o.max)
	}
	if o.step > 1 && n%o.step != 0 {
		return fmt.Errorf("argument must be a multiple of %d", o.step)
	}
	return nil
}

// set parses s and stores it in c. Numbers are stored atomically, the
// other kinds under knobMu; with runtime true the cross-field check runs
// first.
func (o *option) set(c *Config, s string, runtime bool) error {
	v, err := o.parse(s)
	if err != nil {
		return err
	}
	if runtime && o.cross != nil {
		if err := o.cross(c, v.n); err != nil {
			return err
		}
	}
	switch p := o.ptr(c).(type) {
	case *string:
		knobMu.Lock()
		*p = v.str
		knobMu.Unlock()
	case *bool:
		knobMu.Lock()
		*p = v.b
		knobMu.Unlock()
	case *float64:
		knobMu.Lock()
		*p = v.f
		knobMu.Unlock()
	case *int:
		storeInt(p, int(v.n))
	case *int64:
		atomic.StoreInt64(p, v.n)
	case *time.Duration:
		storeDuration(p, time.Duration(v.n))
	}
	return nil
}

// value returns the option's current value as an int64 for the integer
// kinds.
func (o *option) value(c *Config) int64 {
	switch p := o.ptr(c).(type) {
	case *int:
		return int64(loadInt(p))
	case *int64:
		return atomic.LoadInt64(p)
	case *time.Duration:
		return int64(loadDuration(p))
	}
	return 0
}

// format prints the current value the way Get and the flag defaults show it.
func (o *option) format(c *Config) string {
	switch p := o.ptr(c).(type) {
	case *string:
		return loadString(p)
	case *bool:
		if loadBool(p) {
			return "yes"
		}
		return "no"
	case *float64:
		return strconv.FormatFloat(loadFloat(p), 'g', -1, 64)
	case *time.Duration:
		return formatDuration(loadDuration(p))
	}
	return strconv.FormatInt(o.value(c), 10)
}

// validate checks the current value against the option's rules.
func (o *option) validate(c *Config) error {
	switch p := o.ptr(c).(type) {
	case *string:
		if o.oneOf != nil {
			// Exact match: parse would accept other cases, but code
			// comparing against the constants would not.
			if v := loadString(p); !slices.Contains(o.oneOf, v) {
				return fmt.Errorf("must be one of %s, got %q", strings.Join(o.oneOf, ", "), v)
			}
			return nil
		}
		if o.check == nil {
			return nil
		}
		_, err := o.parse(loadString(p))
		return err
	case *bool:
		return nil
	case *float64:
		if f := loadFloat(p); !validFloat(f) {
			return fmt.Errorf("must be a number no less than 0, got %v", f)
		}
		return nil
	}
	n := o.value(c)
	if o.min == o.max && n != o.min {
		return fmt.Errorf("must be %d in v1, got %d", o.min, n)
	}
	if n < o.min || n > o.max {
		if o.kind == kDuration {
			return fmt.Errorf("must be between %s and %s, got %s",
				formatDuration(time.Duration(o.min)), formatDuration(time.Duration(o.max)), formatDuration(time.Duration(n)))
		}
		return fmt.Errorf("must be between %d and %d, got %d", o.min, o.max, n)
	}
	if o.step > 1 && n%o.step != 0 {
		return fmt.Errorf("must be a multiple of %d, got %d", o.step, n)
	}
	return nil
}

// parseMemory is Redis's memtoull: a non-negative integer with an
// optional unit, b, k (1000), kb (1024), m, mb, g or gb, in any case.
func parseMemory(s string) (int64, bool) {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(s[:i], 10, 64)
	if err != nil {
		return 0, false
	}
	var mul int64
	switch strings.ToLower(s[i:]) {
	case "", "b":
		mul = 1
	case "k":
		mul = 1000
	case "kb":
		mul = 1 << 10
	case "m":
		mul = 1000 * 1000
	case "mb":
		mul = 1 << 20
	case "g":
		mul = 1000 * 1000 * 1000
	case "gb":
		mul = 1 << 30
	default:
		return 0, false
	}
	if n > math.MaxInt64/mul {
		return 0, false
	}
	return n * mul, true
}

// parseDuration takes whole seconds ("90") or a Go duration ("1500ms").
func parseDuration(s string) (time.Duration, bool) {
	if s == "" {
		return 0, false
	}
	if strings.Trim(s, "0123456789") == "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n > int64(math.MaxInt64/time.Second) {
			return 0, false
		}
		return time.Duration(n) * time.Second, true
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, false
	}
	return d, true
}

// formatDuration prints whole seconds as a bare number and anything else
// as Go does, so the output parses back with parseDuration.
func formatDuration(d time.Duration) string {
	if d%time.Second == 0 {
		return strconv.FormatInt(int64(d/time.Second), 10)
	}
	return d.String()
}

// flagValue adapts an option to flag.Value.
type flagValue struct {
	o *option
	c *Config
}

func (v flagValue) String() string {
	if v.o == nil || v.c == nil {
		return ""
	}
	return v.o.format(v.c)
}

func (v flagValue) Set(s string) error { return v.o.set(v.c, s, false) }

// IsBoolFlag lets "--rocks-stats" stand alone.
func (v flagValue) IsBoolFlag() bool { return v.o != nil && v.o.kind == kBool }

func newFlagSet(c *Config, file *string) *flag.FlagSet {
	fs := flag.NewFlagSet("nildb", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	for i := range options {
		o := &options[i]
		fs.Var(flagValue{o: o, c: c}, o.name, o.usage)
	}
	fs.StringVar(file, "config", "", "key=value file read after the flags; flags given on the command line win")
	return fs
}

// Parse reads command-line arguments (os.Args[1:]) over Default(): flags
// in -name value, --name value or --name=value form, then the --config
// file if one is named, then Validate. A setting given both as a flag and
// in the file takes the flag's value. With enable-debug-commands set, the
// Clock becomes an *OffsetClock, which NIL.DEBUG CLOCK-ADVANCE moves; it
// stays SystemClock otherwise. -h or --help returns flag.ErrHelp; print
// Usage then.
//
// The file holds one key=value per line. Keys are flag names, optionally
// prefixed with "nildb."; values may be wrapped in double quotes; blank
// lines and lines starting with '#' are skipped.
func Parse(args []string) (Config, error) {
	c := Default()
	var file string
	fs := newFlagSet(&c, &file)
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("config: unexpected argument %q", fs.Arg(0))
	}
	if file != "" {
		onCommandLine := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { onCommandLine[f.Name] = true })
		if err := loadFile(&c, file, onCommandLine); err != nil {
			return Config{}, err
		}
	}
	if c.EnableDebugCommands {
		// NIL.DEBUG CLOCK-ADVANCE moves an OffsetClock; the store and the
		// server read the same one through ClockFunc and Now.
		c.Clock = &OffsetClock{}
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func loadFile(c *Config, path string, skip map[string]bool) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for line := 1; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())
		if text == "" || text[0] == '#' {
			continue
		}
		key, val, ok := strings.Cut(text, "=")
		if !ok {
			return fmt.Errorf("config: %s:%d: expected key=value", path, line)
		}
		key = strings.ToLower(strings.TrimSpace(key))
		key = strings.TrimPrefix(key, KnobPrefix)
		val = strings.TrimSpace(val)
		if len(val) >= 2 && val[0] == '"' && val[len(val)-1] == '"' {
			val = val[1 : len(val)-1]
		}
		o := lookupOption(key)
		if o == nil {
			return fmt.Errorf("config: %s:%d: unknown option %q", path, line, key)
		}
		if skip[o.name] {
			continue
		}
		if err := o.set(c, val, false); err != nil {
			return fmt.Errorf("config: %s:%d: %s: %v", path, line, key, err)
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("config: %s: %w", path, err)
	}
	return nil
}

// Usage writes the flag list with defaults to w.
func Usage(w io.Writer) {
	c := Default()
	var file string
	fs := newFlagSet(&c, &file)
	fs.SetOutput(w)
	fmt.Fprintln(w, "Usage: nildb [flags]")
	fs.PrintDefaults()
}
