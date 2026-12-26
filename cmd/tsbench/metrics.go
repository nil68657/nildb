package main

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// hist is a log-linear latency histogram: exact below 128 ns, then 64
// buckets per power of two, so a quantile is within 1.6% of the recorded
// value. One goroutine records into a hist; merge combines them after.
type hist struct {
	counts []uint64
	n      uint64
	sum    time.Duration
	max    time.Duration
}

const (
	histSub     = 64 // buckets per power of two
	histBuckets = 2*histSub + (64-7)*histSub
)

func newHist() *hist { return &hist{counts: make([]uint64, histBuckets)} }

func histIndex(v uint64) int {
	if v < 2*histSub {
		return int(v)
	}
	e := bits.Len64(v) - 7
	return 2*histSub + (e-1)*histSub + int(v>>e) - histSub
}

// histValue is the middle of bucket i in nanoseconds.
func histValue(i int) float64 {
	if i < 2*histSub {
		return float64(i)
	}
	i -= 2 * histSub
	e := i/histSub + 1
	m := uint64(i%histSub + histSub)
	lo := m << e
	return float64(lo) + float64(uint64(1)<<e)/2
}

func (h *hist) record(d time.Duration) {
	if d < 0 {
		d = 0
	}
	h.counts[histIndex(uint64(d))]++
	h.n++
	h.sum += d
	h.max = max(h.max, d)
}

func (h *hist) merge(o *hist) {
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.sum += o.sum
	h.max = max(h.max, o.max)
}

// quantile returns the q-quantile, 0 for an empty histogram.
func (h *hist) quantile(q float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(h.n)))
	rank = max(rank, 1)
	if rank >= h.n {
		return h.max // the top rank is the largest value, which h keeps exactly
	}
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= rank {
			return min(time.Duration(histValue(i)), h.max)
		}
	}
	return h.max
}

// latency is the summary a results table prints, in milliseconds.
type latency struct {
	N                   uint64
	P50, P95, P99, P999 float64
	Max                 float64
}

func (h *hist) summary() latency {
	ms := func(d time.Duration) float64 { return float64(d) / 1e6 }
	return latency{N: h.n, P50: ms(h.quantile(0.50)), P95: ms(h.quantile(0.95)), P99: ms(h.quantile(0.99)),
		P999: ms(h.quantile(0.999)), Max: ms(h.max)}
}

// parseInfo reads INFO text into field → value, skipping section
// headers.
func parseInfo(text string) map[string]string {
	m := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		if k, v, ok := strings.Cut(line, ":"); ok {
			m[k] = v
		}
	}
	return m
}

// subFields reads "a=1,b=2" into a map of numbers; a value that is not a
// number is left out.
func subFields(v string) map[string]float64 {
	m := map[string]float64{}
	for _, kv := range strings.Split(v, ",") {
		if k, x, ok := strings.Cut(kv, "="); ok {
			if f, err := strconv.ParseFloat(x, 64); err == nil {
				m[k] = f
			}
		}
	}
	return m
}

func infoInt(m map[string]string, k string) int64 {
	n, _ := strconv.ParseInt(strings.TrimSpace(m[k]), 10, 64)
	return n
}

// info sends INFO section and parses the reply.
func (c *client) info(ctx context.Context, section string) (map[string]string, error) {
	v, err := c.do(ctx, "INFO", section)
	if err != nil {
		return nil, err
	}
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("INFO %s replied %T", section, v)
	}
	return parseInfo(s), nil
}

// commandStat is one cmdstat_<name> line of INFO commandstats; the
// percentiles are microseconds.
type commandStat struct {
	Calls, Failed, Rejected int64
	P50, P99, P999          float64
}

func (c *client) commandStats(ctx context.Context) (map[string]commandStat, error) {
	m, err := c.info(ctx, "commandstats")
	if err != nil {
		return nil, err
	}
	out := map[string]commandStat{}
	for k, v := range m {
		name, ok := strings.CutPrefix(k, "cmdstat_")
		if !ok {
			continue
		}
		f := subFields(v)
		out[name] = commandStat{Calls: int64(f["calls"]), Failed: int64(f["failed_calls"]),
			Rejected: int64(f["rejected_calls"]), P50: f["p50"], P99: f["p99"], P999: f["p999"]}
	}
	return out, nil
}

// rocksState is what INFO rocksdb says about write stalls and L0.
type rocksState struct {
	Stops, Delays int64 // summed over the column families
	MaxL0         int64
	WriteStopped  bool
	TSSSTBytes    int64 // total_sst_files_size of the ts column family
}

func (c *client) rocks(ctx context.Context) (rocksState, error) {
	var st rocksState
	m, err := c.info(ctx, "rocksdb")
	if err != nil {
		return st, err
	}
	for k, v := range m {
		name, ok := strings.CutPrefix(k, "cf_")
		if !ok {
			continue
		}
		f := subFields(v)
		if cf, ok := strings.CutSuffix(name, "_write_stalls"); ok && cf != "" {
			st.Stops += int64(f["total_stops"])
			st.Delays += int64(f["total_delays"])
			continue
		}
		st.MaxL0 = max(st.MaxL0, int64(f["num_files_at_level0"]))
		if name == "ts" {
			st.TSSSTBytes = int64(f["total_sst_files_size"])
		}
	}
	st.WriteStopped = infoInt(m, "rocksdb_is_write_stopped") > 0
	return st, nil
}

// rocksTickers parses the ticker lines of ROCKS.STATS ("rocksdb.wal.bytes
// COUNT : 123"). ok is false when the server runs without --rocks-stats.
func (c *client) rocksTickers(ctx context.Context) (map[string]int64, bool) {
	v, err := c.do(ctx, "ROCKS.STATS")
	if err != nil {
		return nil, false
	}
	s, _ := v.(string)
	m := map[string]int64{}
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) == 4 && f[1] == "COUNT" && f[2] == ":" {
			if n, err := strconv.ParseInt(f[3], 10, 64); err == nil {
				m[f[0]] = n
			}
		}
	}
	return m, true
}

// property is ROCKS.PROPERTY name CF cf as an integer, -1 when the server
// does not report it.
func (c *client) property(ctx context.Context, name, cf string) int64 {
	v, err := c.do(ctx, "ROCKS.PROPERTY", name, "CF", cf)
	if err != nil || v == nil {
		return -1
	}
	n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64)
	if err != nil {
		return -1
	}
	return n
}

// fields turns a RESP2 name/value array, or a RESP3 map, into a map.
func fields(v any) map[string]any {
	m := map[string]any{}
	switch x := v.(type) {
	case []any:
		for i := 0; i+1 < len(x); i += 2 {
			m[fmt.Sprint(x[i])] = x[i+1]
		}
	case map[any]any:
		for k, val := range x {
			m[fmt.Sprint(k)] = val
		}
	}
	return m
}

func toInt(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case float64:
		return int64(x)
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			f, _ := strconv.ParseFloat(x, 64)
			return int64(f)
		}
		return n
	}
	return 0
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	}
	return 0, false
}

// tsStats is NIL.TSADMIN STATS ns (design section 9.4).
func (c *client) tsStats(ctx context.Context, ns string) (map[string]int64, error) {
	v, err := c.do(ctx, "NIL.TSADMIN", "STATS", ns)
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for k, x := range fields(v) {
		out[k] = toInt(x)
	}
	return out, nil
}

// tsMaint is what INFO timeseries says about seal passes and tails. A
// field the server does not send is -1; ts_seal_peak_bytes and
// ts_seal_subpasses arrived in phase 2 (ts-performance-phase2.md 4.4).
type tsMaint struct {
	Passes    int64 // ts_seal_passes: finished passes
	Rows      int64 // ts_seal_rows: head rows the passes sealed
	LastMS    int64 // ts_seal_last_ms: length of the last finished pass
	PeakBytes int64 // ts_seal_peak_bytes: estimated bytes the last pass held for one window or range
	Subpasses int64 // ts_seal_subpasses: head reads of windows the seal budget split
	Evictions int64 // ts_tail_evictions: tails dropped to stay within ts-cache-mb
}

func parseTSMaint(m map[string]string) tsMaint {
	get := func(k string) int64 {
		v, ok := m[k]
		if !ok {
			return -1
		}
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return -1
		}
		return n
	}
	return tsMaint{Passes: get("ts_seal_passes"), Rows: get("ts_seal_rows"), LastMS: get("ts_seal_last_ms"),
		PeakBytes: get("ts_seal_peak_bytes"), Subpasses: get("ts_seal_subpasses"), Evictions: get("ts_tail_evictions")}
}

func (c *client) tsMaint(ctx context.Context) (tsMaint, error) {
	m, err := c.info(ctx, "timeseries")
	if err != nil {
		return tsMaint{}, err
	}
	return parseTSMaint(m), nil
}

// sealStage is one stage of a run as INFO timeseries saw it. Passes,
// Rows, Subpasses and Evictions are the counters' growth over the stage.
// PeakBytes and LongestMS are the largest ts_seal_peak_bytes and
// ts_seal_last_ms read after a pass finished in the stage, since both
// describe the last pass and keep their value while no pass runs. -1
// means the server did not report the field.
type sealStage struct {
	Stage                              string
	Passes, Rows, Subpasses, Evictions int64
	PeakBytes, LongestMS               int64
}

// watchSeal reads INFO timeseries now and every interval until the
// returned function is called, which reads it once more and returns the
// stage. Polls that fail are skipped.
func watchSeal(ctx context.Context, c *client, stage string, every time.Duration) func() *sealStage {
	st := &sealStage{Stage: stage, Passes: -1, Rows: -1, Subpasses: -1, Evictions: -1, PeakBytes: -1, LongestMS: -1}
	first, err := c.tsMaint(ctx)
	if err != nil {
		return func() *sealStage { return st }
	}
	var mu sync.Mutex
	look := func(m tsMaint) {
		mu.Lock()
		defer mu.Unlock()
		if first.Passes >= 0 && m.Passes > first.Passes {
			st.PeakBytes = max(st.PeakBytes, m.PeakBytes)
			st.LongestMS = max(st.LongestMS, m.LastMS)
		}
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-t.C:
				if m, err := c.tsMaint(wctx); err == nil {
					look(m)
				}
			}
		}
	}()
	return func() *sealStage {
		cancel()
		<-done
		last, err := c.tsMaint(ctx)
		if err != nil {
			return st
		}
		look(last)
		grew := func(a, b int64) int64 {
			if a < 0 || b < 0 {
				return -1
			}
			return b - a
		}
		st.Passes, st.Rows = grew(first.Passes, last.Passes), grew(first.Rows, last.Rows)
		st.Subpasses, st.Evictions = grew(first.Subpasses, last.Subpasses), grew(first.Evictions, last.Evictions)
		return st
	}
}

// serverNow reads the server clock with TIME, which follows the
// OffsetClock that NIL.DEBUG CLOCK-ADVANCE moves.
func (c *client) serverNow(ctx context.Context) (time.Time, error) {
	v, err := c.do(ctx, "TIME")
	if err != nil {
		return time.Time{}, err
	}
	a, ok := v.([]any)
	if !ok || len(a) != 2 {
		return time.Time{}, fmt.Errorf("TIME replied %v", v)
	}
	return time.Unix(toInt(a[0]), toInt(a[1])*1000).UTC(), nil
}

// loadAverage reads the one-, five- and fifteen-minute load averages
// with sysctl (macOS) or /proc through uptime; "unknown" when neither
// works.
func loadAverage() string {
	if out, err := exec.Command("sysctl", "-n", "vm.loadavg").Output(); err == nil {
		s := strings.Trim(strings.TrimSpace(string(out)), "{} ")
		if s != "" {
			return s
		}
	}
	if out, err := exec.Command("uptime").Output(); err == nil {
		if _, avg, ok := strings.Cut(string(out), "load average"); ok {
			return strings.Trim(strings.TrimSpace(avg), ": s")
		}
	}
	return "unknown"
}

// serverInfo is what a results file records about the server.
type serverInfo struct {
	Engine, RocksVersion, Fsync, RedisVersion string
	Knobs                                     []string // "name value"
}

func (c *client) describe(ctx context.Context) serverInfo {
	var si serverInfo
	if m, err := c.info(ctx, "server"); err == nil {
		si.RedisVersion = m["redis_version"]
		si.RocksVersion = m["nildb_rocksdb_version"]
	}
	if m, err := c.info(ctx, "persistence"); err == nil {
		si.Fsync = m["nildb_fsync"]
	}
	if m, err := c.info(ctx, "rocksdb"); err == nil {
		si.Engine = m["rocksdb_version"]
	}
	if v, err := c.do(ctx, "CONFIG", "GET", "nildb.*"); err == nil {
		m := fields(v)
		for k, x := range m {
			si.Knobs = append(si.Knobs, k+" "+fmt.Sprint(x))
		}
		sort.Strings(si.Knobs)
	}
	return si
}
