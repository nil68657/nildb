package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// results is everything one "tsbench all" run measured; markdown renders
// it as bench/results/<date>-<label>.md.
type results struct {
	Label, Addr string
	Date        time.Time
	Server      serverInfo
	Loads       []*loadResult
	Queries     []*queryResult
	Checks      []*queryCheck
	Retention   *retentionResult
	HTAP        []*htapResult
	Alias       *aliasResult
	Recovery    *recoveryResult
	Seal        []*sealStage // INFO timeseries seal and tail counters per workload
	Admission   int64        // admission refusals replied to TS.* commands
	Notes       []string
}

// table renders a Markdown table.
func table(head []string, rows [][]string) string {
	var b strings.Builder
	b.WriteString("| " + strings.Join(head, " | ") + " |\n|")
	for range head {
		b.WriteString(" --- |")
	}
	b.WriteString("\n")
	for _, r := range rows {
		b.WriteString("| " + strings.Join(r, " | ") + " |\n")
	}
	return b.String()
}

func f0(x float64) string { return fmt.Sprintf("%.0f", x) }
func f2(x float64) string { return fmt.Sprintf("%.2f", x) }
func f3(x float64) string { return fmt.Sprintf("%.3f", x) }
func i64(n int64) string  { return fmt.Sprint(n) }

// opt prints n, or "n/a" when n is negative (not measured).
func opt(n int64) string {
	if n < 0 {
		return "n/a"
	}
	return fmt.Sprint(n)
}

func dur(d time.Duration) string {
	if d < 0 {
		return "not reached"
	}
	return fmt.Sprintf("%.2f s", d.Seconds())
}

func yes(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func renderLoads(rs []*loadResult) string {
	var rows [][]string
	for _, r := range rs {
		rows = append(rows, []string{r.Path, fmt.Sprint(r.Scale), r.Duration.String(), fmt.Sprint(r.PerCmd),
			fmt.Sprint(r.Conns), fmt.Sprint(r.Late), i64(r.Samples), f0(r.samplesPerSec()),
			f3(r.Client.P50), f3(r.Client.P99), f3(r.Client.P999), f0(r.ServerP99us),
			i64(r.Stops), opt(r.StallMicros), i64(r.MaxL0), yes(r.WriteStopped),
			f3(r.bytesPerSample()), opt(r.WALBytes), opt(r.CompactBytes), dur(r.SealLag), f0(r.SealMS),
			i64(r.LateRows), opt(r.ServerLateRows), opt(r.WatermarkLagMS), opt(r.Counted), r.LoadAvg})
	}
	return table([]string{"path", "scale", "duration", "per cmd", "conns", "late", "samples", "samples/s",
		"client p50 ms", "client p99 ms", "client p999 ms", "server p99 µs", "write stops", "stall µs",
		"max L0", "write stopped", "SST B/sample", "WAL bytes", "compaction bytes", "seal lag", "SEAL ms",
		"late rows sent", "late rows (server)", "watermark lag ms", "counted", "load average"}, rows)
}

func renderQueries(rs []*queryResult, checks []*queryCheck) string {
	var rows [][]string
	for _, r := range rs {
		errs := fmt.Sprint(r.Errors)
		if r.FirstErr != "" {
			errs += ": " + strings.ReplaceAll(r.FirstErr, "|", "\\|")
		}
		rows = append(rows, []string{r.Name, r.Path, fmt.Sprint(r.Lat.N), f3(r.Lat.P50), f3(r.Lat.P95), f3(r.Lat.P99),
			i64(r.ChunksDecoded), i64(r.ChunksFromHeaders), i64(r.MemPeak), errs})
	}
	out := table([]string{"query", "path", "draws", "p50 ms", "p95 ms", "p99 ms", "chunks decoded",
		"chunks from headers", "mem peak B", "errors"}, rows)
	if len(checks) == 0 {
		return out
	}
	rows = nil
	for _, c := range checks {
		first := strings.ReplaceAll(c.First, "|", "/")
		rows = append(rows, []string{c.Name, c.A + " = " + c.B, fmt.Sprint(c.Compared), fmt.Sprint(c.Skipped),
			fmt.Sprint(c.Failed), first})
	}
	return out + "\nCross-checks: draws compared between two paths. The fork computes double-groupby-all, " +
		"high-cpu-1 and groupby-orderby-limit differently from TSBS (L13 E5), so those compare doc with sql only; " +
		"a ts draw whose end falls on a sample is skipped, because TS.MRANGE includes its end.\n\n" +
		table([]string{"query", "paths", "compared", "skipped", "failed", "first difference"}, rows)
}

func renderRetention(r *retentionResult) string {
	var rows [][]string
	for _, d := range r.Drops {
		rows = append(rows, []string{fmt.Sprint(d.Partition), f2(d.ServerMS), f2(d.ClientMS), i64(d.Partitions),
			i64(d.Windows), i64(d.Rows)})
	}
	out := fmt.Sprintf("Loaded %d rows over %d days. The first %d daily partitions are dropped; the last day stays "+
		"for the probe query, a count over its last hour, which took %.3f ms before the drops and %.3f ms after.\n\n",
		r.Rows, r.Partitions+1, r.Partitions, r.ProbeBefore, r.ProbeAfter)
	out += table([]string{"partition", "server ms", "client ms", "partitions", "windows", "rows"}, rows)
	rows = nil
	names := make([]string, 0, len(r.Before))
	for n := range r.Before {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		rows = append(rows, []string{n, fmt.Sprint(r.Before[n].N), f3(r.Before[n].P99), fmt.Sprint(r.During[n].N),
			f3(r.During[n].P99), f2(r.Ratio[n])})
	}
	out += "\n" + table([]string{"concurrent writer", "commands before", "p99 before ms", "commands during",
		"p99 during ms", "p99 ratio"}, rows)
	if r.Errors > 0 {
		out += fmt.Sprintf("\n%d writer errors; first: %s\n", r.Errors, r.FirstErr)
	}
	return out
}

func renderHTAP(rs []*htapResult) string {
	base := map[int]*htapResult{}
	for _, r := range rs {
		if r.Phase == "A" {
			base[r.Rate] = r
		}
	}
	var rows [][]string
	for _, r := range rs {
		drop, ratio := "", ""
		if a := base[r.Rate]; a != nil && r.Phase != "A" && a.Achieved > 0 && a.MADD.P99 > 0 {
			drop = fmt.Sprintf("%.1f%%", 100*(1-r.Achieved/a.Achieved))
			ratio = f2(r.MADD.P99 / a.MADD.P99)
		}
		var q []string
		names := make([]string, 0, len(r.Queries))
		for n := range r.Queries {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			q = append(q, fmt.Sprintf("%s %.2f", n, r.Queries[n].P50))
		}
		var oltp []string
		for _, op := range []string{"GET", "SET", "HSET", "ZADD", "DOC.GET"} {
			if l, ok := r.OLTP[op]; ok {
				oltp = append(oltp, fmt.Sprintf("%s %.3f", op, l.P99))
			}
		}
		pinned := ""
		if r.Phase == "C" {
			pinned = fmt.Sprintf("pinned %s B; SST %s B at release, %s B after", opt(r.PinnedBytes), opt(r.SSTAtRelease), opt(r.SSTAfter))
		}
		rows = append(rows, []string{"T-" + r.Phase, fmt.Sprint(r.Rate), f0(r.Offered), f0(r.Achieved), drop,
			f3(r.MADD.P99), ratio, f0(r.ServerMADDp99us), f0(r.OLTPOps), strings.Join(oltp, ", "),
			strings.Join(q, ", "), i64(r.Stops), i64(r.MaxL0), fmt.Sprintf("%d/%d", r.FreshMisses, r.FreshChecks),
			i64(r.Admission), fmt.Sprintf("%d/%d", r.MRANGEWaits, r.MRANGEUnslotted), pinned, i64(r.Errors)})
	}
	return table([]string{"phase", "rate", "offered/s", "achieved/s", "ingest drop", "TS.MADD p99 ms",
		"p99 vs T-A", "server p99 µs", "OLTP ops/s", "OLTP p99 ms", "query p50 ms", "write stops", "max L0",
		"freshness misses", "admission refusals", "TS.MRANGE waits/unslotted", "lease", "errors"}, rows)
}

func renderAlias(r *aliasResult) string {
	out := fmt.Sprintf("Bind: %.1f ns per identifier over %d queries and %d identifiers. Translated %d, refused %d",
		r.BindNSPerIdent, r.Queries, r.Identifiers, r.Translated, r.Refused)
	if r.Ran > 0 {
		out += fmt.Sprintf("; of %d run on NilDB, %d failed", r.Ran, r.RunErrors)
		if r.FirstRunErr != "" {
			out += " (first: " + r.FirstRunErr + ")"
		}
	}
	out += ".\n\n"
	if len(r.Refusals) > 0 {
		var rows [][]string
		for msg, n := range r.Refusals {
			rows = append(rows, []string{strings.ReplaceAll(msg, "|", "\\|"), fmt.Sprint(n)})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i][0] < rows[j][0] })
		out += table([]string{"refusal", "queries"}, rows) + "\n"
	}
	if len(r.Cost) > 0 {
		var rows [][]string
		for _, c := range r.Cost {
			rows = append(rows, []string{c.Name, fmt.Sprint(c.Current), f0(c.Measured), c.Plan, i64(c.Read), f2(c.MS), c.Err})
		}
		out += table([]string{"constant", "cost.go ns", "measured ns", "plan", "read", "median ms", "error"}, rows)
	}
	return out
}

// renderRecovery prints one recovery run. The loss rows follow
// recoveryResult.lost and lostMax; the INFO rows are what the restarted
// server reported once no window was sealable.
func renderRecovery(r *recoveryResult) string {
	secs := "n/a"
	if s := r.lostSeconds(); s >= 0 {
		secs = fmt.Sprintf("%.2f s", s)
	}
	rate := "n/a"
	if x := r.loadRate(); x > 0 {
		rate = f0(x) + " samples/s"
	}
	m := r.Maint
	rows := [][]string{
		{"acknowledged samples before the kill", i64(r.Acked)},
		{"killed after", dur(r.KilledAfter)},
		{"load rate before the kill", rate},
		{"samples in commands unanswered at the kill, at most", i64(r.InFlight)},
		{"counted after the restart", opt(r.Counted)},
		{"acknowledged samples lost, at least", opt(r.lost())},
		{"acknowledged samples lost, at most", opt(r.lostMax())},
		{"lost seconds at the load rate (from the lower bound)", secs},
		{"loss allowed (-allow-loss)", yes(r.AllowLoss)},
		{"first PING after the restart", dur(r.ToPing)},
		{"sealableWindows 0 after the restart", dur(r.ToSealed)},
		{"ts_seal_passes", opt(m.Passes)},
		{"ts_seal_rows", opt(m.Rows)},
		{"ts_seal_last_ms", opt(m.LastMS)},
		{"ts_seal_peak_bytes", opt(m.PeakBytes)},
		{"ts_seal_subpasses", opt(m.Subpasses)},
		{"ts_tail_evictions", opt(m.Evictions)},
	}
	return table([]string{"measure", "value"}, rows)
}

// renderSeal prints one row per workload stage of watchSeal.
func renderSeal(stages []*sealStage) string {
	var rows [][]string
	for _, st := range stages {
		rows = append(rows, []string{st.Stage, opt(st.Passes), opt(st.Rows), opt(st.LongestMS), opt(st.PeakBytes),
			opt(st.Subpasses), opt(st.Evictions)})
	}
	return "INFO timeseries read once a second through each stage. Passes, head rows, subpasses and evictions " +
		"are the counters' growth over the stage. Longest pass and peak bytes are the largest ts_seal_last_ms and " +
		"ts_seal_peak_bytes read after a pass finished in the stage, so a pass that a later one followed before " +
		"the next read is not seen. n/a: no pass finished, or the server does not report the field.\n\n" +
		table([]string{"stage", "seal passes", "head rows sealed", "longest pass ms", "peak bytes", "subpasses",
			"tail evictions"}, rows)
}

// sealReported is whether any stage read the seal counters, so a server
// that sends none of them gets no seal section.
func sealReported(stages []*sealStage) bool {
	for _, st := range stages {
		if st.Passes >= 0 {
			return true
		}
	}
	return false
}

// assertion is one correctness check that fails the run (design A32).
type assertion struct {
	Name   string
	Pass   bool
	Detail string
}

func (r *results) assertions() []assertion {
	fresh := assertion{Name: "freshness 0", Pass: true}
	var checks, misses int64
	for _, h := range r.HTAP {
		checks += h.FreshChecks
		misses += h.FreshMisses
	}
	fresh.Pass = misses == 0
	fresh.Detail = fmt.Sprintf("%d misses in %d marker checks", misses, checks)
	adm := assertion{Name: "no admission refusal to a TS.* command", Pass: r.Admission == 0,
		Detail: fmt.Sprintf("%d refusals", r.Admission)}
	counted := assertion{Name: "every generated sample counted", Pass: true}
	var bad []string
	for _, l := range r.Loads {
		if l.Counted != l.Samples {
			counted.Pass = false
			bad = append(bad, fmt.Sprintf("%s %d of %d", l.Path, l.Counted, l.Samples))
		}
	}
	counted.Detail = fmt.Sprintf("%d loads checked", len(r.Loads))
	if len(bad) > 0 {
		counted.Detail += "; " + strings.Join(bad, ", ")
	}
	return []assertion{fresh, adm, counted}
}

// engineTargets is the durable ingest target at 1,000 samples per command
// (design section 10.3), by engine.
var engineTargets = map[string]float64{"rocksdb": 2e6, "lsm": 2e6, "btree": 0.9e6, "pgheap": 0.35e6}

func (r *results) targets() [][]string {
	var rows [][]string
	add := func(target, value, measured string, met string) {
		rows = append(rows, []string{target, value, measured, met})
	}
	metIf := func(ok, ran bool) string {
		switch {
		case !ran:
			return "not run"
		case ok:
			return "met"
		}
		return "missed"
	}
	engine := strings.ToLower(r.Label)
	want, known := 0.0, false
	for e, v := range engineTargets {
		if strings.Contains(engine, e) {
			want, known = v, true
		}
	}
	var best, rowsPerSec, bestSize float64
	ranTS, ranDoc := false, false
	for _, l := range r.Loads {
		switch l.Path {
		case "ts":
			if l.PerCmd == 1000 {
				ranTS = true
				best = max(best, l.samplesPerSec())
			}
			if b := l.bytesPerSample(); b > 0 && (bestSize == 0 || b < bestSize) {
				bestSize = b
			}
		case "doc":
			ranDoc = true
			if l.Elapsed > 0 {
				rowsPerSec = max(rowsPerSec, float64(l.Rows)/l.Elapsed.Seconds())
			}
		}
	}
	value := "RocksDB and LSM 2M, B+ tree 0.9M, pgheap 0.35M samples/s"
	add("Durable ingest, 1,000 samples per command", value, f0(best)+" samples/s", metIf(best >= want, ranTS && known))
	add("Wide-row ingest (stretch)", "320K TSBS rows/s", f0(rowsPerSec)+" rows/s", metIf(rowsPerSec >= 320e3, ranDoc))
	add("Stored size", "≤ 1 B per sample", f3(bestSize)+" B per sample (ts CF SST growth)", metIf(bestSize <= 1 && bestSize > 0, bestSize > 0))
	for _, q := range []struct {
		name string
		ms   float64
	}{{"single-groupby-1-1-1", 0.5}, {"double-groupby-all", 100}, {"lastpoint", 5}} {
		for _, qr := range r.Queries {
			if qr.Name == q.name {
				add(q.name+" ("+qr.Path+", p50)", fmt.Sprintf("%g ms", q.ms), f3(qr.Lat.P50)+" ms",
					metIf(qr.Lat.P50 <= q.ms && qr.Errors == 0, qr.Lat.N > 0))
			}
		}
	}
	if rt := r.Retention; rt != nil && len(rt.Drops) > 0 {
		worst := 0.0
		var rowsDropped int64
		for _, d := range rt.Drops {
			worst = max(worst, d.ServerMS)
			rowsDropped = max(rowsDropped, d.Rows)
		}
		if strings.Contains(engine, "pgheap") {
			expect := float64(rowsDropped) * 0.34e-3
			ratio := 0.0
			for _, x := range rt.Ratio {
				ratio = max(ratio, x)
			}
			add("Retention drop (pgheap)", fmt.Sprintf("about rows × 0.34 µs (%.1f ms), writer p99 ≤ 2× during the drop", expect),
				fmt.Sprintf("%.2f ms worst, writer p99 ratio %.2f", worst, ratio), metIf(ratio <= 2, true))
		} else {
			add("Retention drop", "2 ms per partition, iterator opens unchanged",
				fmt.Sprintf("%.2f ms worst; probe %.3f ms before, %.3f ms after", worst, rt.ProbeBefore, rt.ProbeAfter),
				metIf(worst <= 2, true))
		}
	}
	for _, h := range r.HTAP {
		if h.Phase != "B" {
			continue
		}
		var a *htapResult
		for _, x := range r.HTAP {
			if x.Phase == "A" && x.Rate == h.Rate {
				a = x
			}
		}
		if a == nil || a.Achieved == 0 || a.MADD.P99 == 0 {
			continue
		}
		drop := 1 - h.Achieved/a.Achieved
		ratio := h.MADD.P99 / a.MADD.P99
		ok := drop <= 0.2 && ratio <= 2 && h.Stops == 0 && h.FreshMisses == 0
		add(fmt.Sprintf("Under T-B at %d/s", h.Rate), "ingest drop ≤ 20%, p99 ≤ 2×, no stops, freshness 0",
			fmt.Sprintf("drop %.1f%%, p99 %.2f×, %d stops, %d misses", 100*drop, ratio, h.Stops, h.FreshMisses), metIf(ok, true))
	}
	return rows
}

// markdown renders the results file.
func (r *results) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# tsbench results: %s, %s\n\n", r.Label, r.Date.Format("2006-01-02"))
	fmt.Fprintf(&b, "Server %s; engine %s; RocksDB %s; fsync %s; Redis version %s. Run by cmd/tsbench "+
		"(design section 10.3). Throughput and latency are reported against the targets; only the correctness "+
		"assertions fail the run (design A32).\n\n", r.Addr, r.Server.Engine, r.Server.RocksVersion,
		r.Server.Fsync, r.Server.RedisVersion)
	b.WriteString("## Correctness assertions\n\n")
	var rows [][]string
	for _, a := range r.assertions() {
		rows = append(rows, []string{a.Name, map[bool]string{true: "pass", false: "FAIL"}[a.Pass], a.Detail})
	}
	b.WriteString(table([]string{"assertion", "result", "detail"}, rows))
	b.WriteString("\n## Targets\n\n")
	b.WriteString(table([]string{"target", "value", "measured", "result"}, r.targets()))
	if len(r.Loads) > 0 {
		b.WriteString("\n## W1 ingest\n\n" + renderLoads(r.Loads))
	}
	if len(r.Queries) > 0 {
		b.WriteString("\n## W2 queries\n\n" + renderQueries(r.Queries, r.Checks))
	}
	if r.Retention != nil {
		b.WriteString("\n## W3 retention\n\n" + renderRetention(r.Retention))
	}
	if len(r.HTAP) > 0 {
		b.WriteString("\n## W4 HTAP\n\n" + renderHTAP(r.HTAP))
	}
	if r.Alias != nil {
		b.WriteString("\n## W5 aliasing\n\n" + renderAlias(r.Alias))
	}
	if sealReported(r.Seal) {
		b.WriteString("\n## Seal passes\n\n" + renderSeal(r.Seal))
	}
	if r.Recovery != nil {
		b.WriteString("\n## Recovery\n\n" + renderRecovery(r.Recovery))
	}
	if len(r.Server.Knobs) > 0 {
		b.WriteString("\n## Server knobs\n\n```\n" + strings.Join(r.Server.Knobs, "\n") + "\n```\n")
	}
	if len(r.Notes) > 0 {
		b.WriteString("\n## Notes\n\n")
		for _, n := range r.Notes {
			b.WriteString("- " + n + "\n")
		}
	}
	return b.String()
}
