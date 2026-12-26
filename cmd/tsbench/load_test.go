package main

import (
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

func testLoad(addr, path string, perCmd, conns int) loadConfig {
	return loadConfig{addr: addr, path: path, gen: smallGen(3, time.Minute, 1), perCmd: perCmd, conns: conns,
		db: 0, ns: "tsbs.cpu", flush: true, seal: true, sealWait: time.Second, count: true,
		poll: 10 * time.Millisecond, timeout: 5 * time.Second}
}

// TestLoadTSPath: the ts path creates every series as the fork does, then
// sends TS.MADD commands of -per-cmd samples, each host on one
// connection, and every generated sample once.
func TestLoadTSPath(t *testing.T) {
	s := newFakeServer(t)
	r, err := runLoad(t.Context(), testLoad(s.addr(), "ts", 20, 2), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	creates := s.commands("TS.CREATE")
	if len(creates) != 30 || r.Creates != 30 {
		t.Fatalf("%d TS.CREATE (result says %d), want 3 hosts x 10 fields", len(creates), r.Creates)
	}
	g := newGenerator(smallGen(3, time.Minute, 1))
	for _, c := range creates {
		h := g.hosts[hostOfKey(t, c[1])]
		f := indexOf(fieldOfKey(c[1]))
		want := append([]string{"TS.CREATE", c[1], "compressed", "LABELS"}, h.labelArgs(f)...)
		if strings.Join(c, " ") != strings.Join(want, " ") || len(c) != 4+24 {
			t.Fatalf("sent %q\nwant %q", c, want)
		}
	}
	madds := s.commands("TS.MADD")
	if len(madds) != 9 || r.Commands != 9 {
		t.Fatalf("%d TS.MADD (result %d), want 18 rows / 2 rows per command", len(madds), r.Commands)
	}
	got := map[string]string{}
	for _, m := range madds {
		if n := (len(m) - 1) / 3; n != 20 {
			t.Fatalf("a TS.MADD carries %d samples, want 20", n)
		}
		for i := 1; i < len(m); i += 3 {
			k := m[i] + "@" + m[i+1]
			if _, dup := got[k]; dup {
				t.Fatalf("%s sent twice", k)
			}
			got[k] = m[i+2]
		}
	}
	var row row
	n := 0
	for g.Next(&row) {
		for f, v := range row.vals {
			k := g.hosts[row.host].keys[f] + "@" + strconv.FormatInt(row.ts, 10)
			if got[k] != strconv.FormatInt(v, 10) {
				t.Fatalf("%s: sent %q, generated %d", k, got[k], v)
			}
			n++
		}
	}
	if len(got) != n || r.Samples != int64(n) || r.Counted != int64(n) {
		t.Fatalf("sent %d samples, generated %d, result %d, counted %d", len(got), n, r.Samples, r.Counted)
	}
	if len(s.commands("FLUSHDB")) != 1 || len(s.commands("CONFIG RESETSTAT")) != 1 {
		t.Fatal("FLUSHDB or CONFIG RESETSTAT not sent")
	}
	if seal := s.commands("NIL.TSADMIN SEAL"); len(seal) != 1 || seal[0][2] != "0.__ts" {
		t.Fatalf("NIL.TSADMIN SEAL: %q", seal)
	}
	if r.ServerP99us != 42 || r.MaxL0 != 3 || r.WALBytes != 0 || r.SSTBytes != 0 || r.SealMS != 3 ||
		r.WatermarkLagMS != 250 || r.ServerLateRows != 0 {
		t.Fatalf("metrics: server p99 %v, L0 %d, WAL %d, SST %d, SEAL ms %v, watermark lag %d, late rows %d",
			r.ServerP99us, r.MaxL0, r.WALBytes, r.SSTBytes, r.SealMS, r.WatermarkLagMS, r.ServerLateRows)
	}
}

func hostOfKey(t *testing.T, key string) int {
	t.Helper()
	i := strings.Index(key, "host_")
	j := strings.Index(key, "}")
	n, err := strconv.Atoi(key[i+5 : j])
	if err != nil {
		t.Fatalf("key %q", key)
	}
	return n
}

// TestLoadConnectionAffinity: with two connections, each host's rows go
// out on one connection in time order.
func TestLoadConnectionAffinity(t *testing.T) {
	s := newFakeServer(t)
	cfg := testLoad(s.addr(), "ts", 10, 2)
	if _, err := runLoad(t.Context(), cfg, io.Discard); err != nil {
		t.Fatal(err)
	}
	last := map[string]int64{}
	for _, m := range s.commands("TS.MADD") {
		ts, _ := strconv.ParseInt(m[2], 10, 64)
		if ts < last[m[1]] {
			t.Fatalf("%s went back in time to %d", m[1], ts)
		}
		last[m[1]] = ts
	}
}

func TestLoadPerCmdOne(t *testing.T) {
	s := newFakeServer(t)
	r, err := runLoad(t.Context(), testLoad(s.addr(), "ts", 1, 3), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	madds := s.commands("TS.MADD")
	if len(madds) != 180 || r.Samples != 180 {
		t.Fatalf("%d commands, %d samples, want 180 of one sample each", len(madds), r.Samples)
	}
	for _, m := range madds {
		if len(m) != 4 {
			t.Fatalf("TS.MADD with %d arguments", len(m)-1)
		}
	}
	cfg := testLoad(s.addr(), "ts", 7, 1)
	if _, _, err := cfg.shape(); err == nil {
		t.Fatal("-per-cmd 7 was accepted")
	}
}

// TestLoadDocPath: DOC.CREATE with the PR #173 options, then DOC.INSERT
// of -per-cmd/10 documents per command.
func TestLoadDocPath(t *testing.T) {
	s := newFakeServer(t)
	r, err := runLoad(t.Context(), testLoad(s.addr(), "doc", 100, 1), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	create := s.commands("DOC.CREATE")
	want := "DOC.CREATE tsbs.cpu TIMESERIES TIMEFIELD time METAFIELD tags"
	if len(create) != 1 || strings.Join(create[0], " ") != want {
		t.Fatalf("DOC.CREATE: %q", create)
	}
	if d := s.commands("DOC.DROP"); len(d) != 1 {
		t.Fatalf("DOC.DROP sent %d times", len(d))
	}
	inserts := s.commands("DOC.INSERT")
	docs := 0
	for i, in := range inserts {
		n := len(in) - 2
		if n != 10 && i != len(inserts)-1 {
			t.Fatalf("insert %d carries %d documents, want 10", i, n)
		}
		docs += n
	}
	if docs != 18 || r.Rows != 18 || r.Counted != 180 {
		t.Fatalf("%d documents, %d rows, counted %d", docs, r.Rows, r.Counted)
	}
	if !strings.HasPrefix(inserts[0][2], `{"measurement":"cpu","time":{"$date":`) {
		t.Fatalf("document %s", inserts[0][2])
	}
	if seal := s.commands("NIL.TSADMIN SEAL"); len(seal) != 1 || seal[0][2] != "tsbs.cpu" {
		t.Fatalf("NIL.TSADMIN SEAL: %q", seal)
	}
}

// TestLoadLate: rows held back still arrive exactly once, later than
// rows of newer ticks.
func TestLoadLate(t *testing.T) {
	s := newFakeServer(t)
	cfg := testLoad(s.addr(), "ts", 10, 1)
	cfg.gen = smallGen(2, 20*time.Minute, 1)
	cfg.late = 0.3
	r, err := runLoad(t.Context(), cfg, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if r.LateRows == 0 || r.Samples != cfg.gen.samples() {
		t.Fatalf("%d late rows, %d of %d samples", r.LateRows, r.Samples, cfg.gen.samples())
	}
	seen := map[string]bool{}
	backwards := 0
	last := map[string]int64{}
	for _, m := range s.commands("TS.MADD") {
		k := m[1] + "@" + m[2]
		if seen[k] {
			t.Fatalf("%s sent twice", k)
		}
		seen[k] = true
		ts, _ := strconv.ParseInt(m[2], 10, 64)
		if ts < last[m[1]] {
			backwards++
		}
		last[m[1]] = max(last[m[1]], ts)
	}
	if backwards == 0 || int64(len(seen)) != cfg.gen.rows() {
		t.Fatalf("%d rows arrived out of order, %d rows sent", backwards, len(seen))
	}
}

// TestLoadSlotError: one per-slot error in a TS.MADD reply fails the
// load, as it stops the 2022 fork's loader (design A30).
func TestLoadSlotError(t *testing.T) {
	s := newFakeServer(t)
	s.override = func(_ int, cmd []string) any {
		if cmd[0] != "TS.MADD" {
			return nil
		}
		slots := make([]any, (len(cmd)-1)/3)
		for i := range slots {
			slots[i] = int64(i)
		}
		slots[len(slots)-1] = errReply("ERR TSDB: the key does not exist")
		return slots
	}
	_, err := runLoad(t.Context(), testLoad(s.addr(), "ts", 20, 2), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "the key does not exist") {
		t.Fatalf("err = %v", err)
	}
}

// TestRetention: W3 advances the clock past each partition's end plus
// the TTL, sends NIL.TSADMIN RETAIN for each, and compares the
// concurrent writers' p99 during the drops with the window before.
func TestRetention(t *testing.T) {
	s := newFakeServer(t)
	s.retainDelay = 40 * time.Millisecond
	cfg := retentionConfig{addr: s.addr(), partitions: 3, scale: 2, interval: time.Hour, ns: "tsbs.cpu_ttl",
		otherNS: "tsbs.cpu_live", db: 3, conns: 2, bgHosts: 2, bgEvery: time.Millisecond, before: 150 * time.Millisecond,
		seed: 1, timeout: 5 * time.Second}
	start := time.Now()
	r, err := runRetention(t.Context(), cfg, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	creates := s.commands("DOC.CREATE")
	if len(creates) != 2 || !strings.HasSuffix(strings.Join(creates[0], " "), "EXPIREAFTERSECONDS 2160000") ||
		strings.Contains(strings.Join(creates[1], " "), "EXPIREAFTERSECONDS") {
		t.Fatalf("DOC.CREATE: %q", creates)
	}
	if r.Rows != 4*24*2 {
		t.Fatalf("loaded %d rows, want 4 days x 24 hours x 2 hosts", r.Rows)
	}
	if retains := s.commands("NIL.TSADMIN RETAIN"); len(retains) != 3 || len(r.Drops) != 3 {
		t.Fatalf("%d RETAIN commands, %d drops", len(retains), len(r.Drops))
	}
	adv := s.commands("NIL.DEBUG CLOCK-ADVANCE")
	if len(adv) != 4 {
		t.Fatalf("%d CLOCK-ADVANCE commands, want 3 forward and 1 back", len(adv))
	}
	var total int64
	for i, a := range adv {
		ms, _ := strconv.ParseInt(a[2], 10, 64)
		if i < 3 && (ms <= 0 || (i > 0 && math.Abs(float64(ms-86_400_000)) > float64(time.Since(start)/time.Millisecond+1000))) {
			t.Fatalf("advance %d is %d ms; after the first, each should be about one day", i, ms)
		}
		total += ms
	}
	if total != 0 || s.clockMS.Load() != 0 {
		t.Fatalf("the clock was left %d ms ahead", s.clockMS.Load())
	}
	// The first advance puts the clock one second past the end of the
	// first loaded day plus the TTL.
	first, _ := strconv.ParseInt(adv[0][2], 10, 64)
	day0 := time.Now().UTC().Truncate(24 * time.Hour).Add(-4 * 24 * time.Hour)
	target := day0.Add(24*time.Hour + retentionTTL*time.Second + time.Second)
	if d := time.Duration(first)*time.Millisecond - time.Until(target); d > 5*time.Second || d < -5*time.Second {
		t.Fatalf("first advance %d ms misses the expiry of partition 0 by %v", first, d)
	}
	for _, name := range []string{"TS.MADD", "DOC.INSERT same collection", "DOC.INSERT other collection"} {
		b, d := r.Before[name], r.During[name]
		if b.N == 0 || d.N == 0 {
			t.Fatalf("%s: %d commands before and %d during the drops", name, b.N, d.N)
		}
		if want := d.P99 / b.P99; r.Ratio[name] != want || want < 2 {
			t.Fatalf("%s: ratio %.2f (p99 %.3f during, %.3f before); the fake holds writes 40 ms per drop", name, r.Ratio[name], d.P99, b.P99)
		}
	}
	set := s.commands("CONFIG SET")
	if len(set) != 2 || set[0][3] != "24h" || set[1][3] != "60s" {
		t.Fatalf("CONFIG SET: %q, want the retention interval raised and then put back", set)
	}
	if out := renderRetention(r); !strings.Contains(out, "| concurrent writer |") || !strings.Contains(out, "p99 ratio") {
		t.Fatalf("render:\n%s", out)
	}
}

// TestPaceIngest: the paced ingest offers its rate within 2% and sends
// every scheduled command.
func TestPaceIngest(t *testing.T) {
	s := newFakeServer(t)
	c := dial(s.addr(), 2, 8, 5*time.Second, nil)
	defer c.close()
	for _, rate := range []int{20_000, 50_000} {
		g := newGenerator(genConfig{scale: 10, start: time.Now(), duration: time.Hour, interval: 5 * time.Millisecond, seed: 1})
		st := paceIngest(t.Context(), c, g, pacing{rate: rate, perCmd: 100, conns: 4, seconds: time.Second})
		if st.errors > 0 {
			t.Fatal(st.firstErr)
		}
		want := float64(rate)
		if math.Abs(st.offered-want)/want > 0.02 || math.Abs(st.achieved-want)/want > 0.02 {
			t.Fatalf("rate %d: offered %.0f, achieved %.0f; both must be within 2%%", rate, st.offered, st.achieved)
		}
		if st.commands != int64(rate/100) {
			t.Fatalf("rate %d: %d commands, want %d", rate, st.commands, rate/100)
		}
	}
}

// TestHTAPPhases runs the four phases briefly: T-B to T-D check
// freshness through markers, T-C holds and releases a lease, T-D sets
// two knobs and puts them back.
func TestHTAPPhases(t *testing.T) {
	s := newFakeServer(t)
	cfg := htapConfig{addr: s.addr(), rates: []int{10_000}, phases: []string{"A", "B", "C", "D"}, seconds: 400 * time.Millisecond,
		scale: 5, perCmd: 100, conns: 2, db: 2, oltpConns: 2, oltpKeys: 20, oltpNS: "tsbench.oltp", afterLease: 10 * time.Millisecond,
		seed: 1, flush: true, poll: 20 * time.Millisecond, timeout: 5 * time.Second}
	tl := &tally{}
	rs, err := runHTAP(t.Context(), cfg, tl, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 4 {
		t.Fatalf("%d phase results", len(rs))
	}
	for _, r := range rs {
		if r.Errors > 0 {
			t.Fatalf("T-%s: %d errors, first %s", r.Phase, r.Errors, r.FirstErr)
		}
		if r.Achieved < 0.9*float64(r.Rate) || r.OLTPOps == 0 {
			t.Fatalf("T-%s: achieved %.0f of %d, %f OLTP ops/s", r.Phase, r.Achieved, r.Rate, r.OLTPOps)
		}
		switch r.Phase {
		case "A":
			if r.FreshChecks != 0 || len(r.Queries) != 0 {
				t.Fatalf("T-A ran queries")
			}
		default:
			if r.FreshChecks == 0 || r.FreshMisses != 0 || len(r.Queries) != 4 {
				t.Fatalf("T-%s: %d freshness checks, %d misses, %d query kinds", r.Phase, r.FreshChecks, r.FreshMisses, len(r.Queries))
			}
		}
		if r.Phase == "C" && (r.PinnedBytes != 4096 || r.SSTAfter != 1000) {
			t.Fatalf("T-C: pinned %d, SST after %d", r.PinnedBytes, r.SSTAfter)
		}
	}
	if len(s.commands("NIL.SNAPSHOT CREATE")) != 1 || len(s.commands("NIL.SNAPSHOT RELEASE")) != 1 {
		t.Fatal("T-C did not create and release one lease")
	}
	var set []string
	for _, c := range s.commands("CONFIG SET") {
		set = append(set, c[2]+"="+c[3])
	}
	sort.Strings(set)
	want := []string{"nildb.analytics-read-bps=0", "nildb.analytics-read-bps=33554432", "nildb.ts-scan-io-low=no", "nildb.ts-scan-io-low=yes"}
	if strings.Join(set, " ") != strings.Join(want, " ") {
		t.Fatalf("CONFIG SET: %v, want %v", set, want)
	}
	if got := len(s.commandsIn(2, "TS.CREATE")); got != 5*10+1 {
		t.Fatalf("%d TS.CREATE in database 2, want 50 series and the marker", got)
	}
	if out := renderHTAP(rs); !strings.Contains(out, "| T-B |") || !strings.Contains(out, "pinned 4096 B") {
		t.Fatalf("render:\n%s", out)
	}
}
