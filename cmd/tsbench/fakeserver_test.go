package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeServer is an in-test RESP2 server. It records every command and
// answers the ones tsbench sends with replies of the right shape, and it
// keeps the state the tests check: samples received per database,
// documents per collection, the marker series, the clock offset that
// NIL.DEBUG CLOCK-ADVANCE moves, and knob values.
type fakeServer struct {
	t  *testing.T
	ln net.Listener

	mu      sync.Mutex
	cmds    [][]string
	samples map[int]int64  // TS.MADD samples per database
	docs    map[string]int // DOC.INSERT documents per collection
	marker  map[int64]bool // marker timestamps written with TS.ADD
	knobs   map[string]string

	clockMS atomic.Int64
	// override, when set, answers a command first; returning nil falls
	// back to the default reply.
	override func(db int, cmd []string) any
	// retainDelay holds writes back while NIL.TSADMIN RETAIN runs.
	retainDelay time.Duration
	retain      sync.RWMutex
	// sampleDocs are the documents DOC.FIND returns to nlq.Sample.
	sampleDocs []string
}

// RESP2 reply types beyond the Go values: string is a bulk string, int
// and int64 are integers, []any an array and nil a null bulk string.
type simple string
type errReply string

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("binding 127.0.0.1: %v", err)
	}
	s := &fakeServer{t: t, ln: ln, samples: map[int]int64{}, docs: map[string]int{}, marker: map[int64]bool{},
		knobs: map[string]string{"nildb.ts-retention-interval": "60s", "nildb.analytics-read-bps": "33554432",
			"nildb.ts-scan-io-low": "yes"}}
	go s.serve()
	t.Cleanup(func() { ln.Close() })
	return s
}

func (s *fakeServer) addr() string { return s.ln.Addr().String() }

func (s *fakeServer) serve() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.conn(c)
	}
}

func (s *fakeServer) conn(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	w := bufio.NewWriter(c)
	db := 0
	for {
		cmd, err := readCommand(r)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.cmds = append(s.cmds, append([]string{strconv.Itoa(db)}, cmd...))
		s.mu.Unlock()
		if strings.EqualFold(cmd[0], "SELECT") && len(cmd) == 2 {
			db, _ = strconv.Atoi(cmd[1])
		}
		writeReply(w, s.reply(db, cmd))
		if r.Buffered() == 0 {
			if w.Flush() != nil {
				return
			}
		}
	}
}

func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 || line[0] != '*' {
		return nil, fmt.Errorf("not an array: %q", line)
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	out := make([]string, n)
	for i := range out {
		h, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(strings.TrimSpace(h[1:]))
		if err != nil {
			return nil, err
		}
		b := make([]byte, size+2)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		out[i] = string(b[:size])
	}
	return out, nil
}

func writeReply(w *bufio.Writer, v any) {
	switch x := v.(type) {
	case nil:
		w.WriteString("$-1\r\n")
	case simple:
		w.WriteString("+" + string(x) + "\r\n")
	case errReply:
		w.WriteString("-" + string(x) + "\r\n")
	case string:
		fmt.Fprintf(w, "$%d\r\n%s\r\n", len(x), x)
	case int:
		fmt.Fprintf(w, ":%d\r\n", x)
	case int64:
		fmt.Fprintf(w, ":%d\r\n", x)
	case []any:
		fmt.Fprintf(w, "*%d\r\n", len(x))
		for _, e := range x {
			writeReply(w, e)
		}
	default:
		panic(fmt.Sprintf("fake server: no RESP form for %T", v))
	}
}

// commands returns the recorded commands whose name (and, for a
// container command, subcommand) is name, without the database prefix.
func (s *fakeServer) commands(name string) [][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	parts := strings.Fields(strings.ToUpper(name))
	var out [][]string
	for _, c := range s.cmds {
		cmd := c[1:]
		if len(cmd) < len(parts) {
			continue
		}
		ok := true
		for i, p := range parts {
			if strings.ToUpper(cmd[i]) != p {
				ok = false
			}
		}
		if ok {
			out = append(out, cmd)
		}
	}
	return out
}

// commandsIn is commands restricted to one database.
func (s *fakeServer) commandsIn(db int, name string) [][]string {
	s.mu.Lock()
	all := append([][]string(nil), s.cmds...)
	s.mu.Unlock()
	var out [][]string
	for _, c := range all {
		if c[0] == strconv.Itoa(db) && strings.EqualFold(c[1], name) {
			out = append(out, c[1:])
		}
	}
	return out
}

func kv(pairs ...any) []any { return pairs }

func cursor(ns string, docs ...string) []any {
	ds := make([]any, len(docs))
	for i, d := range docs {
		ds[i] = d
	}
	return []any{int64(0), ns, ds}
}

func (s *fakeServer) reply(db int, cmd []string) any {
	if s.override != nil {
		if v := s.override(db, cmd); v != nil {
			return v
		}
	}
	name := strings.ToUpper(cmd[0])
	sub := ""
	if len(cmd) > 1 {
		sub = strings.ToUpper(cmd[1])
	}
	switch name {
	case "HELLO":
		return errReply("ERR unknown command 'HELLO'")
	case "PING":
		return simple("PONG")
	case "SELECT", "FLUSHDB", "CLIENT", "SET", "ROCKS.FLUSH":
		return simple("OK")
	case "DBSIZE":
		return int64(0)
	case "GET", "DOC.GET":
		return nil
	case "HSET", "ZADD", "DOC.DROP":
		return int64(1)
	case "TIME":
		us := time.Now().Add(time.Duration(s.clockMS.Load()) * time.Millisecond).UnixMicro()
		return []any{strconv.FormatInt(us/1e6, 10), strconv.FormatInt(us%1e6, 10)}
	case "CONFIG":
		s.mu.Lock()
		defer s.mu.Unlock()
		switch sub {
		case "GET":
			if v, ok := s.knobs[cmd[2]]; ok {
				return []any{cmd[2], v}
			}
			return []any{}
		case "SET":
			s.knobs[cmd[2]] = cmd[3]
		}
		return simple("OK")
	case "INFO":
		return s.info(sub)
	case "ROCKS.PROPERTY":
		return "1000"
	case "ROCKS.STATS":
		return "rocksdb.wal.bytes COUNT : 500\nrocksdb.compact.write.bytes COUNT : 700\nrocksdb.stall.micros COUNT : 0\n" +
			"rocksdb.db.get.micros P50 : 1.0 P95 : 2.0 P99 : 3.0 P100 : 4.0 COUNT : 5 SUM : 6\n"
	case "TS.CREATE":
		return simple("OK")
	case "TS.MADD":
		s.retain.RLock()
		s.retain.RUnlock()
		out := make([]any, 0, (len(cmd)-1)/3)
		for i := 1; i+2 < len(cmd); i += 3 {
			ts, _ := strconv.ParseInt(cmd[i+1], 10, 64)
			out = append(out, ts)
		}
		s.mu.Lock()
		s.samples[db] += int64(len(out))
		s.mu.Unlock()
		return out
	case "TS.ADD":
		ts, _ := strconv.ParseInt(cmd[2], 10, 64)
		if cmd[1] == markerKey {
			s.mu.Lock()
			s.marker[ts] = true
			s.mu.Unlock()
		}
		return ts
	case "TS.MRANGE", "TS.MREVRANGE", "TS.MGET":
		return s.tsRead(name, cmd)
	case "TS.GET":
		s.mu.Lock()
		defer s.mu.Unlock()
		var last int64 = -1
		for ts := range s.marker {
			last = max(last, ts)
		}
		if cmd[1] != markerKey || last < 0 {
			return []any{}
		}
		return []any{last, "1"}
	case "DOC.CREATE":
		return simple("OK")
	case "DOC.INSERT":
		s.retain.RLock()
		s.retain.RUnlock()
		n := len(cmd) - 2
		s.mu.Lock()
		s.docs[cmd[1]] += n
		s.mu.Unlock()
		return []any{int64(n), []any{}, []any{}}
	case "DOC.COUNT":
		s.mu.Lock()
		defer s.mu.Unlock()
		return int64(s.docs[cmd[1]])
	case "NIL.COUNT":
		d, _, _ := strings.Cut(cmd[1], ".")
		n, _ := strconv.Atoi(d)
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.samples[n]
	case "NIL.AGGREGATE", "DOC.FIND":
		if contains(cmd, "EXPLAIN") {
			return kv("plan", "rowscan", "index", nil, "bounds", []any{}, "stages", []any{}, "estimatedRows", int64(0))
		}
		if name == "DOC.FIND" && len(s.sampleDocs) > 0 {
			return cursor(cmd[1], s.sampleDocs...)
		}
		if strings.Contains(cmd[2], markerKey) {
			return cursor(cmd[1], `{"n":{"$numberInt":"1"}}`)
		}
		return cursor(cmd[1])
	case "DOC.CURSOR":
		return cursor("")
	case "DOC.COLLECTIONS":
		return []any{"tsbs.cpu"}
	case "DOC.STATS":
		return kv("count", int64(len(s.sampleDocs)))
	case "DOC.INDEXES", "DOC.CREATEINDEX":
		return []any{}
	case "NIL.TSADMIN":
		switch sub {
		case "SEAL":
			return kv("windows", int64(1), "entities", int64(1), "chunks", int64(1), "parts", int64(1), "rows", int64(1), "ms", int64(3))
		case "RETAIN":
			s.retain.Lock()
			time.Sleep(s.retainDelay)
			s.retain.Unlock()
			return kv("partitions", int64(1), "windows", int64(24), "rows", int64(48), "ms", int64(s.retainDelay/time.Millisecond))
		case "STATS":
			return kv("epoch", int64(1), "entities", int64(1), "windowsOpen", int64(0), "sealableWindows", int64(0))
		}
	case "NIL.DEBUG":
		if sub == "CLOCK-ADVANCE" {
			ms, _ := strconv.ParseInt(cmd[2], 10, 64)
			s.clockMS.Add(ms)
			return simple("OK")
		}
	case "NIL.SNAPSHOT":
		switch sub {
		case "CREATE":
			return kv("id", int64(7), "seq", int64(1), "owner", "x", "created_ms", int64(0), "expires_ms", int64(0))
		case "LIST":
			return []any{kv("id", int64(7), "seq", int64(1), "ts_bytes_since_created", int64(4096))}
		case "RELEASE":
			return int64(1)
		}
	}
	return errReply("ERR unknown command '" + cmd[0] + "'")
}

// tsRead answers TS.MRANGE, TS.MREVRANGE and TS.MGET: the marker series
// for a tsbench=marker filter, otherwise one series of two samples.
func (s *fakeServer) tsRead(name string, cmd []string) any {
	if contains(cmd, "tsbench=marker") {
		s.mu.Lock()
		defer s.mu.Unlock()
		var samples []any
		var last int64 = -1
		for ts := range s.marker {
			last = max(last, ts)
		}
		if name == "TS.MGET" {
			if last < 0 {
				return []any{[]any{markerKey, []any{}, []any{}}}
			}
			return []any{[]any{markerKey, []any{}, []any{last, "1"}}}
		}
		from, _ := strconv.ParseInt(cmd[1], 10, 64)
		to, _ := strconv.ParseInt(cmd[2], 10, 64)
		for ts := range s.marker {
			if ts >= from && ts <= to {
				samples = append(samples, []any{ts, "1"})
			}
		}
		return []any{[]any{markerKey, []any{}, samples}}
	}
	if name == "TS.MGET" {
		return []any{[]any{"{host_0}_cpu_usage_user", []any{[]any{"hostname", "host_0"}, []any{"fieldname", "usage_user"}},
			[]any{int64(1451606400000), "58"}}}
	}
	return []any{[]any{"{host_0}_cpu_usage_user", []any{},
		[]any{[]any{int64(1451606400000), "58"}, []any{int64(1451606410000), "59.5"}}}}
}

func (s *fakeServer) info(section string) any {
	var b strings.Builder
	switch strings.ToLower(section) {
	case "commandstats":
		b.WriteString("# Commandstats\r\n")
		b.WriteString("cmdstat_ts.madd:calls=10,usec=100,usec_per_call=10.00,rejected_calls=0,failed_calls=0,p50=8.000,p99=42.000,p999=50.000\r\n")
		b.WriteString("cmdstat_doc.insert:calls=10,usec=100,usec_per_call=10.00,rejected_calls=0,failed_calls=0,p50=9.000,p99=43.000,p999=51.000\r\n")
	case "rocksdb":
		b.WriteString("# Rocksdb\r\nrocksdb_version:fake 1.0\r\n")
		b.WriteString("cf_ts:estimate_num_keys=10,total_sst_files_size=1000,num_files_at_level0=3\r\n")
		b.WriteString("cf_ts_write_stalls:total_delays=0,total_stops=0\r\n")
		b.WriteString("cf_default:estimate_num_keys=1,total_sst_files_size=10,num_files_at_level0=1\r\n")
		b.WriteString("rocksdb_is_write_stopped:0\r\n")
	case "analytics":
		b.WriteString("# Analytics\r\nanalytics_chunks_decoded:5\r\nanalytics_chunks_from_headers:7\r\nanalytics_last_mem_peak:1024\r\n")
	case "timeseries":
		b.WriteString("# Timeseries\r\nts_late_rows:0\r\nts_watermark_lag_ms:250\r\nts_mrange_waits:0\r\nts_mrange_unslotted:0\r\n")
	case "server":
		b.WriteString("# Server\r\nredis_version:7.4.0\r\nnildb_rocksdb_version:11.8.1\r\n")
	case "persistence":
		b.WriteString("# Persistence\r\nnildb_fsync:everysec\r\n")
	}
	return b.String()
}

// argsOf turns an argument vector built for go-redis into strings.
func argsOf(args []any) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = fmt.Sprint(a)
	}
	return out
}

func TestFakeServerAnswersGoRedis(t *testing.T) {
	s := newFakeServer(t)
	c := dial(s.addr(), 1, 2, 5*time.Second, nil)
	defer c.close()
	ctx := t.Context()
	if v, err := c.do(ctx, "PING"); err != nil || v != "PONG" {
		t.Fatalf("PING: %v %v", v, err)
	}
	v, err := c.do(ctx, "TS.MADD", "a", "5", "1", "b", "6", "2")
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := v.([]any); !ok || len(a) != 2 || a[0] != int64(5) {
		t.Fatalf("TS.MADD replied %v", v)
	}
	if got := len(s.commandsIn(1, "TS.MADD")); got != 1 {
		t.Fatalf("TS.MADD in database 1: %d, want 1 (the client sends SELECT 1 first)", got)
	}
	if _, err := c.do(ctx, "NO.SUCH"); err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("unknown command: %v", err)
	}
	if v, err := c.do(ctx, "GET", "x"); v != nil || err != nil {
		t.Fatalf("GET of a missing key: %v %v", v, err)
	}
}
