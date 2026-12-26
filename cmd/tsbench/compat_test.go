package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// compatFake is a server behind compatDial, on one end of a net.Pipe, so
// the tests bind no port. It answers HELLO 3, SELECT and DBSIZE itself
// and every other command with reply for the connection's protocol (2 or
// 3), and it records the protocol and database each connection selected.
type compatFake struct {
	reply  func(proto int, args []string) string
	dbsize int

	mu      sync.Mutex
	selects []string // "resp2 db 0", in the order the SELECTs came
	dbsizes int      // DBSIZE commands received
}

func (f *compatFake) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	proto := 2
	for {
		cmd, err := readCommand(r)
		if err != nil {
			return
		}
		var out string
		switch strings.ToUpper(cmd[0]) {
		case "HELLO":
			proto = 3
			out = "%1\r\n$5\r\nproto\r\n:3\r\n"
		case "SELECT":
			f.mu.Lock()
			f.selects = append(f.selects, fmt.Sprintf("resp%d db %s", proto, cmd[1]))
			f.mu.Unlock()
			out = "+OK\r\n"
		case "DBSIZE":
			f.mu.Lock()
			f.dbsizes++
			f.mu.Unlock()
			out = ":" + strconv.Itoa(f.dbsize) + "\r\n"
		default:
			out = f.reply(proto, cmd)
		}
		if _, err := io.WriteString(c, out); err != nil {
			return
		}
	}
}

func (f *compatFake) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.selects, f.dbsizes = nil, 0
}

func (f *compatFake) seen() ([]string, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.selects...), f.dbsizes
}

// useFakes points compatDial at the fakes by address and returns the
// addresses dialed. An address with no fake fails its dial.
func useFakes(t *testing.T, fakes map[string]*compatFake) func() []string {
	t.Helper()
	var mu sync.Mutex
	var dialed []string
	old := compatDial
	compatDial = func(_ context.Context, addr string) (net.Conn, error) {
		mu.Lock()
		dialed = append(dialed, addr)
		mu.Unlock()
		f, ok := fakes[addr]
		if !ok {
			return nil, fmt.Errorf("no fake server at %s", addr)
		}
		client, server := net.Pipe()
		go f.serve(server)
		return client, nil
	}
	t.Cleanup(func() { compatDial = old })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), dialed...)
	}
}

func writeScript(t *testing.T, lines ...string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "compat.txt")
	if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestCompatRefusesAddressesBeforeDialing: a missing -redis, -redis on
// 6379 and -nildb on localhost:27017 each fail before compat dials
// either server, as do ports that are not numbers.
func TestCompatRefusesAddressesBeforeDialing(t *testing.T) {
	script := writeScript(t, "PING")
	dialed := useFakes(t, nil)
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"missing -redis", []string{"-script", script}, "-redis is required"},
		{"-redis on 6379", []string{"-redis", "127.0.0.1:6379", "-script", script}, "refusing port 6379"},
		{"-nildb on 27017", []string{"-nildb", "localhost:27017", "-redis", "127.0.0.1:6391", "-script", script}, "refusing port 27017"},
		{"-redis on 27017 over IPv6", []string{"-redis", "[::1]:27017", "-script", script}, "refusing port 27017"},
		{"-nildb on 6379, any host", []string{"-nildb", "192.0.2.1:6379", "-redis", "127.0.0.1:6391", "-script", script}, "refusing port 6379"},
		{"named port", []string{"-redis", "127.0.0.1:redis", "-script", script}, "must be a number"},
		{"no port", []string{"-redis", "127.0.0.1", "-script", script}, "missing port"},
		{"missing -script", []string{"-redis", "127.0.0.1:6391"}, "-script is required"},
	} {
		err := cmdCompat(t.Context(), c.args, io.Discard)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error holding %q", c.name, err, c.want)
		}
		if d := dialed(); len(d) > 0 {
			t.Fatalf("%s: dialed %v before refusing", c.name, d)
		}
	}
}

// TestSubcommandsRefuseDockerPorts: run checks -addr in every form the
// flag package accepts before a subcommand parses its flags. The hosts
// are TEST-NET-1 addresses, which route nowhere, so a broken check could
// not reach Docker Desktop's containers on this machine either.
func TestSubcommandsRefuseDockerPorts(t *testing.T) {
	for _, args := range [][]string{
		{"load", "-addr", "192.0.2.1:6379"},
		{"query", "--addr=192.0.2.1:27017"},
		{"retention", "--addr", "192.0.2.1:6379"},
		{"htap", "-addr=192.0.2.1:27017"},
		{"alias", "-addr", "192.0.2.1:6379"},
		{"all", "-label", "rocksdb", "-addr", "192.0.2.1:6379"},
	} {
		err := run(t.Context(), args[0], args[1:], io.Discard)
		if err == nil || !strings.Contains(err.Error(), "refusing port") {
			t.Errorf("%q: %v, want a refused port", args, err)
		}
	}
	for _, args := range [][]string{
		{"-addr", "127.0.0.1:6380", "-n", "5"},
		{"-server-args", "--addr=127.0.0.1:6380 --dir d"},
		{"-server-args=--addr=127.0.0.1:6380"},
		{"-n", "5", "--", "-addr", "127.0.0.1:6379"},
		{"-addr"},
	} {
		if err := checkAddrFlags(args); err != nil {
			t.Errorf("checkAddrFlags(%q): %v", args, err)
		}
	}
	for _, a := range []string{"127.0.0.1:6379", "localhost:6379", "[::1]:27017", "0.0.0.0:27017", "nildb.test:6379"} {
		if err := checkAddr("-addr", a); err == nil {
			t.Errorf("checkAddr accepted %s", a)
		}
	}
	for _, a := range []string{"127.0.0.1:6380", "127.0.0.1:6391", "localhost:27018"} {
		if err := checkAddr("-addr", a); err != nil {
			t.Errorf("checkAddr refused %s: %v", a, err)
		}
	}
	if err := run(t.Context(), "no-such-command", nil, io.Discard); err != errUsage {
		t.Errorf("unknown subcommand: %v", err)
	}
}

// RESP fragments for the comparator test.
func bulk(s string) string { return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n" }

func arr(elems ...string) string {
	return "*" + strconv.Itoa(len(elems)) + "\r\n" + strings.Join(elems, "")
}

func resp3map(kvs ...string) string {
	return "%" + strconv.Itoa(len(kvs)/2) + "\r\n" + strings.Join(kvs, "")
}

// tsSample is one TS reply sample: the value as a RESP2 simple string or
// a RESP3 double.
func tsSample(proto int, ts int64, v string) string {
	if proto == 3 {
		return arr(":"+strconv.FormatInt(ts, 10)+"\r\n", ","+v+"\r\n")
	}
	return arr(":"+strconv.FormatInt(ts, 10)+"\r\n", "+"+v+"\r\n")
}

// mrange is a TS.MRANGE reply with the series in the order given, each
// with one sample at ts 1 of value 2.
func mrange(proto int, names ...string) string {
	var parts []string
	for _, n := range names {
		if proto == 3 {
			parts = append(parts, bulk(n), arr(resp3map(), arr(tsSample(3, 1, "2"))))
		} else {
			parts = append(parts, arr(bulk(n), arr(), arr(tsSample(2, 1, "2"))))
		}
	}
	if proto == 3 {
		return resp3map(parts...)
	}
	return arr(parts...)
}

// compatVerdicts runs cmdCompat and returns, per script line number, the
// RESP2 and RESP3 verdicts it wrote.
func compatVerdicts(t *testing.T, args []string) map[int][2]string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "replies.txt")
	var status strings.Builder
	if err := cmdCompat(t.Context(), append(args, "-out", out), &status); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(status.String(), "tsbench compat: wrote "+out+": ") {
		t.Fatalf("status line: %q", status.String())
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	got := map[int][2]string{}
	line := 0
	for _, l := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(l, "line "); ok {
			n, _, _ := strings.Cut(rest, ":")
			line, _ = strconv.Atoi(n)
			continue
		}
		for p, proto := range []string{"  resp2 ", "  resp3 "} {
			rest, ok := strings.CutPrefix(l, proto)
			if !ok || strings.HasPrefix(rest, "nildb ") || strings.HasPrefix(rest, "redis ") {
				continue
			}
			v := got[line]
			v[p] = rest
			got[line] = v
		}
	}
	if t.Failed() || len(got) == 0 {
		t.Logf("replies file:\n%s", b)
	}
	return got
}

// TestCompatComparator runs the comparator against two fake servers: equal
// bytes match; 1.5 against 1.50, and nan against NaN, differ by bytes and
// match under -tsbs; TS.MRANGE replies holding the same series in other
// orders match only under -tsbs; a changed value differs in both modes.
// Without -tsbs the RESP2 connection selects database 0 and the RESP3 one
// (after HELLO 3) database 1, each checked empty; with -tsbs both select
// database 0, where the fork loads.
func TestCompatComparator(t *testing.T) {
	nildb := &compatFake{reply: func(proto int, args []string) string {
		switch strings.Join(args, " ") {
		case "SET a 1":
			return "+OK\r\n"
		case "TS.GET k":
			return tsSample(proto, 5, "1.5")
		case "TS.GET n":
			return tsSample(proto, 5, "NaN")
		case "TS.MRANGE - + FILTER l=v":
			return mrange(proto, "a", "b", "c")
		case "TS.GET other":
			return tsSample(proto, 5, "2.5")
		}
		return "-ERR unknown command\r\n"
	}}
	redis := &compatFake{reply: func(proto int, args []string) string {
		switch strings.Join(args, " ") {
		case "SET a 1":
			return "+OK\r\n"
		case "TS.GET k":
			return tsSample(proto, 5, "1.50")
		case "TS.GET n":
			return tsSample(proto, 5, "nan")
		case "TS.MRANGE - + FILTER l=v":
			return mrange(proto, "c", "a", "b")
		case "TS.GET other":
			return tsSample(proto, 5, "2.25")
		}
		return "-ERR unknown command\r\n"
	}}
	useFakes(t, map[string]*compatFake{"127.0.0.1:6380": nildb, "127.0.0.1:6391": redis})
	script := writeScript(t,
		"# P0 equal bytes",
		"SET a 1",
		"TS.GET k",
		"",
		"TS.GET n",
		"TS.MRANGE - + FILTER l=v",
		"TS.GET other",
	)
	const (
		set, get, nan, mr, other = 2, 3, 5, 6, 7
	)
	args := []string{"-nildb", "127.0.0.1:6380", "-redis", "127.0.0.1:6391", "-script", script}

	both := func(v string) [2]string { return [2]string{v, v} }
	bytesMode := compatVerdicts(t, args)
	agree := both("bytes differ; parsed values agree")
	for line, want := range map[int][2]string{set: both("match"), get: agree, nan: agree, mr: agree} {
		if bytesMode[line] != want {
			t.Errorf("without -tsbs, line %d: %q, want %q", line, bytesMode[line], want)
		}
	}
	for p, v := range bytesMode[other] {
		if !strings.HasPrefix(v, "bytes differ; parsed values differ: ") || !strings.Contains(v, "2.5 against 2.25") {
			t.Errorf("without -tsbs, line %d protocol %d: %q", other, p, v)
		}
	}
	if len(bytesMode) != 5 {
		t.Errorf("verdicts for lines %v, want the five commands", bytesMode)
	}
	for _, f := range []*compatFake{nildb, redis} {
		selects, dbsizes := f.seen()
		if want := []string{"resp2 db 0", "resp3 db 1"}; !reflect.DeepEqual(selects, want) {
			t.Errorf("without -tsbs the connections selected %v, want %v", selects, want)
		}
		if dbsizes != 2 {
			t.Errorf("without -tsbs, %d DBSIZE checks, want 2", dbsizes)
		}
		f.reset()
	}

	tsbsMode := compatVerdicts(t, append(args, "-tsbs"))
	for line, want := range map[int][2]string{set: both("match"), get: both("match"), nan: both("match"), mr: both("match")} {
		if tsbsMode[line] != want {
			t.Errorf("with -tsbs, line %d: %q, want %q", line, tsbsMode[line], want)
		}
	}
	for p, v := range tsbsMode[other] {
		if !strings.HasPrefix(v, "differ: ") || !strings.Contains(v, "2.5 against 2.25") {
			t.Errorf("with -tsbs, line %d protocol %d: %q", other, p, v)
		}
	}
	for _, f := range []*compatFake{nildb, redis} {
		selects, dbsizes := f.seen()
		if want := []string{"resp2 db 0", "resp3 db 0"}; !reflect.DeepEqual(selects, want) {
			t.Errorf("with -tsbs the connections selected %v, want %v", selects, want)
		}
		if dbsizes != 0 {
			t.Errorf("with -tsbs, %d DBSIZE checks, want none (the fork's data is there)", dbsizes)
		}
	}
}

// TestCompatRefusesFullDatabase: without -tsbs, a database holding keys
// stops the run before the first command.
func TestCompatRefusesFullDatabase(t *testing.T) {
	var sent atomic.Int64
	reply := func(int, []string) string { sent.Add(1); return "+OK\r\n" }
	nildb := &compatFake{reply: reply}
	redis := &compatFake{reply: reply, dbsize: 3}
	useFakes(t, map[string]*compatFake{"127.0.0.1:6380": nildb, "127.0.0.1:6391": redis})
	err := cmdCompat(t.Context(), []string{"-redis", "127.0.0.1:6391", "-script", writeScript(t, "SET a 1")}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "database 0 holds 3 keys") {
		t.Fatalf("%v, want a refusal of the full database", err)
	}
	if n := sent.Load(); n != 0 {
		t.Fatalf("%d script commands sent", n)
	}
}

func TestSplitArgs(t *testing.T) {
	for _, c := range []struct {
		line string
		want []string
	}{
		{`TS.ADD k 1 58`, []string{"TS.ADD", "k", "1", "58"}},
		{`  SET   "a b"  'c\'d'  `, []string{"SET", "a b", "c'd"}},
		{`SET k "\x41\n\t\"q\\"`, []string{"SET", "k", "A\n\t\"q\\"}},
		{`SET k ''`, []string{"SET", "k", ""}},
		{`TS.MRANGE - + FILTER "l=(a,b)"`, []string{"TS.MRANGE", "-", "+", "FILTER", "l=(a,b)"}},
	} {
		got, err := splitArgs(c.line)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("splitArgs(%q) = %q, %v; want %q", c.line, got, err, c.want)
		}
	}
	for _, bad := range []string{`SET "a`, `SET 'a`, `SET "a"b`, `SET 'a'b`} {
		if _, err := splitArgs(bad); err == nil {
			t.Errorf("splitArgs(%q) accepted", bad)
		}
	}
}

// TestSameReply covers what -tsbs ignores beyond order: a GROUPBY
// group's __source__ list as a set, RESP3 map order, attributes, and
// verbatim strings without their format prefix.
func TestSameReply(t *testing.T) {
	parse := func(s string) respValue {
		t.Helper()
		_, v, err := readReply(bufio.NewReader(strings.NewReader(s)))
		if err != nil {
			t.Fatalf("readReply(%q): %v", s, err)
		}
		return v
	}
	group := func(sources string) string {
		return arr(arr(bulk("hostname=h"), arr(arr(bulk("__source__"), bulk(sources))), arr()))
	}
	for _, c := range []struct {
		name, cmd, a, b string
		same            bool
	}{
		{"__source__ as a set", "TS.MRANGE", group("k1,k2,k3"), group("k3,k1,k2"), true},
		{"__source__ members differ", "TS.MRANGE", group("k1,k2"), group("k1,k3"), false},
		{"map order", "TS.INFO", resp3map(bulk("a"), ":1\r\n", bulk("b"), ":2\r\n"), resp3map(bulk("b"), ":2\r\n", bulk("a"), ":1\r\n"), true},
		{"attribute dropped", "GET", "|1\r\n+ttl\r\n:3\r\n$1\r\nx\r\n", "$1\r\nx\r\n", true},
		{"verbatim string", "INFO", "=8\r\ntxt:ab:c\r\n", "$4\r\nab:c\r\n", true},
		{"array order kept outside series commands", "TS.RANGE", arr(":1\r\n", ":2\r\n"), arr(":2\r\n", ":1\r\n"), false},
		{"integer against double", "TS.GET", ":3\r\n", ",3.0\r\n", true},
		{"error text", "TS.ADD", "-ERR a\r\n", "-ERR b\r\n", false},
		{"null forms", "TS.GET", "$-1\r\n", "_\r\n", true},
	} {
		if same, where := sameReply(c.cmd, parse(c.a), parse(c.b)); same != c.same {
			t.Errorf("%s: same %v (%s), want %v", c.name, same, where, c.same)
		}
	}
}
