package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// tsbench compat (ts-performance-phase2.md section 5.4) sends each line of
// a command script to NilDB and to Redis, once over RESP2 and once over
// RESP3 (HELLO 3), and writes both raw replies and whether they match.
// By default a match means equal bytes, and RESP2 runs on database 0 and
// RESP3 on database 1, so each protocol replays the script from an empty
// database. With -tsbs (section 5.5) both protocols read database 0, where
// the fork's loader wrote, and a match means equal parsed values: numbers
// by value, and the series of TS.MRANGE, TS.MREVRANGE, TS.MGET and
// TS.QUERYINDEX as a set, since neither server orders them.

type compatConfig struct {
	nildb, redis string
	script, out  string
	tsbs         bool
	timeout      time.Duration
}

// refusedPorts are Redis's and MongoDB's default ports. On the Mac this
// benchmark runs on, Docker Desktop's Redis and MongoDB listen there, and
// no tsbench command may write to them or read from them.
var refusedPorts = map[int]string{6379: "Redis's default port", 27017: "MongoDB's default port"}

// checkAddr splits addr with net.SplitHostPort and refuses a port that is
// not a number from 1 to 65535, or that refusedPorts lists, whatever the
// host. A named port such as "redis" is refused because the resolver
// could map it to 6379.
func checkAddr(flagName, addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s %q: %v", flagName, addr, err)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%s %q: the port must be a number from 1 to 65535", flagName, addr)
	}
	if what, ok := refusedPorts[n]; ok {
		return fmt.Errorf("%s %q: refusing port %d, %s, where this machine's Docker Desktop containers listen", flagName, addr, n, what)
	}
	return nil
}

// checkAddrFlags applies checkAddr to every -addr value in a subcommand's
// arguments, before the subcommand parses them, so that no subcommand
// dials or flushes a refused port. compat checks -nildb and -redis itself,
// and recovery the --addr inside -server-args. The value of -server-args
// is skipped: it starts with "--" and holds the server's own flags.
func checkAddrFlags(args []string) error {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			return nil
		}
		if !strings.HasPrefix(a, "-") {
			continue
		}
		name, val, hasVal := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if name == "server-args" && !hasVal {
			i++
			continue
		}
		if name != "addr" {
			continue
		}
		if !hasVal {
			if i+1 == len(args) {
				return nil // the flag package reports the missing value
			}
			i++
			val = args[i]
		}
		if err := checkAddr("-addr", val); err != nil {
			return err
		}
	}
	return nil
}

// compatDial opens one connection; compat_test.go replaces it to check
// that a refused address never reaches a dial.
var compatDial = func(ctx context.Context, addr string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var d net.Dialer
	return d.DialContext(ctx, "tcp", addr)
}

func cmdCompat(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("compat", flag.ContinueOnError)
	var c compatConfig
	fs.StringVar(&c.nildb, "nildb", "127.0.0.1:6380", "NilDB address")
	fs.StringVar(&c.redis, "redis", "", "Redis address, required; the baselines run Redis on 127.0.0.1:6391")
	fs.StringVar(&c.script, "script", "", "command script, required: one command per line, quoted as redis-cli quotes; blank lines and lines starting with # are skipped")
	fs.BoolVar(&c.tsbs, "tsbs", false, "compare parsed values instead of bytes (numbers by value, the series of TS.MRANGE, TS.MREVRANGE, TS.MGET and TS.QUERYINDEX as a set), with both protocols on database 0")
	fs.StringVar(&c.out, "out", "", "output file; standard output when empty")
	fs.DurationVar(&c.timeout, "timeout", time.Minute, "longest wait for one reply")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("compat takes no arguments, got %q", fs.Args())
	}
	if err := c.check(); err != nil {
		return err
	}
	lines, err := readScript(c.script)
	if err != nil {
		return err
	}
	out, closeOut := w, func() error { return nil }
	if c.out != "" {
		f, err := os.Create(c.out)
		if err != nil {
			return err
		}
		out, closeOut = f, f.Close
	}
	sum, err := runCompat(ctx, c, lines, out)
	if cErr := closeOut(); err == nil {
		err = cErr
	}
	if c.out != "" && sum != nil {
		fmt.Fprintf(w, "tsbench compat: wrote %s: %s\n", c.out, sum)
	}
	return err
}

// check refuses a missing -redis or -script and every address checkAddr
// refuses. It runs before anything is dialed.
func (c compatConfig) check() error {
	if c.redis == "" {
		return errors.New("-redis is required: the Redis server to compare with, for example 127.0.0.1:6391")
	}
	if err := checkAddr("-nildb", c.nildb); err != nil {
		return err
	}
	if err := checkAddr("-redis", c.redis); err != nil {
		return err
	}
	if c.script == "" {
		return errors.New("-script is required")
	}
	if c.timeout <= 0 {
		return errors.New("-timeout must be positive")
	}
	return nil
}

// scriptLine is one command of a compat script.
type scriptLine struct {
	n    int // line number in the file, from 1
	text string
	args []string
}

func readScript(path string) ([]scriptLine, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var lines []scriptLine
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	for n := 1; sc.Scan(); n++ {
		text := strings.TrimSpace(sc.Text())
		if text == "" || text[0] == '#' {
			continue
		}
		args, err := splitArgs(text)
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %v", path, n, err)
		}
		lines = append(lines, scriptLine{n: n, text: text, args: args})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %v", path, err)
	}
	if len(lines) == 0 {
		return nil, fmt.Errorf("%s holds no command", path)
	}
	return lines, nil
}

// splitArgs splits a line as redis-cli does (sdssplitargs): words are
// separated by spaces; "double quotes" take \n, \r, \t, \b, \a, \\, \"
// and \xHH escapes; 'single quotes' take only \'. A closing quote must be
// followed by a space or the end of the line.
func splitArgs(line string) ([]string, error) {
	var args []string
	i := 0
	for {
		for i < len(line) && isSpace(line[i]) {
			i++
		}
		if i == len(line) {
			return args, nil
		}
		var cur []byte
		inDouble, inSingle := false, false
		for done := false; !done; {
			switch {
			case inDouble:
				if i == len(line) {
					return nil, errors.New("unbalanced double quote")
				}
				ch := line[i]
				if ch == '\\' && i+3 < len(line) && line[i+1] == 'x' && isHex(line[i+2]) && isHex(line[i+3]) {
					b, _ := strconv.ParseUint(line[i+2:i+4], 16, 8)
					cur = append(cur, byte(b))
					i += 4
					continue
				}
				if ch == '\\' && i+1 < len(line) {
					i++
					switch e := line[i]; e {
					case 'n':
						cur = append(cur, '\n')
					case 'r':
						cur = append(cur, '\r')
					case 't':
						cur = append(cur, '\t')
					case 'b':
						cur = append(cur, '\b')
					case 'a':
						cur = append(cur, '\a')
					default:
						cur = append(cur, e)
					}
				} else if ch == '"' {
					if i+1 < len(line) && !isSpace(line[i+1]) {
						return nil, errors.New("a closing double quote must be followed by a space")
					}
					done = true
				} else {
					cur = append(cur, ch)
				}
			case inSingle:
				if i == len(line) {
					return nil, errors.New("unbalanced single quote")
				}
				ch := line[i]
				if ch == '\\' && i+1 < len(line) && line[i+1] == '\'' {
					i++
					cur = append(cur, '\'')
				} else if ch == '\'' {
					if i+1 < len(line) && !isSpace(line[i+1]) {
						return nil, errors.New("a closing single quote must be followed by a space")
					}
					done = true
				} else {
					cur = append(cur, ch)
				}
			default:
				if i == len(line) || isSpace(line[i]) {
					done = true
					continue
				}
				switch line[i] {
				case '"':
					inDouble = true
				case '\'':
					inSingle = true
				default:
					cur = append(cur, line[i])
				}
			}
			if i < len(line) {
				i++
			}
		}
		args = append(args, string(cur))
	}
}

func isSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func isHex(b byte) bool {
	return b >= '0' && b <= '9' || b >= 'a' && b <= 'f' || b >= 'A' && b <= 'F'
}

// compatSummary counts, per protocol, the commands whose replies matched.
type compatSummary struct {
	commands int
	match    [2]int   // RESP2, RESP3
	differ   [2][]int // line numbers
}

func (s *compatSummary) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d commands", s.commands)
	for i, p := range []string{"RESP2", "RESP3"} {
		fmt.Fprintf(&b, "; %s %d match, %d differ", p, s.match[i], len(s.differ[i]))
		if len(s.differ[i]) > 0 {
			ns := make([]string, len(s.differ[i]))
			for j, n := range s.differ[i] {
				ns[j] = strconv.Itoa(n)
			}
			fmt.Fprintf(&b, " (lines %s)", strings.Join(ns, ", "))
		}
	}
	return b.String()
}

// compatServer is one server's two connections.
type compatServer struct {
	name      string
	conns     [2]*respConn // RESP2, RESP3
	stopAfter func() bool  // deregisters the close on cancellation
}

func (s *compatServer) close() {
	if s.stopAfter != nil {
		s.stopAfter()
	}
	s.closeConns()
}

// closeConns closes both connections. The cancellation hook calls it
// instead of close, because close reads stopAfter, which openCompat
// assigns after the hook is registered.
func (s *compatServer) closeConns() {
	for _, c := range s.conns {
		if c != nil {
			c.conn.Close()
		}
	}
}

// openCompat dials addr twice, switches the second connection to RESP3,
// selects each protocol's database and, unless tsbs is set, checks that
// both databases are empty.
func openCompat(ctx context.Context, name, addr string, tsbs bool, timeout time.Duration) (*compatServer, error) {
	s := &compatServer{name: name}
	for p := range s.conns {
		nc, err := compatDial(ctx, addr)
		if err != nil {
			s.close()
			return nil, fmt.Errorf("%s %s: %v", name, addr, err)
		}
		c := &respConn{conn: nc, r: bufio.NewReaderSize(nc, 64<<10), w: bufio.NewWriter(nc), timeout: timeout}
		s.conns[p] = c
		db := "0"
		if p == 1 {
			if _, v, err := c.do([]string{"HELLO", "3"}); err != nil || v.isError() {
				s.close()
				return nil, fmt.Errorf("%s %s: HELLO 3: %s", name, addr, errText(v, err))
			}
			if !tsbs {
				db = "1"
			}
		}
		if _, v, err := c.do([]string{"SELECT", db}); err != nil || v.isError() {
			s.close()
			return nil, fmt.Errorf("%s %s: SELECT %s: %s", name, addr, db, errText(v, err))
		}
		if tsbs {
			continue
		}
		_, v, err := c.do([]string{"DBSIZE"})
		if err != nil || v.isError() {
			s.close()
			return nil, fmt.Errorf("%s %s: DBSIZE: %s", name, addr, errText(v, err))
		}
		if v.str != "0" {
			s.close()
			return nil, fmt.Errorf("%s %s: database %s holds %s keys; compat replays its script on empty databases, so start the server on a fresh directory", name, addr, db, v.str)
		}
	}
	// A canceled run closes the connections, which ends a blocked read.
	s.stopAfter = context.AfterFunc(ctx, s.closeConns)
	return s, nil
}

func errText(v respValue, err error) string {
	if err != nil {
		return err.Error()
	}
	return v.str
}

// runCompat sends every line to both servers over both protocols and
// writes the replies to w. An I/O error stops the run; the replies before
// it are written.
func runCompat(ctx context.Context, c compatConfig, lines []scriptLine, w io.Writer) (*compatSummary, error) {
	nildb, err := openCompat(ctx, "nildb", c.nildb, c.tsbs, c.timeout)
	if err != nil {
		return nil, err
	}
	defer nildb.close()
	redis, err := openCompat(ctx, "redis", c.redis, c.tsbs, c.timeout)
	if err != nil {
		return nil, err
	}
	defer redis.close()

	bw := bufio.NewWriter(w)
	defer bw.Flush()
	mode := "bytes; RESP2 on database 0, RESP3 (HELLO 3) on database 1"
	if c.tsbs {
		mode = "parsed values (-tsbs); RESP2 and RESP3 (HELLO 3) on database 0"
	}
	fmt.Fprintf(bw, "tsbench compat %s: nildb %s, redis %s, script %s\ncompared: %s\nreplies are Go-quoted RESP bytes\n",
		time.Now().UTC().Format(time.RFC3339), c.nildb, c.redis, c.script, mode)
	sum := &compatSummary{}
	for _, l := range lines {
		fmt.Fprintf(bw, "\nline %d: %s\n", l.n, l.text)
		sum.commands++
		for p, proto := range []string{"resp2", "resp3"} {
			var raw [2][]byte
			var val [2]respValue
			for i, s := range []*compatServer{nildb, redis} {
				r, v, err := s.conns[p].do(l.args)
				if err != nil {
					fmt.Fprintf(bw, "  %s %s: %v\n", proto, s.name, err)
					fmt.Fprintf(bw, "\nstopped at line %d: %s\n", l.n, sum)
					if ctx.Err() != nil {
						err = ctx.Err()
					}
					return sum, fmt.Errorf("line %d, %s %s: %w", l.n, s.name, proto, err)
				}
				raw[i], val[i] = r, v
				fmt.Fprintf(bw, "  %s %s %s\n", proto, s.name, strconv.Quote(string(r)))
			}
			same, where := sameReply(l.args[0], val[0], val[1])
			verdict := ""
			switch {
			case c.tsbs && same:
				verdict = "match"
			case c.tsbs:
				verdict = "differ: " + where
			case bytes.Equal(raw[0], raw[1]):
				verdict = "match"
			case same:
				verdict = "bytes differ; parsed values agree"
			default:
				verdict = "bytes differ; parsed values differ: " + where
			}
			if verdict == "match" {
				sum.match[p]++
			} else {
				sum.differ[p] = append(sum.differ[p], l.n)
			}
			fmt.Fprintf(bw, "  %s %s\n", proto, verdict)
		}
	}
	fmt.Fprintf(bw, "\nsummary: %s\n", sum)
	return sum, bw.Flush()
}

// respConn is a raw RESP connection that keeps each reply's bytes.
type respConn struct {
	conn    net.Conn
	r       *bufio.Reader
	w       *bufio.Writer
	timeout time.Duration
}

func (c *respConn) do(args []string) ([]byte, respValue, error) {
	c.conn.SetDeadline(time.Now().Add(c.timeout))
	fmt.Fprintf(c.w, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(c.w, "$%d\r\n%s\r\n", len(a), a)
	}
	if err := c.w.Flush(); err != nil {
		return nil, respValue{}, err
	}
	return readReply(c.r)
}

// respValue is one parsed RESP2 or RESP3 reply. kind is the type byte;
// scalars keep their text in str (a verbatim string keeps its "txt:"
// prefix); arrays, sets and pushes keep their elements, and maps their
// keys and values alternating. Attributes are read and dropped.
type respValue struct {
	kind  byte
	str   string
	null  bool
	elems []respValue
}

func (v respValue) isError() bool { return v.kind == '-' || v.kind == '!' }

const (
	respMaxBulk  = 512 << 20
	respMaxDepth = 128
)

type respReader struct {
	r   *bufio.Reader
	raw []byte
}

// readReply reads one reply and returns its bytes with the parsed value.
func readReply(r *bufio.Reader) ([]byte, respValue, error) {
	p := &respReader{r: r}
	v, err := p.value(0)
	return p.raw, v, err
}

func (p *respReader) line() (string, error) {
	b, err := p.r.ReadBytes('\n')
	p.raw = append(p.raw, b...)
	if err != nil {
		return "", err
	}
	if len(b) < 2 || b[len(b)-2] != '\r' {
		return "", fmt.Errorf("RESP line %q does not end in CRLF", b)
	}
	return string(b[:len(b)-2]), nil
}

func (p *respReader) value(depth int) (respValue, error) {
	if depth > respMaxDepth {
		return respValue{}, fmt.Errorf("RESP reply nested deeper than %d", respMaxDepth)
	}
	l, err := p.line()
	if err != nil {
		return respValue{}, err
	}
	if l == "" {
		return respValue{}, errors.New("empty RESP line")
	}
	kind, body := l[0], l[1:]
	switch kind {
	case '+', '-', ':', ',', '(':
		return respValue{kind: kind, str: body}, nil
	case '#':
		if body != "t" && body != "f" {
			return respValue{}, fmt.Errorf("RESP boolean %q", body)
		}
		return respValue{kind: kind, str: body}, nil
	case '_':
		return respValue{kind: kind, null: true}, nil
	case '$', '!', '=':
		n, err := strconv.Atoi(body)
		if err != nil || n < -1 || n > respMaxBulk || n == -1 && kind != '$' {
			return respValue{}, fmt.Errorf("RESP length %q (streamed strings are not supported)", body)
		}
		if n == -1 {
			return respValue{kind: kind, null: true}, nil
		}
		buf := make([]byte, n+2)
		_, err = io.ReadFull(p.r, buf)
		p.raw = append(p.raw, buf...)
		if err != nil {
			return respValue{}, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return respValue{}, errors.New("RESP bulk string does not end in CRLF")
		}
		return respValue{kind: kind, str: string(buf[:n])}, nil
	case '*', '~', '>', '%', '|':
		n, err := strconv.Atoi(body)
		if err != nil || n < -1 || n == -1 && kind != '*' {
			return respValue{}, fmt.Errorf("RESP count %q (streamed aggregates are not supported)", body)
		}
		if n == -1 {
			return respValue{kind: kind, null: true}, nil
		}
		count := n
		if kind == '%' || kind == '|' {
			count = 2 * n
		}
		v := respValue{kind: kind, elems: make([]respValue, 0, min(count, 1024))}
		for range count {
			e, err := p.value(depth + 1)
			if err != nil {
				return respValue{}, err
			}
			v.elems = append(v.elems, e)
		}
		if kind == '|' {
			return p.value(depth) // the reply the attributes describe
		}
		return v, nil
	}
	return respValue{}, fmt.Errorf("unknown RESP type %q", kind)
}

// vnode is a reply reduced to what -tsbs compares: kind 'n' number, 's'
// string, 'e' error, '0' null, 'b' boolean, 'l' list or 'm' map. A map
// holds its keys and values alternating, sorted by key.
type vnode struct {
	kind  byte
	num   float64
	str   string
	elems []vnode
	key   string // sort key
}

// seriesCommands reply with series, or with series names, in an order
// neither server defines.
var seriesCommands = []string{"TS.MRANGE", "TS.MREVRANGE", "TS.MGET", "TS.QUERYINDEX"}

// sameReply compares two replies as values and, when they differ, says
// where: numbers agree within a relative 1e-9 (as the W2 cross-checks
// do), NaN equals NaN, maps and sets ignore order, the top-level array of
// a series command is compared as a set, and a __source__ label, which
// lists a GROUPBY group's source keys in no defined order, as a set of
// comma-separated keys.
func sameReply(cmd string, a, b respValue) (bool, string) {
	series := slices.Contains(seriesCommands, strings.ToUpper(cmd))
	return sameNode(normalize(a, series), normalize(b, series), "reply")
}

func normalize(v respValue, sortTop bool) vnode {
	var n vnode
	switch v.kind {
	case '-', '!':
		n = vnode{kind: 'e', str: v.str}
	case '#':
		n = vnode{kind: 'b', str: v.str}
	case '_':
		n = vnode{kind: '0'}
	case '+', ':', ',', '(', '$', '=':
		if v.null {
			n = vnode{kind: '0'}
			break
		}
		s := v.str
		if v.kind == '=' && len(s) >= 4 && s[3] == ':' {
			s = s[4:]
		}
		if f, ok := parseNumber(s); ok {
			n = vnode{kind: 'n', num: f}
		} else {
			n = vnode{kind: 's', str: s}
		}
	case '*', '>', '~':
		if v.null {
			n = vnode{kind: '0'}
			break
		}
		n = vnode{kind: 'l', elems: make([]vnode, len(v.elems))}
		for i, e := range v.elems {
			n.elems[i] = normalize(e, false)
		}
		if len(n.elems) == 2 && n.elems[0].kind == 's' && n.elems[0].str == "__source__" {
			n.elems[1] = sourceSet(n.elems[1])
		}
		if v.kind == '~' || sortTop {
			slices.SortStableFunc(n.elems, func(x, y vnode) int { return strings.Compare(x.key, y.key) })
		}
	case '%':
		type kv struct{ k, v vnode }
		pairs := make([]kv, 0, len(v.elems)/2)
		for i := 0; i+1 < len(v.elems); i += 2 {
			k, val := normalize(v.elems[i], false), normalize(v.elems[i+1], false)
			if k.kind == 's' && k.str == "__source__" {
				val = sourceSet(val)
			}
			pairs = append(pairs, kv{k, val})
		}
		slices.SortStableFunc(pairs, func(x, y kv) int { return strings.Compare(x.k.key, y.k.key) })
		n = vnode{kind: 'm', elems: make([]vnode, 0, 2*len(pairs))}
		for _, p := range pairs {
			n.elems = append(n.elems, p.k, p.v)
		}
	default:
		n = vnode{kind: 's', str: v.str}
	}
	n.key = nodeKey(n)
	return n
}

// sourceSet sorts the comma-separated keys of a __source__ label value.
func sourceSet(n vnode) vnode {
	if n.kind != 's' {
		return n
	}
	parts := strings.Split(n.str, ",")
	slices.Sort(parts)
	n.str = strings.Join(parts, ",")
	n.key = nodeKey(n)
	return n
}

// parseNumber reads a reply scalar as a number. Redis writes NaN as
// "nan" and sometimes "-nan".
func parseNumber(s string) (float64, bool) {
	if strings.EqualFold(s, "-nan") {
		return math.NaN(), true
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		var ne *strconv.NumError
		if errors.As(err, &ne) && errors.Is(ne.Err, strconv.ErrRange) {
			return f, true
		}
		return 0, false
	}
	return f, true
}

// nodeKey orders the elements of sets and maps. Numbers print to 9
// significant digits, so two numbers that sameNode calls equal sort
// together except at a rounding boundary.
func nodeKey(n vnode) string {
	switch n.kind {
	case 'n':
		return "n:" + strconv.FormatFloat(n.num, 'g', 9, 64)
	case 's', 'e', 'b':
		return string(n.kind) + ":" + strconv.Quote(n.str)
	case '0':
		return "0"
	}
	keys := make([]string, len(n.elems))
	for i, e := range n.elems {
		keys[i] = e.key
	}
	if n.kind == 'm' {
		return "{" + strings.Join(keys, ",") + "}"
	}
	return "[" + strings.Join(keys, ",") + "]"
}

func sameNode(a, b vnode, path string) (bool, string) {
	if a.kind != b.kind {
		return false, fmt.Sprintf("%s: %s against %s", path, describe(a), describe(b))
	}
	switch a.kind {
	case 'n':
		x, y := a.num, b.num
		if x == y || math.IsNaN(x) && math.IsNaN(y) || math.Abs(x-y) <= 1e-9*math.Max(math.Abs(x), math.Abs(y)) {
			return true, ""
		}
	case 's', 'e', 'b':
		if a.str == b.str {
			return true, ""
		}
	case '0':
		return true, ""
	case 'l':
		if len(a.elems) != len(b.elems) {
			return false, fmt.Sprintf("%s: %s against %s", path, describe(a), describe(b))
		}
		for i := range a.elems {
			if ok, where := sameNode(a.elems[i], b.elems[i], fmt.Sprintf("%s[%d]", path, i)); !ok {
				return false, where
			}
		}
		return true, ""
	case 'm':
		if len(a.elems) != len(b.elems) {
			return false, fmt.Sprintf("%s: %s against %s", path, describe(a), describe(b))
		}
		for i := 0; i+1 < len(a.elems); i += 2 {
			if ok, _ := sameNode(a.elems[i], b.elems[i], path); !ok {
				return false, fmt.Sprintf("%s: key %s against key %s", path, describe(a.elems[i]), describe(b.elems[i]))
			}
			if ok, where := sameNode(a.elems[i+1], b.elems[i+1], path+"{"+describe(a.elems[i])+"}"); !ok {
				return false, where
			}
		}
		return true, ""
	}
	return false, fmt.Sprintf("%s: %s against %s", path, describe(a), describe(b))
}

func describe(n vnode) string {
	switch n.kind {
	case 'n':
		return strconv.FormatFloat(n.num, 'g', -1, 64)
	case 's', 'b':
		s := n.str
		if len(s) > 60 {
			s = s[:60] + "..."
		}
		return strconv.Quote(s)
	case 'e':
		return "error " + strconv.Quote(n.str)
	case '0':
		return "null"
	case 'm':
		return fmt.Sprintf("a map of %d", len(n.elems)/2)
	}
	return fmt.Sprintf("an array of %d", len(n.elems))
}
