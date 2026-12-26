package tscmd

import (
	"bytes"
	"strconv"
	"strings"
	"testing"
)

// Byte goldens of the replies of design 9.3 in RESP2 and RESP3. Every
// byte is compared, except that a RESP2 simple string that parses as a
// double on both sides is compared by its value: the RESP2 number text is
// provisional row P2 until the baseline step diffs it against Redis
// 8.10.2.

// RESP builders for the goldens.
func gArr(n int) string     { return "*" + strconv.Itoa(n) + "\r\n" }
func gMap(n int) string     { return "%" + strconv.Itoa(n) + "\r\n" }
func gSet(n int) string     { return "~" + strconv.Itoa(n) + "\r\n" }
func gBulk(s string) string { return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n" }
func gInt(n int64) string   { return ":" + strconv.FormatInt(n, 10) + "\r\n" }
func gOK() string           { return "+OK\r\n" }

// gVal is a sample value in protocol proto.
func gVal(proto int, v float64) string {
	if proto == 3 {
		return "," + strconv.FormatFloat(v, 'f', -1, 64) + "\r\n"
	}
	return "+" + FormatDouble(v) + "\r\n"
}

func gNull(proto int) string {
	if proto == 3 {
		return "_\r\n"
	}
	return "$-1\r\n"
}

// gPairs writes name and value pairs as labels: [[n, v], ...] in RESP2,
// a map in RESP3. A value of "\x00nil" is a null.
func gPairs(proto int, kv ...string) string {
	var b strings.Builder
	if proto == 3 {
		b.WriteString(gMap(len(kv) / 2))
	} else {
		b.WriteString(gArr(len(kv) / 2))
	}
	for i := 0; i < len(kv); i += 2 {
		if proto == 2 {
			b.WriteString(gArr(2))
		}
		b.WriteString(gBulk(kv[i]))
		if kv[i+1] == "\x00nil" {
			b.WriteString(gNull(proto))
		} else {
			b.WriteString(gBulk(kv[i+1]))
		}
	}
	return b.String()
}

// gRows writes [[ts, v...], ...].
func gRows(proto int, rows ...[]float64) string {
	var b strings.Builder
	b.WriteString(gArr(len(rows)))
	for _, r := range rows {
		b.WriteString(gArr(len(r)))
		b.WriteString(gInt(int64(r[0])))
		for _, v := range r[1:] {
			b.WriteString(gVal(proto, v))
		}
	}
	return b.String()
}

// sameReply compares two encoded replies line by line; RESP2 simple
// strings that parse as doubles compare by value.
func sameReply(proto int, got, want string) bool {
	g, w := strings.Split(got, "\r\n"), strings.Split(want, "\r\n")
	if len(g) != len(w) {
		return false
	}
	payload := false
	for i := range g {
		switch {
		case payload:
			payload = false
			if g[i] != w[i] {
				return false
			}
		case g[i] == w[i]:
			payload = strings.HasPrefix(g[i], "$") && g[i] != "$-1"
		case proto == 2 && strings.HasPrefix(g[i], "+") && strings.HasPrefix(w[i], "+"):
			a, err1 := strconv.ParseFloat(g[i][1:], 64)
			b, err2 := strconv.ParseFloat(w[i][1:], 64)
			if err1 != nil || err2 != nil || a != b {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func TestReplyGoldens(t *testing.T) {
	env := spawn(t, nil)
	setup := env.Client(t, 2)
	for _, args := range [][]any{
		{"TS.CREATE", "g1", "LABELS", "host", "h1", "dc", "east"},
		{"TS.CREATE", "g2", "LABELS", "host", "h2", "dc", "east"},
		{"TS.MADD", "g1", 1000, 1.5, "g1", 2000, 2.5, "g1", 3000, 10, "g2", 1000, 4, "g2", 2000, 0.25, "g2", 3000, -7},
		{"TS.CREATE", "info", "RETENTION", 10, "CHUNK_SIZE", 64, "DUPLICATE_POLICY", "min", "IGNORE", 3, 0.5, "LABELS", "a", "b"},
		{"TS.CREATE", "infodst"},
		{"TS.CREATERULE", "info", "infodst", "AGGREGATION", "avg", 60000},
		{"TS.CREATE", "empty"},
	} {
		mustOK(t, setup, args...)
	}
	type golden struct {
		args []string
		want func(proto int) string
	}
	goldens := []golden{
		{[]string{"TS.GET", "g1"}, func(p int) string { return gArr(2) + gInt(3000) + gVal(p, 10) }},
		{[]string{"TS.GET", "empty"}, func(p int) string { return gArr(0) }},
		{[]string{"TS.RANGE", "g1", "-", "+"}, func(p int) string {
			return gRows(p, []float64{1000, 1.5}, []float64{2000, 2.5}, []float64{3000, 10})
		}},
		{[]string{"TS.REVRANGE", "g1", "-", "+", "COUNT", "2"}, func(p int) string {
			return gRows(p, []float64{3000, 10}, []float64{2000, 2.5})
		}},
		{[]string{"TS.RANGE", "g1", "0", "5000", "AGGREGATION", "avg,max", "2000"}, func(p int) string {
			return gRows(p, []float64{0, 1.5, 1.5}, []float64{2000, 6.25, 10})
		}},
		{[]string{"TS.RANGE", "g1", "0", "5000", "FILTER_BY_VALUE", "2", "20", "AGGREGATION", "sum", "1000", "EMPTY", "BUCKETTIMESTAMP", "+"}, func(p int) string {
			return gRows(p, []float64{3000, 2.5}, []float64{4000, 10})
		}},
		{[]string{"TS.RANGE", "g2", "0", "0", "AGGREGATION", "sum", "10", "EMPTY"}, func(p int) string { return gArr(0) }},
		{[]string{"TS.MGET", "WITHLABELS", "FILTER", "dc=east"}, func(p int) string {
			e1 := gPairs(p, "host", "h1", "dc", "east") + gArr(2) + gInt(3000) + gVal(p, 10)
			e2 := gPairs(p, "host", "h2", "dc", "east") + gArr(2) + gInt(3000) + gVal(p, -7)
			if p == 3 {
				return gMap(2) + gBulk("g1") + gArr(2) + e1 + gBulk("g2") + gArr(2) + e2
			}
			return gArr(2) + gArr(3) + gBulk("g1") + e1 + gArr(3) + gBulk("g2") + e2
		}},
		{[]string{"TS.MGET", "SELECTED_LABELS", "dc", "nope", "FILTER", "host=h1"}, func(p int) string {
			e := gPairs(p, "dc", "east", "nope", "\x00nil") + gArr(2) + gInt(3000) + gVal(p, 10)
			if p == 3 {
				return gMap(1) + gBulk("g1") + gArr(2) + e
			}
			return gArr(1) + gArr(3) + gBulk("g1") + e
		}},
		{[]string{"TS.MGET", "FILTER", "host=none"}, func(p int) string {
			if p == 3 {
				return gMap(0)
			}
			return gArr(0)
		}},
		{[]string{"TS.MRANGE", "0", "2500", "FILTER", "dc=east"}, func(p int) string {
			s1 := gRows(p, []float64{1000, 1.5}, []float64{2000, 2.5})
			s2 := gRows(p, []float64{1000, 4}, []float64{2000, 0.25})
			if p == 3 {
				meta := gMap(1) + gBulk("aggregators") + gArr(0)
				return gMap(2) + gBulk("g1") + gArr(3) + gMap(0) + meta + s1 + gBulk("g2") + gArr(3) + gMap(0) + meta + s2
			}
			return gArr(2) + gArr(3) + gBulk("g1") + gArr(0) + s1 + gArr(3) + gBulk("g2") + gArr(0) + s2
		}},
		{[]string{"TS.MREVRANGE", "0", "5000", "SELECTED_LABELS", "host", "AGGREGATION", "min,max", "5000", "FILTER", "host=h2"}, func(p int) string {
			s := gRows(p, []float64{0, -7, 4})
			l := gPairs(p, "host", "h2")
			if p == 3 {
				meta := gMap(1) + gBulk("aggregators") + gArr(2) + gBulk("min") + gBulk("max")
				return gMap(1) + gBulk("g2") + gArr(3) + l + meta + s
			}
			return gArr(1) + gArr(3) + gBulk("g2") + l + s
		}},
		{[]string{"TS.MRANGE", "0", "5000", "WITHLABELS", "AGGREGATION", "sum", "5000", "FILTER", "dc=east", "GROUPBY", "dc", "REDUCE", "max"}, func(p int) string {
			l := gPairs(p, "dc", "east", "__reducer__", "max", "__source__", "g1,g2")
			s := gRows(p, []float64{0, 14})
			if p == 3 {
				return gMap(1) + gBulk("dc=east") + gArr(4) + l +
					gMap(1) + gBulk("reducers") + gArr(1) + gBulk("max") +
					gMap(1) + gBulk("sources") + gArr(2) + gBulk("g1") + gBulk("g2") + s
			}
			return gArr(1) + gArr(3) + gBulk("dc=east") + l + s
		}},
		{[]string{"TS.MREVRANGE", "-", "+", "FILTER", "dc=west", "GROUPBY", "dc", "REDUCE", "max"}, func(p int) string {
			if p == 3 {
				return gMap(0)
			}
			return gArr(0)
		}},
		{[]string{"TS.QUERYINDEX", "dc=east"}, func(p int) string {
			if p == 3 {
				return gSet(2) + gBulk("g1") + gBulk("g2")
			}
			return gArr(2) + gBulk("g1") + gBulk("g2")
		}},
		{[]string{"TS.QUERYLABELS", "VALUES", "host"}, func(p int) string {
			if p == 3 {
				return gSet(2) + gBulk("h1") + gBulk("h2")
			}
			return gArr(2) + gBulk("h1") + gBulk("h2")
		}},
		{[]string{"TS.INFO", "info"}, func(p int) string {
			rules := gArr(1) + gArr(4) + gBulk("infodst") + gInt(60000) + gBulk("AVG") + gInt(0)
			if p == 3 {
				rules = gMap(1) + gBulk("infodst") + gArr(3) + gInt(60000) + gBulk("AVG") + gInt(0)
			}
			var b strings.Builder
			if p == 3 {
				b.WriteString(gMap(14))
			} else {
				b.WriteString(gArr(28))
			}
			for _, f := range []struct{ name, val string }{
				{"totalSamples", gInt(0)}, {"memoryUsage", gInt(0)}, {"firstTimestamp", gInt(0)},
				{"lastTimestamp", gInt(0)}, {"retentionTime", gInt(10)}, {"chunkCount", gInt(0)},
				{"chunkSize", gInt(64)}, {"chunkType", gBulk("compressed")}, {"duplicatePolicy", gBulk("min")},
				{"labels", gPairs(p, "a", "b")}, {"sourceKey", gNull(p)}, {"rules", rules},
				{"ignoreMaxTimeDiff", gInt(3)}, {"ignoreMaxValDiff", gVal(p, 0.5)},
			} {
				b.WriteString(gBulk(f.name) + f.val)
			}
			return b.String()
		}},
		{[]string{"TS.CREATE", "w"}, func(p int) string { return gOK() }},
		{[]string{"TS.ALTER", "w", "RETENTION", "0"}, func(p int) string { return gOK() }},
		{[]string{"TS.ADD", "w", "10", "0.5"}, func(p int) string { return gInt(10) }},
		{[]string{"TS.GET", "w"}, func(p int) string { return gArr(2) + gInt(10) + gVal(p, 0.5) }},
		{[]string{"TS.INCRBY", "w", "1", "TIMESTAMP", "10"}, func(p int) string { return gInt(10) }},
		{[]string{"TS.DECRBY", "w", "1", "TIMESTAMP", "20"}, func(p int) string { return gInt(20) }},
		{[]string{"TS.MADD", "w", "30", "1", "w", "30", "2"}, func(p int) string {
			return gArr(2) + gInt(30) + "-" + errDupBlock + "\r\n"
		}},
		{[]string{"TS.DEL", "w", "0", "25"}, func(p int) string { return gInt(2) }},
		{[]string{"TS.CREATERULE", "w", "empty", "AGGREGATION", "count", "10"}, func(p int) string { return gOK() }},
		{[]string{"TS.DELETERULE", "w", "empty"}, func(p int) string { return gOK() }},
	}
	for _, proto := range []int{2, 3} {
		conn := env.TCP(t)
		if proto == 3 {
			if r := conn.Do("HELLO", "3"); !bytes.HasPrefix(r, []byte("%")) {
				t.Fatalf("HELLO 3: %q", r)
			}
		}
		for _, g := range goldens {
			got := string(conn.Do(g.args...))
			if want := g.want(proto); !sameReply(proto, got, want) {
				t.Errorf("RESP%d %v:\n got %q\nwant %q", proto, g.args, got, want)
			}
		}
		mustOK(t, setup, "DEL", "w")
	}
	// The comparator itself: the value text may differ, nothing else.
	if !sameReply(2, "+5E-1\r\n", "+0.5\r\n") || sameReply(2, "+0.5\r\n", "+0.25\r\n") || sameReply(3, ",5E-1\r\n", ",0.5\r\n") ||
		sameReply(2, "$3\r\n0.5\r\n", "$3\r\n5E-1\r\n") {
		t.Fatal("sameReply compares the wrong things")
	}
}
