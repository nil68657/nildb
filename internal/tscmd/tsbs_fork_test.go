package tscmd

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

// The RedisTimeSeries TSBS fork, branches redistimeseries-v1.4 and
// redistimeseries-devops of 2022 (L13 D1, D2, E1 to E3), sends these
// command shapes. Its loader replays data-file lines and aborts on any
// error, an error inside a TS.MADD reply included (D3); its query runner
// decodes replies with radix v3 into []interface{} and type-asserts them
// (E2, E3). This test sends the same lines over a raw RESP2 connection
// and decodes the replies the way radix v3 does.

// radixValue decodes one RESP2 reply as radix v3's saneDefault does: an
// array is []interface{}, a bulk string []byte, a simple string string,
// an integer int64 and an error a radixErr.
type radixErr string

func (e radixErr) Error() string { return string(e) }

func radixDecode(raw []byte) (any, error) {
	r := bufio.NewReader(bytes.NewReader(raw))
	v, err := radixRead(r)
	if err != nil {
		return nil, err
	}
	if _, err := r.ReadByte(); err == nil {
		return nil, errors.New("trailing bytes after the reply")
	}
	return v, nil
}

func radixRead(r *bufio.Reader) (any, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(line, "\r\n") || len(line) < 3 {
		return nil, fmt.Errorf("bad line %q", line)
	}
	body := line[1 : len(line)-2]
	switch line[0] {
	case '+':
		return body, nil
	case '-':
		return radixErr(body), nil
	case ':':
		return strconv.ParseInt(body, 10, 64)
	case '$':
		n, err := strconv.Atoi(body)
		if n == -1 {
			return nil, nil
		}
		if err != nil || n < 0 {
			return nil, fmt.Errorf("bulk length %q", body)
		}
		buf := make([]byte, n+2)
		if _, err := ioReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf[:n], nil
	case '*':
		n, err := strconv.Atoi(body)
		if n == -1 {
			return nil, nil
		}
		if err != nil || n < 0 {
			return nil, fmt.Errorf("array length %q", body)
		}
		out := make([]any, n)
		for i := range out {
			if out[i], err = radixRead(r); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("radix v3 RESP2 cannot read type %q", line[0])
}

func ioReadFull(r *bufio.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// forkFields are the ten cpu fields of TSBS cpu-only.
var forkFields = []string{"usage_user", "usage_system", "usage_idle", "usage_nice", "usage_iowait",
	"usage_irq", "usage_softirq", "usage_steal", "usage_guest", "usage_guest_nice"}

func TestTSBSForkLines(t *testing.T) {
	env := spawn(t, nil)
	conn := env.TCP(t)
	const (
		hosts  = 4
		points = 400 // 10 s apart: a little over one hour
		start  = int64(1451606400000)
	)
	run := func(line string) any {
		t.Helper()
		v, err := radixDecode(conn.Do(strings.Fields(line)...))
		if err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		return v
	}
	// The loader's lines: TS.CREATE with the bare compression token in
	// front of LABELS (D2), then one TS.MADD of ten samples per host and
	// timestamp. Any error aborts the load (D3), so none may appear.
	rng := rand.New(rand.NewPCG(1, 2))
	values := make(map[string][]float64)
	for h := range hosts {
		host := fmt.Sprintf("host_%d", h)
		for _, f := range forkFields {
			key := "{" + host + "}_cpu_" + f
			line := "TS.CREATE " + key + " compressed LABELS hostname " + host +
				" region eu-west-1 datacenter eu-west-1b rack 87 os Ubuntu16.04LTS arch x64 team NYC" +
				" service 18 service_version 1 service_environment production measurement cpu fieldname " + f
			if v := run(line); v != "OK" {
				t.Fatalf("%s: %#v", line, v)
			}
		}
	}
	for p := range points {
		ts := start + int64(p)*10000
		for h := range hosts {
			host := fmt.Sprintf("host_%d", h)
			var b strings.Builder
			b.WriteString("TS.MADD")
			for _, f := range forkFields {
				key := "{" + host + "}_cpu_" + f
				v := math.Round(rng.Float64()*10000) / 100
				values[key] = append(values[key], v)
				fmt.Fprintf(&b, " %s %d %s", key, ts, strconv.FormatFloat(v, 'f', -1, 64))
			}
			reply := run(b.String()).([]any)
			if len(reply) != 10 {
				t.Fatalf("TS.MADD reply %v", reply)
			}
			for _, slot := range reply {
				if _, ok := slot.(int64); !ok {
					t.Fatalf("TS.MADD slot %#v aborts the loader", slot)
				}
			}
		}
	}
	end := start + int64(points-1)*10000
	window := func(from, to int64) string { return strconv.FormatInt(from, 10) + " " + strconv.FormatInt(to, 10) }
	from, to := start, start+3600000-1

	// series asserts the shape the runner's debug mode asserts (E3):
	// [[name []byte, labels [][]byte pairs, samples [[int64, string]]]].
	series := func(t *testing.T, v any) [][]any {
		t.Helper()
		if e, ok := v.(radixErr); ok {
			t.Fatalf("error reply %v", e)
		}
		var out [][]any
		for _, s := range v.([]any) {
			entry := s.([]any)
			if len(entry) != 3 {
				t.Fatalf("series of %d elements", len(entry))
			}
			if _, ok := entry[0].([]byte); !ok {
				t.Fatalf("series name %#v is not a bulk string", entry[0])
			}
			for _, l := range entry[1].([]any) {
				pair := l.([]any)
				if _, ok := pair[0].([]byte); !ok {
					t.Fatalf("label name %#v", pair[0])
				}
				if _, ok := pair[1].([]byte); !ok {
					t.Fatalf("label value %#v", pair[1])
				}
			}
			for _, d := range entry[2].([]any) {
				dp := d.([]any)
				if _, ok := dp[0].(int64); !ok {
					t.Fatalf("timestamp %#v is not an integer", dp[0])
				}
				if _, ok := dp[1].(string); !ok {
					t.Fatalf("value %#v is not a simple string", dp[1])
				}
			}
			out = append(out, entry)
		}
		return out
	}
	value := func(t *testing.T, v any) float64 {
		t.Helper()
		f, err := strconv.ParseFloat(v.(string), 64)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}

	t.Run("single-groupby-1-1-1", func(t *testing.T) {
		s := series(t, run("TS.MRANGE "+window(from, to)+" AGGREGATION MAX 60000 FILTER measurement=cpu fieldname=usage_user hostname=host_1"))
		if len(s) != 1 || string(s[0][0].([]byte)) != "{host_1}_cpu_usage_user" {
			t.Fatalf("series %v", s)
		}
		// Brute force: the max of each minute of host_1's usage_user.
		vals := values["{host_1}_cpu_usage_user"]
		want := map[int64]float64{}
		for i, v := range vals {
			ts := start + int64(i)*10000
			if ts < from || ts > to {
				continue
			}
			b := ts - ts%60000
			if cur, ok := want[b]; !ok || v > cur {
				want[b] = v
			}
		}
		got := s[0][2].([]any)
		if len(got) != len(want) {
			t.Fatalf("%d buckets, want %d", len(got), len(want))
		}
		for _, d := range got {
			dp := d.([]any)
			if w := want[dp[0].(int64)]; value(t, dp[1]) != w {
				t.Fatalf("bucket %d = %v, want %v", dp[0], dp[1], w)
			}
		}
	})
	t.Run("single-groupby-1-8-1 and 5-1-1", func(t *testing.T) {
		s := series(t, run("TS.MRANGE "+window(from, to)+" AGGREGATION MAX 60000 FILTER measurement=cpu fieldname=usage_user hostname=(host_0,host_1,host_2,host_3) GROUPBY hostname REDUCE max"))
		if len(s) != hosts {
			t.Fatalf("%d groups, want %d", len(s), hosts)
		}
		s = series(t, run("TS.MRANGE "+window(from, to)+" AGGREGATION MAX 60000 FILTER measurement=cpu fieldname=(usage_user,usage_system,usage_idle,usage_nice,usage_iowait) hostname=host_2 GROUPBY fieldname REDUCE max"))
		if len(s) != 5 {
			t.Fatalf("%d groups, want 5", len(s))
		}
	})
	t.Run("cpu-max-all", func(t *testing.T) {
		s := series(t, run("TS.MRANGE "+window(from, to)+" AGGREGATION MAX 3600000 FILTER measurement=cpu hostname=host_0"))
		if len(s) != 10 {
			t.Fatalf("%d series, want 10", len(s))
		}
		s = series(t, run("TS.MRANGE "+window(from, to)+" AGGREGATION MAX 3600000 FILTER measurement=cpu hostname=(host_0,host_1,host_2,host_3) GROUPBY fieldname REDUCE max"))
		if len(s) != 10 {
			t.Fatalf("%d groups, want 10", len(s))
		}
	})
	t.Run("double-groupby", func(t *testing.T) {
		s := series(t, run("TS.MRANGE "+window(start, end)+" AGGREGATION AVG 3600000 FILTER measurement=cpu fieldname=usage_user"))
		if len(s) != hosts {
			t.Fatalf("%d series, want %d", len(s), hosts)
		}
		s = series(t, run("TS.MRANGE "+window(start, end)+" AGGREGATION AVG 3600000 FILTER measurement=cpu GROUPBY hostname REDUCE max"))
		if len(s) != hosts {
			t.Fatalf("%d groups, want %d", len(s), hosts)
		}
	})
	t.Run("high-cpu-1", func(t *testing.T) {
		first := run("TS.MRANGE " + window(start, end) + " FILTER_BY_VALUE 90.0 1000 FILTER fieldname=usage_user measurement=cpu hostname=host_3 GROUPBY fieldname REDUCE max")
		series(t, first)
		// highCpuFilterByTsFunctor (E2): replies[idx][0].([]interface{})[2],
		// then datapoint.([]interface{})[0].(int64) per sample.
		points := first.([]any)[0].([]any)[2].([]any)
		var tss []string
		for _, d := range points {
			tss = append(tss, strconv.FormatInt(d.([]any)[0].(int64), 10))
		}
		var want int
		for _, v := range values["{host_3}_cpu_usage_user"] {
			if v >= 90 {
				want++
			}
		}
		if len(tss) != want || want == 0 {
			t.Fatalf("%d high samples, want %d (and more than 0)", len(tss), want)
		}
		// The second query keeps every listed timestamp (P7) and reads all
		// ten series of the host.
		second := series(t, run("TS.MRANGE "+window(start, end)+" FILTER_BY_TS "+strings.Join(tss, " ")+" FILTER measurement=cpu hostname=host_3"))
		if len(second) != 10 {
			t.Fatalf("%d series, want 10", len(second))
		}
		for _, s := range second {
			if n := len(s[2].([]any)); n != want {
				t.Fatalf("%s: %d samples, want %d", s[0], n, want)
			}
		}
	})
	t.Run("lastpoint", func(t *testing.T) {
		v := run("TS.MGET SELECTED_LABELS hostname fieldname FILTER measurement=cpu hostname!=")
		entries := v.([]any)
		if len(entries) != hosts*10 {
			t.Fatalf("%d series, want %d", len(entries), hosts*10)
		}
		for _, e := range entries {
			entry := e.([]any)
			labels := entry[1].([]any)
			if len(labels) != 2 || string(labels[0].([]any)[0].([]byte)) != "hostname" || string(labels[1].([]any)[0].([]byte)) != "fieldname" {
				t.Fatalf("labels %v", labels)
			}
			// Debug mode reads the third element as [int64, string].
			s := entry[2].([]any)
			if s[0].(int64) != end {
				t.Fatalf("%s: last timestamp %v, want %d", entry[0], s[0], end)
			}
			key := string(entry[0].([]byte))
			if got, want := value(t, s[1]), values[key][points-1]; got != want {
				t.Fatalf("%s: last value %v, want %v", key, got, want)
			}
		}
	})
	t.Run("groupby-orderby-limit", func(t *testing.T) {
		s := series(t, run("TS.MREVRANGE - "+strconv.FormatInt(end, 10)+" COUNT 5 AGGREGATION MAX 60000 FILTER measurement=cpu fieldname=usage_user"))
		if len(s) != hosts {
			t.Fatalf("%d series, want %d", len(s), hosts)
		}
		for _, e := range s {
			pts := e[2].([]any)
			if len(pts) != 5 {
				t.Fatalf("%d buckets, want 5", len(pts))
			}
			for i := 1; i < len(pts); i++ {
				if pts[i].([]any)[0].(int64) >= pts[i-1].([]any)[0].(int64) {
					t.Fatalf("buckets not newest first: %v", pts)
				}
			}
		}
	})
	// The 2020 loader's TS.CREATE without the compression token, and the
	// uncompressed token, also load.
	if v := run("TS.CREATE cpu_usage_user{3297394792} LABELS hostname host_0 measurement cpu fieldname usage_user"); v != "OK" {
		t.Fatalf("2020 TS.CREATE: %#v", v)
	}
	if v := run("TS.CREATE {host_9}_cpu_usage_user uncompressed LABELS hostname host_9"); v != "OK" {
		t.Fatalf("uncompressed TS.CREATE: %#v", v)
	}
	if v := run("TS.INFO {host_9}_cpu_usage_user").([]any); string(v[15].([]byte)) != "uncompressed" {
		t.Fatalf("chunkType %#v", v[15])
	}
	// A second load into the same server fails on TS.CREATE with the text
	// the fork declares (D4).
	v := run("TS.CREATE {host_0}_cpu_usage_user compressed LABELS hostname host_0")
	if e, ok := v.(radixErr); !ok || string(e) != "ERR TSDB: key already exists" {
		t.Fatalf("second TS.CREATE: %#v", v)
	}
}
