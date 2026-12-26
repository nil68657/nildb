package datefn

import (
	"bufio"
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

func TestStrftimeMillis(t *testing.T) {
	v := ms(t, "2026-03-01T10:00:00.123Z")
	for _, tc := range []struct{ format, want string }{
		{"%Y-%m-%d %H:%M:%f", "2026-03-01 10:00:00.123"},
		{"%s", "1772359200"},
		{"%J", "2461100.916668091"},
		{"%%%Y", "%2026"},
	} {
		if got, ok := Strftime(v, tc.format); !ok || got != tc.want {
			t.Errorf("Strftime(%q) = %q, %v; want %q", tc.format, got, ok, tc.want)
		}
	}
	for _, out := range []int64{ms(t, "0000-01-01T00:00:00Z") - 1, ms(t, "9999-12-31T23:59:59.999Z") + 1} {
		if got, ok := Strftime(out, "%Y"); ok {
			t.Errorf("Strftime(%s) = %q, want NULL", iso(out), got)
		}
	}
	if got, ok := Strftime(ms(t, "0000-01-01T00:00:00Z"), "%Y-%m-%d"); !ok || got != "0000-01-01" {
		t.Errorf("year 0 = %q, %v", got, ok)
	}
}

func TestFormatG16(t *testing.T) {
	for _, tc := range []struct {
		v    float64
		want string
	}{
		{2451545, "2451545"}, {2461100.9166680905, "2461100.916668091"}, {0.0001, "0.0001"},
		{1.5e-5, "1.5e-05"}, {1e16, "1e+16"}, {123456789012345678, "1.234567890123457e+17"}, {0, "0"}, {-2.5, "-2.5"},
	} {
		if got := formatG16(tc.v); got != tc.want {
			t.Errorf("formatG16(%v) = %q, want %q", tc.v, got, tc.want)
		}
	}
}

const sqlite3Path = "/opt/homebrew/opt/sqlite/bin/sqlite3"

// TestAgainstSQLite runs 10,000 random strftime calls through the sqlite3
// binary and through the port. The generator stays inside what SQLite
// 3.53.4 and date.c on master agree on: no 24:00 times, no 'end of', no
// 'weekday -N', no 'localtime' or 'utc', and years 1900 to 2100 shifted by
// at most a few decades.
func TestAgainstSQLite(t *testing.T) {
	if _, err := os.Stat(sqlite3Path); err != nil {
		t.Skipf("%s not installed", sqlite3Path)
	}
	r := rand.New(rand.NewPCG(11, 12))
	type call struct {
		sql    string
		format string
		text   string
		num    float64
		isNum  bool
		mods   []string
	}
	calls := make([]call, 10000)
	var in bytes.Buffer
	in.WriteString(".nullvalue NULL\n")
	for i := range calls {
		c := call{format: randFormat(r)}
		c.isNum = r.IntN(6) == 0
		var arg string
		if c.isNum {
			var first string
			c.num, first = randNumber(r)
			arg = strconv.FormatFloat(c.num, 'g', -1, 64)
			if first != "" {
				c.mods = append(c.mods, first)
			}
		} else {
			c.text = randTimeValue(r)
			arg = "'" + c.text + "'"
		}
		for range r.IntN(4) {
			c.mods = append(c.mods, randModifier(r))
		}
		var sql strings.Builder
		fmt.Fprintf(&sql, "SELECT strftime('%s', %s", c.format, arg)
		for _, m := range c.mods {
			fmt.Fprintf(&sql, ", '%s'", m)
		}
		sql.WriteString(");")
		c.sql = sql.String()
		calls[i] = c
		in.WriteString(c.sql)
		in.WriteByte('\n')
	}
	cmd := exec.Command(sqlite3Path, "-batch", ":memory:")
	cmd.Stdin = &in
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("sqlite3: %v", err)
	}
	var lines []string
	sc := bufio.NewScanner(bytes.NewReader(out))
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) != len(calls) {
		t.Fatalf("sqlite3 printed %d lines for %d calls", len(lines), len(calls))
	}
	bad := 0
	for i, c := range calls {
		var tm SQLiteTime
		ok := true
		if c.isNum {
			tm = SQLiteReal(c.num)
		} else {
			tm, ok = SQLiteText(c.text, 0)
		}
		got := "NULL"
		if ok && tm.Modify(c.mods) == nil {
			if s, ok := tm.Format(c.format); ok {
				got = s
			}
		}
		if got != lines[i] {
			bad++
			if bad <= 20 {
				t.Errorf("%s\n  sqlite3: %q\n  datefn:  %q", c.sql, lines[i], got)
			}
		}
	}
	if bad > 0 {
		t.Fatalf("%d of %d calls differ", bad, len(calls))
	}
}

var specifiers = strings.Split("d e f F G g H k I l j J m M p P R s S T u w U V W Y %", " ")

func randFormat(r *rand.Rand) string {
	var b strings.Builder
	for range 1 + r.IntN(4) {
		switch r.IntN(10) {
		case 0:
			b.WriteString([]string{"-", " ", "T", ":", "x", "/"}[r.IntN(6)])
		default:
			b.WriteString("%" + specifiers[r.IntN(len(specifiers))])
		}
	}
	switch r.IntN(200) {
	case 0:
		b.WriteString("%Q")
	case 1:
		b.WriteString("%")
	}
	return b.String()
}

func randTimeValue(r *rand.Rand) string {
	two := func(n int) string { return fmt.Sprintf("%02d", n) }
	clock := func() string {
		s := two(r.IntN(24)) + ":" + two(r.IntN(60))
		if r.IntN(3) > 0 {
			s += ":" + two(r.IntN(60))
			if r.IntN(2) == 0 {
				s += "." + fmt.Sprintf("%03d", r.IntN(1000))[:1+r.IntN(3)]
			}
		}
		return s
	}
	if r.IntN(12) == 0 {
		return clock()
	}
	s := fmt.Sprintf("%04d-%s-%s", 1900+r.IntN(201), two(1+r.IntN(12)), two(1+r.IntN(31)))
	if r.IntN(4) > 0 {
		s += []string{" ", "T"}[r.IntN(2)] + clock()
		switch r.IntN(5) {
		case 0:
			s += "Z"
		case 1:
			s += fmt.Sprintf("%c%s:%s", "+-"[r.IntN(2)], two(r.IntN(15)), []string{"00", "30", "45"}[r.IntN(3)])
		}
	}
	return s
}

// randNumber returns a numeric time value and the modifier that must come
// first for SQLite to read it (empty for a Julian day read as is).
func randNumber(r *rand.Rand) (float64, string) {
	if r.IntN(2) == 0 {
		jd := 2415020.5 + r.Float64()*73049
		if r.IntN(2) == 0 {
			jd = float64(int64(jd*1000)) / 1000
		}
		return jd, []string{"", "julianday", "auto"}[r.IntN(3)]
	}
	secs := float64(-2208988800 + r.Int64N(6311433600))
	if r.IntN(3) == 0 {
		secs += float64(r.IntN(1000)) / 1000
	}
	return secs, []string{"unixepoch", "auto"}[r.IntN(2)]
}

func randModifier(r *rand.Rand) string {
	sign := func() string { return []string{"+", "-", ""}[r.IntN(3)] }
	two := func(n int) string { return fmt.Sprintf("%02d", n) }
	var m string
	switch r.IntN(16) {
	case 0:
		m = fmt.Sprintf("%s%d days", sign(), r.IntN(800))
	case 1:
		m = fmt.Sprintf("%s%d.5 day", sign(), r.IntN(100))
	case 2:
		m = fmt.Sprintf("%s%d hours", sign(), r.IntN(1000))
	case 3:
		m = fmt.Sprintf("%s%d minutes", sign(), r.IntN(100000))
	case 4:
		m = fmt.Sprintf("%s%d.%03d seconds", sign(), r.IntN(100000), r.IntN(1000))
	case 5:
		m = fmt.Sprintf("%s%d months", sign(), r.IntN(60))
	case 6:
		m = fmt.Sprintf("%s%d years", sign(), r.IntN(60))
	case 7:
		m = "start of " + []string{"month", "year", "day"}[r.IntN(3)]
	case 8:
		m = fmt.Sprintf("weekday %d", r.IntN(7))
	case 9:
		m = []string{"floor", "ceiling", "subsec", "subsecond"}[r.IntN(4)]
	case 10:
		m = fmt.Sprintf("%c%s:%s", "+-"[r.IntN(2)], two(r.IntN(24)), two(r.IntN(60)))
	case 11:
		m = fmt.Sprintf("%c%s:%s:%s.%03d", "+-"[r.IntN(2)], two(r.IntN(24)), two(r.IntN(60)), two(r.IntN(60)), r.IntN(1000))
	case 12:
		m = fmt.Sprintf("%c%04d-%s-%s", "+-"[r.IntN(2)], r.IntN(4), two(r.IntN(12)), two(r.IntN(31)))
	case 13:
		m = fmt.Sprintf("%c%04d-%s-%s %s:%s", "+-"[r.IntN(2)], r.IntN(4), two(r.IntN(12)), two(r.IntN(31)), two(r.IntN(24)), two(r.IntN(60)))
	case 14:
		m = []string{"+1 fortnight", "weekday 8", "start of week", "unixepoch", "auto", "julianday", "+1", "bogus"}[r.IntN(8)]
	default:
		m = fmt.Sprintf("%s%d month", sign(), r.IntN(13))
	}
	if r.IntN(8) == 0 {
		m = strings.ToUpper(m)
	}
	return m
}
