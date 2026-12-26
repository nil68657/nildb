package tscmd

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/tsagg"
)

// The compatibility document docs/compat/timeseries.md (build plan W6.2)
// is checked against the code in both directions: every TS.* command,
// time-series knob, aggregator and error constant of the code appears in
// it, and every command, knob, flag and error text it names exists in
// the code. Run it alone with make test PKG='-run CompatDoc ./internal/tscmd/...'.

const compatDocPath = "../../docs/compat/timeseries.md"

// compatNotBuilt are the Redis 8.10 commands the document lists as not
// built. They must stay unregistered while the document says so.
var compatNotBuilt = []string{"TS.NRANGE", "TS.NREVRANGE", "TS.READ"}

// compatKnobs are the knobs outside the nildb.ts- prefix that the
// document's knob table must list: the write-path knobs of design
// decision G3 and the byte bucket TS.MRANGE shares.
var compatKnobs = []string{
	"nildb.rate-limiter-mode", "nildb.rate-limiter-auto-tune", "nildb.manual-wal-flush",
	"nildb.analytics-read-bps",
}

var (
	codeSpanRe = regexp.MustCompile("`([^`\n]+)`")
	commandRe  = regexp.MustCompile(`\b(?:TS|DOC|NIL)\.[A-Z]+\b`)
	knobRe     = regexp.MustCompile(`\bnildb\.[a-z0-9]+(?:-[a-z0-9]+)*`)
	flagRe     = regexp.MustCompile("(?:^|[\\s(`])--([a-z][a-z0-9]*(?:-[a-z0-9]+)*)")
	// placeholderRe finds the <ns>-style values the server fills into a
	// reply text; fragments cuts texts at them.
	placeholderRe = regexp.MustCompile(`<[^<>]+>`)
)

// mdTable is one Markdown table: its header cells and its rows.
type mdTable struct {
	header []string
	rows   [][]string
}

// col returns the index of the header cell named name, or -1.
func (t mdTable) col(name string) int { return slices.Index(t.header, name) }

// compatDoc is the document as the checks read it.
type compatDoc struct {
	text   string    // with "\|" read as "|"
	spans  []string  // every code span, in order
	tables []mdTable // cells keep their Markdown, "\|" read as "|"
}

func readCompatDoc(t *testing.T) *compatDoc {
	t.Helper()
	raw, err := os.ReadFile(compatDocPath)
	if err != nil {
		t.Fatalf("read the compatibility document: %v", err)
	}
	d := &compatDoc{text: strings.ReplaceAll(string(raw), `\|`, "|")}
	d.spans = codeSpans(d.text)
	d.tables = parseTables(string(raw))
	return d
}

// codeSpans returns the contents of every `code span` in s.
func codeSpans(s string) []string {
	var out []string
	for _, m := range codeSpanRe.FindAllStringSubmatch(s, -1) {
		out = append(out, m[1])
	}
	return out
}

// splitRow splits a table row into cells. "\|" is a literal pipe inside
// a cell, as GitHub Markdown writes it.
func splitRow(line string) []string {
	var cells []string
	var cell strings.Builder
	line = strings.TrimSpace(line)
	line = strings.TrimPrefix(line, "|")
	for i := 0; i < len(line); i++ {
		switch {
		case line[i] == '\\' && i+1 < len(line) && line[i+1] == '|':
			cell.WriteByte('|')
			i++
		case line[i] == '|':
			cells = append(cells, strings.TrimSpace(cell.String()))
			cell.Reset()
		default:
			cell.WriteByte(line[i])
		}
	}
	if rest := strings.TrimSpace(cell.String()); rest != "" {
		cells = append(cells, rest)
	}
	return cells
}

var separatorRe = regexp.MustCompile(`^\|(?:\s*:?-+:?\s*\|)+$`)

// parseTables finds every table: a header row, a separator row, then rows
// until the first line that does not start with "|".
func parseTables(raw string) []mdTable {
	lines := strings.Split(raw, "\n")
	var out []mdTable
	for i := 0; i+1 < len(lines); i++ {
		if !strings.HasPrefix(lines[i], "|") || !separatorRe.MatchString(strings.TrimSpace(lines[i+1])) {
			continue
		}
		tb := mdTable{header: splitRow(lines[i])}
		j := i + 2
		for ; j < len(lines) && strings.HasPrefix(lines[j], "|"); j++ {
			tb.rows = append(tb.rows, splitRow(lines[j]))
		}
		out = append(out, tb)
		i = j - 1
	}
	return out
}

// goSources returns every non-test Go file under internal/, joined, for
// the checks that grep the code.
func goSources(t *testing.T) string {
	t.Helper()
	var b strings.Builder
	err := filepath.WalkDir("..", func(path string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		b.Write(src)
		b.WriteByte('\n')
		return nil
	})
	if err != nil {
		t.Fatalf("read the sources under internal/: %v", err)
	}
	return b.String()
}

// fragments returns the literal pieces of a reply text that the source
// must contain: the text without its "ERR " code, cut at placeholders and
// at command names, which handlers splice in. Pieces under three
// characters say nothing and are dropped.
func fragments(text string) []string {
	text = strings.TrimPrefix(text, "ERR ")
	text = placeholderRe.ReplaceAllString(text, "\x00")
	text = commandRe.ReplaceAllString(text, "\x00")
	var out []string
	for _, f := range strings.Split(text, "\x00") {
		if f = strings.TrimSpace(f); len(f) >= 3 {
			out = append(out, f)
		}
	}
	return out
}

func TestCompatDoc(t *testing.T) {
	d := readCompatDoc(t)
	src := goSources(t)
	r := command.NewRegistry()
	cfg := config.Default()
	if err := Register(r, nil, &cfg, nil); err != nil {
		t.Fatal(err)
	}

	t.Run("commands", func(t *testing.T) {
		n := 0
		for _, s := range r.Specs() {
			name := strings.ToUpper(s.Name)
			if !strings.Contains(d.text, "`"+name+"`") {
				t.Errorf("%s is registered but the document does not name it", name)
			}
			for _, sub := range s.Subs() {
				if full := name + " " + strings.ToUpper(sub.Name); !strings.Contains(d.text, full) {
					t.Errorf("%s is registered but the document does not name it", full)
				}
			}
			n++
		}
		if n != 19 {
			t.Errorf("Register added %d commands; the document describes 18 TS.* commands and NIL.TSADMIN", n)
		}
		for _, m := range compatNotBuilt {
			if _, ok := r.Lookup([]byte(m)); ok {
				t.Errorf("%s is registered, but the document lists it as not built", m)
			}
			if !strings.Contains(d.text, "`"+m+"`") {
				t.Errorf("the document does not list %s as not built", m)
			}
		}
		for _, m := range dedup(commandRe.FindAllString(d.text, -1)) {
			if _, ok := r.Lookup([]byte(m)); ok || slices.Contains(compatNotBuilt, m) {
				continue
			}
			if strings.HasPrefix(m, "TS.") {
				t.Errorf("the document names %s, which tscmd does not register", m)
				continue
			}
			if !strings.Contains(src, `Name: "`+strings.ToLower(m)+`"`) {
				t.Errorf("the document names %s, which no package under internal/ registers", m)
			}
		}
	})

	t.Run("errors", func(t *testing.T) {
		for _, e := range errorTexts {
			if !strings.Contains(d.text, "`"+e+"`") {
				t.Errorf("errors.go has %q, which the document does not list", e)
			}
		}
		for _, s := range d.spans {
			if strings.TrimSpace(s) == "ERR TSDB:" {
				continue // the prefix itself, provisional row P3
			}
			if strings.HasPrefix(s, "ERR TSDB: ") && !slices.Contains(errorTexts, s) {
				t.Errorf("the document has %q, which is no constant of errors.go", s)
			}
		}
		texts := 0
		for _, tb := range d.tables {
			c := tb.col("Text")
			if c < 0 {
				continue
			}
			for _, row := range tb.rows {
				if c >= len(row) {
					t.Errorf("table row %q has no Text cell", row)
					continue
				}
				for _, s := range codeSpans(row[c]) {
					texts++
					if strings.HasPrefix(s, "ERR TSDB: ") {
						continue // matched exactly above
					}
					for _, f := range fragments(s) {
						if !strings.Contains(src, f) {
							t.Errorf("reply text %q: %q is in no source file under internal/", s, f)
						}
					}
				}
			}
		}
		// Guard against a table layout the parser no longer reads.
		if least := len(errorTexts) + 20; texts < least {
			t.Errorf("read %d texts from Text columns, want at least %d", texts, least)
		}
	})

	t.Run("knobs", func(t *testing.T) {
		names := config.KnobNames()
		rows := make(map[string][]string)
		var defCol, rtCol int
		for _, tb := range d.tables {
			if len(tb.header) == 0 || tb.header[0] != "Knob" {
				continue
			}
			defCol, rtCol = tb.col("Default"), tb.col("Runtime")
			if defCol < 0 || rtCol < 0 {
				t.Fatalf("knob table header %q lacks Default or Runtime", tb.header)
			}
			for _, row := range tb.rows {
				if sp := codeSpans(row[0]); len(sp) > 0 {
					rows[sp[0]] = row
				}
			}
		}
		want := slices.Clone(compatKnobs)
		for _, n := range names {
			if strings.HasPrefix(n, config.KnobPrefix+"ts-") {
				want = append(want, n)
			}
		}
		for _, n := range want {
			if _, ok := rows[n]; !ok {
				t.Errorf("knob %s has no row in the document's knob table", n)
			}
		}
		for name, row := range rows {
			if !slices.Contains(names, name) {
				t.Errorf("knob table row %s is not a knob", name)
				continue
			}
			got, _ := cfg.Get(name)
			if sp := codeSpans(row[defCol]); len(sp) == 0 || sp[0] != got {
				t.Errorf("%s: the document's default is %q, CONFIG GET gives %q", name, row[defCol], got)
			}
			runtime := "no"
			if config.Mutable(name) {
				runtime = "yes"
			}
			if row[rtCol] != runtime {
				t.Errorf("%s: the document says runtime %q, CONFIG SET says %q", name, row[rtCol], runtime)
			}
		}
		for _, m := range dedup(knobRe.FindAllString(d.text, -1)) {
			if !slices.Contains(names, m) {
				t.Errorf("the document names %s, which is not a knob", m)
			}
		}
		for _, m := range flagRe.FindAllStringSubmatch(d.text, -1) {
			if !slices.Contains(names, config.KnobPrefix+m[1]) {
				t.Errorf("the document names the flag --%s, which config does not define", m[1])
			}
		}
	})

	t.Run("aggregators", func(t *testing.T) {
		for k := tsagg.Avg; k <= tsagg.CountAll; k++ {
			if !strings.Contains(d.text, "`"+k.String()+"`") {
				t.Errorf("aggregator %s is missing from the document", k)
			}
		}
		if _, ok := tsagg.ParseKind("twa"); ok {
			t.Error("twa parses, but the document says it is refused")
		}
		if !strings.Contains(d.text, "`twa`") {
			t.Error("the document does not say twa is refused")
		}
	})
}

// dedup returns s sorted, without repeats.
func dedup(s []string) []string {
	slices.Sort(s)
	return slices.Compact(s)
}
