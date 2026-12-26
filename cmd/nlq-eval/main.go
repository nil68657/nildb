// Command nlq-eval measures a local text-to-SQL model on NilDB-shaped
// data. load fills a running NilDB and an SQLite copy with a seeded shop
// dataset; schema prints the DDL the model sees; run asks the model every
// question, runs its SQL (on the SQLite copy, or with -exec nildb through
// the SQL translator on NilDB) and the gold SQL on the SQLite copy, and
// reports execution accuracy and latency; translate runs every gold query
// through the translator on NilDB and compares it with SQLite.
package main

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/nlq"
	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
)

//go:embed questions.jsonl
var defaultQuestions []byte

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	ctx := context.Background()
	var err error
	switch cmd, args := os.Args[1], os.Args[2:]; cmd {
	case "load":
		err = cmdLoad(ctx, args)
	case "schema":
		err = cmdSchema(ctx, args)
	case "run":
		err = cmdRun(ctx, args)
	case "translate":
		err = cmdTranslate(ctx, args)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "nlq-eval:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: nlq-eval load|schema|run|translate [flags]  (nlq-eval <command> -h lists the flags)")
	os.Exit(2)
}

func doer(rdb *goredis.Client) nlq.Doer {
	return func(ctx context.Context, args ...any) (any, error) { return rdb.Do(ctx, args...).Result() }
}

type loadConfig struct {
	nildb, db, sqlite string
	sqliteBin         string // "" resolves as sqliteBin("") does
	seed              uint64
	customers, orders int
}

func cmdLoad(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	var c loadConfig
	fs.StringVar(&c.nildb, "nildb", "127.0.0.1:6380", "NilDB address")
	fs.StringVar(&c.db, "db", "shop", "database for the customers and orders collections")
	fs.StringVar(&c.sqlite, "sqlite", "tmp/nlq/shop.db", "SQLite copy to create, replacing any existing file")
	fs.StringVar(&c.sqliteBin, "sqlite-bin", "", "sqlite3 binary; "+homebrewSQLite+" when present, else sqlite3 on PATH")
	fs.Uint64Var(&c.seed, "seed", 1, "dataset seed")
	fs.IntVar(&c.customers, "customers", 2000, "customers to generate")
	fs.IntVar(&c.orders, "orders", 10000, "orders to generate")
	fs.Parse(args)
	return load(ctx, c, os.Stdout)
}

// load generates the dataset, replaces db.customers and db.orders in NilDB
// with it, samples the collections back and writes the SQLite copy from
// the sampled schema, so the copy has exactly the tables and columns the
// model sees.
func load(ctx context.Context, c loadConfig, w io.Writer) error {
	ds := generate(c.seed, c.customers, c.orders)
	rdb := goredis.NewClient(&goredis.Options{Addr: c.nildb, Protocol: 2})
	defer rdb.Close()
	colls := []struct {
		ns   string
		docs []bson.Raw
		idx  []string
	}{
		{c.db + ".customers", ds.customers, []string{`{"address.city": 1}`, `{"tier": 1}`}},
		{c.db + ".orders", ds.orders, []string{`{"customer_id": 1}`, `{"status": 1}`, `{"created": 1}`, `{"city": 1}`}},
	}
	docs := map[string][]bson.Raw{}
	for _, coll := range colls {
		docs[coll.ns] = coll.docs
		if err := rdb.Do(ctx, "DOC.DROP", coll.ns).Err(); err != nil {
			return fmt.Errorf("DOC.DROP %s: %w", coll.ns, err)
		}
		for i := 0; i < len(coll.docs); i += 500 {
			end := min(i+500, len(coll.docs))
			args := []any{"DOC.INSERT", coll.ns}
			for _, d := range coll.docs[i:end] {
				args = append(args, string(doc.FormatEJSON(d)))
			}
			r, err := rdb.Do(ctx, args...).Result()
			if err != nil {
				return fmt.Errorf("DOC.INSERT %s: %w", coll.ns, err)
			}
			if arr, ok := r.([]any); !ok || len(arr) != 3 || arr[0] != int64(end-i) {
				return fmt.Errorf("DOC.INSERT %s: unexpected reply %v", coll.ns, r)
			}
		}
		for _, key := range coll.idx {
			if err := rdb.Do(ctx, "DOC.CREATEINDEX", coll.ns, key).Err(); err != nil {
				return fmt.Errorf("DOC.CREATEINDEX %s %s: %w", coll.ns, key, err)
			}
		}
	}
	schema, err := nlq.Sample(ctx, doer(rdb), c.db, nlq.SampleOptions{Distinct: true})
	if err != nil {
		return err
	}
	if err := writeSQLite(ctx, sqliteBin(c.sqliteBin), c.sqlite, schema, docs); err != nil {
		return err
	}
	fmt.Fprintf(w, "loaded %d customers and %d orders into %s on %s, and wrote %s\n",
		len(ds.customers), len(ds.orders), c.db, c.nildb, c.sqlite)
	return nil
}

func writeSQLite(ctx context.Context, bin, path string, s *nlq.Schema, docs map[string][]bson.Raw) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var b bytes.Buffer
	b.WriteString("PRAGMA journal_mode = OFF;\nBEGIN;\n")
	b.WriteString(s.DDL())
	for _, t := range s.Tables {
		var rows [][]string
		for _, d := range docs[t.NS] {
			rows = append(rows, t.Rows(d)...)
		}
		for i := 0; i < len(rows); i += 400 {
			fmt.Fprintf(&b, "INSERT INTO %s VALUES\n", t.Name)
			for j, r := range rows[i:min(i+400, len(rows))] {
				if j > 0 {
					b.WriteString(",\n")
				}
				b.WriteString("(" + strings.Join(r, ", ") + ")")
			}
			b.WriteString(";\n")
		}
	}
	b.WriteString("COMMIT;\n")
	cmd := exec.CommandContext(ctx, bin, "-bail", path)
	cmd.Stdin = &b
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("sqlite3 %s: %v: %s", path, err, bytes.TrimSpace(out))
	}
	return nil
}

func cmdSchema(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("schema", flag.ExitOnError)
	addr := fs.String("nildb", "127.0.0.1:6380", "NilDB address")
	db := fs.String("db", "shop", "database to sample")
	question := fs.String("question", "", "print the whole prompt for this question instead of the DDL")
	fs.Parse(args)
	rdb := goredis.NewClient(&goredis.Options{Addr: *addr, Protocol: 2})
	defer rdb.Close()
	s, err := nlq.Sample(ctx, doer(rdb), *db, nlq.SampleOptions{Distinct: true})
	if err != nil {
		return err
	}
	if *question == "" {
		fmt.Print(s.DDL())
		return nil
	}
	fmt.Println(nlq.Prompt(nlq.OmniSQLPrompt, s.DDL(), *question))
	return nil
}

type runConfig struct {
	nildb, db, sqlite, modelURL, questions, variant, out string
	maxTokens, limit                                     int
	timeout                                              time.Duration
	stopAtFence                                          bool
	// promptFile replaces the OmniSQL template; it uses the same
	// {db_details} and {question} placeholders. system replaces the system
	// turn. modelTag names the model in results and the summary.
	promptFile, system, modelTag string
	// prefill replaces the variant's opening of the assistant turn; it
	// accepts Go string escapes such as \n.
	prefill  string
	template string // resolved by run
	// exec is where the model's SQL runs: sqlite (the copy) or nildb
	// (through sqlfront on NilDB). sqliteBin is -sqlite-bin, resolved by
	// run.
	exec, sqliteBin string
}

// label names the configuration in results and the summary: the model tag
// when set, the variant, "+stop" when generation ends at the closing SQL
// fence, and "+nildb" when the SQL runs on NilDB.
func (c runConfig) label() string {
	l := c.variant
	if c.stopAtFence {
		l += "+stop"
	}
	if c.exec == "nildb" {
		l += "+nildb"
	}
	if c.modelTag != "" {
		l = c.modelTag + "/" + l
	}
	return l
}

func cmdRun(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	var c runConfig
	fs.StringVar(&c.nildb, "nildb", "127.0.0.1:6380", "NilDB address, for sampling the schema")
	fs.StringVar(&c.db, "db", "shop", "database whose collections the model sees")
	fs.StringVar(&c.sqlite, "sqlite", "tmp/nlq/shop.db", "SQLite copy written by load")
	fs.StringVar(&c.modelURL, "model-url", "http://127.0.0.1:8081", "llama-server address")
	fs.StringVar(&c.questions, "questions", "", "questions file, one JSON object per line; the built-in set when empty")
	fs.StringVar(&c.variant, "variant", "think", "think: the model reasons before the SQL; nothink: its answer starts inside the SQL code block")
	fs.StringVar(&c.out, "out", "", "file for one JSON result per question")
	fs.IntVar(&c.maxTokens, "max-tokens", 1024, "most tokens the model may generate per question")
	fs.IntVar(&c.limit, "limit", 0, "ask only the first n questions")
	fs.DurationVar(&c.timeout, "timeout", 2*time.Minute, "longest wait for one answer")
	fs.BoolVar(&c.stopAtFence, "stop-at-fence", false, "end each answer at the fence that closes its SQL block, instead of letting the model explain the query afterwards")
	fs.StringVar(&c.promptFile, "prompt-file", "", "prompt template to use instead of the OmniSQL one, with {db_details} and {question} placeholders")
	fs.StringVar(&c.system, "system", "", "system turn to use instead of Qwen2.5's default; none leaves the system turn out, as Qwen3 models expect")
	fs.StringVar(&c.prefill, "prefill", "", `text that opens the assistant turn instead of the variant's, with Go escapes, for example '<think>\n\n</think>\n\n`+"```"+`sql\n'`)
	fs.StringVar(&c.modelTag, "model-tag", "", "model name to record in the results and summary, for example xiyan-7b-q4")
	fs.StringVar(&c.exec, "exec", "sqlite", "where the model's SQL runs: sqlite (the copy) or nildb (translated by sqlfront)")
	fs.StringVar(&c.sqliteBin, "sqlite-bin", "", "sqlite3 binary; "+homebrewSQLite+" when present, else sqlite3 on PATH")
	fs.Parse(args)
	_, err := run(ctx, c, os.Stdout)
	return err
}

type question struct {
	ID       string   `json:"id"`
	Question string   `json:"question"`
	Gold     string   `json:"gold"`
	Tags     []string `json:"tags"`
}

func readQuestions(path string) ([]question, error) {
	data := defaultQuestions
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		data = b
	}
	var qs []question
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var q question
		if err := json.Unmarshal([]byte(line), &q); err != nil {
			return nil, fmt.Errorf("questions line %d: %w", n, err)
		}
		qs = append(qs, q)
	}
	return qs, sc.Err()
}

// result is one question's outcome: correct, wrong_result, sqlite_error,
// no_sql, model_error or gold_error, and with -exec nildb also refused
// (the translator refused the SQL) and nildb_error.
type result struct {
	ID           string   `json:"id"`
	Tags         []string `json:"tags"`
	Model        string   `json:"model,omitempty"`
	Variant      string   `json:"variant"`
	Outcome      string   `json:"outcome"`
	SQL          string   `json:"sql,omitempty"`
	Error        string   `json:"error,omitempty"`
	WallMS       float64  `json:"wall_ms"`
	PromptMS     float64  `json:"prompt_ms"`
	DecodeMS     float64  `json:"decode_ms"`
	PromptTokens int      `json:"prompt_tokens"`
	CachedTokens int      `json:"cached_tokens"`
	OutputTokens int      `json:"output_tokens"`
	// ReasoningTokens counts the generated text before the opening SQL
	// fence, AnswerTokens the rest (OutputTokens minus ReasoningTokens).
	// Both are -1 when the server could not tokenize the reasoning.
	ReasoningTokens int    `json:"reasoning_tokens"`
	AnswerTokens    int    `json:"answer_tokens"`
	Truncated       bool   `json:"truncated,omitempty"` // generation stopped at max-tokens
	Completion      string `json:"completion,omitempty"`
	// -exec nildb only: the command the SQL became, the translator's
	// warnings, and the time NilDB took.
	Translation string   `json:"translation,omitempty"`
	Warnings    []string `json:"warnings,omitempty"`
	NilDBMS     float64  `json:"nildb_ms,omitempty"`
}

func run(ctx context.Context, c runConfig, w io.Writer) ([]result, error) {
	prefill, err := resolvePrefill(c)
	if err != nil {
		return nil, err
	}
	switch c.exec {
	case "", "sqlite", "nildb":
	default:
		return nil, fmt.Errorf("unknown -exec %q: want sqlite or nildb", c.exec)
	}
	c.sqliteBin = sqliteBin(c.sqliteBin)
	weekOK, weekWhy := weekReady(c.sqliteBin)
	qs, err := readQuestions(c.questions)
	if err != nil {
		return nil, err
	}
	if c.limit > 0 && c.limit < len(qs) {
		qs = qs[:c.limit]
	}
	rdb := goredis.NewClient(&goredis.Options{Addr: c.nildb, Protocol: 2})
	defer rdb.Close()
	schema, err := nlq.Sample(ctx, doer(rdb), c.db, nlq.SampleOptions{Distinct: true})
	if err != nil {
		return nil, err
	}
	ddl := schema.DDL()
	c.template = nlq.OmniSQLPrompt
	if c.promptFile != "" {
		b, err := os.ReadFile(c.promptFile)
		if err != nil {
			return nil, err
		}
		c.template = string(b)
	}
	c.system = resolveSystem(c.system)
	out := io.Discard
	if c.out != "" {
		if err := os.MkdirAll(filepath.Dir(c.out), 0o755); err != nil {
			return nil, err
		}
		f, err := os.Create(c.out)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		out = f
	}
	enc := json.NewEncoder(out)
	client := &nlq.Client{URL: c.modelURL, MaxTokens: c.maxTokens}
	if c.stopAtFence {
		client.Stop = nlq.FenceStop(prefill)
	}
	results := make([]result, 0, len(qs))
	for _, q := range qs {
		var r result
		if hasTag(q.Tags, "week") && !weekOK {
			r = result{ID: q.ID, Tags: q.Tags, Model: c.modelTag, Variant: c.label(), Outcome: "gold_error", Error: weekWhy}
		} else {
			r = ask(ctx, c, client, ddl, prefill, q, nildbTarget{rdb, schema})
		}
		results = append(results, r)
		if err := enc.Encode(r); err != nil {
			return nil, err
		}
		fmt.Fprintf(w, "%-4s %-13s %7.0f ms  %s\n", q.ID, r.Outcome, r.WallMS, q.Question)
	}
	summarize(w, c.label(), results)
	return results, nil
}

// nildbTarget is what -exec nildb runs the model's SQL against.
type nildbTarget struct {
	rdb    *goredis.Client
	schema *nlq.Schema
}

func ask(ctx context.Context, c runConfig, client *nlq.Client, ddl, prefill string, q question, target nildbTarget) result {
	r := result{ID: q.ID, Tags: q.Tags, Model: c.modelTag, Variant: c.label()}
	gold, err := sqliteQuery(ctx, c.sqliteBin, c.sqlite, q.Gold)
	if err != nil {
		r.Outcome, r.Error = "gold_error", err.Error()
		return r
	}
	qctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	prompt := nlq.ChatML(c.system, nlq.Prompt(c.template, ddl, q.Question), prefill)
	comp, err := client.Complete(qctx, prompt)
	r.WallMS, r.PromptMS, r.DecodeMS = comp.WallMS, comp.PromptMS, comp.DecodeMS
	r.PromptTokens, r.CachedTokens, r.OutputTokens = comp.PromptTokens, comp.CachedTokens, comp.OutputTokens
	if err != nil {
		r.Outcome, r.Error = "model_error", err.Error()
		return r
	}
	r.Completion = comp.Text
	r.Truncated = c.maxTokens > 0 && comp.OutputTokens >= c.maxTokens
	r.ReasoningTokens, r.AnswerTokens = -1, -1
	if n, err := client.CountTokens(ctx, reasoning(prefill, comp.Text)); err == nil {
		r.ReasoningTokens, r.AnswerTokens = n, max(comp.OutputTokens-n, 0)
	}
	sql, ok := nlq.ExtractSQL(prefill + comp.Text)
	if !ok {
		r.Outcome = "no_sql"
		return r
	}
	r.SQL = sql
	if head := strings.ToUpper(sql); !strings.HasPrefix(head, "SELECT") && !strings.HasPrefix(head, "WITH") {
		r.Outcome, r.Error = "no_sql", "not a SELECT or WITH statement"
		return r
	}
	if c.exec == "nildb" {
		nr, err := runOnNilDB(ctx, target.rdb, target.schema, sql)
		r.Outcome, r.Error = judge(nr, err, gold)
		if nr != nil {
			r.Translation, r.Warnings, r.NilDBMS = nr.command, warningLines(nr.tr), nr.ms
		}
		return r
	}
	got, err := sqliteQuery(ctx, c.sqliteBin, c.sqlite, sql)
	switch {
	case err != nil:
		r.Outcome, r.Error = "sqlite_error", err.Error()
	case sameResult(got, gold):
		r.Outcome = "correct"
	default:
		r.Outcome = "wrong_result"
	}
	return r
}

// resolvePrefill returns the text that opens the assistant turn: nothing
// for think, NoThinkPrefill for nothink, or -prefill with its Go escapes
// applied when it is set.
func resolvePrefill(c runConfig) (string, error) {
	var prefill string
	switch c.variant {
	case "think":
	case "nothink":
		prefill = nlq.NoThinkPrefill
	default:
		return "", fmt.Errorf("unknown variant %q: want think or nothink", c.variant)
	}
	if c.prefill != "" {
		p, err := strconv.Unquote(`"` + strings.ReplaceAll(c.prefill, `"`, `\"`) + `"`)
		if err != nil {
			return "", fmt.Errorf("-prefill %q: %w", c.prefill, err)
		}
		prefill = p
	}
	return prefill, nil
}

// resolveSystem maps the -system flag to the system turn: Qwen2.5's
// default when empty, no system turn for "none", otherwise the text given.
func resolveSystem(s string) string {
	switch s {
	case "":
		return nlq.DefaultSystem
	case "none":
		return ""
	}
	return s
}

// reasoning returns the part of a completion the model wrote before its
// SQL code block. With a prefill the answer starts inside the block, so
// there is none. A reply that is a bare query, as direct-SQL models write
// when the prompt opens the block, has none either. Otherwise a reply
// without a fence is all reasoning.
func reasoning(prefill, text string) string {
	if prefill != "" {
		return ""
	}
	if i := strings.Index(text, "```"); i >= 0 {
		return text[:i]
	}
	if _, ok := nlq.ExtractSQL(text); ok {
		return ""
	}
	return text
}

// parseRows decodes sqlite3's -json output, an array of objects, keeping
// each row's values in column order even when column names repeat. Empty
// output means no rows.
func parseRows(b []byte) ([][]any, error) {
	if len(bytes.TrimSpace(b)) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	var rows [][]any
	for dec.More() {
		if _, err := dec.Token(); err != nil {
			return nil, err
		}
		var row []any
		for dec.More() {
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			var v any
			if err := dec.Decode(&v); err != nil {
				return nil, err
			}
			row = append(row, v)
		}
		if _, err := dec.Token(); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// sameResult applies BIRD's execution-accuracy rule: both results hold the
// same set of rows, values compared in column order. Unlike BIRD, numbers
// and numeric strings compare as numbers, so strftime's '2025' matches
// CAST(... AS INTEGER)'s 2025.
func sameResult(a, b [][]any) bool {
	ka, kb := rowSet(a), rowSet(b)
	if len(ka) != len(kb) {
		return false
	}
	for k := range ka {
		if !kb[k] {
			return false
		}
	}
	return true
}

func rowSet(rows [][]any) map[string]bool {
	set := make(map[string]bool, len(rows))
	for _, r := range rows {
		parts := make([]string, len(r))
		for i, v := range r {
			parts[i] = canon(v)
		}
		set[strings.Join(parts, "\x1f")] = true
	}
	return set
}

func canon(v any) string {
	switch x := v.(type) {
	case nil:
		return "\x00null"
	case json.Number:
		if f, err := x.Float64(); err == nil {
			return canonNumber(f)
		}
		return x.String()
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
			return canonNumber(f)
		}
		return "s:" + x
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int64:
		return canonNumber(float64(x))
	case float64:
		return canonNumber(x)
	}
	return fmt.Sprint(v)
}

func canonNumber(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return strconv.FormatFloat(f, 'f', 0, 64)
	}
	return strconv.FormatFloat(f, 'g', 10, 64)
}

func summarize(w io.Writer, variant string, rs []result) {
	type tally struct{ n, ok int }
	byTag := map[string]*tally{}
	outcomes := map[string]int{}
	var all tally
	var walls, prompts, decodes, outs []float64
	var reasons, answers, decodeRates, promptRates []float64
	truncated := 0
	for _, r := range rs {
		outcomes[r.Outcome]++
		if r.Outcome == "gold_error" {
			continue
		}
		correct := r.Outcome == "correct"
		all.n++
		if correct {
			all.ok++
		}
		for _, t := range r.Tags {
			if byTag[t] == nil {
				byTag[t] = &tally{}
			}
			byTag[t].n++
			if correct {
				byTag[t].ok++
			}
		}
		if r.Outcome != "model_error" {
			walls = append(walls, r.WallMS)
			prompts = append(prompts, r.PromptMS)
			decodes = append(decodes, r.DecodeMS)
			outs = append(outs, float64(r.OutputTokens))
			if r.ReasoningTokens >= 0 {
				reasons = append(reasons, float64(r.ReasoningTokens))
				answers = append(answers, float64(r.AnswerTokens))
			}
			if r.DecodeMS > 0 {
				decodeRates = append(decodeRates, float64(r.OutputTokens)/r.DecodeMS*1000)
			}
			if r.PromptMS > 0 && r.PromptTokens > 0 {
				promptRates = append(promptRates, float64(r.PromptTokens)/r.PromptMS*1000)
			}
			if r.Truncated {
				truncated++
			}
		}
	}
	fmt.Fprintf(w, "\n%s: %d of %d correct (%.1f%%)\n", variant, all.ok, all.n, percent(all.ok, all.n))
	for _, t := range sortedKeys(byTag) {
		fmt.Fprintf(w, "  %-22s %3d of %3d (%.1f%%)\n", t, byTag[t].ok, byTag[t].n, percent(byTag[t].ok, byTag[t].n))
	}
	fmt.Fprintf(w, "latency: p50 %.0f ms, p95 %.0f ms; mean prompt %.0f ms, decode %.0f ms, %.0f output tokens\n",
		percentile(walls, 50), percentile(walls, 95), mean(prompts), mean(decodes), mean(outs))
	fmt.Fprintf(w, "output tokens: p50 %.0f, p95 %.0f; reasoning p50 %.0f, p95 %.0f, mean %.0f; answer p50 %.0f, p95 %.0f; %d stopped at max-tokens\n",
		percentile(outs, 50), percentile(outs, 95), percentile(reasons, 50), percentile(reasons, 95), mean(reasons),
		percentile(answers, 50), percentile(answers, 95), truncated)
	fmt.Fprintf(w, "speed: decode %.1f tok/s, prompt %.0f tok/s (means over questions)\n", mean(decodeRates), mean(promptRates))
	if len(rs) > 0 && rs[0].Outcome != "gold_error" && rs[0].Outcome != "model_error" {
		fmt.Fprintf(w, "first question (cold prefix): %.0f ms wall, %d prompt tokens in %.0f ms\n",
			rs[0].WallMS, rs[0].PromptTokens, rs[0].PromptMS)
	}
	fmt.Fprint(w, "outcomes:")
	for _, o := range sortedKeys(outcomes) {
		fmt.Fprintf(w, " %s %d", o, outcomes[o])
	}
	fmt.Fprintln(w)
}

func percent(ok, n int) float64 {
	if n == 0 {
		return 0
	}
	return 100 * float64(ok) / float64(n)
}

// percentile is the nearest-rank percentile of xs.
func percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	i := int(math.Ceil(p/100*float64(len(s)))) - 1
	return s[max(i, 0)]
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var sum float64
	for _, x := range xs {
		sum += x
	}
	return sum / float64(len(xs))
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// The dataset's shapes are fixed, so the gold SQL in questions.jsonl
// matches the schema the sampler infers; only sizes and the seed vary.
type dataset struct{ customers, orders []bson.Raw }

var (
	cities = []struct {
		name, country string
		weight        int
	}{
		{"Austin", "USA", 18}, {"Boston", "USA", 14}, {"Chicago", "USA", 12}, {"Seattle", "USA", 10},
		{"Toronto", "Canada", 9}, {"Vancouver", "Canada", 8}, {"London", "UK", 7}, {"Manchester", "UK", 6},
		{"Berlin", "Germany", 5}, {"Munich", "Germany", 4}, {"Paris", "France", 4}, {"Lyon", "France", 3},
	}
	firstNames = []string{"Aaron", "Alice", "Ava", "Ben", "Chloe", "Dan", "Ella", "Finn", "Grace", "Hugo", "Iris",
		"Jack", "Kate", "Liam", "Mia", "Noah", "Olive", "Paul", "Quinn", "Ruby", "Sam", "Tara"}
	lastNames = []string{"Adams", "Brown", "Clark", "Davis", "Evans", "Fisher", "Green", "Hall", "Irwin", "Jones",
		"King", "Lee", "Moore", "Nash", "Owen", "Price", "Reed", "Scott", "Turner", "Young"}
	tiers    = []string{"free", "pro", "enterprise"}
	tierW    = []int{70, 25, 5}
	statuses = []string{"new", "paid", "shipped", "refunded"}
	statusW  = []int{10, 30, 50, 10}

	signupFrom  = time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
	createdFrom = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	until       = time.Date(2026, 9, 30, 0, 0, 0, 0, time.UTC)
)

const skus = 30

func skuPrice(i int) float64 { return 5 + 7.5*float64(i) }

func generate(seed uint64, nCustomers, nOrders int) dataset {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	pick := func(weights []int) int {
		total := 0
		for _, x := range weights {
			total += x
		}
		n := r.IntN(total)
		for i, x := range weights {
			if n < x {
				return i
			}
			n -= x
		}
		return len(weights) - 1
	}
	between := func(from, to time.Time) bson.DateTime {
		return bson.NewDateTimeFromTime(from.Add(time.Duration(r.Int64N(int64(to.Sub(from)/time.Second))) * time.Second))
	}
	cityW := make([]int, len(cities))
	for i, c := range cities {
		cityW[i] = c.weight
	}
	skuW := make([]int, skus)
	for i := range skuW {
		skuW[i] = 1200 / (i + 1)
	}
	var ds dataset
	custCity := make([]int, nCustomers+1)
	for id := 1; id <= nCustomers; id++ {
		ci := pick(cityW)
		custCity[id] = ci
		ds.customers = append(ds.customers, mustRaw(bson.D{
			{Key: "_id", Value: int32(id)},
			{Key: "name", Value: firstNames[r.IntN(len(firstNames))] + " " + lastNames[r.IntN(len(lastNames))]},
			{Key: "address", Value: bson.D{{Key: "city", Value: cities[ci].name}, {Key: "country", Value: cities[ci].country}}},
			{Key: "tier", Value: tiers[pick(tierW)]},
			{Key: "signup", Value: between(signupFrom, until)},
		}))
	}
	for id := 1; id <= nOrders; id++ {
		cust := 1 + r.IntN(nCustomers)
		items := bson.A{}
		var total float64
		for k := 1 + r.IntN(4); k > 0; k-- {
			s := pick(skuW)
			qty := 1 + r.IntN(5)
			total += float64(qty) * skuPrice(s)
			items = append(items, bson.D{
				{Key: "sku", Value: fmt.Sprintf("SKU-%03d", s+1)},
				{Key: "qty", Value: int32(qty)},
				{Key: "price", Value: skuPrice(s)},
			})
		}
		ds.orders = append(ds.orders, mustRaw(bson.D{
			{Key: "_id", Value: int32(id)},
			{Key: "customer_id", Value: int32(cust)},
			{Key: "status", Value: statuses[pick(statusW)]},
			{Key: "created", Value: between(createdFrom, until)},
			{Key: "city", Value: cities[custCity[cust]].name},
			{Key: "total", Value: math.Round(total*100) / 100},
			{Key: "items", Value: items},
		}))
	}
	return ds
}

func mustRaw(d bson.D) bson.Raw {
	b, err := bson.Marshal(d)
	if err != nil {
		panic(err)
	}
	return bson.Raw(b)
}
