package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/analytics"
	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/cmddoc"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/docstore"
	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/query"
	"github.com/nil68657/nildb/internal/testutil"
)

func TestReasoning(t *testing.T) {
	for _, tc := range []struct{ prefill, text, want string }{
		{"", "Count the rows.\n```sql\nSELECT 1\n```", "Count the rows.\n"},
		{nlq.NoThinkPrefill, "SELECT 1\n```\nBecause...", ""},
		{"", "SELECT count(*) FROM customers", ""}, // a bare query, as XiYanSQL writes it
		{"", "I cannot answer that.", "I cannot answer that."},
	} {
		if got := reasoning(tc.prefill, tc.text); got != tc.want {
			t.Errorf("reasoning(%q, %q) = %q, want %q", tc.prefill, tc.text, got, tc.want)
		}
	}
}

func TestParseRowsAndSameResult(t *testing.T) {
	rows, err := parseRows([]byte(`[{"n":1,"s":"x","n":2.50},{"n":null,"s":"2025","n":3}]`))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rows) != "[[1 x 2.50] [<nil> 2025 3]]" {
		t.Fatalf("rows = %v", rows)
	}
	reordered := [][]any{{nil, json.Number("2025"), json.Number("3.0")}, {"1", "x", 2.5}}
	if !sameResult(rows, reordered) {
		t.Error("same rows in another order, with numeric strings, did not match")
	}
	if sameResult(rows, [][]any{rows[0]}) || sameResult(rows, [][]any{{nil, "2025", 3}, {1, "y", 2.5}}) {
		t.Error("different rows matched")
	}
	if empty, err := parseRows([]byte("\n")); err != nil || empty != nil || !sameResult(empty, nil) {
		t.Errorf("empty output: %v, %v", empty, err)
	}
}

// TestPromptFiles checks that every template under prompts/ fills both
// placeholders, so a typo cannot send a model a prompt without the schema
// or the question.
func TestPromptFiles(t *testing.T) {
	files, err := filepath.Glob("prompts/*.txt")
	if err != nil || len(files) == 0 {
		t.Fatalf("no prompt files: %v", err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		p := nlq.Prompt(string(b), "CREATE TABLE t (a INTEGER);", "How many rows?")
		if strings.Contains(p, "{") || !strings.Contains(p, "CREATE TABLE t") || !strings.Contains(p, "How many rows?") {
			t.Errorf("%s: placeholders not filled:\n%s", f, p)
		}
	}
}

func TestPrefillAndSystemFlags(t *testing.T) {
	c := runConfig{variant: "nothink", system: "none", prefill: `<think>\n\n</think>\n\n` + "```sql\\n"}
	prefill, err := resolvePrefill(c)
	if err != nil {
		t.Fatal(err)
	}
	if prefill != "<think>\n\n</think>\n\n```sql\n" {
		t.Fatalf("prefill = %q", prefill)
	}
	if s := resolveSystem(c.system); s != "" {
		t.Fatalf("system none resolved to %q", s)
	}
	if s := resolveSystem(""); s != nlq.DefaultSystem {
		t.Fatalf("empty system resolved to %q", s)
	}
	p := nlq.ChatML(resolveSystem(c.system), "U", prefill)
	if !strings.HasPrefix(p, "<|im_start|>user\nU<|im_end|>\n<|im_start|>assistant\n<think>") {
		t.Fatalf("prompt without a system turn = %q", p)
	}
	if _, err := resolvePrefill(runConfig{variant: "think", prefill: `bad\q`}); err == nil {
		t.Fatal("a bad escape in -prefill did not fail")
	}
	if p, _ := resolvePrefill(runConfig{variant: "nothink"}); p != nlq.NoThinkPrefill {
		t.Fatalf("nothink without -prefill = %q", p)
	}
}

func spawnNilDB(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("opens a storage engine")
	}
	var q *query.Engine
	env := testutil.Spawn(t, nil, func(r *command.Registry, e *testutil.Env) error {
		cat, err := catalog.Open(e.Store)
		if err != nil {
			return err
		}
		q = query.New(e.Store, e.Cfg)
		cmddoc.Register(r, cat, docstore.New(e.Store, cat), q)
		analytics.Register(r, e.Server, e.Cfg, cat, q)
		return nil
	})
	t.Cleanup(q.Close)
	return env.Addr
}

func between(s, from, to string) string {
	i := strings.Index(s, from)
	if i < 0 {
		return ""
	}
	s = s[i+len(from):]
	if j := strings.Index(s, to); j >= 0 {
		return s[:j]
	}
	return s
}

func TestLoadAndRun(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 is not installed")
	}
	addr := spawnNilDB(t)
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "shop.db")
	if err := load(ctx, loadConfig{nildb: addr, db: "shop", sqlite: dbPath, seed: 7, customers: 300, orders: 1500}, io.Discard); err != nil {
		t.Fatal(err)
	}
	qs, err := readQuestions("")
	if err != nil {
		t.Fatal(err)
	}
	gold := map[string]string{}
	for _, q := range qs {
		gold[q.Question] = q.Gold
	}
	var (
		mu      sync.Mutex
		prompts []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tokenize" {
			// One token per whitespace-separated word keeps the counts predictable.
			var req struct {
				Content string `json:"content"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"tokens": make([]int, len(strings.Fields(req.Content)))})
			return
		}
		var req struct {
			Prompt string `json:"prompt"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		prompts = append(prompts, req.Prompt)
		mu.Unlock()
		q := between(req.Prompt, "Question:\n", "\n\nInstructions:")
		answer := gold[q]
		switch {
		case !strings.HasSuffix(req.Prompt, "```sql\n"):
			answer = "The question maps to one query.\n```sql\n" + answer + ";\n```"
		case q == qs[0].Question:
			answer = "I cannot answer that."
		case q == qs[1].Question:
			answer = "SELECT nope FROM customers\n```"
		case q == qs[2].Question:
			answer = "SELECT 1\n```"
		default:
			answer += "\n```"
		}
		json.NewEncoder(w).Encode(map[string]any{
			"content": answer,
			"timings": map[string]any{"prompt_n": 10, "prompt_ms": 5.0, "predicted_n": 20, "predicted_ms": 50.0},
		})
	}))
	defer srv.Close()

	for _, variant := range []string{"think", "nothink"} {
		rs, err := run(ctx, runConfig{nildb: addr, db: "shop", sqlite: dbPath, modelURL: srv.URL, variant: variant,
			maxTokens: 64, timeout: time.Minute}, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		counts := map[string]int{}
		for _, r := range rs {
			counts[r.Outcome]++
			if r.Outcome == "gold_error" {
				t.Errorf("%s: gold SQL fails on the sampled schema: %s", r.ID, r.Error)
			}
			if r.OutputTokens != 20 || r.DecodeMS != 50 {
				t.Errorf("%s: timings not recorded: %+v", r.ID, r)
			}
			// think answers open with "The question maps to one query." (6 words);
			// nothink answers start inside the SQL block, so they have no reasoning.
			wantReason := 0
			if variant == "think" {
				wantReason = 6
			}
			if r.ReasoningTokens != wantReason || r.AnswerTokens != 20-wantReason {
				t.Errorf("%s %s: reasoning %d, answer %d tokens; want %d and %d",
					variant, r.ID, r.ReasoningTokens, r.AnswerTokens, wantReason, 20-wantReason)
			}
			if r.Completion == "" {
				t.Errorf("%s %s: completion text not recorded", variant, r.ID)
			}
		}
		want := map[string]int{"correct": len(qs)}
		if variant == "nothink" {
			want = map[string]int{"correct": len(qs) - 3, "no_sql": 1, "sqlite_error": 1, "wrong_result": 1}
		}
		if fmt.Sprint(counts) != fmt.Sprint(want) {
			t.Errorf("%s outcomes = %v, want %v", variant, counts, want)
		}
	}

	// -stop-at-fence only adds stop strings and the "+stop" label; the fake
	// server ignores the strings, so the outcomes match the think run.
	rs, err := run(ctx, runConfig{nildb: addr, db: "shop", sqlite: dbPath, modelURL: srv.URL, variant: "think",
		maxTokens: 64, timeout: time.Minute, stopAtFence: true, limit: 5}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rs {
		if r.Variant != "think+stop" || r.Outcome != "correct" {
			t.Errorf("%s: variant %q, outcome %s", r.ID, r.Variant, r.Outcome)
		}
	}

	// -prompt-file, -system and -model-tag reach the prompt and the results.
	// The template keeps the "Question:" and "Instructions:" lines the fake
	// server reads the question from.
	tmpl := filepath.Join(t.TempDir(), "prompt.txt")
	if err := os.WriteFile(tmpl, []byte("TEMPLATE-MARK\n{db_details}\n\nQuestion:\n{question}\n\nInstructions:\nAnswer in SQL.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	prompts = nil
	mu.Unlock()
	rs, err = run(ctx, runConfig{nildb: addr, db: "shop", sqlite: dbPath, modelURL: srv.URL, variant: "nothink",
		maxTokens: 64, timeout: time.Minute, limit: 4, promptFile: tmpl, system: "SYS-X", modelTag: "m1"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rs[3:] {
		if r.Model != "m1" || r.Variant != "m1/nothink" || r.Outcome != "correct" {
			t.Errorf("%s: model %q, variant %q, outcome %s", r.ID, r.Model, r.Variant, r.Outcome)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(prompts) != 4 {
		t.Fatalf("server saw %d prompts, want 4", len(prompts))
	}
	for _, p := range prompts {
		if !strings.HasPrefix(p, "<|im_start|>system\nSYS-X<|im_end|>") || !strings.Contains(p, "TEMPLATE-MARK\nCREATE TABLE") {
			t.Fatalf("prompt does not use the custom system turn and template:\n%.300s", p)
		}
	}
}

func TestCanonNilDBValues(t *testing.T) {
	nildb := [][]any{{int64(5), 2.5, "2025", nil, 1234.56789012345}}
	sqlite := [][]any{{json.Number("5"), json.Number("2.50"), json.Number("2025"), nil, json.Number("1234.56789012")}}
	if !sameResult(nildb, sqlite) {
		t.Errorf("Row values %v do not match sqlite3's %v", nildb, sqlite)
	}
	if sameResult([][]any{{int64(5)}}, [][]any{{json.Number("6")}}) {
		t.Error("5 matched 6")
	}
}

type refusal struct {
	ID, Error, Reason string
}

func readRefusals(t *testing.T) map[string]refusal {
	t.Helper()
	b, err := os.ReadFile("testdata/refusals.json")
	if err != nil {
		t.Fatal(err)
	}
	var list []refusal
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatal(err)
	}
	m := map[string]refusal{}
	for _, r := range list {
		if r.Reason == "" {
			t.Errorf("%s: refusal without a reason", r.ID)
		}
		m[r.ID] = r
	}
	return m
}

// TestTranslateGold runs translate over the 60 questions on an in-process
// NilDB loaded by load's generator and compares every gold query with
// sqlite3 (design section 8.16). Each gold either matches or is listed in
// testdata/refusals.json with its reason and the translator's refusal
// text. The test needs sqlite3 3.46 or later.
func TestTranslateGold(t *testing.T) {
	bin := sqliteBin("")
	if ok, why := weekReady(bin); !ok {
		t.Skip(why)
	}
	addr := spawnNilDB(t)
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "shop.db")
	if err := load(ctx, loadConfig{nildb: addr, db: "shop", sqlite: dbPath, sqliteBin: bin, seed: 7, customers: 300, orders: 1500}, io.Discard); err != nil {
		t.Fatal(err)
	}
	refused := readRefusals(t)
	out := filepath.Join(t.TempDir(), "translate.jsonl")
	var log strings.Builder
	rs, err := translate(ctx, translateConfig{nildb: addr, db: "shop", sqlite: dbPath, sqliteBin: bin, out: out}, &log)
	if err != nil {
		t.Fatal(err)
	}
	if testing.Verbose() {
		t.Log(log.String())
	}
	correct := 0
	for _, r := range rs {
		want, listed := refused[r.ID]
		switch {
		case r.Outcome == "correct" && listed:
			t.Errorf("%s matches SQLite but testdata/refusals.json lists it", r.ID)
		case r.Outcome == "correct":
			correct++
		case !listed:
			t.Errorf("%s: %s %s\n  %s\n  %s", r.ID, r.Outcome, r.Error, r.SQL, r.Translation)
		case r.Outcome != "refused" || r.Error != want.Error:
			t.Errorf("%s: %s %q, refusals.json says refused %q", r.ID, r.Outcome, r.Error, want.Error)
		}
	}
	if len(rs) != 60 || correct != len(rs)-len(refused) {
		t.Errorf("%d of %d gold queries match; want every one but the %d refusals", correct, len(rs), len(refused))
	}
	if !strings.Contains(log.String(), fmt.Sprintf("translate: %d of 60 gold queries match SQLite", correct)) {
		t.Errorf("summary missing:\n%s", log.String())
	}
	if b, err := os.ReadFile(out); err != nil || strings.Count(string(b), "\n") != 60 {
		t.Errorf("results file: %v, %d lines", err, strings.Count(string(b), "\n"))
	}

	// run -exec nildb: a model that answers every question with the gold
	// SQL scores the same as translate.
	gold := map[string]string{}
	qs, err := readQuestions("")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range qs {
		gold[q.Question] = q.Gold
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tokenize" {
			json.NewEncoder(w).Encode(map[string]any{"tokens": []int{1}})
			return
		}
		var req struct {
			Prompt string `json:"prompt"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		q := between(req.Prompt, "Question:\n", "\n\nInstructions:")
		json.NewEncoder(w).Encode(map[string]any{"content": "```sql\n" + gold[q] + "\n```"})
	}))
	defer srv.Close()
	runs, err := run(ctx, runConfig{nildb: addr, db: "shop", sqlite: dbPath, sqliteBin: bin, modelURL: srv.URL,
		variant: "think", maxTokens: 64, timeout: time.Minute, exec: "nildb"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, r := range runs {
		counts[r.Outcome]++
		if r.Variant != "think+nildb" {
			t.Errorf("%s: variant %q", r.ID, r.Variant)
		}
		if _, listed := refused[r.ID]; r.Outcome == "correct" && (r.Translation == "" || listed) {
			t.Errorf("%s: correct with translation %q", r.ID, r.Translation)
		}
	}
	if want := map[string]int{"correct": correct, "refused": len(refused)}; fmt.Sprint(counts) != fmt.Sprint(want) {
		t.Errorf("run -exec nildb outcomes %v, want %v", counts, want)
	}
	if _, err := run(ctx, runConfig{nildb: addr, db: "shop", sqlite: dbPath, modelURL: srv.URL, variant: "think", exec: "duckdb"}, io.Discard); err == nil {
		t.Error("an unknown -exec was accepted")
	}
}
