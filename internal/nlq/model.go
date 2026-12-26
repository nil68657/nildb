package nlq

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// OmniSQLPrompt is the input template published with OmniSQL
// (github.com/RUCKBReasoning/OmniSQL, Apache-2.0). Arctic-Text2SQL-R1 was
// trained on a modified version that Snowflake has not published.
//
//go:embed prompt_omnisql.txt
var OmniSQLPrompt string

// DefaultSystem is the system turn Qwen2.5's chat template supplies when a
// conversation has none. Arctic-Text2SQL-R1-7B is a Qwen2.5-Coder
// fine-tune.
const DefaultSystem = "You are Qwen, created by Alibaba Cloud. You are a helpful assistant."

// NoThinkPrefill opens the assistant turn inside the SQL code block, so
// the model writes the query without reasoning first.
const NoThinkPrefill = "```sql\n"

// Prompt fills template's {db_details} with the DDL and {question} with
// the question.
func Prompt(template, ddl, question string) string {
	r := strings.NewReplacer("{db_details}", strings.TrimRight(ddl, "\n"), "{question}", question)
	return r.Replace(strings.TrimRight(template, "\n"))
}

// ChatML wraps user in Qwen's chat format and opens the assistant turn with
// prefill, which may be empty. An empty system leaves the system turn out,
// as Qwen3's template does when a conversation has none; Qwen2.5 models
// should get DefaultSystem instead.
func ChatML(system, user, prefill string) string {
	var head string
	if system != "" {
		head = "<|im_start|>system\n" + system + "<|im_end|>\n"
	}
	return head + "<|im_start|>user\n" + user + "<|im_end|>\n<|im_start|>assistant\n" + prefill
}

// FenceStop returns stop strings that end generation at the code fence
// closing the SQL block, so the model does not go on to explain its query.
// With a prefill the answer starts inside the block and the first fence
// closes it. Without one the model writes its reasoning, opens the block
// with "```sql" and closes it with a fence on its own line; "\n```\n"
// matches only the closing one. llama-server leaves the stop string out
// of the reply, which ExtractSQL accepts as a block that was cut off.
func FenceStop(prefill string) []string {
	if prefill != "" {
		return []string{"\n```"}
	}
	return []string{"\n```\n"}
}

// Client calls a llama.cpp server's /completion endpoint.
type Client struct {
	URL       string   // for example http://127.0.0.1:8081
	MaxTokens int      // 1024 when 0
	Stop      []string // stop strings added to the end-of-turn tokens
	HTTP      *http.Client
}

// Completion is one answer and the server's own timings. Fields the
// server does not report stay zero; WallMS is always measured.
type Completion struct {
	Text         string
	PromptTokens int // prompt tokens evaluated, cached ones excluded
	CachedTokens int
	OutputTokens int
	PromptMS     float64
	DecodeMS     float64
	WallMS       float64
}

// Complete generates at temperature 0 until the end of the assistant turn
// or MaxTokens, asking the server to reuse its cache of the prompt prefix
// shared with earlier requests.
func (c *Client) Complete(ctx context.Context, prompt string) (Completion, error) {
	maxTokens := c.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 1024
	}
	body, err := json.Marshal(map[string]any{
		"prompt":       prompt,
		"n_predict":    maxTokens,
		"temperature":  0,
		"cache_prompt": true,
		"stop":         append([]string{"<|im_end|>", "<|endoftext|>"}, c.Stop...),
	})
	if err != nil {
		return Completion{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+"/completion", bytes.NewReader(body))
	if err != nil {
		return Completion{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	start := time.Now()
	resp, err := hc.Do(req)
	if err != nil {
		return Completion{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return Completion{}, fmt.Errorf("model server: %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	var out struct {
		Content         string `json:"content"`
		TokensPredicted int    `json:"tokens_predicted"`
		TokensCached    int    `json:"tokens_cached"`
		Timings         struct {
			PromptN     int     `json:"prompt_n"`
			PromptMS    float64 `json:"prompt_ms"`
			PredictedN  int     `json:"predicted_n"`
			PredictedMS float64 `json:"predicted_ms"`
		} `json:"timings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return Completion{}, fmt.Errorf("model server reply: %w", err)
	}
	comp := Completion{
		Text:         out.Content,
		PromptTokens: out.Timings.PromptN,
		CachedTokens: out.TokensCached,
		OutputTokens: out.Timings.PredictedN,
		PromptMS:     out.Timings.PromptMS,
		DecodeMS:     out.Timings.PredictedMS,
		WallMS:       float64(time.Since(start).Microseconds()) / 1000,
	}
	if comp.OutputTokens == 0 {
		comp.OutputTokens = out.TokensPredicted
	}
	return comp, nil
}

// CountTokens returns how many tokens the server's tokenizer makes of
// text, without the BOS or other special tokens, through llama-server's
// /tokenize endpoint.
func (c *Client) CountTokens(ctx context.Context, text string) (int, error) {
	if text == "" {
		return 0, nil
	}
	body, err := json.Marshal(map[string]any{"content": text, "add_special": false})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+"/tokenize", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return 0, fmt.Errorf("model server tokenize: %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	var out struct {
		Tokens []json.RawMessage `json:"tokens"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, fmt.Errorf("model server tokenize reply: %w", err)
	}
	if out.Tokens == nil {
		return 0, fmt.Errorf("model server tokenize reply has no tokens field")
	}
	return len(out.Tokens), nil
}

// ExtractSQL returns the first statement in the last fenced code block of
// text, or after the last fence when the block was cut off. Lines that
// hold only a comment are dropped. ok is false when there is no code
// block or it holds no statement.
func ExtractSQL(text string) (sql string, ok bool) {
	const fence = "```"
	var at []int
	for i := 0; ; {
		j := strings.Index(text[i:], fence)
		if j < 0 {
			break
		}
		at = append(at, i+j)
		i += j + len(fence)
	}
	if len(at) == 0 {
		// Direct-SQL models such as XiYanSQL answer with the bare statement
		// when the prompt itself opens the code block. Accept that only when
		// the reply is a query, so prose is never taken for SQL.
		t := strings.TrimSpace(text)
		word := t
		if i := strings.IndexFunc(t, func(r rune) bool { return r == '(' || r == ' ' || r == '\n' || r == '\t' }); i >= 0 {
			word = t[:i]
		}
		if w := strings.ToUpper(word); w == "SELECT" || w == "WITH" {
			sql = strings.TrimSpace(firstStatement(t))
			return sql, sql != ""
		}
		return "", false
	}
	var body string
	if n := len(at); n%2 == 0 {
		body = text[at[n-2]+len(fence) : at[n-1]]
	} else {
		body = text[at[n-1]+len(fence):]
	}
	if nl := strings.IndexByte(body, '\n'); nl >= 0 && languageTag(body[:nl]) {
		body = body[nl+1:]
	}
	var kept []string
	for _, l := range strings.Split(body, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(l), "--") {
			kept = append(kept, l)
		}
	}
	sql = strings.TrimSpace(firstStatement(strings.Join(kept, "\n")))
	return sql, sql != ""
}

func languageTag(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "sql", "sqlite":
		return true
	}
	return false
}

// firstStatement cuts s at the first semicolon outside quotes.
func firstStatement(s string) string {
	var q rune
	for i, r := range s {
		switch {
		case q != 0:
			if r == q {
				q = 0
			}
		case r == '\'' || r == '"' || r == '`':
			q = r
		case r == ';':
			return s[:i]
		}
	}
	return s
}
