package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/sqlfront"
)

// W5 aliasing (design section 10.3): sqlfront's bind cost per identifier
// over the 60 gold queries of cmd/nlq-eval, the translation outcome of
// each, and the planner cost constants of internal/query/cost.go measured
// again on the running engine.

type aliasConfig struct {
	addr      string
	questions string
	db        string
	reps      int
	run       bool
	cost      bool
	costDocs  int
	costNS    string
	timeout   time.Duration
}

func addAliasFlags(fs *flag.FlagSet, c *aliasConfig) {
	fs.StringVar(&c.addr, "addr", "127.0.0.1:6380", "NilDB address holding the shop data of nlq-eval load")
	fs.StringVar(&c.questions, "questions", "cmd/nlq-eval/questions.jsonl", "gold queries, one JSON object per line")
	fs.StringVar(&c.db, "db", "shop", "database nlq-eval load filled")
	fs.IntVar(&c.reps, "reps", 2000, "Bind calls timed per query")
	fs.BoolVar(&c.run, "run", true, "run every translation on NilDB")
	fs.BoolVar(&c.cost, "cost", true, "measure the planner cost constants")
	fs.IntVar(&c.costDocs, "cost-docs", 200000, "documents of the cost collection; L1 used 200,000")
	fs.StringVar(&c.costNS, "cost-ns", "tsbench.cost", "ordinary collection the cost measurement creates; dropped first")
	fs.DurationVar(&c.timeout, "timeout", 5*time.Minute, "read timeout of one command")
}

// costResult is one constant of internal/query/cost.go measured again.
type costResult struct {
	Name     string
	Current  int     // the value in cost.go
	Measured float64 // nanoseconds per document or index entry
	Plan     string  // what EXPLAIN reported
	Read     int64   // documents or entries the plan reads
	MS       float64 // median run time
	Err      string
}

// aliasResult is the W5 run.
type aliasResult struct {
	Queries, Identifiers int
	BindNSPerIdent       float64
	Translated, Refused  int
	Refusals             map[string]int
	Ran, RunErrors       int
	FirstRunErr          string
	Cost                 []costResult
}

func cmdAlias(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("alias", flag.ExitOnError)
	var c aliasConfig
	addAliasFlags(fs, &c)
	fs.Parse(args)
	r, err := runAlias(ctx, c, w)
	if r != nil {
		fmt.Fprint(w, renderAlias(r))
	}
	return err
}

type goldQuery struct {
	ID   string   `json:"id"`
	Gold string   `json:"gold"`
	Tags []string `json:"tags"`
}

func readGold(path string) ([]goldQuery, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%w (run from the repository root or pass -questions)", err)
	}
	defer f.Close()
	var qs []goldQuery
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var q goldQuery
		if err := json.Unmarshal([]byte(line), &q); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		qs = append(qs, q)
	}
	return qs, sc.Err()
}

// countIdents counts the names Bind resolves: tables and their aliases,
// column references (two for t.c), result aliases, stars, and the names
// in ORDER BY, GROUP BY, WHERE, HAVING and join conditions.
func countIdents(sel *sqlfront.Select) int {
	n := 0
	var expr func(e sqlfront.Expr)
	expr = func(e sqlfront.Expr) {
		switch x := e.(type) {
		case *sqlfront.Column:
			n++
			if x.Table != nil {
				n++
			}
		case *sqlfront.Unary:
			expr(x.X)
		case *sqlfront.Binary:
			expr(x.X)
			expr(x.Y)
		case *sqlfront.In:
			expr(x.X)
			for _, y := range x.List {
				expr(y)
			}
		case *sqlfront.Between:
			expr(x.X)
			expr(x.Lo)
			expr(x.Hi)
		case *sqlfront.Like:
			expr(x.X)
			expr(x.Pattern)
			if x.Escape != nil {
				expr(x.Escape)
			}
		case *sqlfront.IsNull:
			expr(x.X)
		case *sqlfront.Call:
			for _, y := range x.Args {
				expr(y)
			}
		case *sqlfront.Case:
			if x.Base != nil {
				expr(x.Base)
			}
			for _, wh := range x.Whens {
				expr(wh.Cond)
				expr(wh.Then)
			}
			if x.Else != nil {
				expr(x.Else)
			}
		case *sqlfront.Cast:
			expr(x.X)
		case *sqlfront.Paren:
			expr(x.X)
		}
	}
	if sel.From != nil {
		n++
		if sel.From.Alias != nil {
			n++
		}
		for _, j := range sel.From.Joins {
			n++
			if j.Alias != nil {
				n++
			}
			expr(j.On)
		}
	}
	for _, r := range sel.Results {
		if r.Star {
			n++
			continue
		}
		expr(r.Expr)
		if r.Alias != nil {
			n++
		}
	}
	for _, e := range []sqlfront.Expr{sel.Where, sel.Having} {
		if e != nil {
			expr(e)
		}
	}
	for _, e := range sel.GroupBy {
		expr(e)
	}
	for _, o := range sel.OrderBy {
		expr(o.Expr)
	}
	return n
}

// bindCost times Bind over every query that parses, reps times each, and
// returns nanoseconds per identifier.
func bindCost(qs []goldQuery, s *nlq.Schema, reps int) (perIdent float64, queries, idents int) {
	var total time.Duration
	for _, q := range qs {
		sel, err := sqlfront.Parse(q.Gold)
		if err != nil {
			continue
		}
		k := countIdents(sel)
		if k == 0 {
			continue
		}
		queries++
		idents += k
		for i := 0; i < reps; i++ {
			sel, _ := sqlfront.Parse(q.Gold)
			t0 := time.Now()
			sqlfront.Bind(sel, s, sqlfront.DefaultOptions())
			total += time.Since(t0)
		}
	}
	if idents == 0 || reps == 0 {
		return 0, queries, idents
	}
	return float64(total) / float64(reps) / float64(idents), queries, idents
}

func runAlias(ctx context.Context, cfg aliasConfig, w io.Writer) (*aliasResult, error) {
	qs, err := readGold(cfg.questions)
	if err != nil {
		return nil, err
	}
	c := dial(cfg.addr, 0, 4, cfg.timeout, nil)
	defer c.close()
	schema, err := nlq.Sample(ctx, c.doer(), cfg.db, nlq.SampleOptions{Distinct: true})
	if err != nil {
		return nil, fmt.Errorf("sampling %s: %w", cfg.db, err)
	}
	if len(schema.Tables) == 0 {
		return nil, fmt.Errorf("database %s has no collections; fill it with make nlq-eval-load", cfg.db)
	}
	res := &aliasResult{Refusals: map[string]int{}}
	res.BindNSPerIdent, res.Queries, res.Identifiers = bindCost(qs, schema, cfg.reps)
	for _, q := range qs {
		tr, err := sqlfront.Compile(q.Gold, schema, sqlfront.DefaultOptions())
		var refusal *sqlfront.Error
		switch {
		case errors.As(err, &refusal):
			res.Refused++
			res.Refusals[refusal.Msg]++
			continue
		case err != nil:
			return res, fmt.Errorf("%s: %w", q.ID, err)
		}
		res.Translated++
		if !cfg.run {
			continue
		}
		res.Ran++
		args := tr.Command(sqlRoute(tr))
		if tr.Kind == sqlfront.KindCount {
			_, err = c.doStrings(ctx, args)
		} else {
			_, err = cursorDocs(ctx, c, args)
		}
		if err != nil {
			res.RunErrors++
			if res.FirstRunErr == "" {
				res.FirstRunErr = q.ID + ": " + err.Error()
			}
		}
	}
	fmt.Fprintf(w, "tsbench alias: %d queries, %.1f ns per identifier, %d translated, %d refused\n",
		res.Queries, res.BindNSPerIdent, res.Translated, res.Refused)
	if cfg.cost {
		res.Cost, err = measureCost(ctx, c, cfg)
	}
	return res, err
}

// measureCost re-measures the three constants of internal/query/cost.go
// the way L1 measured them: a rowscan that matches nothing, an index read
// that fetches every matched document and keeps none, and an index-only
// count, over a flushed collection whose index matches half the documents.
// All three run on the OLTP read path (DOC.AGGREGATE and DOC.FIND). A
// NIL.* rowscan reads at IO_LOW through the RocksDB rate limiter, so it
// measures the limiter rather than the scan: on 2026-10-20 the same
// rowscan took 2,356 ms there during a run and 52 ms through DOC.AGGREGATE.
func measureCost(ctx context.Context, c *client, cfg aliasConfig) ([]costResult, error) {
	ns := cfg.costNS
	if _, err := c.do(ctx, "DOC.DROP", ns); err != nil {
		return nil, fmt.Errorf("DOC.DROP %s: %w", ns, err)
	}
	pad := strings.Repeat("x", 96)
	for i := 0; i < cfg.costDocs; i += 1000 {
		args := []any{"DOC.INSERT", ns}
		for j := i; j < min(i+1000, cfg.costDocs); j++ {
			args = append(args, `{"_id":`+strconv.Itoa(j)+`,"k":`+strconv.Itoa(j%2)+`,"v":`+strconv.Itoa(j)+`,"pad":"`+pad+`"}`)
		}
		if _, err := c.do(ctx, args...); err != nil {
			return nil, fmt.Errorf("DOC.INSERT %s: %w", ns, err)
		}
	}
	if _, err := c.do(ctx, "DOC.CREATEINDEX", ns, `{"k": 1}`); err != nil {
		return nil, fmt.Errorf("DOC.CREATEINDEX %s: %w", ns, err)
	}
	c.do(ctx, "ROCKS.FLUSH")
	half := int64(cfg.costDocs / 2)
	cases := []struct {
		name    string
		current int
		read    int64
		run     []string
		explain []string
	}{
		{"costRowscanNS", 256, int64(cfg.costDocs),
			[]string{"DOC.AGGREGATE", ns, `[{"$match":{"pad":"none"}},{"$count":"n"}]`},
			[]string{"DOC.AGGREGATE", ns, `[{"$match":{"pad":"none"}},{"$count":"n"}]`, "EXPLAIN"}},
		{"costIndexFetchNS", 1090, half,
			[]string{"DOC.FIND", ns, `{"k":0,"pad":"none"}`, "HINT", `{"k":1}`},
			[]string{"DOC.FIND", ns, `{"k":0,"pad":"none"}`, "HINT", `{"k":1}`, "EXPLAIN"}},
		{"costCoveredNS", 283, half,
			[]string{"DOC.AGGREGATE", ns, `[{"$match":{"k":0}},{"$count":"n"}]`},
			[]string{"DOC.AGGREGATE", ns, `[{"$match":{"k":0}},{"$count":"n"}]`, "EXPLAIN"}},
	}
	var out []costResult
	for _, k := range cases {
		r := costResult{Name: k.name, Current: k.current, Read: k.read}
		if v, err := c.doStrings(ctx, k.explain); err == nil {
			m := fields(v)
			r.Plan = fmt.Sprint(m["plan"])
			if ex, ok := m["executor"]; ok {
				r.Plan += " (" + fmt.Sprint(ex) + ")"
			}
		}
		run := func() error { _, err := cursorDocs(ctx, c, k.run); return err }
		if err := run(); err != nil { // warm-up
			r.Err = err.Error()
			out = append(out, r)
			continue
		}
		ms, err := median(5, run)
		if err != nil {
			r.Err = err.Error()
		}
		r.MS = ms
		r.Measured = ms * 1e6 / float64(k.read)
		out = append(out, r)
	}
	return out, nil
}
