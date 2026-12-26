package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/sqlfront"
	goredis "github.com/redis/go-redis/v9"
)

// The translate mode tests the SQL translator before any model run (doc
// 10 section 8, design section 8.16): every gold query goes through
// sqlfront.Compile, runs on NilDB and is compared with the same query on
// the SQLite copy. A mismatch is a translator bug, never a model's.

type translateConfig struct {
	nildb, db, sqlite, sqliteBin, questions, out string
}

func cmdTranslate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("translate", flag.ExitOnError)
	var c translateConfig
	fs.StringVar(&c.nildb, "nildb", "127.0.0.1:6380", "NilDB address")
	fs.StringVar(&c.db, "db", "shop", "database load filled")
	fs.StringVar(&c.sqlite, "sqlite", "tmp/nlq/shop.db", "SQLite copy written by load")
	fs.StringVar(&c.sqliteBin, "sqlite-bin", "", "sqlite3 binary; "+homebrewSQLite+" when present, else sqlite3 on PATH")
	fs.StringVar(&c.questions, "questions", "", "questions file, one JSON object per line; the built-in set when empty")
	fs.StringVar(&c.out, "out", "", "file for one JSON result per question")
	fs.Parse(args)
	_, err := translate(ctx, c, os.Stdout)
	return err
}

// translateResult is one gold query's outcome: correct, wrong_result,
// refused, nildb_error or gold_error.
type translateResult struct {
	ID          string   `json:"id"`
	Tags        []string `json:"tags"`
	Outcome     string   `json:"outcome"`
	SQL         string   `json:"sql"`
	Translation string   `json:"translation,omitempty"`
	Warnings    []string `json:"warnings,omitempty"`
	Error       string   `json:"error,omitempty"`
	NilDBMS     float64  `json:"nildb_ms"`
}

func translate(ctx context.Context, c translateConfig, w io.Writer) ([]translateResult, error) {
	qs, err := readQuestions(c.questions)
	if err != nil {
		return nil, err
	}
	bin := sqliteBin(c.sqliteBin)
	weekOK, weekWhy := weekReady(bin)
	rdb := goredis.NewClient(&goredis.Options{Addr: c.nildb, Protocol: 2})
	defer rdb.Close()
	schema, err := nlq.Sample(ctx, doer(rdb), c.db, nlq.SampleOptions{Distinct: true})
	if err != nil {
		return nil, err
	}
	enc, closeOut, err := resultWriter(c.out)
	if err != nil {
		return nil, err
	}
	defer closeOut()
	var results []translateResult
	counts := map[string]int{}
	for _, q := range qs {
		r := translateOne(ctx, rdb, schema, bin, c.sqlite, q, weekOK, weekWhy)
		results = append(results, r)
		counts[r.Outcome]++
		if err := enc.Encode(r); err != nil {
			return nil, err
		}
		fmt.Fprintf(w, "%-4s %-13s %7.1f ms  %s\n", q.ID, r.Outcome, r.NilDBMS, q.Gold)
		if r.Error != "" {
			fmt.Fprintf(w, "     %s\n", r.Error)
		}
	}
	fmt.Fprintf(w, "\ntranslate: %d of %d gold queries match SQLite\noutcomes:", counts["correct"], len(qs))
	for _, o := range sortedKeys(counts) {
		fmt.Fprintf(w, " %s %d", o, counts[o])
	}
	fmt.Fprintln(w)
	return results, nil
}

func translateOne(ctx context.Context, rdb *goredis.Client, schema *nlq.Schema, bin, path string, q question, weekOK bool, weekWhy string) translateResult {
	r := translateResult{ID: q.ID, Tags: q.Tags, SQL: q.Gold}
	if hasTag(q.Tags, "week") && !weekOK {
		r.Outcome, r.Error = "gold_error", weekWhy
		return r
	}
	gold, err := sqliteQuery(ctx, bin, path, q.Gold)
	if err != nil {
		r.Outcome, r.Error = "gold_error", err.Error()
		return r
	}
	run, err := runOnNilDB(ctx, rdb, schema, q.Gold)
	r.Outcome, r.Error = judge(run, err, gold)
	if run != nil {
		r.Translation, r.Warnings, r.NilDBMS = run.command, warningLines(run.tr), run.ms
	}
	return r
}

// judge turns a NilDB run into an outcome against the gold rows.
func judge(run *nildbRun, err error, gold [][]any) (outcome, msg string) {
	var refusal *sqlfront.Error
	switch {
	case errors.As(err, &refusal):
		return "refused", err.Error()
	case err != nil:
		return "nildb_error", err.Error()
	case sameResult(run.rows, gold):
		return "correct", ""
	}
	return "wrong_result", ""
}

// resultWriter opens the -out file, or discards results when it is empty.
func resultWriter(path string) (*json.Encoder, func(), error) {
	if path == "" {
		return json.NewEncoder(io.Discard), func() {}, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, nil, err
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, nil, err
	}
	return json.NewEncoder(f), func() { f.Close() }, nil
}
