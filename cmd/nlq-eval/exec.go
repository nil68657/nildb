package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/sqlfront"
	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// routeFor picks the route the eval runs a translation on: DOC.FIND and
// DOC.COUNT on the OLTP route, aggregates on NIL.AGGREGATE, as design
// section 8.16 lists them.
func routeFor(tr *sqlfront.Translation) sqlfront.Route {
	if tr.Kind == sqlfront.KindAggregate {
		return sqlfront.RouteAnalytic
	}
	return sqlfront.RouteOLTP
}

// nildbRun is one statement translated and run on NilDB.
type nildbRun struct {
	tr      *sqlfront.Translation
	command string // the argument vector as one line
	rows    [][]any
	ms      float64
}

// runOnNilDB compiles sql against the sampled schema and runs it on
// NilDB. A *sqlfront.Error means the translator refused the statement;
// any other error came from NilDB.
func runOnNilDB(ctx context.Context, rdb *goredis.Client, schema *nlq.Schema, sql string) (*nildbRun, error) {
	tr, err := sqlfront.Compile(sql, schema, sqlfront.DefaultOptions())
	if err != nil {
		return nil, err
	}
	r := &nildbRun{tr: tr}
	args := tr.Command(routeFor(tr))
	r.command = strings.Join(args, " ")
	start := time.Now()
	r.rows, err = execTranslation(ctx, rdb, tr, args)
	r.ms = float64(time.Since(start).Microseconds()) / 1000
	return r, err
}

// execTranslation sends args, follows the cursor to the end, and turns
// the documents into SQLite-shaped rows with Translation.Row. A count
// reply is one row; an aggregate over empty input without GROUP BY gets
// the row SQLite would return (Translation.EmptyRow).
func execTranslation(ctx context.Context, rdb *goredis.Client, tr *sqlfront.Translation, args []string) ([][]any, error) {
	vals := make([]any, len(args))
	for i, a := range args {
		vals[i] = a
	}
	reply, err := rdb.Do(ctx, vals...).Result()
	if err != nil {
		return nil, err
	}
	if tr.Kind == sqlfront.KindCount {
		n, ok := reply.(int64)
		if !ok {
			return nil, fmt.Errorf("%s replied %v, not an integer", args[0], reply)
		}
		return [][]any{{n}}, nil
	}
	var rows [][]any
	for {
		arr, ok := reply.([]any)
		if !ok || len(arr) != 3 {
			return nil, fmt.Errorf("%s replied %v, not a cursor", args[0], reply)
		}
		docs, _ := arr[2].([]any)
		for _, d := range docs {
			s, ok := d.(string)
			if !ok {
				return nil, fmt.Errorf("%s returned a %T document", args[0], d)
			}
			var raw bson.Raw
			if err := bson.UnmarshalExtJSON([]byte(s), true, &raw); err != nil {
				return nil, fmt.Errorf("reading a result document: %w", err)
			}
			rows = append(rows, tr.Row(raw))
		}
		id, _ := arr[0].(int64)
		if id == 0 {
			break
		}
		if reply, err = rdb.Do(ctx, "DOC.CURSOR", "READ", id).Result(); err != nil {
			return nil, err
		}
	}
	if len(rows) == 0 && tr.EmptyRow != nil {
		rows = [][]any{tr.EmptyRow}
	}
	return rows, nil
}

// warningLines lists a translation's warnings as "code: message", for the
// results file.
func warningLines(tr *sqlfront.Translation) []string {
	var out []string
	for _, w := range tr.Warnings {
		out = append(out, w.Code+": "+w.Msg)
	}
	return out
}
