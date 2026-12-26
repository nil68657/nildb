package nlq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/nil68657/nildb/internal/doc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Doer sends one command and returns its reply as go-redis decodes it:
// strings, int64s, nils, []any and, over RESP3, map[any]any.
type Doer func(ctx context.Context, args ...any) (any, error)

// SampleOptions bounds sampling.
type SampleOptions struct {
	PerEnd   int  // documents read from each end of the _id order; 100 when 0
	Distinct bool // replace short value lists with NIL.DISTINCT's complete list
}

// Sample reads the collections of db (every namespace when db is ""),
// samples each from both ends of the _id order and infers the relational
// view. NilDB has no $sample, so documents in the middle of the _id range
// go unseen. A time-series collection, whose rows have no _id, is sampled
// in scan order and over its most recent window instead. Each collection's
// aliases come from DOC.ALIAS LIST and rename the columns they apply to.
func Sample(ctx context.Context, do Doer, db string, opt SampleOptions) (*Schema, error) {
	if opt.PerEnd <= 0 {
		opt.PerEnd = 100
	}
	args := []any{"DOC.COLLECTIONS"}
	if db != "" {
		args = append(args, db)
	}
	r, err := do(ctx, args...)
	if err != nil {
		return nil, fmt.Errorf("DOC.COLLECTIONS: %w", err)
	}
	nss, err := strs(r)
	if err != nil {
		return nil, fmt.Errorf("DOC.COLLECTIONS: %w", err)
	}
	colls := make([]Collection, 0, len(nss))
	for _, ns := range nss {
		c, err := sampleCollection(ctx, do, ns, opt.PerEnd)
		if err != nil {
			return nil, err
		}
		colls = append(colls, c)
	}
	s := Infer(db, colls)
	if opt.Distinct {
		s.fillValues(ctx, do)
	}
	return s, nil
}

func sampleCollection(ctx context.Context, do Doer, ns string, perEnd int) (Collection, error) {
	c := Collection{NS: ns}
	r, err := do(ctx, "DOC.STATS", ns)
	if err != nil {
		return c, fmt.Errorf("DOC.STATS %s: %w", ns, err)
	}
	st, err := fields(r)
	if err != nil {
		return c, fmt.Errorf("DOC.STATS %s: %w", ns, err)
	}
	c.Count = toInt(st["count"])
	if r, err = do(ctx, "DOC.INDEXES", ns); err != nil {
		return c, fmt.Errorf("DOC.INDEXES %s: %w", ns, err)
	}
	ixs, _ := r.([]any)
	for _, ix := range ixs {
		m, err := fields(ix)
		if err != nil {
			continue
		}
		key, _ := m["key"].(string)
		if p := firstKey(key); p != "" && p != "_id" {
			c.Indexed = append(c.Indexed, p)
		}
	}
	// A server from before aliases has no DOC.ALIAS, which means no
	// aliases (server-aliases.md 8.1).
	switch r, err = do(ctx, "DOC.ALIAS", "LIST", ns); {
	case err == nil:
		if c.Aliases, err = aliasList(r); err != nil {
			return c, fmt.Errorf("DOC.ALIAS LIST %s: %w", ns, err)
		}
	case !unknownCommand(err):
		return c, fmt.Errorf("DOC.ALIAS LIST %s: %w", ns, err)
	}
	n := strconv.Itoa(perEnd)
	reads := [][]any{
		{"DOC.FIND", ns, "{}", "SORT", `{"_id": 1}`, "LIMIT", "-" + n, "BATCH", n},
		{"DOC.FIND", ns, "{}", "SORT", `{"_id": -1}`, "LIMIT", "-" + n, "BATCH", n},
	}
	// key names a row for dropping the second read's repeats: its _id.
	key := func(d bson.Raw) string {
		id := d.Lookup("_id")
		return string(rune(id.Type)) + string(id.Value)
	}
	if ts, ok := st["timeseries"]; ok && ts != nil {
		recent, err := recentFilter(ts)
		if err != nil {
			return c, fmt.Errorf("DOC.STATS %s: %w", ns, err)
		}
		reads = [][]any{
			{"DOC.FIND", ns, "{}", "LIMIT", "-" + n, "BATCH", n},
			{"DOC.FIND", ns, recent, "LIMIT", "-" + n, "BATCH", n},
		}
		// Rows of a time-series collection have no _id (they keep one
		// only when the client sent it), so a repeat is the same bytes.
		key = func(d bson.Raw) string { return string(d) }
	}
	seen := map[string]bool{}
	for _, args := range reads {
		r, err := do(ctx, args...)
		if err != nil {
			return c, fmt.Errorf("DOC.FIND %s: %w", ns, err)
		}
		rows, err := firstBatch(r)
		if err != nil {
			return c, fmt.Errorf("DOC.FIND %s: %w", ns, err)
		}
		for _, row := range rows {
			d, err := doc.ParseEJSON([]byte(row))
			if err != nil {
				return c, fmt.Errorf("DOC.FIND %s: %w", ns, err)
			}
			if k := key(d); !seen[k] {
				seen[k] = true
				c.Docs = append(c.Docs, d)
			}
		}
	}
	return c, nil
}

// recentFilter builds the second read of a time-series collection from
// DOC.STATS's timeseries sub-document: rows no more than one bucket span
// older than the watermark, the newest time the collection ingested.
func recentFilter(ts any) (string, error) {
	m, err := fields(ts)
	if err != nil {
		return "", fmt.Errorf("timeseries: %w", err)
	}
	tf, _ := m["timeField"].(string)
	if tf == "" {
		return "", errors.New("timeseries: no timeField")
	}
	name, err := json.Marshal(tf)
	if err != nil {
		return "", err
	}
	from := toInt(m["watermark"]) - toInt(m["bucketSpanSeconds"])*1000
	return fmt.Sprintf(`{%s: {"$gte": {"$date": {"$numberLong": "%d"}}}}`, name, from), nil
}

// fillValues asks NIL.DISTINCT for the complete value list of every
// collection column whose sample held a short list of strings. A column
// whose complete list is long loses its list and keeps its examples. A
// failed call, or a list with non-string values, keeps the sample's list.
func (s *Schema) fillValues(ctx context.Context, do Doer) {
	for _, t := range s.Tables {
		if t.Parent != nil {
			continue
		}
		for _, c := range t.Columns {
			if len(c.Values) == 0 {
				continue
			}
			r, err := do(ctx, "NIL.DISTINCT", t.NS, c.Path, "{}", "TIMEOUT", "2000", "MAXMEM", "1048576")
			if err != nil {
				continue
			}
			vals, err := strs(r)
			if err != nil {
				continue
			}
			list := make([]string, 0, len(vals))
			for _, v := range vals {
				var str string
				if json.Unmarshal([]byte(v), &str) != nil {
					list = nil
					break
				}
				list = append(list, quote(str))
			}
			switch {
			case list == nil:
			case len(list) > maxValueList:
				c.Values = nil
			default:
				sort.Strings(list)
				c.Values = list
			}
		}
	}
}

// aliasList reads a DOC.ALIAS LIST reply, a RESP2 array of name and path
// pairs or a RESP3 map, and sorts it by folded name, so the DDL is the same
// over both protocols and whatever order the aliases were added in.
func aliasList(r any) ([]Alias, error) {
	m, err := fields(r)
	if err != nil || len(m) == 0 {
		return nil, err
	}
	out := make([]Alias, 0, len(m))
	for name, p := range m {
		path, ok := p.(string)
		if !ok {
			return nil, fmt.Errorf("alias %s: unexpected path %T", name, p)
		}
		out = append(out, Alias{Name: name, Path: path})
	}
	sortAliases(out)
	return out, nil
}

// unknownCommand reports the registry's refusal of a command the server
// does not have: "ERR unknown command '<name>', with args beginning with:".
func unknownCommand(err error) bool {
	return strings.Contains(err.Error(), "ERR unknown command ")
}

func firstKey(ejson string) string {
	d, err := doc.ParseEJSON([]byte(ejson))
	if err != nil {
		return ""
	}
	elems, err := d.Elements()
	if err != nil || len(elems) == 0 {
		return ""
	}
	return elems[0].Key()
}

func strs(r any) ([]string, error) {
	arr, ok := r.([]any)
	if !ok {
		return nil, fmt.Errorf("unexpected reply %T", r)
	}
	out := make([]string, 0, len(arr))
	for _, x := range arr {
		s, ok := x.(string)
		if !ok {
			return nil, fmt.Errorf("unexpected element %T", x)
		}
		out = append(out, s)
	}
	return out, nil
}

// fields turns a RESP2 key-value array, or a RESP3 map, into a Go map.
func fields(r any) (map[string]any, error) {
	switch x := r.(type) {
	case map[any]any:
		m := make(map[string]any, len(x))
		for k, v := range x {
			m[fmt.Sprint(k)] = v
		}
		return m, nil
	case []any:
		if len(x)%2 != 0 {
			return nil, errors.New("odd-length map reply")
		}
		m := make(map[string]any, len(x)/2)
		for i := 0; i < len(x); i += 2 {
			m[fmt.Sprint(x[i])] = x[i+1]
		}
		return m, nil
	}
	return nil, fmt.Errorf("unexpected reply %T", r)
}

// firstBatch returns the documents of a DOC.FIND reply: [id, ns, rows]
// over RESP2 and {cursor: {id, ns, firstBatch}} over RESP3.
func firstBatch(r any) ([]string, error) {
	if m, ok := r.(map[any]any); ok {
		cur, err := fields(m["cursor"])
		if err != nil {
			return nil, err
		}
		return strs(cur["firstBatch"])
	}
	arr, ok := r.([]any)
	if !ok || len(arr) != 3 {
		return nil, fmt.Errorf("unexpected reply %T", r)
	}
	return strs(arr[2])
}

func toInt(x any) int64 {
	switch v := x.(type) {
	case int64:
		return v
	case string:
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	}
	return 0
}
