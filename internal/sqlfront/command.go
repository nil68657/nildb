package sqlfront

import (
	"strconv"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Command returns the full argument vector, the command name first
// (design section 8.11). RouteOLTP gives DOC.FIND, DOC.COUNT or
// DOC.AGGREGATE; RouteAnalytic gives NIL.COUNT or NIL.AGGREGATE, a find
// becoming the equivalent pipeline. Documents and pipelines are relaxed
// Extended JSON.
func (t *Translation) Command(r Route) []string {
	switch {
	case t.Kind == KindCount && r == RouteAnalytic:
		return t.countArgs("NIL.COUNT")
	case t.Kind == KindCount:
		return t.countArgs("DOC.COUNT")
	case t.Kind == KindFind && r == RouteOLTP:
		return t.findArgs()
	case r == RouteAnalytic:
		return []string{"NIL.AGGREGATE", t.NS, arrayJSON(t.pipeline())}
	}
	return []string{"DOC.AGGREGATE", t.NS, arrayJSON(t.pipeline())}
}

// Explain is Command's dry run: the command with EXPLAIN, or NIL.EXPLAIN
// with a $match and $count pipeline for a count, which has no EXPLAIN
// option of its own.
func (t *Translation) Explain(r Route) []string {
	if t.Kind == KindCount {
		p := bson.A{bson.D{{Key: "$match", Value: t.Filter}}, bson.D{{Key: "$count", Value: "_1"}}}
		return []string{"NIL.EXPLAIN", t.NS, arrayJSON(marshalArray(p))}
	}
	return append(t.Command(r), "EXPLAIN")
}

func (t *Translation) countArgs(name string) []string {
	args := []string{name, t.NS}
	if len(t.Filter) > 5 {
		args = append(args, docJSON(t.Filter))
	}
	return args
}

func (t *Translation) findArgs() []string {
	args := []string{"DOC.FIND", t.NS, docJSON(t.Filter)}
	if t.Projection != nil {
		args = append(args, "PROJECT", docJSON(t.Projection))
	}
	if t.Sort != nil {
		args = append(args, "SORT", docJSON(t.Sort))
	}
	if t.Skip > 0 {
		args = append(args, "SKIP", strconv.FormatInt(t.Skip, 10))
	}
	if t.Limit > 0 {
		args = append(args, "LIMIT", strconv.FormatInt(t.Limit, 10))
	}
	return args
}

// pipeline is the aggregation pipeline of the translation; a find becomes
// $match, $sort, $skip, $limit and $project.
func (t *Translation) pipeline() bson.Raw {
	if t.Kind == KindAggregate {
		return t.Pipeline
	}
	stages := bson.A{bson.D{{Key: "$match", Value: t.Filter}}}
	if t.Sort != nil {
		stages = append(stages, bson.D{{Key: "$sort", Value: t.Sort}})
	}
	if t.Skip > 0 {
		stages = append(stages, bson.D{{Key: "$skip", Value: t.Skip}})
	}
	if t.Limit > 0 {
		stages = append(stages, bson.D{{Key: "$limit", Value: t.Limit}})
	}
	if t.Projection != nil {
		stages = append(stages, bson.D{{Key: "$project", Value: t.Projection}})
	}
	return marshalArray(stages)
}

func docJSON(d bson.Raw) string {
	if d == nil {
		return "{}"
	}
	b, err := bson.MarshalExtJSON(d, false, false)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// arrayJSON renders a BSON array as relaxed Extended JSON by marshalling
// it inside a one-field document and cutting the value out.
func arrayJSON(a bson.Raw) string {
	d := marshalDoc(bson.D{{Key: "a", Value: bson.RawValue{Type: bson.TypeArray, Value: a}}})
	b, err := bson.MarshalExtJSON(d, false, false)
	if err != nil {
		return "[]"
	}
	s := string(b)
	return s[len(`{"a":`) : len(s)-1]
}
