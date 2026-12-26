package query

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/nil68657/nildb/internal/datefn"
	"github.com/nil68657/nildb/internal/doc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// strftimeExpr is $strftime, a NilDB expression that answers what
// SQLite's strftime(format, date, modifiers...) answers (design section
// 6.3): {format, date, modifiers = [], as = "text"}.
//
// date is a BSON date (or Timestamp or ObjectId), a string in SQLite's
// time-value forms (including 'now', the plan's $$NOW), or a number read
// as a Julian day unless the first modifier is 'unixepoch' or 'auto'.
// Anything SQLite would answer with NULL gives null: an unparsable date, a
// malformed modifier, an unknown substitution, a year outside 0000-9999,
// a null or non-string modifier. 'localtime' and 'utc' fail, because they
// follow the server's zone. as is "text", "int" (SQLite's CAST(... AS
// INTEGER), for unixepoch()) or "real" (CAST(... AS REAL); "%J" gives
// julianday()'s double).
type strftimeExpr struct {
	format Expr
	date   Expr
	mods   Expr // nil for none
	as     string
	nowMS  int64
}

func compileStrftime(arg bson.RawValue, cc *compileCtx) (Expr, error) {
	const op = "$strftime"
	a, err := namedArgs(op, arg, cc, []string{"format", "date"}, []string{"modifiers", "as"})
	if err != nil {
		return nil, err
	}
	e := strftimeExpr{format: a["format"], date: a["date"], mods: a["modifiers"], as: "text", nowMS: cc.now.UnixMilli()}
	if as := a["as"]; as != nil {
		c, ok := as.(constExpr)
		s, isStr := strOf(c.v)
		if !ok || !isStr || (s != "text" && s != "int" && s != "real") {
			return nil, exprErr(doc.CodeFailedToParse, `%s requires 'as' to be the constant "text", "int" or "real"`, op)
		}
		e.as = s
	}
	return e, nil
}

func (e strftimeExpr) eval(root bson.Raw) (bson.RawValue, error) {
	fv, err := e.format.eval(root)
	if err != nil {
		return bson.RawValue{}, err
	}
	if nullArg(fv) {
		return nullV, nil
	}
	format, ok := strOf(fv)
	if !ok {
		return bson.RawValue{}, exprErr(doc.CodeBadValue, "$strftime requires 'format' to be a string, found %s", typeName(fv.Type))
	}
	dv, err := e.date.eval(root)
	if err != nil {
		return bson.RawValue{}, err
	}
	var t datefn.SQLiteTime
	switch dv.Type {
	case bson.TypeDateTime, bson.TypeTimestamp, bson.TypeObjectID:
		ms, _, _ := dateOf(dv)
		t = datefn.SQLiteDate(ms)
	case bson.TypeString:
		s, _ := strOf(dv)
		if t, ok = datefn.SQLiteText(s, e.nowMS); !ok {
			return nullV, nil
		}
	case bson.TypeInt32, bson.TypeInt64, bson.TypeDouble:
		n, _ := numOf(dv)
		t = datefn.SQLiteReal(n.float())
	default:
		return nullV, nil
	}
	var mods []string
	if e.mods != nil {
		mv, err := e.mods.eval(root)
		if err != nil {
			return bson.RawValue{}, err
		}
		switch {
		case nullArg(mv):
			return nullV, nil
		case mv.Type != bson.TypeArray:
			return bson.RawValue{}, exprErr(doc.CodeBadValue, "$strftime requires 'modifiers' to be an array, found %s", typeName(mv.Type))
		}
		for _, m := range arrayValues(mv.Value) {
			s, ok := strOf(m)
			if !ok {
				return nullV, nil
			}
			mods = append(mods, s)
		}
	}
	if err := t.Modify(mods); err != nil {
		if errors.Is(err, datefn.ErrZoneModifier) {
			return bson.RawValue{}, exprErr(doc.CodeBadValue, "$strftime: %s", strings.TrimPrefix(err.Error(), "datefn: "))
		}
		return nullV, nil
	}
	if e.as == "real" && format == "%J" {
		ms, ok := t.Millis()
		if !ok {
			return nullV, nil
		}
		return f64(datefn.JulianDay(ms)), nil
	}
	s, ok := t.Format(format)
	if !ok {
		return nullV, nil
	}
	switch e.as {
	case "int":
		return i64(sqliteCastInt(s)), nil
	case "real":
		return f64(sqliteCastReal(s)), nil
	}
	return strV(s), nil
}

// sqliteCastInt is SQLite's CAST(text AS INTEGER): leading spaces, a sign
// and the digits that follow, clamped to int64; 0 when there are none.
func sqliteCastInt(s string) int64 {
	s = strings.TrimLeft(s, " \t\n\v\f\r")
	neg := false
	if s != "" && (s[0] == '+' || s[0] == '-') {
		neg = s[0] == '-'
		s = s[1:]
	}
	var n uint64
	for i := 0; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
		d := uint64(s[i] - '0')
		if n > (math.MaxUint64-d)/10 {
			n = math.MaxUint64
			break
		}
		n = n*10 + d
	}
	switch {
	case neg && n >= 1<<63:
		return math.MinInt64
	case neg:
		return -int64(n)
	case n > math.MaxInt64:
		return math.MaxInt64
	}
	return int64(n)
}

// sqliteCastReal is SQLite's CAST(text AS REAL): the longest prefix that
// reads as a real number, 0 when there is none.
func sqliteCastReal(s string) float64 {
	s = strings.TrimLeft(s, " \t\n\v\f\r")
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
		digits++
	}
	if i < len(s) && s[i] == '.' {
		j := i + 1
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
			digits++
		}
		i = j
	}
	if digits == 0 {
		return 0
	}
	end := i
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		j := i + 1
		if j < len(s) && (s[j] == '+' || s[j] == '-') {
			j++
		}
		if j < len(s) && s[j] >= '0' && s[j] <= '9' {
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			end = j
		}
	}
	num := s[:end]
	if strings.HasSuffix(num, ".") {
		num += "0"
	}
	f, err := strconv.ParseFloat(num, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0
	}
	return f
}
