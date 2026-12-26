package query

import (
	"encoding/binary"
	"math"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/datefn"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/tzdb"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The date operators of design section 6.1. Each accepts a Date, a
// Timestamp (seconds from its high 32 bits) or an ObjectId (creation
// seconds) where a date is expected, returns null when the date or another
// argument is null or missing, and refuses a string date with code 16006.
// An argument that is a constant (unit, binSize, timezone, startOfWeek,
// amount, format) is checked and resolved once at compile time; a computed
// one is resolved per evaluation. Error codes other than 16006, 40485,
// 40517, 241 and 40066 are NilDB's: 9 (FailedToParse) for a malformed
// specification and 2 (BadValue) for an argument value.

// tzLoad resolves timezone arguments. Tests replace it to count calls.
var tzLoad = tzdb.Load

// dateOf converts a value to Unix milliseconds. null reports null,
// undefined or missing.
func dateOf(v bson.RawValue) (ms int64, null bool, err error) {
	switch v.Type {
	case 0, bson.TypeNull, bson.TypeUndefined:
		return 0, true, nil
	case bson.TypeDateTime:
		return dateMS(v), false, nil
	case bson.TypeTimestamp:
		return int64(binary.LittleEndian.Uint64(v.Value)>>32) * 1000, false, nil
	case bson.TypeObjectID:
		return int64(binary.BigEndian.Uint32(v.Value)) * 1000, false, nil
	}
	return 0, false, exprErr(16006, "can't convert from BSON type %s to Date", typeName(v.Type))
}

func evalDate(e Expr, root bson.Raw) (int64, bool, error) {
	v, err := e.eval(root)
	if err != nil {
		return 0, false, err
	}
	return dateOf(v)
}

// param is an optional operator argument: absent (the default), a
// constant parsed at compile time, or an expression parsed per
// evaluation. A null or missing value makes the operator return null.
type param[T any] struct {
	v     T
	null  bool
	e     Expr
	parse func(bson.RawValue) (T, error)
}

// newParam builds a param from a compiled argument (nil when absent).
// lazy keeps a constant unparsed until evaluation, for an argument the
// operator reads only for some units.
func newParam[T any](e Expr, def T, parse func(bson.RawValue) (T, error), lazy bool) (param[T], error) {
	if e == nil {
		return param[T]{v: def}, nil
	}
	if c, ok := e.(constExpr); ok && !lazy {
		if nullArg(c.v) {
			return param[T]{null: true}, nil
		}
		v, err := parse(c.v)
		if err != nil {
			return param[T]{}, err
		}
		return param[T]{v: v}, nil
	}
	return param[T]{e: e, parse: parse}, nil
}

func (p param[T]) eval(root bson.Raw) (T, bool, error) {
	if p.e == nil {
		return p.v, p.null, nil
	}
	var zero T
	v, err := p.e.eval(root)
	if err != nil {
		return zero, false, err
	}
	if nullArg(v) {
		return zero, true, nil
	}
	t, err := p.parse(v)
	return t, false, err
}

// constValue reports whether a param is fixed at compile time.
func (p param[T]) constValue() (T, bool) { return p.v, p.e == nil && !p.null }

func parseZone(v bson.RawValue) (*time.Location, error) {
	s, ok := strOf(v)
	if !ok {
		return nil, exprErr(40517, "timezone must evaluate to a string, found %s", typeName(v.Type))
	}
	loc, err := tzLoad(s)
	if err != nil {
		return nil, exprErr(40485, "unrecognized time zone identifier: \"%s\"", s)
	}
	return loc, nil
}

func zoneParam(e Expr) (param[*time.Location], error) {
	return newParam(e, time.UTC, parseZone, false)
}

// unitParser reads a 'unit' argument; $dateTrunc refuses millisecond.
func unitParser(op string, truncate bool) func(bson.RawValue) (datefn.Unit, error) {
	return func(v bson.RawValue) (datefn.Unit, error) {
		s, ok := strOf(v)
		if !ok {
			return 0, exprErr(doc.CodeBadValue, "%s requires 'unit' to be a string, but got %s", op, typeName(v.Type))
		}
		u, ok := datefn.ParseUnit(s)
		if !ok {
			return 0, exprErr(doc.CodeBadValue, "%s parameter 'unit' value cannot be recognized as a time unit: %s", op, s)
		}
		if truncate && u == datefn.Millisecond {
			return 0, exprErr(doc.CodeBadValue, "%s parameter 'unit' cannot be millisecond", op)
		}
		return u, nil
	}
}

func weekdayParser(op string) func(bson.RawValue) (time.Weekday, error) {
	return func(v bson.RawValue) (time.Weekday, error) {
		s, ok := strOf(v)
		if !ok {
			return 0, exprErr(doc.CodeBadValue, "%s requires 'startOfWeek' to be a string, but got %s", op, typeName(v.Type))
		}
		d, ok := datefn.ParseWeekday(s)
		if !ok {
			return 0, exprErr(doc.CodeBadValue, "%s parameter 'startOfWeek' value cannot be recognized as a day of a week: %s", op, s)
		}
		return d, nil
	}
}

// exactInt reads an int32, an int64 or a double that converts to an
// int64 exactly.
func exactInt(v bson.RawValue) (int64, bool) {
	n, ok := numOf(v)
	switch {
	case !ok:
		return 0, false
	case n.isInt():
		return n.i, true
	case n.f != math.Trunc(n.f) || n.f < -(1<<63) || n.f >= 1<<63:
		return 0, false
	}
	return int64(n.f), true
}

// namedArgs compiles an operator's {name: expression} object. required
// names must be present; optional ones may be.
func namedArgs(op string, arg bson.RawValue, cc *compileCtx, required, optional []string) (map[string]Expr, error) {
	if arg.Type != bson.TypeEmbeddedDocument {
		return nil, exprErr(doc.CodeFailedToParse, "%s only supports an object as its argument", op)
	}
	out := map[string]Expr{}
	it := iterDoc(arg.Value)
	for e, ok := it.next(); ok; e, ok = it.next() {
		name := string(e.name)
		if !contains(required, name) && !contains(optional, name) {
			return nil, exprErr(doc.CodeFailedToParse, "Unrecognized argument to %s: %s", op, name)
		}
		ex, err := compileExpr(e.value(), cc)
		if err != nil {
			return nil, err
		}
		out[name] = ex
	}
	if it.bad {
		return nil, exprErr(doc.CodeBadValue, "malformed BSON document")
	}
	for _, name := range required {
		if out[name] == nil {
			return nil, exprErr(doc.CodeFailedToParse, "Missing '%s' parameter to %s", name, op)
		}
	}
	return out, nil
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// startOfWeekParam reads startOfWeek for an operator whose unit param is
// u: ignored unless the unit is week, parsed when it is evaluated if the
// unit is computed.
func startOfWeekParam(op string, e Expr, u param[datefn.Unit]) (param[time.Weekday], error) {
	unit, isConst := u.constValue()
	if isConst && unit != datefn.Week {
		return param[time.Weekday]{v: time.Sunday}, nil
	}
	return newParam(e, time.Sunday, weekdayParser(op), !isConst)
}

// datePartExpr is $year, $hour, $isoWeek or another date part of a date,
// in UTC or the given timezone.
type datePartExpr struct {
	part datefn.Part
	date Expr
	tz   param[*time.Location]
}

var dateParts = map[string]datefn.Part{
	"$year": datefn.PartYear, "$month": datefn.PartMonth, "$dayOfMonth": datefn.PartDayOfMonth,
	"$hour": datefn.PartHour, "$minute": datefn.PartMinute, "$second": datefn.PartSecond,
	"$millisecond": datefn.PartMillisecond, "$dayOfWeek": datefn.PartDayOfWeek,
	"$dayOfYear": datefn.PartDayOfYear, "$week": datefn.PartWeek, "$isoWeek": datefn.PartISOWeek,
	"$isoWeekYear": datefn.PartISOWeekYear, "$isoDayOfWeek": datefn.PartISODayOfWeek,
}

// compileDatePart accepts <date>, [<date>] and {date, timezone}.
func compileDatePart(op string, arg bson.RawValue, cc *compileCtx) (Expr, error) {
	e := datePartExpr{part: dateParts[op], tz: param[*time.Location]{v: time.UTC}}
	if arg.Type == bson.TypeEmbeddedDocument {
		if first, ok := lookupFirst(arg.Value); ok && !strings.HasPrefix(first, "$") {
			var tz Expr
			it := iterDoc(arg.Value)
			for f, ok := it.next(); ok; f, ok = it.next() {
				ex, err := compileExpr(f.value(), cc)
				if err != nil {
					return nil, err
				}
				switch string(f.name) {
				case "date":
					e.date = ex
				case "timezone":
					tz = ex
				default:
					return nil, exprErr(40535, "unrecognized option to %s: \"%s\"", op, f.name)
				}
			}
			if e.date == nil {
				return nil, exprErr(40539, "missing 'date' argument to %s", op)
			}
			var err error
			if e.tz, err = zoneParam(tz); err != nil {
				return nil, err
			}
			return e, nil
		}
	}
	args, err := compileArgs(arg, cc)
	if err != nil {
		return nil, err
	}
	if err := arity(op, args, 1); err != nil {
		return nil, err
	}
	e.date = args[0]
	return e, nil
}

func (e datePartExpr) eval(root bson.Raw) (bson.RawValue, error) {
	ms, null, err := evalDate(e.date, root)
	if err != nil || null {
		return nullV, err
	}
	loc, null, err := e.tz.eval(root)
	if err != nil || null {
		return nullV, err
	}
	return i32(datefn.DatePart(ms, e.part, loc)), nil
}

// dateTruncExpr is $dateTrunc (design section 6.2).
type dateTruncExpr struct {
	date    Expr
	unit    param[datefn.Unit]
	binSize param[int64]
	tz      param[*time.Location]
	sow     param[time.Weekday]
}

func parseBinSize(v bson.RawValue) (int64, error) {
	n, ok := exactInt(v)
	if !ok || n <= 0 {
		return 0, exprErr(doc.CodeBadValue, "$dateTrunc requires 'binSize' to be a positive integer, but got %s", relaxed(v))
	}
	return n, nil
}

func compileDateTrunc(arg bson.RawValue, cc *compileCtx) (Expr, error) {
	const op = "$dateTrunc"
	a, err := namedArgs(op, arg, cc, []string{"date", "unit"}, []string{"binSize", "timezone", "startOfWeek"})
	if err != nil {
		return nil, err
	}
	e := dateTruncExpr{date: a["date"]}
	if e.unit, err = newParam(a["unit"], 0, unitParser(op, true), false); err != nil {
		return nil, err
	}
	if e.binSize, err = newParam(a["binSize"], 1, parseBinSize, false); err != nil {
		return nil, err
	}
	if e.tz, err = zoneParam(a["timezone"]); err != nil {
		return nil, err
	}
	if e.sow, err = startOfWeekParam(op, a["startOfWeek"], e.unit); err != nil {
		return nil, err
	}
	return e, nil
}

func (e dateTruncExpr) eval(root bson.Raw) (bson.RawValue, error) {
	ms, null, err := evalDate(e.date, root)
	if err != nil || null {
		return nullV, err
	}
	u, null, err := e.unit.eval(root)
	if err != nil || null {
		return nullV, err
	}
	size, null, err := e.binSize.eval(root)
	if err != nil || null {
		return nullV, err
	}
	loc, null, err := e.tz.eval(root)
	if err != nil || null {
		return nullV, err
	}
	sow := time.Sunday
	if u == datefn.Week {
		if sow, null, err = e.sow.eval(root); err != nil || null {
			return nullV, err
		}
	}
	lo, err := datefn.Trunc(ms, u, size, loc, sow)
	if err != nil {
		return bson.RawValue{}, exprErr(doc.CodeBadValue, "$dateTrunc: the bin starts outside the range of a date")
	}
	return dateV(lo), nil
}

// dateAddExpr is $dateAdd and $dateSubtract.
type dateAddExpr struct {
	op     string
	date   Expr
	unit   param[datefn.Unit]
	amount param[int64]
	tz     param[*time.Location]
}

func compileDateAdd(op string, arg bson.RawValue, cc *compileCtx) (Expr, error) {
	a, err := namedArgs(op, arg, cc, []string{"startDate", "unit", "amount"}, []string{"timezone"})
	if err != nil {
		return nil, err
	}
	e := dateAddExpr{op: op, date: a["startDate"]}
	if e.unit, err = newParam(a["unit"], 0, unitParser(op, false), false); err != nil {
		return nil, err
	}
	parseAmount := func(v bson.RawValue) (int64, error) {
		if v.Type == bson.TypeDecimal128 {
			return 0, errDecimal
		}
		n, ok := exactInt(v)
		if !ok {
			return 0, exprErr(doc.CodeBadValue, "invalid %s 'amount' parameter value: %s", op, relaxed(v))
		}
		return n, nil
	}
	if e.amount, err = newParam(a["amount"], 0, parseAmount, false); err != nil {
		return nil, err
	}
	if e.tz, err = zoneParam(a["timezone"]); err != nil {
		return nil, err
	}
	return e, nil
}

func (e dateAddExpr) eval(root bson.Raw) (bson.RawValue, error) {
	ms, null, err := evalDate(e.date, root)
	if err != nil || null {
		return nullV, err
	}
	u, null, err := e.unit.eval(root)
	if err != nil || null {
		return nullV, err
	}
	n, null, err := e.amount.eval(root)
	if err != nil || null {
		return nullV, err
	}
	loc, null, err := e.tz.eval(root)
	if err != nil || null {
		return nullV, err
	}
	if e.op == "$dateSubtract" {
		if n == math.MinInt64 {
			return bson.RawValue{}, exprErr(doc.CodeBadValue, "%s overflowed", e.op)
		}
		n = -n
	}
	r, err := datefn.Add(ms, u, n, loc)
	if err != nil {
		return bson.RawValue{}, exprErr(doc.CodeBadValue, "%s overflowed", e.op)
	}
	return dateV(r), nil
}

// dateDiffExpr is $dateDiff.
type dateDiffExpr struct {
	start, end Expr
	unit       param[datefn.Unit]
	tz         param[*time.Location]
	sow        param[time.Weekday]
}

func compileDateDiff(arg bson.RawValue, cc *compileCtx) (Expr, error) {
	const op = "$dateDiff"
	a, err := namedArgs(op, arg, cc, []string{"startDate", "endDate", "unit"}, []string{"timezone", "startOfWeek"})
	if err != nil {
		return nil, err
	}
	e := dateDiffExpr{start: a["startDate"], end: a["endDate"]}
	if e.unit, err = newParam(a["unit"], 0, unitParser(op, false), false); err != nil {
		return nil, err
	}
	if e.tz, err = zoneParam(a["timezone"]); err != nil {
		return nil, err
	}
	if e.sow, err = startOfWeekParam(op, a["startOfWeek"], e.unit); err != nil {
		return nil, err
	}
	return e, nil
}

func (e dateDiffExpr) eval(root bson.Raw) (bson.RawValue, error) {
	start, null, err := evalDate(e.start, root)
	if err != nil || null {
		return nullV, err
	}
	end, null, err := evalDate(e.end, root)
	if err != nil || null {
		return nullV, err
	}
	u, null, err := e.unit.eval(root)
	if err != nil || null {
		return nullV, err
	}
	loc, null, err := e.tz.eval(root)
	if err != nil || null {
		return nullV, err
	}
	sow := time.Sunday
	if u == datefn.Week {
		if sow, null, err = e.sow.eval(root); err != nil || null {
			return nullV, err
		}
	}
	return i64(datefn.Diff(start, end, u, loc, sow)), nil
}

// dateToStringExpr is $dateToString.
type dateToStringExpr struct {
	date      Expr
	format    param[string]
	hasFormat bool
	tz        param[*time.Location]
	onNull    Expr
}

func compileDateToString(arg bson.RawValue, cc *compileCtx) (Expr, error) {
	const op = "$dateToString"
	a, err := namedArgs(op, arg, cc, []string{"date"}, []string{"format", "timezone", "onNull"})
	if err != nil {
		return nil, err
	}
	e := dateToStringExpr{date: a["date"], onNull: a["onNull"], hasFormat: a["format"] != nil}
	parseFormat := func(v bson.RawValue) (string, error) {
		s, ok := strOf(v)
		if !ok {
			return "", exprErr(doc.CodeBadValue, "%s requires that 'format' be a string, found: %s", op, typeName(v.Type))
		}
		if _, err := datefn.FormatMongo(0, s, time.UTC); err != nil {
			return "", exprErr(doc.CodeFailedToParse, "%s: %v", op, err)
		}
		return s, nil
	}
	if e.format, err = newParam(a["format"], "", parseFormat, false); err != nil {
		return nil, err
	}
	if e.tz, err = zoneParam(a["timezone"]); err != nil {
		return nil, err
	}
	return e, nil
}

func (e dateToStringExpr) eval(root bson.Raw) (bson.RawValue, error) {
	v, err := e.date.eval(root)
	if err != nil {
		return bson.RawValue{}, err
	}
	if nullArg(v) {
		if e.onNull != nil {
			return e.onNull.eval(root)
		}
		return nullV, nil
	}
	ms, _, err := dateOf(v)
	if err != nil {
		return bson.RawValue{}, err
	}
	format, null, err := e.format.eval(root)
	if err != nil || null {
		return nullV, err
	}
	loc, null, err := e.tz.eval(root)
	if err != nil || null {
		return nullV, err
	}
	if !e.hasFormat {
		format = datefn.DefaultMongoFormat(loc != time.UTC)
	}
	s, err := datefn.FormatMongo(ms, format, loc)
	if err != nil {
		return bson.RawValue{}, exprErr(doc.CodeBadValue, "$dateToString: %v", err)
	}
	return strV(s), nil
}

// evalToDate is $toDate: a date as is, a number as Unix milliseconds, an
// ObjectId's or Timestamp's time, or an ISO 8601 string.
func evalToDate(v []bson.RawValue) (bson.RawValue, error) {
	x := v[0]
	unsupported := func() error {
		return exprErr(241, "Unsupported conversion from %s to date in $convert with no onError value", typeName(x.Type))
	}
	switch x.Type {
	case 0, bson.TypeNull, bson.TypeUndefined:
		return nullV, nil
	case bson.TypeDateTime:
		return x, nil
	case bson.TypeTimestamp, bson.TypeObjectID:
		ms, _, _ := dateOf(x)
		return dateV(ms), nil
	case bson.TypeInt32, bson.TypeInt64:
		n, _ := numOf(x)
		return dateV(n.i), nil
	case bson.TypeDouble:
		n, _ := numOf(x)
		switch {
		case math.IsNaN(n.f):
			return bson.RawValue{}, exprErr(241, "Attempt to convert NaN value to integer type in $convert with no onError value")
		case n.f < -(1<<63) || n.f >= 1<<63:
			return bson.RawValue{}, exprErr(241, "Conversion would overflow target type in $convert with no onError value")
		}
		return dateV(int64(n.f)), nil
	case bson.TypeDecimal128:
		return bson.RawValue{}, errDecimal
	case bson.TypeString:
		s, _ := strOf(x)
		ms, ok := parseISODate(s)
		if !ok {
			return bson.RawValue{}, exprErr(241, "Error parsing date string '%s'", s)
		}
		return dateV(ms), nil
	}
	return bson.RawValue{}, unsupported()
}

// parseISODate reads YYYY-MM-DD, optionally followed by T or a space and
// HH:MM, HH:MM:SS or HH:MM:SS.fraction (digits past milliseconds are
// dropped), and then optionally Z, ±HH:MM, ±HHMM or ±HH. Without an
// offset the time is UTC.
func parseISODate(s string) (int64, bool) {
	num := func(t string) (int, bool) {
		n := 0
		for i := 0; i < len(t); i++ {
			if t[i] < '0' || t[i] > '9' {
				return 0, false
			}
			n = n*10 + int(t[i]-'0')
		}
		return n, len(t) > 0
	}
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return 0, false
	}
	y, ok1 := num(s[0:4])
	mo, ok2 := num(s[5:7])
	d, ok3 := num(s[8:10])
	if !ok1 || !ok2 || !ok3 || mo < 1 || mo > 12 || d < 1 || d > time.Date(y, time.Month(mo)+1, 0, 0, 0, 0, 0, time.UTC).Day() {
		return 0, false
	}
	rest := s[10:]
	var h, mi, sec, msec int
	if rest != "" && (rest[0] == 'T' || rest[0] == ' ') {
		rest = rest[1:]
		if len(rest) < 5 || rest[2] != ':' {
			return 0, false
		}
		var ok4, ok5 bool
		h, ok4 = num(rest[0:2])
		mi, ok5 = num(rest[3:5])
		if !ok4 || !ok5 || h > 23 || mi > 59 {
			return 0, false
		}
		rest = rest[5:]
		if rest != "" && rest[0] == ':' {
			if len(rest) < 3 {
				return 0, false
			}
			var ok bool
			if sec, ok = num(rest[1:3]); !ok || sec > 59 {
				return 0, false
			}
			rest = rest[3:]
			if rest != "" && rest[0] == '.' {
				j := 1
				for j < len(rest) && rest[j] >= '0' && rest[j] <= '9' {
					j++
				}
				if j == 1 {
					return 0, false
				}
				frac := (rest[1:j] + "00")[:3]
				msec, _ = num(frac)
				rest = rest[j:]
			}
		}
	}
	off := 0
	switch {
	case rest == "":
	case rest == "Z":
	case rest[0] == '+' || rest[0] == '-':
		loc, err := tzdb.Load(rest)
		if err != nil {
			return 0, false
		}
		_, off = time.Unix(0, 0).In(loc).Zone()
	default:
		return 0, false
	}
	days := time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC).Unix() / 86400
	return days*86400000 + int64(h)*3600000 + int64(mi)*60000 + int64(sec)*1000 + int64(msec) - int64(off)*1000, true
}
