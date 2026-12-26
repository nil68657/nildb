package sqlfront

import (
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/datefn"
	"github.com/nil68657/nildb/internal/nlq"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// SQLite's date functions all become NilDB's $strftime, which reproduces
// date.c (design sections 6.3 and 8.10): strftime(F, x, m...) one to one,
// date, time and datetime with their fixed formats, julianday as %J read
// as a real, unixepoch as %s read as an integer. A call whose arguments
// are constants folds at bind time with Options.Now as 'now'.

func isDateFn(name string) bool {
	switch name {
	case "STRFTIME", "DATE", "TIME", "DATETIME", "JULIANDAY", "UNIXEPOCH":
		return true
	}
	return false
}

// dateArgs splits a date function's arguments into the format (nil for
// the fixed-format functions), the time value (nil for 'now') and the
// modifiers.
func dateArgs(x *callNode) (format, value node, mods []node) {
	args := x.args
	if x.name == "STRFTIME" {
		format, args = args[0], args[1:]
	}
	if len(args) > 0 {
		value, mods = args[0], args[1:]
	}
	return format, value, mods
}

// subsec reports a constant 'subsec' or 'subsecond' among the modifiers
// of a date call's arguments, which changes the fixed formats.
func subsec(args []node) bool {
	for i, a := range args {
		if i == 0 {
			continue
		}
		if k, ok := a.(*constNode); ok {
			if s, isText := k.v.(string); isText {
				s = trimSQLSpace(s)
				if equalFold(s, "subsec") || equalFold(s, "subsecond") {
					return true
				}
			}
		}
	}
	return false
}

// fixedFormat is the format of date, time and datetime, and the format
// and reading julianday and unixepoch get from $strftime.
func fixedFormat(x *callNode) (format, as string) {
	sub := subsec(x.args)
	switch x.name {
	case "DATE":
		return "%Y-%m-%d", "text"
	case "TIME":
		if sub {
			return "%H:%M:%f", "text"
		}
		return "%H:%M:%S", "text"
	case "DATETIME":
		if sub {
			return "%Y-%m-%d %H:%M:%f", "text"
		}
		return "%Y-%m-%d %H:%M:%S", "text"
	case "JULIANDAY":
		return "%J", "real"
	case "UNIXEPOCH":
		if sub {
			return "%s", "real"
		}
		return "%s", "int"
	}
	return "", "text"
}

// zoneModifier reports a constant 'localtime' or 'utc', which depend on
// the server's zone and are refused (design section 8.10).
func zoneModifier(s string) bool {
	s = trimSQLSpace(s)
	return equalFold(s, "localtime") || equalFold(s, "utc")
}

// foldDate evaluates a date function over constant values. A NULL
// argument gives NULL, an unreadable time value gives NULL, and a
// modifier SQLite does not understand is refused, since a folded constant
// would otherwise hide the mistake.
func foldDate(x *callNode, vals []any, nowMS int64) any {
	format, as := fixedFormat(x)
	if x.name == "STRFTIME" {
		if vals[0] == nil {
			return nil
		}
		format, vals = textOf(vals[0]), vals[1:]
	}
	var t datefn.SQLiteTime
	value := any("now")
	if len(vals) > 0 {
		value, vals = vals[0], vals[1:]
	}
	switch v := value.(type) {
	case nil:
		return nil
	case string:
		var ok bool
		if t, ok = datefn.SQLiteText(v, nowMS); !ok {
			return nil
		}
	default:
		t = datefn.SQLiteReal(toFloat(v))
	}
	for _, m := range vals {
		if m == nil {
			return nil
		}
		s := textOf(m)
		if err := t.Modify([]string{s}); err != nil {
			if errors.Is(err, datefn.ErrZoneModifier) {
				panic(newError(msgZone, x.pos))
			}
			panic(errModifier(s, x.pos))
		}
	}
	switch {
	case format == "%J" && as == "real":
		ms, ok := t.Millis()
		if !ok {
			return nil
		}
		return datefn.JulianDay(ms)
	case format == "%s" && as == "int":
		ms, ok := t.Millis()
		if !ok {
			return nil
		}
		return datefn.UnixEpoch(ms)
	}
	s, ok := t.Format(format)
	if !ok {
		return nil
	}
	if as == "real" {
		return toFloat(toNum(s))
	}
	return s
}

// dateFn translates a date function that reads a column. as is "" for
// the function's own reading, or "int" or "real" from a CAST around it.
func (c *ctx) dateFn(x *callNode, as string) any {
	if isConst(x) {
		v := c.fold(x)
		if as != "" {
			a := affInteger
			if as == "real" {
				a = affReal
			}
			v = castConst(v, a)
		}
		return lit(v)
	}
	formatNode, value, mods := dateArgs(x)
	format, own := fixedFormat(x)
	var formatVal any = format
	if formatNode != nil {
		formatVal = c.val(formatNode)
	}
	if as == "" {
		as = own
	}
	var dateVal any = "now"
	if value != nil {
		dateVal = c.val(value)
	}
	spec := bson.D{{Key: "format", Value: formatVal}, {Key: "date", Value: dateVal}}
	if len(mods) > 0 {
		var ms bson.A
		for _, m := range mods {
			if isConst(m) {
				if v := c.fold(m); v != nil && zoneModifier(textOf(v)) {
					panic(newError(msgZone, m.at()))
				}
			}
			ms = append(ms, c.val(m))
		}
		spec = append(spec, bson.E{Key: "modifiers", Value: ms})
	}
	if as != "text" {
		spec = append(spec, bson.E{Key: "as", Value: as})
	}
	return bson.D{{Key: "$strftime", Value: spec}}
}

// calendarUnit reads a format made of %Y, then optionally %m, %d, %H, %M
// and %S in that order, with constant text around them. Its text is
// fixed-width and orders like time, so a comparison with it becomes a
// range and a GROUP BY on it a $dateTrunc to the finest unit it names.
func calendarUnit(format string) (unit string, ok bool) {
	f := strings.NewReplacer("%F", "%Y-%m-%d", "%T", "%H:%M:%S", "%R", "%H:%M").Replace(format)
	units := []struct {
		code byte
		name string
	}{
		{'Y', "year"}, {'m', "month"}, {'d', "day"}, {'H', "hour"}, {'M', "minute"}, {'S', "second"},
	}
	next := 0
	for i := 0; i < len(f); i++ {
		if f[i] != '%' {
			continue
		}
		i++
		if i >= len(f) {
			return "", false
		}
		if f[i] == '%' {
			continue
		}
		if next >= len(units) || f[i] != units[next].code {
			return "", false
		}
		unit = units[next].name
		next++
	}
	return unit, next > 0
}

var (
	minSec = time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	maxSec = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).Unix()
)

// firstAbove returns the first second s in 0000-01-01 to 9999-12-31 whose
// text T(s) is >= lit (or > lit when strict), or the second after the
// range when none is. T must not decrease as s grows.
func firstAbove(lit string, text func(sec int64) string, strict bool) int64 {
	lo, hi := minSec, maxSec+1
	for lo < hi {
		mid := lo + (hi-lo)/2
		s := text(mid)
		if s > lit || !strict && s == lit {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

func dateText(sec int64) string { return nlq.DateText(sec * 1000) }

func strftimeText(format string) func(int64) string {
	return func(sec int64) string {
		s, _ := datefn.Strftime(sec*1000, format)
		return s
	}
}

var canonicalDate = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$`)

// dateSide recognises the date forms of section 8.10 on one side of a
// comparison: a date column itself, which the SQLite copy stores as
// DateText, and strftime with a calendar format, date, datetime and
// substr(c, 1, k) of one. It returns the column and the text SQLite
// compares for each second.
func (c *ctx) dateSide(x node) (col *colRef, text func(int64) string, isColumn bool) {
	if c.g != nil && c.g.isKey(x) {
		if k, ok := x.(*colRef); ok && dateColumn(k.col) {
			return k, dateText, true
		}
		return nil, nil, false
	}
	if k, ok := x.(*colRef); ok && dateColumn(k.col) {
		return k, dateText, true
	}
	call, ok := x.(*callNode)
	if !ok || call.agg || len(call.args) == 0 {
		return nil, nil, false
	}
	switch call.name {
	case "STRFTIME":
		if len(call.args) != 2 || !isConst(call.args[0]) {
			return nil, nil, false
		}
		f, isText := c.fold(call.args[0]).(string)
		if _, ok := calendarUnit(f); !isText || !ok {
			return nil, nil, false
		}
		text = strftimeText(f)
		col, _ = call.args[1].(*colRef)
	case "DATE", "DATETIME":
		if len(call.args) != 1 {
			return nil, nil, false
		}
		f, _ := fixedFormat(call)
		text = strftimeText(f)
		col, _ = call.args[0].(*colRef)
	case "SUBSTR", "SUBSTRING":
		if !isConst(call.args[1]) || len(call.args) == 3 && !isConst(call.args[2]) {
			return nil, nil, false
		}
		if start, ok := c.fold(call.args[1]).(int64); !ok || start != 1 {
			return nil, nil, false
		}
		k := int64(20)
		if len(call.args) == 3 {
			n, ok := c.fold(call.args[2]).(int64)
			if !ok || n < 1 {
				return nil, nil, false
			}
			k = min(n, 20)
		}
		text = func(sec int64) string { return dateText(sec)[:k] }
		col, _ = call.args[0].(*colRef)
	default:
		return nil, nil, false
	}
	if col == nil || !dateColumn(col.col) {
		return nil, nil, false
	}
	return col, text, false
}

// dateCmp translates a comparison between a date form and a constant into
// a range on the column (design section 8.10), so the comparison means
// what SQLite computes on its text copy and an index on the column can
// serve it. t0 is the first second whose text is >= the literal and t1
// the first whose text is > it.
func (c *ctx) dateCmp(op string, x node, v any) (pred, bool) {
	col, text, isColumn := c.dateSide(x)
	if col == nil {
		return nil, false
	}
	o := c.opnd(col)
	s, isText := v.(string)
	if !isText {
		if !isColumn {
			// The function returns text, which orders after any number.
			return classCmp(o, op, false), true
		}
		s = textOf(v) // TEXT affinity
	}
	t0, t1 := firstAbove(s, text, false), firstAbove(s, text, true)
	if isColumn && !canonicalDate.MatchString(s) {
		c.tr.warn("date-text-compare", col.col.Name+" "+op+" '"+s+"' compares the stored text "+
			"YYYY-MM-DDTHH:MM:SSZ with the literal as SQLite does: the range "+rangeText(op, t0, t1))
	}
	return instantPred(o, op, t0, t1), true
}

func rangeText(op string, t0, t1 int64) string {
	at := func(s int64) string { return dateText(s) }
	switch op {
	case ">=":
		return "starts at " + at(t0)
	case ">":
		return "starts at " + at(t1)
	case "<":
		return "ends before " + at(t0)
	case "<=":
		return "ends before " + at(t1)
	}
	return "is [" + at(t0) + ", " + at(t1) + ")"
}

// instantPred is the range form of o op L for the instants t0 and t1 of L.
func instantPred(o operand, op string, t0, t1 int64) pred {
	at := func(s int64) bson.DateTime { return bson.DateTime(s * 1000) }
	switch op {
	case ">=":
		return pCmp{x: o, op: "$gte", v: at(t0)}
	case ">":
		return pCmp{x: o, op: "$gte", v: at(t1)}
	case "<":
		return pCmp{x: o, op: "$lt", v: at(t0)}
	case "<=":
		return pCmp{x: o, op: "$lt", v: at(t1)}
	case "=":
		if t0 == t1 {
			return pConst(false)
		}
		return pAnd{pCmp{x: o, op: "$gte", v: at(t0)}, pCmp{x: o, op: "$lt", v: at(t1)}}
	}
	if t0 == t1 {
		return pNull{x: o, not: true}
	}
	return pOr{pCmp{x: o, op: "$lt", v: at(t0)}, pCmp{x: o, op: "$gte", v: at(t1)}}
}

// dateTemplate is the shape of DateText; a LIKE pattern on a date column
// translates only when its fixed part fits a prefix of it.
const dateTemplate = "dddd-dd-ddTdd:dd:ddZ"

// dateLike translates LIKE or GLOB on a date column (design section
// 8.10): a pattern that is a prefix of the DateText shape followed by one
// % (or *) becomes the range of instants whose text starts with it, and a
// whole DateText pattern without a wildcard an equality. Any other
// pattern is refused, since v1 has no expression that reads a date as
// text with a regex.
func (c *ctx) dateLike(x *likeNode, pattern string, want bool) (pred, bool) {
	col, ok := x.x.(*colRef)
	if !ok || !dateColumn(col.col) || c.g != nil && !c.g.isKey(col) {
		return nil, false
	}
	refuse := func() { panic(errLikeDate(col.col.Name, x.pos)) }
	many, one := "%", "_"
	if x.glob {
		many, one = "*", "?"
	} else {
		pattern = asciiUpper(pattern)
	}
	if x.esc != nil || strings.ContainsAny(pattern, one+"[") {
		refuse()
	}
	prefix, isPrefix := strings.CutSuffix(pattern, many)
	if strings.Contains(prefix, many) || len(prefix) > len(dateTemplate) {
		refuse()
	}
	for i := 0; i < len(prefix); i++ {
		if t := dateTemplate[i]; t == 'd' && !isDigit(prefix[i]) || t != 'd' && prefix[i] != t {
			refuse()
		}
	}
	o := c.opnd(col)
	switch {
	case isPrefix && prefix == "":
		if want {
			return pNull{x: o, not: true}, true
		}
		return pConst(false), true
	case !isPrefix && len(prefix) < len(dateTemplate):
		if want {
			return pConst(false), true
		}
		return pNull{x: o, not: true}, true
	}
	k := len(prefix)
	text := func(sec int64) string { return dateText(sec)[:k] }
	t0, t1 := firstAbove(prefix, text, false), firstAbove(prefix, text, true)
	if want {
		return instantPred(o, "=", t0, t1), true
	}
	return instantPred(o, "<>", t0, t1), true
}
