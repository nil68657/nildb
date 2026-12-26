package query

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/doc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// at is 2026-03-08T07:30:15Z, a Sunday, half an hour after New York
// moved to EDT.
var at = time.Date(2026, 3, 8, 7, 30, 15, 0, time.UTC)

// dateRoot holds the same instant as a Date, a Timestamp and an ObjectId,
// plus null, a string and a timezone field.
func dateRoot(t *testing.T) bson.Raw {
	oid := bson.NewObjectIDFromTimestamp(at)
	return mustMarshal(t, bson.D{
		{Key: "d", Value: bson.DateTime(at.UnixMilli())},
		{Key: "ts", Value: bson.Timestamp{T: uint32(at.Unix()), I: 7}},
		{Key: "oid", Value: oid},
		{Key: "n", Value: nil},
		{Key: "s", Value: "2026-03-08 07:30:15"},
		{Key: "tz", Value: "America/New_York"},
		{Key: "badtz", Value: "Mars/Base"},
		{Key: "numtz", Value: int32(5)},
		{Key: "unit", Value: "hour"},
		{Key: "flag", Value: true},
	})
}

// evalOn compiles expr (Extended JSON) and evaluates it on root, giving
// the canonical {"v": ...} text, "missing", or "ERR <text> (code N)".
func evalOn(t *testing.T, expr string, root bson.Raw) string {
	t.Helper()
	ex, err := CompileExpr(ej(t, `{"e": `+expr+`}`).Lookup("e"))
	if err == nil {
		var v bson.RawValue
		if v, err = Eval(ex, root); err == nil {
			if v.Type == 0 {
				return "missing"
			}
			return canon(v)
		}
	}
	var de *doc.Error
	if errors.As(err, &de) {
		return err.Error() + " (code " + strconv.Itoa(de.Code) + ")"
	}
	return err.Error()
}

func dateEJ(s string) string { return `{"$date": "` + s + `"}` }

func wantDate(s string) string { return `{"v":{"$date":{"$numberLong":"` + ms(s) + `"}}}` }

func ms(s string) string {
	tm, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return strconv.FormatInt(tm.UnixMilli(), 10)
}

const (
	nullOut   = `{"v":null}`
	stringErr = "ERR can't convert from BSON type string to Date (code 16006)"
)

// TestDateOperatorInputs runs every new operator on a Date, a Timestamp,
// an ObjectId, null, a missing field and a string.
func TestDateOperatorInputs(t *testing.T) {
	root := dateRoot(t)
	i32 := func(n string) string { return `{"v":{"$numberInt":"` + n + `"}}` }
	for _, tc := range []struct {
		expr string // DATE stands for the input
		want string // result for the Date, Timestamp and ObjectId inputs
		str  string // result for the string input
	}{
		{`{"$hour": DATE}`, i32("7"), stringErr},
		{`{"$hour": {"date": DATE, "timezone": "America/New_York"}}`, i32("3"), stringErr},
		{`{"$minute": DATE}`, i32("30"), stringErr},
		{`{"$second": [DATE]}`, i32("15"), stringErr},
		{`{"$millisecond": DATE}`, i32("0"), stringErr},
		{`{"$dayOfWeek": DATE}`, i32("1"), stringErr},
		{`{"$dayOfYear": DATE}`, i32("67"), stringErr},
		{`{"$week": DATE}`, i32("10"), stringErr},
		{`{"$isoWeek": DATE}`, i32("10"), stringErr},
		{`{"$isoWeekYear": DATE}`, i32("2026"), stringErr},
		{`{"$isoDayOfWeek": DATE}`, i32("7"), stringErr},
		{`{"$year": {"date": DATE, "timezone": "-10:00"}}`, i32("2026"), stringErr},
		{`{"$dateTrunc": {"date": DATE, "unit": "day", "timezone": "America/New_York"}}`, wantDate("2026-03-08T05:00:00Z"), stringErr},
		{`{"$dateAdd": {"startDate": DATE, "unit": "day", "amount": 1, "timezone": "America/New_York"}}`, wantDate("2026-03-09T07:30:15Z"), stringErr},
		{`{"$dateSubtract": {"startDate": DATE, "unit": "hour", "amount": {"$numberLong": "1"}}}`, wantDate("2026-03-08T06:30:15Z"), stringErr},
		{`{"$dateDiff": {"startDate": DATE, "endDate": ` + dateEJ("2026-03-09T00:00:00Z") + `, "unit": "hour"}}`, `{"v":{"$numberLong":"17"}}`, stringErr},
		{`{"$dateDiff": {"startDate": ` + dateEJ("2026-03-01T00:00:00Z") + `, "endDate": DATE, "unit": "week", "startOfWeek": "MON"}}`, `{"v":{"$numberLong":"1"}}`, stringErr},
		{`{"$dateToString": {"date": DATE, "format": "%Y-%m-%d %H:%M:%S"}}`, `{"v":"2026-03-08 07:30:15"}`, stringErr},
		{`{"$strftime": {"format": "%Y-%m-%d %H:%M:%S", "date": DATE}}`, `{"v":"2026-03-08 07:30:15"}`, `{"v":"2026-03-08 07:30:15"}`},
		{`{"$strftime": {"format": "%s", "date": DATE, "as": "int"}}`, `{"v":{"$numberLong":"1772955015"}}`, `{"v":{"$numberLong":"1772955015"}}`},
		{`{"$toDate": DATE}`, wantDate("2026-03-08T07:30:15Z"), `{"v":{"$date":{"$numberLong":"1772955015000"}}}`},
	} {
		for _, in := range []struct{ field, want string }{
			{"$d", tc.want}, {"$ts", tc.want}, {"$oid", tc.want},
			{"$n", nullOut}, {"$missing", nullOut}, {"$s", tc.str},
		} {
			expr := strings.ReplaceAll(tc.expr, "DATE", `"`+in.field+`"`)
			if got := evalOn(t, expr, root); got != in.want {
				t.Errorf("%s = %s, want %s", expr, got, in.want)
			}
		}
	}
}

func TestDateOperators(t *testing.T) {
	root := dateRoot(t)
	d := func(s string) string { return dateEJ(s) }
	for _, tc := range []struct{ expr, want string }{
		// $dateTrunc
		{`{"$dateTrunc": {"date": ` + d("2020-05-18T14:10:30Z") + `, "unit": "week", "binSize": 2, "timezone": "America/Los_Angeles", "startOfWeek": "Monday"}}`, wantDate("2020-05-11T07:00:00Z")},
		{`{"$dateTrunc": {"date": ` + d("2021-03-20T11:30:05Z") + `, "unit": "month", "binSize": 6}}`, wantDate("2021-01-01T00:00:00Z")},
		{`{"$dateTrunc": {"date": ` + d("2026-03-08T07:30:15Z") + `, "unit": "hour", "binSize": 2.0, "timezone": "america/new_york"}}`, wantDate("2026-03-08T07:00:00Z")},
		{`{"$dateTrunc": {"date": "$d", "unit": "$unit"}}`, wantDate("2026-03-08T07:00:00Z")},
		{`{"$dateTrunc": {"date": "$d", "unit": "day", "startOfWeek": "noday"}}`, wantDate("2026-03-08T00:00:00Z")},
		{`{"$dateTrunc": {"date": "$d", "unit": "week"}}`, wantDate("2026-03-08T00:00:00Z")},
		{`{"$dateTrunc": {"date": "$d", "unit": "week", "startOfWeek": "mon"}}`, wantDate("2026-03-02T00:00:00Z")},
		{`{"$dateTrunc": {"date": "$d", "unit": "week", "startOfWeek": null}}`, nullOut},
		{`{"$dateTrunc": {"date": "$d", "unit": null}}`, nullOut},
		{`{"$dateTrunc": {"date": "$d", "unit": "day", "binSize": null}}`, nullOut},
		{`{"$dateTrunc": {"date": "$d", "unit": "day", "timezone": "$n"}}`, nullOut},
		{`{"$dateTrunc": {"date": "$d", "unit": "millisecond"}}`, "ERR $dateTrunc parameter 'unit' cannot be millisecond (code 2)"},
		{`{"$dateTrunc": {"date": "$d", "unit": "fortnight"}}`, "ERR $dateTrunc parameter 'unit' value cannot be recognized as a time unit: fortnight (code 2)"},
		{`{"$dateTrunc": {"date": "$d", "unit": "day", "binSize": 0}}`, "ERR $dateTrunc requires 'binSize' to be a positive integer, but got 0 (code 2)"},
		{`{"$dateTrunc": {"date": "$d", "unit": "day", "binSize": 2.5}}`, "ERR $dateTrunc requires 'binSize' to be a positive integer, but got 2.5 (code 2)"},
		{`{"$dateTrunc": {"date": "$d", "unit": "week", "startOfWeek": "noday"}}`, "ERR $dateTrunc parameter 'startOfWeek' value cannot be recognized as a day of a week: noday (code 2)"},
		{`{"$dateTrunc": {"date": "$d"}}`, "ERR Missing 'unit' parameter to $dateTrunc (code 9)"},
		{`{"$dateTrunc": {"date": "$d", "unit": "day", "bin": 1}}`, "ERR Unrecognized argument to $dateTrunc: bin (code 9)"},
		{`{"$dateTrunc": "$d"}`, "ERR $dateTrunc only supports an object as its argument (code 9)"},
		// $dateAdd and $dateSubtract
		{`{"$dateAdd": {"startDate": ` + d("2020-10-31T12:10:05Z") + `, "unit": "month", "amount": 1}}`, wantDate("2020-11-30T12:10:05Z")},
		{`{"$dateSubtract": {"startDate": ` + d("2021-03-31T12:10:05Z") + `, "unit": "month", "amount": 1}}`, wantDate("2021-02-28T12:10:05Z")},
		{`{"$dateAdd": {"startDate": ` + d("2021-03-13T15:00:00Z") + `, "unit": "day", "amount": 1, "timezone": "America/New_York"}}`, wantDate("2021-03-14T14:00:00Z")},
		{`{"$dateAdd": {"startDate": ` + d("2021-03-13T15:00:00Z") + `, "unit": "hour", "amount": 24, "timezone": "America/New_York"}}`, wantDate("2021-03-14T15:00:00Z")},
		{`{"$dateAdd": {"startDate": "$d", "unit": "millisecond", "amount": 2.0}}`, wantDate("2026-03-08T07:30:15.002Z")},
		{`{"$dateAdd": {"startDate": "$d", "unit": "day", "amount": 2.5}}`, "ERR invalid $dateAdd 'amount' parameter value: 2.5 (code 2)"},
		{`{"$dateAdd": {"startDate": "$d", "unit": "day", "amount": "1"}}`, `ERR invalid $dateAdd 'amount' parameter value: "1" (code 2)`},
		{`{"$dateAdd": {"startDate": "$d", "unit": "day", "amount": null}}`, nullOut},
		{`{"$dateAdd": {"startDate": "$d", "unit": "year", "amount": {"$numberLong": "9000000000"}}}`, "ERR $dateAdd overflowed (code 2)"},
		{`{"$dateAdd": {"startDate": "$d", "unit": "day"}}`, "ERR Missing 'amount' parameter to $dateAdd (code 9)"},
		// $dateDiff
		{`{"$dateDiff": {"startDate": ` + d("2010-01-01T00:00:00Z") + `, "endDate": ` + d("2011-07-01T00:00:00Z") + `, "unit": "month"}}`, `{"v":{"$numberLong":"18"}}`},
		{`{"$dateDiff": {"startDate": ` + d("2022-12-31T20:00:00Z") + `, "endDate": ` + d("2023-01-01T02:00:00Z") + `, "unit": "year"}}`, `{"v":{"$numberLong":"1"}}`},
		{`{"$dateDiff": {"startDate": ` + d("2021-01-01T00:00:00Z") + `, "endDate": ` + d("2021-01-31T00:00:00Z") + `, "unit": "week", "startOfWeek": "friday"}}`, `{"v":{"$numberLong":"4"}}`},
		{`{"$dateDiff": {"startDate": ` + d("2026-03-08T06:00:00Z") + `, "endDate": ` + d("2026-03-08T08:00:00Z") + `, "unit": "hour", "timezone": "$tz"}}`, `{"v":{"$numberLong":"2"}}`},
		{`{"$dateDiff": {"startDate": "$d", "endDate": "$n", "unit": "day"}}`, nullOut},
		// $dateToString
		{`{"$dateToString": {"date": ` + d("2014-01-01T08:15:39.736Z") + `}}`, `{"v":"2014-01-01T08:15:39.736Z"}`},
		{`{"$dateToString": {"date": ` + d("2014-01-01T08:15:39.736Z") + `, "timezone": "America/New_York"}}`, `{"v":"2014-01-01T03:15:39.736"}`},
		{`{"$dateToString": {"date": ` + d("2014-01-01T08:15:39.736Z") + `, "timezone": "UTC"}}`, `{"v":"2014-01-01T08:15:39.736Z"}`},
		{`{"$dateToString": {"date": ` + d("2014-01-01T08:15:39.736Z") + `, "format": "%H:%M:%S:%L%z", "timezone": "+04:30"}}`, `{"v":"12:45:39:736+0430"}`},
		{`{"$dateToString": {"date": ` + d("2014-01-01T08:15:39.736Z") + `, "format": "%Z %w %u %b %B", "timezone": "America/New_York"}}`, `{"v":"-300 4 3 Jan January"}`},
		{`{"$dateToString": {"date": "$missing", "onNull": "none"}}`, `{"v":"none"}`},
		{`{"$dateToString": {"date": "$n", "onNull": "$missing"}}`, "missing"},
		{`{"$dateToString": {"date": "$d", "format": null}}`, nullOut},
		{`{"$dateToString": {"date": "$d", "format": "%Q"}}`, "ERR $dateToString: invalid format character '%Q' in format string (code 9)"},
		{`{"$dateToString": {"date": "$d", "format": 5}}`, "ERR $dateToString requires that 'format' be a string, found: int (code 2)"},
		{`{"$dateToString": {"date": "$d", "timezone": "$badtz"}}`, `ERR unrecognized time zone identifier: "Mars/Base" (code 40485)`},
		{`{"$dateToString": {"date": "$d", "timezone": "$numtz"}}`, "ERR timezone must evaluate to a string, found int (code 40517)"},
		{`{"$hour": {"date": "$d", "timezone": "+05:"}}`, `ERR unrecognized time zone identifier: "+05:" (code 40485)`},
		{`{"$hour": {"date": "$d", "timezone": "+99"}}`, `ERR unrecognized time zone identifier: "+99" (code 40485)`},
		{`{"$hour": {"date": "$d", "timezone": "+0530"}}`, `{"v":{"$numberInt":"13"}}`},
		// $toDate
		{`{"$toDate": 1772955015000}`, wantDate("2026-03-08T07:30:15Z")},
		{`{"$toDate": {"$numberLong": "-1"}}`, wantDate("1969-12-31T23:59:59.999Z")},
		{`{"$toDate": 1.5e3}`, wantDate("1970-01-01T00:00:01.5Z")},
		{`{"$toDate": "2026-03-08"}`, wantDate("2026-03-08T00:00:00Z")},
		{`{"$toDate": "2026-03-08T07:30:15.123456+05:30"}`, wantDate("2026-03-08T02:00:15.123Z")},
		{`{"$toDate": "2026-03-08 07:30Z"}`, wantDate("2026-03-08T07:30:00Z")},
		{`{"$toDate": "2026-02-30"}`, "ERR Error parsing date string '2026-02-30' (code 241)"},
		{`{"$toDate": "yesterday"}`, "ERR Error parsing date string 'yesterday' (code 241)"},
		{`{"$toDate": "$flag"}`, "ERR Unsupported conversion from bool to date in $convert with no onError value (code 241)"},
		{`{"$toDate": {"$numberDouble": "NaN"}}`, "ERR Attempt to convert NaN value to integer type in $convert with no onError value (code 241)"},
		{`{"$toDate": [1, 2]}`, "ERR Expression $toDate takes exactly 1 arguments. 2 were passed in. (code 16020)"},
		// $strftime
		{`{"$strftime": {"format": "%Y-%m-%d", "date": "2026-01-31", "modifiers": ["+1 month", "floor"]}}`, `{"v":"2026-02-28"}`},
		{`{"$strftime": {"format": "%Y-%m-%d", "date": "2026-01-31", "modifiers": ["+1 month"]}}`, `{"v":"2026-03-03"}`},
		{`{"$strftime": {"format": "%w %u %W %U %V %G", "date": "2024-12-30"}}`, `{"v":"1 1 53 52 01 2025"}`},
		{`{"$strftime": {"format": "%Y", "date": 1772323200}}`, nullOut},
		{`{"$strftime": {"format": "%Y", "date": 1772323200, "modifiers": ["unixepoch"]}}`, `{"v":"2026"}`},
		{`{"$strftime": {"format": "%J", "date": "2000-01-01T12:00:00Z", "as": "real"}}`, `{"v":{"$numberDouble":"2.451545E+06"}}`},
		{`{"$strftime": {"format": "%J", "date": "2026-03-01 10:00:00.123", "as": "real"}}`, `{"v":{"$numberDouble":"2.4611009166680905E+06"}}`},
		{`{"$strftime": {"format": "%H", "date": "$d", "as": "int"}}`, `{"v":{"$numberLong":"7"}}`},
		{`{"$strftime": {"format": "%f", "date": "$d", "as": "real"}}`, `{"v":{"$numberDouble":"15.0"}}`},
		{`{"$strftime": {"format": "%Q", "date": "$d"}}`, nullOut},
		{`{"$strftime": {"format": "%Y", "date": "$d", "modifiers": ["bogus"]}}`, nullOut},
		{`{"$strftime": {"format": "%Y", "date": "$d", "modifiers": [null]}}`, nullOut},
		{`{"$strftime": {"format": "%Y", "date": "$d", "modifiers": "$n"}}`, nullOut},
		{`{"$strftime": {"format": "%Y", "date": "$flag"}}`, nullOut},
		{`{"$strftime": {"format": "%Y", "date": "$d", "modifiers": ["localtime"]}}`, "ERR $strftime: the localtime and utc modifiers depend on the server's time zone (code 2)"},
		{`{"$strftime": {"format": "%Y", "date": "$d", "modifiers": "x"}}`, "ERR $strftime requires 'modifiers' to be an array, found string (code 2)"},
		{`{"$strftime": {"format": "%Y", "date": "$d", "as": "$s"}}`, `ERR $strftime requires 'as' to be the constant "text", "int" or "real" (code 9)`},
		{`{"$strftime": {"format": "%Y"}}`, "ERR Missing 'date' parameter to $strftime (code 9)"},
	} {
		if got := evalOn(t, tc.expr, root); got != tc.want {
			t.Errorf("%s\n  got  %s\n  want %s", tc.expr, got, tc.want)
		}
	}
}

func TestSwitch(t *testing.T) {
	root := mustMarshal(t, bson.D{{Key: "x", Value: int32(5)}})
	for _, tc := range []struct{ expr, want string }{
		{`{"$switch": {"branches": [{"case": {"$lt": ["$x", 3]}, "then": "low"}, {"case": {"$lt": ["$x", 10]}, "then": "mid"}], "default": "high"}}`, `{"v":"mid"}`},
		{`{"$switch": {"branches": [{"case": {"$gt": ["$x", 10]}, "then": "high"}], "default": "other"}}`, `{"v":"other"}`},
		{`{"$switch": {"branches": [{"case": {"$gt": ["$x", 10]}, "then": "high"}], "default": null}}`, nullOut},
		{`{"$switch": {"branches": [{"case": true, "then": "first"}, {"case": true, "then": {"$divide": [1, 0]}}]}}`, `{"v":"first"}`},
		{`{"$switch": {"branches": [{"case": "$missing", "then": 1}, {"case": 0, "then": 2}, {"case": "", "then": 3}]}}`, `{"v":{"$numberInt":"3"}}`},
		{`{"$switch": {"branches": [{"case": {"$gt": ["$x", 10]}, "then": "high"}]}}`, "ERR $switch could not find a matching branch for an input, and no default was specified. (code 40066)"},
		{`{"$switch": {"branches": []}}`, "ERR $switch requires at least one branch. (code 9)"},
		{`{"$switch": {"default": 1}}`, "ERR $switch requires at least one branch. (code 9)"},
		{`{"$switch": {"branches": [{"case": true}]}}`, "ERR $switch requires each branch have a 'then' expression. (code 9)"},
		{`{"$switch": {"branches": [{"then": 1}]}}`, "ERR $switch requires each branch have a 'case' expression (code 9)"},
		{`{"$switch": {"branches": [{"case": true, "then": 1, "else": 2}]}}`, "ERR $switch found an unknown argument to a branch: else (code 9)"},
		{`{"$switch": {"branches": [{"case": true, "then": 1}], "otherwise": 2}}`, "ERR $switch found an unknown argument: otherwise (code 9)"},
		{`{"$switch": {"branches": {"case": true, "then": 1}}}`, "ERR $switch expected an array for 'branches', found: object (code 9)"},
		{`{"$switch": {"branches": [1]}}`, "ERR $switch expected each branch to be an object, found: int (code 9)"},
		{`{"$switch": [1]}`, "ERR $switch requires an object as an argument, found: array (code 9)"},
	} {
		if got := evalOn(t, tc.expr, root); got != tc.want {
			t.Errorf("%s\n  got  %s\n  want %s", tc.expr, got, tc.want)
		}
	}
}

// TestConstantTimezoneResolvedOnce counts zone lookups through the
// tzLoad hook: a constant timezone resolves at compile time only, a
// computed one at every evaluation.
func TestConstantTimezoneResolvedOnce(t *testing.T) {
	calls := 0
	old := tzLoad
	tzLoad = func(name string) (*time.Location, error) {
		calls++
		return old(name)
	}
	defer func() { tzLoad = old }()
	root := dateRoot(t)
	for _, tc := range []struct {
		expr          string
		compile, each int
	}{
		{`{"$hour": {"date": "$d", "timezone": "America/New_York"}}`, 1, 0},
		{`{"$dateTrunc": {"date": "$d", "unit": "day", "timezone": "Asia/Kolkata"}}`, 1, 0},
		{`{"$dateToString": {"date": "$d", "timezone": "+05:30"}}`, 1, 0},
		{`{"$hour": "$d"}`, 0, 0},
		{`{"$hour": {"date": "$d", "timezone": "$tz"}}`, 0, 1},
		{`{"$dateDiff": {"startDate": "$d", "endDate": "$d", "unit": "day", "timezone": "$tz"}}`, 0, 1},
	} {
		calls = 0
		ex, err := CompileExpr(ej(t, `{"e": `+tc.expr+`}`).Lookup("e"))
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		if calls != tc.compile {
			t.Errorf("%s: %d lookups at compile time, want %d", tc.expr, calls, tc.compile)
		}
		calls = 0
		for range 100 {
			if _, err := Eval(ex, root); err != nil {
				t.Fatalf("%s: %v", tc.expr, err)
			}
		}
		if calls != 100*tc.each {
			t.Errorf("%s: %d lookups in 100 evaluations, want %d", tc.expr, calls, 100*tc.each)
		}
	}
}

func TestCompileExprNow(t *testing.T) {
	ex, err := CompileExpr(ej(t, `{"e": "$$NOW"}`).Lookup("e"))
	if err != nil {
		t.Fatal(err)
	}
	v, err := Eval(ex, nil)
	if err != nil || v.Type != bson.TypeDateTime {
		t.Fatalf("$$NOW = %v, %v", v, err)
	}
	if d := time.Since(time.UnixMilli(dateMS(v))); d < 0 || d > time.Second {
		t.Errorf("$$NOW is %v away from time.Now", d)
	}
	if got := evalOn(t, `"$$NOW.x"`, nil); got != "missing" {
		t.Errorf("$$NOW.x = %s", got)
	}
}

// TestNowInPipeline: $$NOW is Options.Now in $addFields, $group and
// $project of one pipeline, and without Options.Now one value in every
// stage, which the plan's Options then carry.
func TestNowInPipeline(t *testing.T) {
	e := newEnv(t)
	c := e.coll("test.now")
	e.insert(c, mustMarshal(t, bson.D{{Key: "_id", Value: int32(1)}}), mustMarshal(t, bson.D{{Key: "_id", Value: int32(2)}}))
	pipeline := `[
		{"$addFields": {"a": "$$NOW"}},
		{"$group": {"_id": "$$NOW", "a": {"$first": "$a"}, "g": {"$max": "$$NOW"}}},
		{"$project": {"a": 1, "g": 1, "p": "$$NOW", "sameDay": {"$eq": [{"$dateTrunc": {"date": "$$NOW", "unit": "day"}}, {"$dateTrunc": {"date": "$a", "unit": "day"}}]}}}
	]`
	check := func(o Options) time.Time {
		t.Helper()
		p, docs, err := e.aggregate(c, pipeline, o)
		if err != nil {
			t.Fatal(err)
		}
		if len(docs) != 1 {
			t.Fatalf("%d groups, want 1: %v", len(docs), ejsonList(docs))
		}
		d := docs[0]
		want := p.Options().Now.UnixMilli()
		for _, f := range []string{"_id", "a", "g", "p"} {
			v := d.Lookup(f)
			if v.Type != bson.TypeDateTime || dateMS(v) != want {
				t.Errorf("%s = %s, want %d", f, ejsonOf(d), want)
			}
		}
		if v := d.Lookup("sameDay"); v.Type != bson.TypeBoolean || !v.Boolean() {
			t.Errorf("sameDay = %s", ejsonOf(d))
		}
		return p.Options().Now
	}
	fixed := time.Date(2026, 3, 8, 7, 30, 15, 250e6, time.UTC)
	if got := check(Options{Now: fixed}); !got.Equal(fixed) {
		t.Errorf("plan Now = %v, want %v", got, fixed)
	}
	if got := check(Options{}); time.Since(got) > time.Minute || time.Since(got) < 0 {
		t.Errorf("plan Now = %v, not the time of the call", got)
	}
}

func TestSQLiteCasts(t *testing.T) {
	for _, tc := range []struct {
		in string
		i  int64
		f  float64
	}{
		{"1e3", 1, 1000}, {" 12x", 12, 12}, {"-0012.9", -12, -12.9}, {"", 0, 0}, {"9999999999999999999", 9223372036854775807, 1e19},
		{"AM", 0, 0}, {"+5", 5, 5}, {" 4", 4, 4}, {"12.5e1x", 12, 125}, {".5", 0, 0.5}, {"-", 0, 0}, {"1.5e", 1, 1.5},
		{"-9999999999999999999", -9223372036854775808, -1e19},
	} {
		if got := sqliteCastInt(tc.in); got != tc.i {
			t.Errorf("CAST(%q AS INTEGER) = %d, want %d", tc.in, got, tc.i)
		}
		if got := sqliteCastReal(tc.in); got != tc.f {
			t.Errorf("CAST(%q AS REAL) = %v, want %v", tc.in, got, tc.f)
		}
	}
}
