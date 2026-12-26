// Package datefn is NilDB's date arithmetic, with no store or BSON in
// sight: MongoDB's $dateTrunc, $dateAdd, $dateDiff, date parts and
// $dateToString formats (design section 6), SQLite's time values,
// modifiers and strftime (a port of SQLite's public-domain date.c), and a
// bin cache for sorted input.
//
// Instants are int64 Unix milliseconds, the value of a BSON date.
// Calendar work happens on the local wall clock of a *time.Location, which
// callers resolve with tzdb.Load; time.UTC takes integer fast paths.
package datefn

import (
	"errors"
	"math"
	"strconv"
	"sync"
	"time"
)

// Unit is a $dateTrunc, $dateAdd or $dateDiff unit.
type Unit uint8

const (
	Year Unit = iota + 1
	Quarter
	Month
	Week
	Day
	Hour
	Minute
	Second
	Millisecond
)

var unitNames = [...]string{"", "year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond"}

// String returns the MongoDB spelling of u.
func (u Unit) String() string {
	if int(u) < len(unitNames) && u != 0 {
		return unitNames[u]
	}
	return "unit(" + strconv.Itoa(int(u)) + ")"
}

// ParseUnit reads MongoDB's spellings, "year" to "millisecond", exactly.
func ParseUnit(s string) (Unit, bool) {
	for u := Year; u <= Millisecond; u++ {
		if unitNames[u] == s {
			return u, true
		}
	}
	return 0, false
}

var weekdays = [...]string{"sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"}

// ParseWeekday reads "monday" or "mon" and so on, ignoring ASCII case, as
// $dateTrunc's and $dateDiff's startOfWeek.
func ParseWeekday(s string) (time.Weekday, bool) {
	for d, name := range weekdays {
		if stricmp(s, name) || stricmp(s, name[:3]) {
			return time.Weekday(d), true
		}
	}
	return 0, false
}

const (
	msPerSecond = 1000
	msPerMinute = 60 * msPerSecond
	msPerHour   = 60 * msPerMinute
	msPerDay    = 24 * msPerHour

	// day2000 is 2000-01-01 as days since 1970-01-01, the reference of
	// $dateTrunc's bins.
	day2000 = 10957
	// ms2000 is 2000-01-01T00:00:00Z.
	ms2000 = day2000 * msPerDay
	// maxYear bounds the years datefn builds, inside both time.Time's range
	// and the int64 milliseconds of a BSON date (about 292,277,026 years
	// either side of 1970).
	maxYear = 292_000_000
)

var (
	errRange   = errors.New("date is outside the range of a BSON date")
	errBinSize = errors.New("binSize must be a positive integer")
	errUnit    = errors.New("unit is not supported here")
)

// fixedMS is the length of a sub-day unit.
func fixedMS(u Unit) int64 {
	switch u {
	case Hour:
		return msPerHour
	case Minute:
		return msPerMinute
	case Second:
		return msPerSecond
	case Millisecond:
		return 1
	}
	return 0
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

func floorMod(a, b int64) int64 { return a - floorDiv(a, b)*b }

func addOK(a, b int64) (int64, bool) {
	s := a + b
	return s, (s > a) == (b > 0)
}

func mulOK(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	p := a * b
	return p, p/b == a && !(a == -1 && b == math.MinInt64) && !(b == -1 && a == math.MinInt64)
}

// daysFromCivil is the day number (days since 1970-01-01) of a proleptic
// Gregorian date; months outside 1-12 are not accepted.
func daysFromCivil(y int64, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := floorDiv(y, 400)
	yoe := y - era*400
	mp := int64((m + 9) % 12)
	doy := (153*mp+2)/5 + int64(d) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// civilFromDays is the inverse of daysFromCivil.
func civilFromDays(z int64) (y int64, m, d int) {
	z += 719468
	era := floorDiv(z, 146097)
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

func daysInMonth(y int64, m int) int {
	switch m {
	case 4, 6, 9, 11:
		return 30
	case 2:
		if y%4 == 0 && (y%100 != 0 || y%400 == 0) {
			return 29
		}
		return 28
	}
	return 31
}

// wall returns the local wall-clock reading of ms in loc, as milliseconds
// of a UTC calendar: ms plus the zone offset in force at ms.
func wall(ms int64, loc *time.Location) int64 {
	if loc == time.UTC {
		return ms
	}
	_, off := time.UnixMilli(ms).In(loc).Zone()
	w, ok := addOK(ms, int64(off)*msPerSecond)
	if !ok {
		return ms
	}
	return w
}

// localDay is the day number of ms's local date in loc.
func localDay(ms int64, loc *time.Location) int64 { return floorDiv(wall(ms, loc), msPerDay) }

var (
	minTime = time.UnixMilli(math.MinInt64)
	maxTime = time.UnixMilli(math.MaxInt64)
)

func timeMS(t time.Time) (int64, error) {
	if t.Before(minTime) || t.After(maxTime) {
		return 0, errRange
	}
	return t.UnixMilli(), nil
}

// dayStart returns the first instant of local day number days in loc.
// time.Date gives 23:00 of the day before for a midnight that does not
// exist (America/Santiago 2026-09-06, America/Havana 2026-03-08); the day
// then starts where that zone period ends. Where midnight happens twice,
// the day starts at the earlier one.
func dayStart(days int64, loc *time.Location) (int64, error) {
	if loc == time.UTC {
		ms, ok := mulOK(days, msPerDay)
		if !ok {
			return 0, errRange
		}
		return ms, nil
	}
	y, m, d := civilFromDays(days)
	if y > maxYear || y < -maxYear {
		return 0, errRange
	}
	// Fast path: read midnight with the offset in force at the wall time
	// taken as an instant; when that instant has the same offset and its
	// zone period covers a day either side, no transition can move or
	// repeat midnight.
	w0 := days * msPerDay
	_, off := time.UnixMilli(w0).In(loc).Zone()
	if c, ok := addOK(w0, -int64(off)*msPerSecond); ok {
		tc := time.UnixMilli(c).In(loc)
		_, offC := tc.Zone()
		start, end := tc.ZoneBounds()
		if offC == off && (start.IsZero() || start.UnixMilli() <= c-msPerDay) && (end.IsZero() || end.UnixMilli() > c+msPerDay) {
			return c, nil
		}
	}
	t := time.Date(int(y), time.Month(m), d, 0, 0, 0, 0, loc)
	ms, err := timeMS(t)
	if err != nil {
		return 0, err
	}
	switch got := localDay(ms, loc); {
	case got < days:
		_, end := t.ZoneBounds()
		if end.IsZero() {
			return 0, errRange
		}
		return timeMS(end)
	case got == days:
		start, _ := t.ZoneBounds()
		if start.IsZero() {
			return ms, nil
		}
		_, prevOff := start.Add(-time.Millisecond).Zone()
		c := days*msPerDay - int64(prevOff)*msPerSecond
		if c < start.UnixMilli() && localDay(c, loc) == days {
			return c, nil
		}
	}
	return ms, nil
}

// fromWall resolves a local wall-clock reading to an instant, the way
// time.Date does (and so Time.AddDate): inside a DST gap or overlap it
// picks one of the two offsets.
func fromWall(w int64, loc *time.Location) (int64, error) {
	if loc == time.UTC {
		return w, nil
	}
	days := floorDiv(w, msPerDay)
	tod := w - days*msPerDay
	y, m, d := civilFromDays(days)
	if y > maxYear || y < -maxYear {
		return 0, errRange
	}
	return timeMS(time.Date(int(y), time.Month(m), d, 0, 0, 0, int(tod)*int(time.Millisecond), loc))
}

// refs caches subDayRef per location.
var refs sync.Map // *time.Location -> int64

// subDayRef is 2000-01-01T00:00 local in loc, the origin of sub-day bins
// and of $dateDiff's hour, minute and second boundaries (design 6.2).
func subDayRef(loc *time.Location) int64 {
	if loc == time.UTC {
		return ms2000
	}
	if v, ok := refs.Load(loc); ok {
		return v.(int64)
	}
	ref, err := dayStart(day2000, loc)
	if err != nil {
		ref = ms2000
	}
	refs.Store(loc, ref)
	return ref
}

// weekRef is the day number of the first startOfWeek on or after
// 2000-01-01, a Saturday: 2000-01-02 for Sunday, 2000-01-03 for Monday.
func weekRef(sow time.Weekday) int64 {
	return day2000 + int64((int(sow)-int(time.Saturday)+7)%7)
}
