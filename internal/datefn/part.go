package datefn

import "time"

// Part is a calendar field of an instant in a zone, the result of $year,
// $hour, $week and the other date-part operators.
type Part uint8

const (
	PartYear Part = iota + 1
	PartMonth
	PartDayOfMonth
	PartHour
	PartMinute
	PartSecond
	PartMillisecond
	PartDayOfWeek    // 1 Sunday .. 7 Saturday
	PartDayOfYear    // 1 .. 366
	PartWeek         // 0 .. 53, strftime %U
	PartISOWeek      // 1 .. 53
	PartISOWeekYear  // the year PartISOWeek belongs to
	PartISODayOfWeek // 1 Monday .. 7 Sunday
)

// fields is an instant read on the local wall clock.
type fields struct {
	days        int64 // local day number since 1970-01-01
	tod         int64 // milliseconds into the local day
	year        int64
	month, day  int
	wdSun       int // 0 Sunday .. 6 Saturday
	yday0       int // 0-based day of the year
	isoWeek     int
	isoWeekYear int64
}

func readFields(ms int64, loc *time.Location) fields {
	w := wall(ms, loc)
	var f fields
	f.days = floorDiv(w, msPerDay)
	f.tod = w - f.days*msPerDay
	f.year, f.month, f.day = civilFromDays(f.days)
	f.wdSun = int(floorMod(f.days+4, 7)) // 1970-01-01 was a Thursday
	f.yday0 = int(f.days - daysFromCivil(f.year, 1, 1))
	// The ISO week is the week of the Thursday in the same Monday-start week.
	thu := f.days - int64((f.wdSun+6)%7) + 3
	ty, _, _ := civilFromDays(thu)
	f.isoWeekYear = ty
	f.isoWeek = int((thu-daysFromCivil(ty, 1, 1))/7) + 1
	return f
}

// DatePart returns part p of ms in loc (nil means UTC).
func DatePart(ms int64, p Part, loc *time.Location) int32 {
	if loc == nil {
		loc = time.UTC
	}
	w := wall(ms, loc)
	days := floorDiv(w, msPerDay)
	tod := w - days*msPerDay
	switch p {
	case PartHour:
		return int32(tod / msPerHour)
	case PartMinute:
		return int32(tod / msPerMinute % 60)
	case PartSecond:
		return int32(tod / msPerSecond % 60)
	case PartMillisecond:
		return int32(tod % msPerSecond)
	case PartDayOfWeek:
		return int32(floorMod(days+4, 7) + 1)
	case PartISODayOfWeek:
		return int32((floorMod(days+4, 7)+6)%7 + 1)
	case PartYear, PartMonth, PartDayOfMonth:
		y, m, d := civilFromDays(days)
		switch p {
		case PartYear:
			return int32(y)
		case PartMonth:
			return int32(m)
		}
		return int32(d)
	}
	f := readFields(ms, loc)
	switch p {
	case PartDayOfYear:
		return int32(f.yday0 + 1)
	case PartWeek:
		return int32((f.yday0 + 7 - f.wdSun) / 7)
	case PartISOWeek:
		return int32(f.isoWeek)
	case PartISOWeekYear:
		return int32(f.isoWeekYear)
	}
	return 0
}
