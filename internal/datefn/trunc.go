package datefn

import (
	"math"
	"time"
)

// Trunc is $dateTrunc: the lower bound of ms's bin (design section 6.2).
//
// Day and larger units count local calendar bins from 2000-01-01 in loc:
// days since 2000-01-01, months since 2000-01, quarters and years; week
// counts from the first startOfWeek on or after 2000-01-01. A bin starts
// at local midnight of its first day, or at the first instant of that day
// when midnight is skipped.
//
// Hour, minute and second count fixed milliseconds from 2000-01-01T00:00
// local in loc, so 2-hour bins in America/New_York sit on even EST hours
// all year and do not move at DST changes. MongoDB's documentation names
// only the reference date; this alignment is provisional row P1 of the
// design's section 1.3.
//
// Millisecond is refused, as MongoDB documents; binSize must be positive.
func Trunc(ms int64, u Unit, binSize int64, loc *time.Location, startOfWeek time.Weekday) (int64, error) {
	lo, _, err := bin(ms, u, binSize, loc, startOfWeek, false)
	return lo, err
}

// bin returns the bounds [lo, hi) of ms's bin. hi is computed only when
// needHi is set, and is math.MaxInt64 when the next bin starts past the
// range of a BSON date.
func bin(ms int64, u Unit, size int64, loc *time.Location, sow time.Weekday, needHi bool) (lo, hi int64, err error) {
	if size <= 0 {
		return 0, 0, errBinSize
	}
	if loc == nil {
		loc = time.UTC
	}
	switch u {
	case Hour, Minute, Second:
		lo, hi, ok := binStart(ms, subDayRef(loc), fixedMS(u), size)
		if !ok {
			return 0, 0, errRange
		}
		return lo, hi, nil
	case Day, Week:
		ref, unit := int64(day2000), int64(1)
		if u == Week {
			ref, unit = weekRef(sow), 7
		}
		first, next, ok := binStart(localDay(ms, loc), ref, unit, size)
		if !ok {
			return 0, 0, errRange
		}
		if lo, err = dayStart(first, loc); err != nil {
			return 0, 0, err
		}
		hi = math.MaxInt64
		if needHi && next != math.MaxInt64 {
			if h, err := dayStart(next, loc); err == nil {
				hi = h
			}
		}
		return lo, hi, nil
	case Month, Quarter, Year:
		unit := int64(1)
		switch u {
		case Quarter:
			unit = 3
		case Year:
			unit = 12
		}
		y, m, _ := civilFromDays(localDay(ms, loc))
		idx := (y-2000)*12 + int64(m-1)
		first, next, ok := binStart(idx, 0, unit, size)
		if !ok {
			return 0, 0, errRange
		}
		if lo, err = monthStart(first, loc); err != nil {
			return 0, 0, err
		}
		hi = math.MaxInt64
		if needHi && next != math.MaxInt64 {
			if h, err := monthStart(next, loc); err == nil {
				hi = h
			}
		}
		return lo, hi, nil
	}
	return 0, 0, errUnit
}

// binStart returns ref + floor((x-ref)/w)*w for w = unit*size, and the
// next bin's start (math.MaxInt64 when it overflows); ok is false when
// the bin's start leaves int64.
func binStart(x, ref, unit, size int64) (lo, hi int64, ok bool) {
	d, ok := addOK(x, -ref)
	if !ok {
		return 0, 0, false
	}
	w, ok := mulOK(unit, size)
	if !ok {
		// One bin holds every value from ref on; the bin before it starts
		// before the smallest int64.
		if d >= 0 {
			return ref, math.MaxInt64, true
		}
		return 0, 0, false
	}
	s, ok := addOK(d, -floorMod(d, w))
	if !ok {
		return 0, 0, false
	}
	if lo, ok = addOK(ref, s); !ok {
		return 0, 0, false
	}
	if hi, ok = addOK(lo, w); !ok {
		hi = math.MaxInt64
	}
	return lo, hi, true
}

// monthStart is the first instant of month idx, counted from 2000-01.
func monthStart(idx int64, loc *time.Location) (int64, error) {
	y := 2000 + floorDiv(idx, 12)
	if y > maxYear || y < -maxYear {
		return 0, errRange
	}
	return dayStart(daysFromCivil(y, int(floorMod(idx, 12))+1, 1), loc)
}
