package datefn

import "time"

// Diff is $dateDiff: the number of unit boundaries crossed going from
// startMS to endMS, negative when endMS comes first. Six hours from
// 2022-12-31T20:00Z to 2023-01-01T02:00Z cross one year boundary.
//
// Year counts local years; quarter and month count year*12+month; week
// counts floor((localDay - ref)/7) with ref the first startOfWeek on or
// after 2000-01-01; day counts local day numbers; hour, minute and second
// count boundaries on Trunc's grid from 2000-01-01T00:00 local, so a
// New York night with a DST change still counts elapsed hours.
// Millisecond is endMS - startMS.
func Diff(startMS, endMS int64, u Unit, loc *time.Location, startOfWeek time.Weekday) int64 {
	if loc == nil {
		loc = time.UTC
	}
	switch u {
	case Millisecond:
		return endMS - startMS
	case Hour, Minute, Second:
		ref, w := subDayRef(loc), fixedMS(u)
		return gridIndex(endMS, ref, w) - gridIndex(startMS, ref, w)
	case Day:
		return localDay(endMS, loc) - localDay(startMS, loc)
	case Week:
		ref := weekRef(startOfWeek)
		return floorDiv(localDay(endMS, loc)-ref, 7) - floorDiv(localDay(startMS, loc)-ref, 7)
	case Month, Quarter, Year:
		ys, ms, _ := civilFromDays(localDay(startMS, loc))
		ye, me, _ := civilFromDays(localDay(endMS, loc))
		switch u {
		case Year:
			return ye - ys
		case Quarter:
			return (ye*4 + int64(me-1)/3) - (ys*4 + int64(ms-1)/3)
		}
		return (ye*12 + int64(me)) - (ys*12 + int64(ms))
	}
	return 0
}

// gridIndex is floor((x-ref)/w) without overflowing for any int64 x.
func gridIndex(x, ref, w int64) int64 {
	qx, rx := floorDiv(x, w), floorMod(x, w)
	qr, rr := floorDiv(ref, w), floorMod(ref, w)
	k := qx - qr
	if rx < rr {
		k--
	}
	return k
}
