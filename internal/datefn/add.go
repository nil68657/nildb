package datefn

import "time"

// Add is $dateAdd: amount units added to ms (a negative amount subtracts,
// which is $dateSubtract).
//
// Hour and smaller units add fixed milliseconds. Day and week add local
// calendar days in loc, so in America/New_York 2021-03-13T15:00Z plus one
// day is 2021-03-14T14:00Z while plus 24 hours is 15:00Z. Month, quarter
// and year keep the local time of day and clamp to the last day of the
// target month: 2020-10-31 plus one month is 2020-11-30, where
// Time.AddDate would carry to 2020-12-01. A local time that falls in a DST
// gap or overlap resolves as time.Date resolves it.
func Add(ms int64, u Unit, amount int64, loc *time.Location) (int64, error) {
	if loc == nil {
		loc = time.UTC
	}
	switch u {
	case Hour, Minute, Second, Millisecond:
		d, ok := mulOK(amount, fixedMS(u))
		if !ok {
			return 0, errRange
		}
		r, ok := addOK(ms, d)
		if !ok {
			return 0, errRange
		}
		return r, nil
	case Day, Week:
		days := amount
		if u == Week {
			var ok bool
			if days, ok = mulOK(amount, 7); !ok {
				return 0, errRange
			}
		}
		d, ok := mulOK(days, msPerDay)
		if !ok {
			return 0, errRange
		}
		w, ok := addOK(wall(ms, loc), d)
		if !ok {
			return 0, errRange
		}
		return fromWall(w, loc)
	case Month, Quarter, Year:
		if amount > 12*maxYear || amount < -12*maxYear {
			return 0, errRange
		}
		months := amount
		switch u {
		case Quarter:
			months *= 3
		case Year:
			months *= 12
		}
		w := wall(ms, loc)
		days := floorDiv(w, msPerDay)
		tod := w - days*msPerDay
		y, m, d := civilFromDays(days)
		idx := y*12 + int64(m-1) + months
		ny, nm := floorDiv(idx, 12), int(floorMod(idx, 12))+1
		if ny > maxYear || ny < -maxYear {
			return 0, errRange
		}
		d = min(d, daysInMonth(ny, nm))
		return fromWall(daysFromCivil(ny, nm, d)*msPerDay+tod, loc)
	}
	return 0, errUnit
}
