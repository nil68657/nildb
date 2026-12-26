package datefn

import (
	"errors"
	"strconv"
	"strings"
	"time"
)

var (
	monthAbbr = [...]string{"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
	monthName = [...]string{"January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"}
)

// FormatMongo is $dateToString's format language, from the MongoDB
// manual's table:
//
//	%b Jan   %B January   %d 01-31   %G ISO year   %H 00-23   %j 001-366
//	%L 000-999 (milliseconds)   %m 01-12   %M 00-59   %S 00-59
//	%u 1-7, Monday 1   %U 00-53, weeks from Sunday   %V 01-53 (ISO)
//	%w 1-7, Sunday 1   %Y year   %z +hhmm   %Z offset in minutes   %% %
//
// %w counts from 1 as $dateToString documents, unlike SQLite's and
// $dateFromString's 0-6. %Y and %G print four digits and refuse a year
// outside 0 to 9999. The error texts are written for users.
func FormatMongo(ms int64, format string, loc *time.Location) (string, error) {
	if loc == nil {
		loc = time.UTC
	}
	f := readFields(ms, loc)
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		c := format[i]
		if c != '%' {
			b.WriteByte(c)
			continue
		}
		i++
		if i == len(format) {
			return "", errors.New("unmatched '%' at end of format string")
		}
		switch c = format[i]; c {
		case 'b':
			b.WriteString(monthAbbr[f.month-1])
		case 'B':
			b.WriteString(monthName[f.month-1])
		case 'd':
			pad0(&b, f.day, 2)
		case 'G':
			if f.isoWeekYear < 0 || f.isoWeekYear > 9999 {
				return "", yearError(f.isoWeekYear)
			}
			pad0(&b, int(f.isoWeekYear), 4)
		case 'H':
			pad0(&b, int(f.tod/msPerHour), 2)
		case 'j':
			pad0(&b, f.yday0+1, 3)
		case 'L':
			pad0(&b, int(f.tod%msPerSecond), 3)
		case 'm':
			pad0(&b, f.month, 2)
		case 'M':
			pad0(&b, int(f.tod/msPerMinute%60), 2)
		case 'S':
			pad0(&b, int(f.tod/msPerSecond%60), 2)
		case 'u':
			b.WriteByte(byte('0' + (f.wdSun+6)%7 + 1))
		case 'U':
			pad0(&b, (f.yday0+7-f.wdSun)/7, 2)
		case 'V':
			pad0(&b, f.isoWeek, 2)
		case 'w':
			b.WriteByte(byte('0' + f.wdSun + 1))
		case 'Y':
			if f.year < 0 || f.year > 9999 {
				return "", yearError(f.year)
			}
			pad0(&b, int(f.year), 4)
		case 'z', 'Z':
			off := int((wall(ms, loc) - ms) / msPerMinute)
			if c == 'Z' {
				// The manual's example prints +04:30 as "270" and New York
				// in winter as "-300".
				b.WriteString(strconv.Itoa(off))
				break
			}
			if off < 0 {
				b.WriteByte('-')
				off = -off
			} else {
				b.WriteByte('+')
			}
			pad0(&b, off/60, 2)
			pad0(&b, off%60, 2)
		case '%':
			b.WriteByte('%')
		default:
			return "", errors.New("invalid format character '%" + string(rune(c)) + "' in format string")
		}
	}
	return b.String(), nil
}

func yearError(y int64) error {
	return errors.New("the date's year " + strconv.FormatInt(y, 10) + " is outside the 0 to 9999 that %Y and %G can print")
}

// DefaultMongoFormat is $dateToString's format when none is given. zoned
// selects the default format without the trailing Z, which the manual
// uses when the timezone is given and is not UTC (7.1 and later).
func DefaultMongoFormat(zoned bool) string {
	if zoned {
		return "%Y-%m-%dT%H:%M:%S.%L"
	}
	return "%Y-%m-%dT%H:%M:%S.%LZ"
}
