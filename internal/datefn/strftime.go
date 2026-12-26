// Ported from SQLite src/date.c
// (https://raw.githubusercontent.com/sqlite/sqlite/master/src/date.c,
// fetched 2026-10-20), which is in the public domain; its notice is kept
// below. This file holds strftime() and the week helpers it calls.
//
// Modified by NilDB: translated from C to Go; the printf conversions are
// written out (%02d, %06.3f, %.16g and the rest); the result is NULL for a
// year outside 0000 to 9999 (sqlite.go, finish).
//
// The original notice follows.
//
// 2003 October 31
//
// The author disclaims copyright to this source code.  In place of
// a legal notice, here is a blessing:
//
//    May you do good and not evil.
//    May you find forgiveness for yourself and forgive others.
//    May you share freely, never taking more than you give.

package datefn

import (
	"strconv"
	"strings"
)

// daysAfterJan01 is the zero-based day of the year.
func daysAfterJan01(p *dateTime) int {
	jan01 := *p
	jan01.validJD = false
	jan01.M = 1
	jan01.D = 1
	computeJD(&jan01)
	return int((p.iJD - jan01.iJD + 43200000) / 86400000)
}

// daysAfterMonday is the weekday with 0 for Monday.
func daysAfterMonday(p *dateTime) int { return int(((p.iJD + 43200000) / 86400000) % 7) }

// daysAfterSunday is the weekday with 0 for Sunday.
func daysAfterSunday(p *dateTime) int { return int(((p.iJD + 129600000) / 86400000) % 7) }

// thursdayYMD returns the date of the Thursday in x's Monday-start week,
// for %V, %G and %g.
func thursdayYMD(x *dateTime) dateTime {
	y := *x
	y.iJD += int64(3-daysAfterMonday(x)) * 86400000
	y.validYMD = false
	computeYMD(&y)
	return y
}

// Format is strftime(format, value, modifiers...) for this value, with
// SQLite's substitutions:
//
//	%d day of month 01-31        %e day of month, space-padded
//	%f seconds SS.SSS            %F YYYY-MM-DD
//	%G ISO year of %V            %g its last two digits
//	%H hour 00-24                %k hour, space-padded
//	%I hour 01-12                %l hour 1-12, space-padded
//	%j day of year 001-366       %J Julian day number
//	%m month 01-12               %M minute 00-59
//	%p AM or PM                  %P am or pm
//	%R HH:MM                     %T HH:MM:SS
//	%s seconds since 1970        %S seconds 00-59
//	%u weekday 1-7, Monday 1     %w weekday 0-6, Sunday 0
//	%U week 00-53 from Sunday    %W week 00-53 from Monday
//	%V ISO week 01-53            %Y year 0000-9999
//	%% a percent sign
//
// ok is false where SQLite returns NULL: an invalid value or an unknown
// substitution.
func (t *SQLiteTime) Format(format string) (string, bool) {
	px, ok := t.finish()
	if !ok {
		return "", false
	}
	x := *px
	computeJD(&x)
	computeYMD_HMS(&x)
	zFmt := cstr(format)
	var b strings.Builder
	for i := 0; i < len(zFmt); i++ {
		if zFmt[i] != '%' {
			b.WriteByte(zFmt[i])
			continue
		}
		i++
		switch cf := at(zFmt, i); cf {
		case 'd':
			pad0(&b, x.D, 2)
		case 'e':
			padSpace(&b, x.D, 2)
		case 'f':
			s := x.s
			if s > 59.999 {
				s = 59.999
			}
			f := strconv.FormatFloat(s, 'f', 3, 64)
			for n := len(f); n < 6; n++ {
				b.WriteByte('0')
			}
			b.WriteString(f)
		case 'F':
			pad0(&b, x.Y, 4)
			b.WriteByte('-')
			pad0(&b, x.M, 2)
			b.WriteByte('-')
			pad0(&b, x.D, 2)
		case 'G', 'g':
			y := thursdayYMD(&x)
			if cf == 'g' {
				pad0(&b, y.Y%100, 2)
			} else {
				pad0(&b, y.Y, 4)
			}
		case 'H':
			pad0(&b, x.h, 2)
		case 'k':
			padSpace(&b, x.h, 2)
		case 'I', 'l':
			h := x.h
			if h > 12 {
				h -= 12
			}
			if h == 0 {
				h = 12
			}
			if cf == 'I' {
				pad0(&b, h, 2)
			} else {
				padSpace(&b, h, 2)
			}
		case 'j':
			pad0(&b, daysAfterJan01(&x)+1, 3)
		case 'J':
			b.WriteString(formatG16(float64(x.iJD) / 86400000.0))
		case 'm':
			pad0(&b, x.M, 2)
		case 'M':
			pad0(&b, x.m, 2)
		case 'p', 'P':
			switch {
			case x.h >= 12 && cf == 'p':
				b.WriteString("PM")
			case x.h >= 12:
				b.WriteString("pm")
			case cf == 'p':
				b.WriteString("AM")
			default:
				b.WriteString("am")
			}
		case 'R':
			pad0(&b, x.h, 2)
			b.WriteByte(':')
			pad0(&b, x.m, 2)
		case 's':
			if x.useSubsec {
				b.WriteString(strconv.FormatFloat(float64(x.iJD-unixJD)/1000.0, 'f', 3, 64))
			} else {
				b.WriteString(strconv.FormatInt(x.iJD/1000-unixJD/1000, 10))
			}
		case 'S':
			pad0(&b, int(x.s), 2)
		case 'T':
			pad0(&b, x.h, 2)
			b.WriteByte(':')
			pad0(&b, x.m, 2)
			b.WriteByte(':')
			pad0(&b, int(x.s), 2)
		case 'u', 'w':
			c := byte(daysAfterSunday(&x)) + '0'
			if c == '0' && cf == 'u' {
				c = '7'
			}
			b.WriteByte(c)
		case 'U':
			pad0(&b, (daysAfterJan01(&x)-daysAfterSunday(&x)+7)/7, 2)
		case 'V':
			y := thursdayYMD(&x)
			pad0(&b, daysAfterJan01(&y)/7+1, 2)
		case 'W':
			pad0(&b, (daysAfterJan01(&x)-daysAfterMonday(&x)+7)/7, 2)
		case 'Y':
			pad0(&b, x.Y, 4)
		case '%':
			b.WriteByte('%')
		default:
			return "", false
		}
	}
	return b.String(), true
}

// Strftime is SQLite's strftime(format, value) for Unix milliseconds.
// ok false: SQLite returns NULL.
func Strftime(ms int64, format string) (s string, ok bool) {
	t := SQLiteDate(ms)
	return t.Format(format)
}

// pad0 is printf's %0<w>d.
func pad0(b *strings.Builder, v, w int) {
	s := strconv.Itoa(v)
	neg := v < 0
	if neg {
		b.WriteByte('-')
		s = s[1:]
		w--
	}
	for n := len(s); n < w; n++ {
		b.WriteByte('0')
	}
	b.WriteString(s)
}

// padSpace is printf's %<w>d.
func padSpace(b *strings.Builder, v, w int) {
	s := strconv.Itoa(v)
	for n := len(s); n < w; n++ {
		b.WriteByte(' ')
	}
	b.WriteString(s)
}

// formatG16 is printf's %.16g: 16 significant digits, %e notation when the
// exponent is below -4 or at least 16, trailing zeros removed.
func formatG16(v float64) string {
	if v == 0 {
		return strconv.FormatFloat(v, 'f', 0, 64)
	}
	e := strconv.FormatFloat(v, 'e', 15, 64)
	mant, expPart, _ := strings.Cut(e, "e")
	exp, _ := strconv.Atoi(expPart)
	if exp < -4 || exp >= 16 {
		mant = trimZeros(mant)
		sign := "+"
		if exp < 0 {
			sign, exp = "-", -exp
		}
		es := strconv.Itoa(exp)
		if len(es) < 2 {
			es = "0" + es
		}
		return mant + "e" + sign + es
	}
	return trimZeros(strconv.FormatFloat(v, 'f', 15-exp, 64))
}

func trimZeros(s string) string {
	if !strings.Contains(s, ".") {
		return s
	}
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}
