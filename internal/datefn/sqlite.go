// Ported from SQLite src/date.c
// (https://raw.githubusercontent.com/sqlite/sqlite/master/src/date.c,
// fetched 2026-10-20), which is in the public domain; its notice is kept
// below. This file holds the DateTime state, the time-value parser and the
// modifiers; strftime.go holds the output side.
//
// Modified by NilDB: translated from C to Go, one function per C function
// under the same name where one exists. 'localtime' and 'utc' fail with
// ErrZoneModifier instead of reading the process's zone, 'now' comes from
// the caller's clock, and a final result outside 0000-01-01 to 9999-12-31
// is NULL, where SQLite accepts years back to -4713.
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
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// ErrZoneModifier refuses 'localtime' and 'utc', which follow the server's zone.
var ErrZoneModifier = errors.New("datefn: the localtime and utc modifiers depend on the server's time zone")

// ErrModifier wraps any other modifier SQLite would answer with NULL.
var ErrModifier = errors.New("datefn: modifier not understood")

const (
	// unixJD is the Unix epoch as a Julian day in milliseconds: 2440587.5
	// days times 86,400,000.
	unixJD = 210866760000000
	// minJD is 0000-01-01 00:00:00.000 and maxJD 9999-12-31 23:59:59.999.
	minJD = 148699540800000
	maxJD = 464269060799999
)

// dateTime is date.c's DateTime.
type dateTime struct {
	iJD                         int64 // the Julian day number times 86400000
	Y, M, D                     int   // year, month and day
	h, m                        int   // hour and minutes
	tz                          int   // timezone offset in minutes
	s                           float64
	validJD, validYMD, validHMS bool
	nFloor                      int // days to implement "floor"
	rawS                        bool
	isError                     bool
	useSubsec                   bool
	isUtc                       bool
	isLocal                     bool
}

// at returns z[i], or 0 past the end, which is how the C code sees the
// NUL terminator.
func at(z string, i int) byte {
	if i < len(z) {
		return z[i]
	}
	return 0
}

func sub(z string, i int) string {
	if i < len(z) {
		return z[i:]
	}
	return ""
}

func isSpace(c byte) bool { return c == ' ' || (c >= '\t' && c <= '\r') }
func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func toLower(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

// stricmp is sqlite3_stricmp reduced to equality.
func stricmp(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if toLower(a[i]) != toLower(b[i]) {
			return false
		}
	}
	return true
}

// strnicmp is sqlite3_strnicmp(a, b, n) == 0 for a prefix b of length n.
func strnicmp(a, b string) bool { return len(a) >= len(b) && stricmp(a[:len(b)], b) }

// cstr cuts s at its first NUL, as the C functions read their arguments.
func cstr(s string) string {
	if i := strings.IndexByte(s, 0); i >= 0 {
		return s[:i]
	}
	return s
}

// getDigits converts z into integers as the 4-character specs of format
// say: digit count, minimum, maximum (a 12, b 14, c 24, d 31, e 59,
// f 14712) and the separator that must follow ('\000' after the last). It
// returns the number of successful conversions.
func getDigits(z, format string, out ...*int) int {
	aMx := [...]int{12, 14, 24, 31, 59, 14712}
	cnt, i := 0, 0
	for f := 0; ; f += 4 {
		n := int(format[f] - '0')
		lo := int(format[f+1] - '0')
		hi := aMx[format[f+2]-'a']
		var next byte
		if f+3 < len(format) {
			next = format[f+3]
		}
		val := 0
		for ; n > 0; n-- {
			if !isDigit(at(z, i)) {
				return cnt
			}
			val = val*10 + int(z[i]-'0')
			i++
		}
		if val < lo || val > hi || (next != 0 && next != at(z, i)) {
			return cnt
		}
		*out[cnt] = val
		i++
		cnt++
		if next == 0 {
			return cnt
		}
	}
}

// parseTimezone reads an optional (+/-)HH:MM or Z at the end of a time
// value. It reports true on a parse error.
func parseTimezone(z string, p *dateTime) bool {
	i := 0
	for isSpace(at(z, i)) {
		i++
	}
	p.tz = 0
	sgn := 0
	switch c := at(z, i); c {
	case '-':
		sgn = -1
	case '+':
		sgn = 1
	case 'Z', 'z':
		i++
		p.isLocal = false
		p.isUtc = true
	default:
		return c != 0
	}
	if sgn != 0 {
		i++
		var nHr, nMn int
		if getDigits(sub(z, i), "20b:20e", &nHr, &nMn) != 2 {
			return true
		}
		i += 5
		p.tz = sgn * (nMn + nHr*60)
		if p.tz == 0 {
			p.isLocal = false
			p.isUtc = true
		}
	}
	for isSpace(at(z, i)) {
		i++
	}
	return at(z, i) != 0
}

// parseHhMmSs reads HH:MM, HH:MM:SS or HH:MM:SS.FFFF. It reports true on
// a parse error.
func parseHhMmSs(z string, p *dateTime) bool {
	var h, m, s int
	ms := 0.0
	if getDigits(z, "20c:20e", &h, &m) != 2 {
		return true
	}
	i := 5
	if at(z, i) == ':' {
		i++
		if getDigits(sub(z, i), "20e", &s) != 1 {
			return true
		}
		i += 2
		if at(z, i) == '.' && isDigit(at(z, i+1)) {
			rScale := 1.0
			i++
			for isDigit(at(z, i)) {
				ms = ms*10.0 + float64(z[i]-'0')
				rScale *= 10.0
				i++
			}
			ms /= rScale
			// Truncate to avoid problems with sub-millisecond rounding.
			if ms > 0.999 {
				ms = 0.999
			}
		}
	}
	if h == 24 && (m != 0 || s != 0 || ms != 0.0) {
		return true
	}
	p.validJD = false
	p.rawS = false
	p.validHMS = true
	p.h = h
	p.m = m
	p.s = float64(s) + ms
	return parseTimezone(sub(z, i), p)
}

func datetimeError(p *dateTime) {
	*p = dateTime{isError: true}
}

// computeJD converts YYYY-MM-DD HH:MM:SS to a Julian day (Meeus page 61).
func computeJD(p *dateTime) {
	if p.validJD {
		return
	}
	var Y, M, D int
	if p.validYMD {
		Y, M, D = p.Y, p.M, p.D
	} else {
		Y, M, D = 2000, 1, 1
		if p.validHMS && p.h == 24 {
			p.h = 0
			D = 2
		}
	}
	if Y < -4713 || Y > 9999 || p.rawS {
		datetimeError(p)
		return
	}
	if M <= 2 {
		Y--
		M += 12
	}
	A := (Y + 4800) / 100
	B := 38 - A + (A / 4)
	X1 := 36525 * (Y + 4716) / 100
	X2 := 306001 * (M + 1) / 10000
	p.iJD = int64((float64(X1+X2+D+B) - 1524.5) * 86400000)
	p.validJD = true
	if p.validHMS {
		p.iJD += int64(p.h*3600000+p.m*60000) + int64(p.s*1000+0.5)
		if p.tz != 0 {
			p.iJD -= int64(p.tz) * 60000
			p.validYMD = false
			p.validHMS = false
			p.tz = 0
			p.isUtc = true
			p.isLocal = false
		}
	}
}

func daysOfMonth(Y, M int) int {
	switch {
	case (1<<M)&0x15aa != 0:
		return 31
	case M != 2:
		return 30
	case Y%4 == 0 && (Y%100 != 0 || Y%400 == 0):
		return 29
	}
	return 28
}

// computeFloor records in nFloor how far the day of month overflows the
// month, the days "floor" takes back.
func computeFloor(p *dateTime) {
	mxD := daysOfMonth(p.Y, p.M)
	p.nFloor = 0
	if p.D > mxD {
		p.nFloor = p.D - mxD
	}
}

// parseYyyyMmDd reads YYYY-MM-DD with an optional time after a space or
// T. It reports true when z is not such a date.
func parseYyyyMmDd(z string, p *dateTime) bool {
	i, neg := 0, false
	if at(z, 0) == '-' {
		i, neg = 1, true
	}
	var Y, M, D int
	if getDigits(sub(z, i), "40f-21a-21d", &Y, &M, &D) != 3 {
		return true
	}
	if neg {
		Y = -Y
	}
	i += 10
	for isSpace(at(z, i)) || at(z, i) == 'T' {
		i++
	}
	if !parseHhMmSs(sub(z, i), p) {
		if p.h == 24 {
			mxD := daysOfMonth(Y, M)
			p.h = 0
			D++
			if D > mxD {
				D -= mxD
				M++
				if M > 12 {
					M = 1
					Y++
				}
			}
		}
	} else if at(z, i) == 0 {
		p.validHMS = false
	} else {
		return true
	}
	p.validJD = false
	p.validYMD = true
	p.Y, p.M, p.D = Y, M, D
	computeFloor(p)
	if p.tz != 0 {
		computeJD(p)
	}
	return false
}

// setDateTimeToCurrent sets p to now (Julian day milliseconds). It
// reports true on failure.
func setDateTimeToCurrent(p *dateTime, nowJD int64) bool {
	if nowJD <= 0 {
		return true
	}
	p.iJD = nowJD
	p.validJD = true
	p.isUtc = true
	p.isLocal = false
	clearYMD_HMS_TZ(p)
	return false
}

// setRawDateNumber installs r as a Julian day when it is one, and keeps
// it in s for 'unixepoch' and 'auto'.
func setRawDateNumber(p *dateTime, r float64) {
	p.s = r
	p.rawS = true
	if r >= 0.0 && r < 5373484.5 {
		p.iJD = int64(r*86400000.0 + 0.5)
		p.validJD = true
	}
}

// parseDateOrTime reads a time value: YYYY-MM-DD HH:MM:SS.FFF +/-HH:MM
// with parts optional, HH:MM:SS.FFF alone, now, subsec or a number. It
// reports true on failure.
func parseDateOrTime(z string, p *dateTime, nowJD int64) bool {
	if !parseYyyyMmDd(z, p) {
		return false
	}
	if !parseHhMmSs(z, p) {
		return false
	}
	if stricmp(z, "now") {
		return setDateTimeToCurrent(p, nowJD)
	}
	if r, ok := atof(z); ok {
		setRawDateNumber(p, r)
		return false
	}
	if stricmp(z, "subsec") || stricmp(z, "subsecond") {
		p.useSubsec = true
		return setDateTimeToCurrent(p, nowJD)
	}
	return true
}

func validJulianDay(iJD int64) bool { return iJD >= 0 && iJD <= maxJD }

// computeYMD computes year, month and day from the Julian day.
func computeYMD(p *dateTime) {
	if p.validYMD {
		return
	}
	switch {
	case !p.validJD:
		p.Y, p.M, p.D = 2000, 1, 1
	case !validJulianDay(p.iJD):
		datetimeError(p)
		return
	default:
		Z := int((p.iJD + 43200000) / 86400000)
		alpha := int((float64(Z)+32044.75)/36524.25) - 52
		A := Z + 1 + alpha - ((alpha + 100) / 4) + 25
		B := A + 1524
		C := int((float64(B) - 122.1) / 365.25)
		D := (36525 * (C & 32767)) / 100
		E := int(float64(B-D) / 30.6001)
		X1 := int(30.6001 * float64(E))
		p.D = B - D - X1
		if E < 14 {
			p.M = E - 1
		} else {
			p.M = E - 13
		}
		if p.M > 2 {
			p.Y = C - 4716
		} else {
			p.Y = C - 4715
		}
	}
	p.validYMD = true
}

// computeHMS computes hour, minutes and seconds from the Julian day.
func computeHMS(p *dateTime) {
	if p.validHMS {
		return
	}
	computeJD(p)
	dayMS := int((p.iJD + 43200000) % 86400000)
	p.s = float64(dayMS%60000) / 1000.0
	dayMin := dayMS / 60000
	p.m = dayMin % 60
	p.h = dayMin / 60
	p.rawS = false
	p.validHMS = true
}

func computeYMD_HMS(p *dateTime) {
	computeYMD(p)
	computeHMS(p)
}

func clearYMD_HMS_TZ(p *dateTime) {
	p.validYMD = false
	p.validHMS = false
	p.tz = 0
}

// xformTypes are the 'NNN days' units: name, the largest |NNN| allowed
// (a C float in date.c, so rounded to float32), and seconds per unit.
var xformTypes = [...]struct {
	name  string
	limit float64
	xform float64
}{
	{"second", float64(float32(4.6427e+14)), 1.0},
	{"minute", float64(float32(7.7379e+12)), 60.0},
	{"hour", float64(float32(1.2897e+11)), 3600.0},
	{"day", float64(float32(5373485.0)), 86400.0},
	{"month", float64(float32(176546.0)), 2592000.0},
	{"year", float64(float32(14713.0)), 31536000.0},
}

// autoAdjustDate reads a raw number as a Julian day or as Unix seconds,
// by its magnitude.
func autoAdjustDate(p *dateTime) {
	switch {
	case !p.rawS || p.validJD:
		p.rawS = false
	case p.s >= -210866760000 && p.s <= 253402300799:
		r := p.s*1000.0 + 210866760000000.0
		clearYMD_HMS_TZ(p)
		p.iJD = int64(r + 0.5)
		p.validJD = true
		p.rawS = false
	}
}

// Results of parseModifier.
const (
	modOK = iota
	modBad
	modZone
)

// parseModifier applies one modifier; idx is its 1-based position.
func parseModifier(z string, p *dateTime, idx int) int {
	rc := modBad
	switch toLower(at(z, 0)) {
	case 'a':
		if stricmp(z, "auto") {
			if idx > 1 {
				return modBad
			}
			autoAdjustDate(p)
			rc = modOK
		}
	case 'c':
		if stricmp(z, "ceiling") {
			computeJD(p)
			clearYMD_HMS_TZ(p)
			rc = modOK
			p.nFloor = 0
		}
	case 'e':
		if !strnicmp(z, "end of ") {
			break
		}
		if !p.validJD && !p.validYMD && !p.validHMS {
			break
		}
		z = z[7:]
		computeYMD(p)
		p.validHMS = true
		p.h = 23
		p.m = 59
		p.s = 59.999
		p.rawS = false
		p.tz = 0
		p.validJD = false
		switch {
		case stricmp(z, "month"):
			p.D = 1
			p.M++
			if p.M > 12 {
				p.Y++
				p.M = 1
			}
			computeFloor(p)
			computeJD(p)
			p.iJD -= int64(p.nFloor+1) * 86400000
			clearYMD_HMS_TZ(p)
			rc = modOK
		case stricmp(z, "year"):
			p.M = 12
			p.D = 31
			rc = modOK
		case stricmp(z, "day"):
			rc = modOK
		}
	case 'f':
		if stricmp(z, "floor") {
			computeJD(p)
			p.iJD -= int64(p.nFloor) * 86400000
			clearYMD_HMS_TZ(p)
			rc = modOK
		}
	case 'j':
		if stricmp(z, "julianday") {
			if idx > 1 {
				return modBad
			}
			if p.validJD && p.rawS {
				rc = modOK
				p.rawS = false
			}
		}
	case 'l':
		if stricmp(z, "localtime") {
			return modZone
		}
	case 'u':
		if stricmp(z, "unixepoch") && p.rawS {
			if idx > 1 {
				return modBad
			}
			r := p.s*1000.0 + 210866760000000.0
			if r >= 0.0 && r < 464269060800000.0 {
				clearYMD_HMS_TZ(p)
				p.iJD = int64(r + 0.5)
				p.validJD = true
				p.rawS = false
				rc = modOK
			}
		} else if stricmp(z, "utc") {
			return modZone
		}
	case 'w':
		// weekday N, weekday -N: move to the next (or previous) day whose
		// weekday is |N|, 0 being Sunday; stay when already on it.
		if !strnicmp(z, "weekday ") {
			break
		}
		r, ok := atof(z[8:])
		if !ok || r < -6.0 || r > 6.0 || r != math.Trunc(r) {
			break
		}
		n := int64(r)
		computeYMD_HMS(p)
		p.tz = 0
		p.validJD = false
		computeJD(p)
		Z := ((p.iJD + 129600000) / 86400000) % 7
		if n < 0 {
			n = -n
		}
		if Z != n {
			if Z > n {
				Z -= 7
			}
			p.iJD += (n - Z) * 86400000
			if strings.IndexByte(z[8:], '-') >= 0 {
				p.iJD -= 7 * 86400000
			}
		}
		clearYMD_HMS_TZ(p)
		rc = modOK
	case 's':
		// start of day|month|year, and subsec/subsecond.
		if !strnicmp(z, "start of ") {
			if stricmp(z, "subsec") || stricmp(z, "subsecond") {
				p.useSubsec = true
				rc = modOK
			}
			break
		}
		if !p.validJD && !p.validYMD && !p.validHMS {
			break
		}
		z = z[9:]
		computeYMD(p)
		p.validHMS = true
		p.h, p.m = 0, 0
		p.s = 0.0
		p.rawS = false
		p.tz = 0
		p.validJD = false
		switch {
		case stricmp(z, "month"):
			p.D = 1
			rc = modOK
		case stricmp(z, "year"):
			p.M = 1
			p.D = 1
			rc = modOK
		case stricmp(z, "day"):
			rc = modOK
		}
	case '+', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		rc = numericModifier(z, p)
	}
	return rc
}

// numericModifier is the digit and sign branch of parseModifier: NNN
// units, (+|-)HH:MM:SS.FFF and (+|-)YYYY-MM-DD[ HH:MM[:SS.FFF]].
func numericModifier(z string, p *dateTime) int {
	z0 := z[0]
	n := 1
	for ; at(z, n) != 0; n++ {
		c := z[n]
		if c == ':' || isSpace(c) {
			break
		}
		if c == '-' {
			var y int
			if n == 5 && getDigits(z[1:], "40f", &y) == 1 {
				break
			}
			if n == 6 && getDigits(z[1:], "50f", &y) == 1 {
				break
			}
		}
	}
	r, ok := atof(z[:n])
	if !ok {
		return modBad
	}
	z2, n2 := z, n
	if at(z, n) == '-' {
		// (+|-)YYYY-MM-DD adds or subtracts years, months (0-11) and days
		// (0-30).
		if z0 != '+' && z0 != '-' {
			return modBad
		}
		var Y, M, D int
		if n == 5 {
			if getDigits(z[1:], "40f-20a-20d", &Y, &M, &D) != 3 {
				return modBad
			}
		} else {
			if getDigits(z[1:], "50f-20a-20d", &Y, &M, &D) != 3 {
				return modBad
			}
			z = z[1:]
		}
		if M >= 12 || D >= 31 {
			return modBad
		}
		computeYMD_HMS(p)
		p.validJD = false
		if z0 == '-' {
			p.Y -= Y
			p.M -= M
			D = -D
		} else {
			p.Y += Y
			p.M += M
		}
		x := (p.M - 12) / 12
		if p.M > 0 {
			x = (p.M - 1) / 12
		}
		p.Y += x
		p.M -= x * 12
		computeFloor(p)
		computeJD(p)
		p.validHMS = false
		p.validYMD = false
		p.iJD += int64(D) * 86400000
		if at(z, 11) == 0 {
			return modOK
		}
		var h, m int
		if !isSpace(at(z, 11)) || getDigits(sub(z, 12), "20c:20e", &h, &m) != 2 {
			return modBad
		}
		z2, n2 = sub(z, 12), 2
	}
	if at(z2, n2) == ':' {
		// (+|-)HH:MM:SS.FFF adds or subtracts a time.
		if !isDigit(at(z2, 0)) {
			z2 = z2[1:]
		}
		var tx dateTime
		if parseHhMmSs(z2, &tx) {
			return modBad
		}
		computeJD(&tx)
		tx.iJD -= 43200000
		day := tx.iJD / 86400000
		tx.iJD -= day * 86400000
		if z0 == '-' {
			tx.iJD = -tx.iJD
		}
		computeJD(p)
		clearYMD_HMS_TZ(p)
		p.iJD += tx.iJD
		return modOK
	}
	// NNN days, hours, minutes, seconds, months or years.
	z = z[n:]
	for isSpace(at(z, 0)) {
		z = z[1:]
	}
	n = len(z)
	if n < 3 || n > 10 {
		return modBad
	}
	if toLower(z[n-1]) == 's' {
		n--
	}
	computeJD(p)
	rRounder := 0.5
	if r < 0 {
		rRounder = -0.5
	}
	p.nFloor = 0
	rc := modBad
	for i, xf := range xformTypes {
		if len(xf.name) != n || !strnicmp(z, xf.name) || !(r > -xf.limit && r < xf.limit) {
			continue
		}
		switch i {
		case 4: // months
			computeYMD_HMS(p)
			p.M += int(r)
			x := (p.M - 12) / 12
			if p.M > 0 {
				x = (p.M - 1) / 12
			}
			p.Y += x
			p.M -= x * 12
			computeFloor(p)
			p.validJD = false
			r -= float64(int(r))
		case 5: // years
			y := int(r)
			computeYMD_HMS(p)
			p.Y += y
			computeFloor(p)
			p.validJD = false
			r -= float64(int(r))
		}
		computeJD(p)
		p.iJD += int64(r*1000.0*xf.xform + rRounder)
		rc = modOK
		break
	}
	clearYMD_HMS_TZ(p)
	return rc
}

// atof is sqlite3AtoF reduced to the question date.c asks: is the whole of
// z, ignoring surrounding whitespace, one of [+-]digits[.[digits]][E[+-]digits]
// or [+-].digits[E[+-]digits], and what is its value.
func atof(z string) (float64, bool) {
	i := 0
	for isSpace(at(z, i)) {
		i++
	}
	start := i
	if c := at(z, i); c == '+' || c == '-' {
		i++
	}
	digits := 0
	for isDigit(at(z, i)) {
		i++
		digits++
	}
	if at(z, i) == '.' {
		i++
		for isDigit(at(z, i)) {
			i++
			digits++
		}
	}
	if digits == 0 {
		return 0, false
	}
	if c := at(z, i); c == 'e' || c == 'E' {
		j := i + 1
		if c := at(z, j); c == '+' || c == '-' {
			j++
		}
		if !isDigit(at(z, j)) {
			return 0, false
		}
		for isDigit(at(z, j)) {
			j++
		}
		i = j
	}
	end := i
	for isSpace(at(z, i)) {
		i++
	}
	if i != len(z) {
		return 0, false
	}
	num := z[start:end]
	if strings.HasSuffix(num, ".") {
		num += "0"
	}
	f, err := strconv.ParseFloat(num, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return f, true
}

// SQLiteTime is a SQLite time value together with the state SQLite's
// modifiers read and change (date.c's DateTime): an out-of-month day that
// "floor" takes back, a raw number that "unixepoch" may reinterpret, the
// "subsec" flag. Build one with SQLiteText, SQLiteReal or SQLiteDate,
// apply modifiers with Modify, and read it with Format or Millis.
type SQLiteTime struct {
	p     dateTime
	nmods int
	bad   bool
}

// SQLiteText parses a text time value the way SQLite's date functions do:
// formats 1 to 10 (YYYY-MM-DD with an optional time after a space or T,
// or a time alone, with an optional Z or +HH:MM), 'now' and 'subsec'
// (both meaning nowMS), or a number. ok is false when SQLite would return
// NULL.
func SQLiteText(s string, nowMS int64) (t SQLiteTime, ok bool) {
	if parseDateOrTime(cstr(s), &t.p, nowMS+unixJD) {
		return SQLiteTime{bad: true}, false
	}
	return t, true
}

// SQLiteReal is a numeric time value: a Julian day, or Unix seconds when
// the first modifier is 'unixepoch' (or 'auto' picks it).
func SQLiteReal(f float64) SQLiteTime {
	var t SQLiteTime
	setRawDateNumber(&t.p, f)
	return t
}

// SQLiteDate is a BSON date's instant, Unix milliseconds in UTC.
func SQLiteDate(ms int64) SQLiteTime {
	if ms < minJD-unixJD || ms > maxJD-unixJD {
		return SQLiteTime{bad: true}
	}
	return SQLiteTime{p: dateTime{iJD: ms + unixJD, validJD: true, isUtc: true}}
}

// Modify applies modifiers left to right, as SQLite does with the
// arguments after the time value. It stops at the first one SQLite would
// answer with NULL (ErrModifier) or that follows the process's time zone
// (ErrZoneModifier); after an error the value reads as NULL.
func (t *SQLiteTime) Modify(mods []string) error {
	if t.bad {
		return fmt.Errorf("%w: the time value is not valid", ErrModifier)
	}
	for _, m := range mods {
		t.nmods++
		switch parseModifier(cstr(m), &t.p, t.nmods) {
		case modZone:
			t.bad = true
			return ErrZoneModifier
		case modBad:
			t.bad = true
			return fmt.Errorf("%w: %q", ErrModifier, m)
		}
	}
	return nil
}

// finish is the end of date.c's isDate: compute the Julian day, refuse
// errors and values out of range, and normalise a YYYY-MM-DD that came in
// with no modifiers (2023-02-31 becomes 2023-03-03).
func (t *SQLiteTime) finish() (*dateTime, bool) {
	if t.bad {
		return nil, false
	}
	p := t.p
	computeJD(&p)
	if p.isError || !validJulianDay(p.iJD) || p.iJD < minJD {
		return nil, false
	}
	if t.nmods == 0 && p.validYMD && p.D > 28 {
		p.validYMD = false
	}
	return &p, true
}

// Millis returns the value as Unix milliseconds; ok is false when SQLite
// would return NULL or the year falls outside 0000 to 9999.
func (t *SQLiteTime) Millis() (int64, bool) {
	p, ok := t.finish()
	if !ok {
		return 0, false
	}
	return p.iJD - unixJD, true
}

// ParseSQLiteTime parses time-value formats 1 to 10, with Z or +HH:MM, to
// Unix milliseconds. 'now' and numbers are not accepted.
func ParseSQLiteTime(s string) (ms int64, ok bool) {
	var t SQLiteTime
	z := cstr(s)
	if parseYyyyMmDd(z, &t.p) && parseHhMmSs(z, &t.p) {
		return 0, false
	}
	return t.Millis()
}

// SQLiteNumber reads f as SQLite reads a numeric time value: a Julian day,
// or seconds since 1970 with 'unixepoch'.
func SQLiteNumber(f float64, unixepoch bool) (ms int64, ok bool) {
	t := SQLiteReal(f)
	if unixepoch {
		if t.Modify([]string{"unixepoch"}) != nil {
			return 0, false
		}
	}
	return t.Millis()
}

// ApplyModifiers applies SQLite modifiers to Unix milliseconds. The error
// wraps ErrModifier where SQLite would return NULL, or is ErrZoneModifier.
// nowMS is the command's clock; no SQLite modifier reads it today, and the
// parameter keeps the signature of design section 2.3.
func ApplyModifiers(ms int64, mods []string, nowMS int64) (int64, error) {
	_ = nowMS
	t := SQLiteDate(ms)
	if err := t.Modify(mods); err != nil {
		return 0, err
	}
	out, ok := t.Millis()
	if !ok {
		return 0, fmt.Errorf("%w: the result is outside 0000-01-01 to 9999-12-31", ErrModifier)
	}
	return out, nil
}

// JulianDay is julianday() of Unix milliseconds.
func JulianDay(ms int64) float64 { return float64(ms+unixJD) / 86400000.0 }

// UnixEpoch is unixepoch() of Unix milliseconds: floor(ms / 1000).
func UnixEpoch(ms int64) int64 { return floorDiv(ms, 1000) }
