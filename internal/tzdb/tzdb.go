// Package tzdb is NilDB's zone database: an embedded copy of Go 1.27.1's
// lib/time/zoneinfo.zip (IANA tzdata 2026c, 598 zones), looked up by name
// ignoring ASCII case, plus the UTC offsets MongoDB accepts as a timezone.
//
// zoneinfo.zip is copied unmodified from $(go env GOROOT)/lib/time. The
// IANA asserts that the time zone database is in the public domain; Go
// packages it under the BSD-style licence in LICENSE-go.txt. make
// tzdb-update replaces the copy and the checksum in version.go.
//
// No lookup reads the host's /usr/share/zoneinfo or $ZONEINFO, so
// "america/new_york" resolves the same way on macOS (whose filesystem
// ignores case and ships 2026e) and on Linux (design section 6.4).
package tzdb

import (
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

//go:embed zoneinfo.zip
var zipData string

// ErrUnknown reports a name that is neither a zone nor an offset.
var ErrUnknown = errors.New("tzdb: unknown time zone")

var index = sync.OnceValues(func() (*zipIndex, error) { return parseZip(zipData) })

// Caches. zones and offsets are bounded by the database (598 names) and
// by the offset grammar (2 × 24 × 60 values). spellings maps the caller's
// exact text to its location so that a computed timezone costs one map
// read per evaluation; it stops growing at maxSpellings entries, because
// one name has thousands of case variants.
var (
	loadMu       sync.Mutex // serialises zone loads and the zip CRC flags
	zones        sync.Map   // canonical name -> *time.Location
	offsets      sync.Map   // canonical offset "+hh:mm" -> *time.Location
	spellings    sync.Map   // caller's text -> *time.Location
	nSpellings   atomic.Int64
	maxSpellings int64 = 4096
)

// Load resolves an Olson name, ignoring ASCII case, or a UTC offset in one
// of the forms +hh:mm, +hhmm, +hh (hours 00-23, minutes 00-59; the sign is
// required). Locations are cached; the returned *time.Location is shared.
// "UTC" in any case returns time.UTC. A zone's Location is named with the
// database's spelling and an offset's with its +hh:mm form.
func Load(name string) (*time.Location, error) {
	if loc, ok := spellings.Load(name); ok {
		return loc.(*time.Location), nil
	}
	loc, err := load(name)
	if err != nil {
		return nil, err
	}
	if nSpellings.Load() < maxSpellings {
		if _, loaded := spellings.LoadOrStore(name, loc); !loaded {
			nSpellings.Add(1)
		}
	}
	return loc, nil
}

// load is Load without the spelling cache.
func load(name string) (*time.Location, error) {
	if secs, canon, ok := parseOffset(name); ok {
		if loc, ok := offsets.Load(canon); ok {
			return loc.(*time.Location), nil
		}
		loc, _ := offsets.LoadOrStore(canon, time.FixedZone(canon, secs))
		return loc.(*time.Location), nil
	}
	x, err := index()
	if err != nil {
		return nil, err
	}
	i, ok := x.byLower[lowerASCII(name)]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknown, name)
	}
	canon := x.entries[i].name
	if loc, ok := zones.Load(canon); ok {
		return loc.(*time.Location), nil
	}
	loadMu.Lock()
	defer loadMu.Unlock()
	if loc, ok := zones.Load(canon); ok {
		return loc.(*time.Location), nil
	}
	var loc *time.Location
	if canon == "UTC" {
		loc = time.UTC
	} else {
		b, err := x.data(zipData, i)
		if err != nil {
			return nil, err
		}
		if loc, err = loadZone(canon, b); err != nil {
			return nil, fmt.Errorf("tzdb: zone %s: %w", canon, err)
		}
	}
	zones.Store(canon, loc)
	return loc, nil
}

// fatUntil is the year up to which loadZone writes out transitions.
const fatUntil = 2100

// loadZone builds the Location for one TZif file of the zip. Go writes
// the zip with zic's slim output: America/New_York lists transitions only
// up to 2007 and leaves later years to its rule string
// EST5EDT,M3.2.0,M11.1.0, which package time parses again on every lookup
// past the table (62 ns for an offset against 11 ns with the host's full
// table). loadZone walks the slim Location's own zone periods from its
// last transition to fatUntil, appends them to the table and loads the
// result, so the two Locations agree at every instant
// (TestFatMatchesSlim) and the rule string still answers after fatUntil.
func loadZone(name string, data []byte) (*time.Location, error) {
	slim, err := time.LoadLocationFromTZData(name, data)
	if err != nil {
		return nil, err
	}
	fat, ok := fatten(data, slim)
	if !ok {
		return slim, nil
	}
	loc, err := time.LoadLocationFromTZData(name, fat)
	if err != nil {
		return slim, nil
	}
	return loc, nil
}

// zoneType is one TZif local time type.
type zoneType struct {
	off   int32
	isDST bool
	abbr  string
}

// fatten returns data with slim's transitions after the last listed one
// added, up to fatUntil. ok is false when there is nothing to add or the
// file has a shape this writer does not handle (TZif version 1, leap
// seconds, more than 255 types).
func fatten(data []byte, slim *time.Location) ([]byte, bool) {
	be32 := func(b []byte) int { return int(uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])) }
	be64 := func(b []byte) int64 { return int64(uint64(be32(b))<<32 | uint64(uint32(be32(b[4:])))) }
	const hdr = 44
	if len(data) < hdr || string(data[:4]) != "TZif" || data[4] < '2' {
		return nil, false
	}
	counts := func(at int) (isut, isstd, leap, ntime, ntype, nchar int, ok bool) {
		if len(data) < at+hdr || string(data[at:at+4]) != "TZif" {
			return 0, 0, 0, 0, 0, 0, false
		}
		c := data[at+20:]
		return be32(c), be32(c[4:]), be32(c[8:]), be32(c[12:]), be32(c[16:]), be32(c[20:]), true
	}
	isut, isstd, leap, ntime, ntype, nchar, ok := counts(0)
	if !ok {
		return nil, false
	}
	v2 := hdr + ntime*5 + ntype*6 + nchar + leap*8 + isstd + isut
	if isut, isstd, leap, ntime, ntype, nchar, ok = counts(v2); !ok || leap != 0 || ntime == 0 {
		return nil, false
	}
	p := v2 + hdr
	if len(data) < p+ntime*9+ntype*6+nchar+isstd+isut {
		return nil, false
	}
	times := make([]int64, ntime)
	for i := range times {
		times[i] = be64(data[p+8*i:])
	}
	p += 8 * ntime
	idx := append([]byte(nil), data[p:p+ntime]...)
	p += ntime
	types := make([]zoneType, ntype)
	abbrs := data[p+6*ntype : p+6*ntype+nchar]
	for i := range types {
		t := data[p+6*i:]
		ai := int(t[5])
		if ai >= len(abbrs) {
			return nil, false
		}
		end := ai
		for end < len(abbrs) && abbrs[end] != 0 {
			end++
		}
		types[i] = zoneType{off: int32(be32(t)), isDST: t[4] != 0, abbr: string(abbrs[ai:end])}
	}
	p += 6*ntype + nchar + isstd + isut
	footer := data[p:]
	chars := append([]byte(nil), abbrs...)

	// Walk slim's zone periods. Past its table, package time evaluates the
	// rule string, and its bounds are exact only next to a DST change:
	// otherwise a period ends at a year boundary, which in a leap year it
	// puts on Dec 31 00:00 and then repeats without advancing. A boundary
	// that keeps the zone type is not a transition and is skipped; a stall
	// steps forward an hour, and a type change found by stepping gives up,
	// keeping the slim Location.
	typeAt := func(t time.Time) zoneType {
		abbr, off := t.Zone()
		return zoneType{off: int32(off), isDST: t.IsDST(), abbr: abbr}
	}
	added := false
	limit := time.Date(fatUntil+1, 1, 1, 0, 0, 0, 0, time.UTC)
	at := time.Unix(times[ntime-1], 0).In(slim)
	cur := typeAt(at)
	for at.Before(limit) {
		_, end := at.ZoneBounds()
		if end.IsZero() {
			break
		}
		if !end.After(at) {
			at = at.Add(time.Hour)
			if typeAt(at) != cur {
				return nil, false
			}
			continue
		}
		at = end.In(slim)
		zt := typeAt(at)
		if zt == cur || !at.Before(limit) {
			continue
		}
		cur = zt
		ti := slices.Index(types, zt)
		if ti < 0 {
			if len(types) == 255 {
				return nil, false
			}
			if !strings.Contains(string(chars), zt.abbr+"\x00") {
				chars = append(append(chars, zt.abbr...), 0)
			}
			types = append(types, zt)
			ti = len(types) - 1
		}
		times = append(times, end.Unix())
		idx = append(idx, byte(ti))
		added = true
	}
	if !added {
		return nil, false
	}

	out := append([]byte(nil), data[:v2]...) // header and data of version 1, unchanged
	out = append(out, data[v2:v2+20]...)     // "TZif", version, padding
	for _, n := range []int{0, 0, 0, len(times), len(types), len(chars)} {
		out = binary.BigEndian.AppendUint32(out, uint32(n))
	}
	for _, t := range times {
		out = binary.BigEndian.AppendUint64(out, uint64(t))
	}
	out = append(out, idx...)
	for _, t := range types {
		out = binary.BigEndian.AppendUint32(out, uint32(t.off))
		dst := byte(0)
		if t.isDST {
			dst = 1
		}
		ai := strings.Index(string(chars), t.abbr+"\x00")
		if ai < 0 || ai > 255 {
			return nil, false
		}
		out = append(out, dst, byte(ai))
	}
	out = append(out, chars...)
	return append(out, footer...), true
}

// Canonical returns the database's spelling of name ("america/new_york"
// gives "America/New_York"), or the +hh:mm form of an offset ("+0530"
// gives "+05:30").
func Canonical(name string) (string, bool) {
	if _, canon, ok := parseOffset(name); ok {
		return canon, true
	}
	x, err := index()
	if err != nil {
		return "", false
	}
	i, ok := x.byLower[lowerASCII(name)]
	if !ok {
		return "", false
	}
	return x.entries[i].name, true
}

// Names returns every zone name, sorted.
func Names() []string {
	x, err := index()
	if err != nil {
		return nil
	}
	out := make([]string, len(x.entries))
	for i, e := range x.entries {
		out[i] = e.name
	}
	return slices.Clip(out)
}

// parseOffset reads ±hh:mm, ±hhmm or ±hh with hours 00-23 and minutes
// 00-59, returning the offset in seconds east of UTC and its ±hh:mm form.
func parseOffset(s string) (secs int, canon string, ok bool) {
	if len(s) < 3 || (s[0] != '+' && s[0] != '-') {
		return 0, "", false
	}
	digits := func(t string) (int, bool) {
		if len(t) != 2 || t[0] < '0' || t[0] > '9' || t[1] < '0' || t[1] > '9' {
			return 0, false
		}
		return int(t[0]-'0')*10 + int(t[1]-'0'), true
	}
	h, ok := digits(s[1:3])
	if !ok {
		return 0, "", false
	}
	m := 0
	switch rest := s[3:]; {
	case rest == "":
	case len(rest) == 2:
		if m, ok = digits(rest); !ok {
			return 0, "", false
		}
	case len(rest) == 3 && rest[0] == ':':
		if m, ok = digits(rest[1:]); !ok {
			return 0, "", false
		}
	default:
		return 0, "", false
	}
	if h > 23 || m > 59 {
		return 0, "", false
	}
	secs = (h*60 + m) * 60
	if s[0] == '-' {
		secs = -secs
	}
	return secs, fmt.Sprintf("%c%02d:%02d", s[0], h, m), true
}
