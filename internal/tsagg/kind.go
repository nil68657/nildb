// Package tsagg holds the RedisTimeSeries aggregators that TS.RANGE,
// TS.MRANGE and compaction rules share: one bucket's running State, the
// epoch-aligned bucket Grid, BUCKETTIMESTAMP stamps, EMPTY fill values and
// the GROUPBY reducers.
//
// Behaviour follows the redis.io TS.RANGE and TS.MRANGE pages (design
// sections 5.7 and 5.8). Two choices differ from RedisTimeSeries on purpose
// (L6 F52): sums are Neumaier-compensated, so 1e16, 1, 1, -1e16 sums to 2,
// and variance uses Welford's method, so values near 1e154 give a finite
// variance where a sum of squares overflows. twa is not offered.
package tsagg

import (
	"strconv"
	"strings"
)

// Kind is one aggregator or reducer. Compaction rules store a Kind in one
// byte of their record (design section 3.8), so the values never change.
type Kind uint8

const (
	Avg Kind = iota + 1
	Sum
	Min
	Max
	Range
	Count
	First
	Last
	StdP
	StdS
	VarP
	VarS
	CountNaN
	CountAll
)

// names holds each Kind's lowercase name, indexed by Kind.
var names = [...]string{
	Avg:      "avg",
	Sum:      "sum",
	Min:      "min",
	Max:      "max",
	Range:    "range",
	Count:    "count",
	First:    "first",
	Last:     "last",
	StdP:     "std.p",
	StdS:     "std.s",
	VarP:     "var.p",
	VarS:     "var.s",
	CountNaN: "countnan",
	CountAll: "countall",
}

// ParseKind accepts RedisTimeSeries' names in any letter case; "twa"
// reports false.
func ParseKind(s string) (Kind, bool) {
	for k := Avg; k <= CountAll; k++ {
		if strings.EqualFold(s, names[k]) {
			return k, true
		}
	}
	return 0, false
}

// String returns the lowercase name RESP3 metadata uses: "std.p",
// "countnan". An unknown Kind prints as "Kind(n)".
func (k Kind) String() string {
	if k.valid() {
		return names[k]
	}
	return "Kind(" + strconv.Itoa(int(k)) + ")"
}

func (k Kind) valid() bool { return k >= Avg && k <= CountAll }
