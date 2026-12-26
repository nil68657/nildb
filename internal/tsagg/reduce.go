package tsagg

// ParseReducer accepts the GROUPBY reducers: avg sum min max range count
// countNaN countAll std.p std.s var.p var.s, in any letter case. first,
// last and twa are aggregators only and report false.
//
// A reducer is a State per group and bucket timestamp, fed with each
// series' value through Add. The reducers skip NaN inputs, as the
// aggregators do, and Result reports NaN for a group whose inputs are all
// NaN, except for the counts.
func ParseReducer(s string) (Kind, bool) {
	k, ok := ParseKind(s)
	if !ok || k == First || k == Last {
		return 0, false
	}
	return k, true
}
