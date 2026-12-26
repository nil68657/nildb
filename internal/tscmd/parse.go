package tscmd

import (
	"bytes"
	"math"
	"slices"

	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tsstore"
)

// Arguments are read by keyword, in any order after the fixed ones, as
// RedisTimeSeries reads them (design section 9.3). Keywords and aggregator
// names ignore ASCII case. A token that is no keyword of the command is a
// syntax error; RedisTimeSeries skips such tokens, NilDB refuses them, so
// a misspelt option never passes silently.

// maxTS is the largest sample timestamp, 2^62 ms, the range tsstore keys
// hold. Timestamps are not negative, as in RedisTimeSeries, whose
// timestamps are unsigned.
const maxTS = 1 << 62

// kw reports whether b is the keyword k, ignoring ASCII case. k is
// written in upper case.
func kw(b []byte, k string) bool {
	if len(b) != len(k) {
		return false
	}
	for i := range len(b) {
		c := b[i]
		if 'a' <= c && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != k[i] {
			return false
		}
	}
	return true
}

// parseTS reads a sample timestamp: "*" is the command's clock, anything
// else a decimal integer in [0, 2^62].
func parseTS(b []byte, nowMS int64) (int64, bool) {
	if len(b) == 1 && b[0] == '*' {
		return nowMS, true
	}
	n, ok := resp.ParseInt(b)
	if !ok || n < 0 || n > maxTS {
		return 0, false
	}
	return n, true
}

// parseRangeTS reads TS.RANGE's from or to: "-" is the earliest sample,
// "+" the latest, anything else a timestamp.
func parseRangeTS(b []byte) (int64, bool) {
	switch {
	case len(b) == 1 && b[0] == '-':
		return 0, true
	case len(b) == 1 && b[0] == '+':
		return maxTS, true
	}
	n, ok := resp.ParseInt(b)
	if !ok || n < 0 || n > maxTS {
		return 0, false
	}
	return n, true
}

// parseValue reads a sample value: any finite double, or NaN, which
// Redis 8.6 accepts. Infinities are refused.
func parseValue(b []byte) (float64, bool) {
	if kw(b, "NAN") || kw(b, "-NAN") {
		return math.NaN(), true
	}
	f, ok := resp.ParseFloat(b)
	if !ok || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

// parseNonNeg reads a non-negative integer.
func parseNonNeg(b []byte) (int64, bool) {
	n, ok := resp.ParseInt(b)
	return n, ok && n >= 0
}

// Encodings of createOpts.
const (
	encUnset int8 = iota
	encCompressed
	encUncompressed
)

// createOpts are the creation options of TS.CREATE, TS.ADD, TS.INCRBY and
// TS.DECRBY, and the settable ones of TS.ALTER.
type createOpts struct {
	retention, chunkSize, ignoreMS int64
	ignoreVal                      float64
	encoding                       int8
	dup                            tsstore.DupPolicy
	labels                         []tsstore.Label
	set                            tsstore.AlterMask
}

// optSet are the extra keywords one command accepts beside the creation
// options.
type optSet uint8

const (
	optEncoding    optSet = 1 << iota // ENCODING and the bare compressed and uncompressed
	optOnDuplicate                    // TS.ADD
	optTimestamp                      // TS.INCRBY, TS.DECRBY
)

// extraOpts holds what the extra keywords set.
type extraOpts struct {
	onDup  tsstore.DupPolicy
	ts     []byte // TIMESTAMP's argument; nil when absent
	sawEnc bool   // ENCODING or a bare encoding token appeared
}

// parseCreateOpts reads the options from args[i:]. LABELS takes every
// argument after it as name and value pairs, as RedisTimeSeries does, so
// it comes last.
func parseCreateOpts(args [][]byte, i int, allow optSet) (createOpts, extraOpts, error) {
	var o createOpts
	var x extraOpts
	for i < len(args) {
		a := args[i]
		more := len(args) - i - 1
		switch {
		case kw(a, "RETENTION"):
			if more < 1 {
				return o, x, fail(errRetentionArg)
			}
			n, ok := parseNonNeg(args[i+1])
			if !ok {
				return o, x, fail(errRetentionArg)
			}
			o.retention, o.set = n, o.set|tsstore.AlterRetention
			i += 2
		case kw(a, "CHUNK_SIZE"):
			if more < 1 {
				return o, x, fail(errChunkSize)
			}
			n, ok := resp.ParseInt(args[i+1])
			if !ok || n < 48 || n > 1048576 || n%8 != 0 {
				return o, x, fail(errChunkSize)
			}
			o.chunkSize, o.set = n, o.set|tsstore.AlterChunkSize
			i += 2
		case kw(a, "DUPLICATE_POLICY"):
			if more < 1 {
				return o, x, fail(errDupPolicy)
			}
			p, ok := tsstore.ParseDupPolicy(string(args[i+1]))
			if !ok {
				return o, x, fail(errDupPolicy)
			}
			o.dup, o.set = p, o.set|tsstore.AlterDup
			i += 2
		case kw(a, "IGNORE"):
			if more < 2 {
				return o, x, fail(errIgnore)
			}
			ms, ok1 := resp.ParseInt(args[i+1])
			val, ok2 := resp.ParseFloat(args[i+2])
			if !ok1 || !ok2 || math.IsInf(val, 0) {
				return o, x, fail(errIgnore)
			}
			if ms < 0 || val < 0 {
				return o, x, fail(errIgnoreNeg)
			}
			o.ignoreMS, o.ignoreVal, o.set = ms, val, o.set|tsstore.AlterIgnore
			i += 3
		case kw(a, "LABELS"):
			labels, err := parseLabels(args[i+1:])
			if err != nil {
				return o, x, err
			}
			o.labels, o.set = labels, o.set|tsstore.AlterLabels
			i = len(args)
		case kw(a, "ENCODING"):
			if allow&optEncoding == 0 {
				return o, x, fail(errEncodingAlter)
			}
			if more < 1 {
				return o, x, fail(errEncoding)
			}
			switch {
			case kw(args[i+1], "COMPRESSED"):
				o.encoding = encCompressed
			case kw(args[i+1], "UNCOMPRESSED"):
				o.encoding = encUncompressed
			default:
				return o, x, fail(errEncoding)
			}
			x.sawEnc = true
			i += 2
		case kw(a, "COMPRESSED"), kw(a, "UNCOMPRESSED"):
			// The bare token the 2022 TSBS loader sends (L13 D2).
			if allow&optEncoding == 0 {
				return o, x, fail(errEncodingAlter)
			}
			o.encoding = encCompressed
			if kw(a, "UNCOMPRESSED") {
				o.encoding = encUncompressed
			}
			x.sawEnc = true
			i++
		case kw(a, "ON_DUPLICATE") && allow&optOnDuplicate != 0:
			if more < 1 {
				return o, x, fail(errDupPolicy)
			}
			p, ok := tsstore.ParseDupPolicy(string(args[i+1]))
			if !ok {
				return o, x, fail(errDupPolicy)
			}
			x.onDup = p
			i += 2
		case kw(a, "TIMESTAMP") && allow&optTimestamp != 0:
			if more < 1 {
				return o, x, fail(errTimestamp)
			}
			x.ts = args[i+1]
			i += 2
		default:
			return o, x, &replyErr{r: resp.ErrSyntax}
		}
	}
	return o, x, nil
}

// parseLabels reads LABELS' name and value pairs. A name may not be
// empty, and by lead decision 2 may not hold a NUL byte: with a value
// starting with 0xFF such a name could share a label index key with
// another pair (layout.SplitTSLabelKey). A name given twice keeps its
// last value.
func parseLabels(args [][]byte) ([]tsstore.Label, error) {
	if len(args)%2 != 0 {
		return nil, fail(errLabels)
	}
	out := make([]tsstore.Label, 0, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		name, val := args[i], args[i+1]
		if len(name) == 0 {
			return nil, fail(errLabels)
		}
		if bytes.IndexByte(name, 0) >= 0 {
			return nil, fail(errLabelNUL)
		}
		l := tsstore.Label{Name: bytes.Clone(name), Value: bytes.Clone(val)}
		if j := slices.IndexFunc(out, func(x tsstore.Label) bool { return bytes.Equal(x.Name, name) }); j >= 0 {
			out[j] = l
			continue
		}
		out = append(out, l)
	}
	return out, nil
}

// attrs returns the attributes of a new key: the options given, and the
// ts-* knobs (design section 9.5) for the rest.
func (o *createOpts) attrs(k config.Knobs) tsstore.Attrs {
	a := tsstore.Attrs{
		Retention:     k.TSRetentionPolicy,
		ChunkSize:     k.TSChunkSizeBytes,
		Uncompressed:  k.TSEncoding == "uncompressed",
		IgnoreMaxTime: k.TSIgnoreMaxTimeDiff,
		IgnoreMaxVal:  k.TSIgnoreMaxValDiff,
		Labels:        o.labels,
	}
	a.Dup, _ = tsstore.ParseDupPolicy(k.TSDuplicatePolicy)
	if o.set&tsstore.AlterRetention != 0 {
		a.Retention = o.retention
	}
	if o.set&tsstore.AlterChunkSize != 0 {
		a.ChunkSize = o.chunkSize
	}
	if o.set&tsstore.AlterDup != 0 {
		a.Dup = o.dup
	}
	if o.set&tsstore.AlterIgnore != 0 {
		a.IgnoreMaxTime, a.IgnoreMaxVal = o.ignoreMS, o.ignoreVal
	}
	if o.encoding != encUnset {
		a.Uncompressed = o.encoding == encUncompressed
	}
	return a
}

// Range options of TS.RANGE, TS.REVRANGE, TS.MRANGE and TS.MREVRANGE
// (design section 5.7).

// Alignment modes of rangeOpts.
const (
	alignValue int8 = iota // ALIGN <timestamp>, 0 by default
	alignStart             // ALIGN start or -
	alignEnd               // ALIGN end or +
)

type rangeOpts struct {
	from, to       int64
	fromMin, toMax bool // from was "-", to was "+"
	latest         bool
	filterTS       []int64 // sorted, unique; nil without FILTER_BY_TS
	byValue        bool
	vmin, vmax     float64
	count          int64 // 0: no limit
	aggs           []tsagg.Kind
	bucket         int64
	align          int64
	alignMode      int8
	sawAlign       bool
	bucketTS       tsagg.BucketTS
	sawBucketTS    bool
	empty          bool
	reverse        bool
}

// mrangeOpts are the options only TS.MRANGE, TS.MREVRANGE and TS.MGET
// take.
type mrangeOpts struct {
	labels       labelSel
	filter       [][]byte
	groupBy      []byte
	reducer      tsagg.Kind
	hasGroup     bool
	excludeEmpty bool
}

// parseRange reads from, to and the options of a range command from
// args[i:]. mr is nil for TS.RANGE and TS.REVRANGE, which take no label
// options.
func parseRange(args [][]byte, i int, reverse bool, mr *mrangeOpts) (rangeOpts, error) {
	q := rangeOpts{reverse: reverse}
	var ok bool
	if q.from, ok = parseRangeTS(args[i]); !ok {
		return q, fail(errTimestamp)
	}
	q.fromMin = len(args[i]) == 1 && args[i][0] == '-'
	if q.to, ok = parseRangeTS(args[i+1]); !ok {
		return q, fail(errTimestamp)
	}
	q.toMax = len(args[i+1]) == 1 && args[i+1][0] == '+'
	i += 2
	sawFilter, sawEmpty := false, false
	for i < len(args) {
		a := args[i]
		more := len(args) - i - 1
		switch {
		case kw(a, "LATEST"):
			q.latest = true
			i++
		case kw(a, "FILTER_BY_TS"):
			j := i + 1
			var tss []int64
			for ; j < len(args); j++ {
				n, ok := resp.ParseInt(args[j])
				if !ok {
					break
				}
				if n < 0 || n > maxTS {
					return q, fail(errTimestamp)
				}
				tss = append(tss, n)
			}
			if len(tss) == 0 {
				return q, fail(errFilterByTS)
			}
			slices.Sort(tss)
			q.filterTS = slices.Compact(tss)
			i = j
		case kw(a, "FILTER_BY_VALUE"):
			if more < 2 {
				return q, fail(errFilterByValue)
			}
			lo, ok1 := resp.ParseFloat(args[i+1])
			hi, ok2 := resp.ParseFloat(args[i+2])
			if kw(args[i+1], "NAN") || kw(args[i+2], "NAN") {
				return q, fail(errFilterNaN)
			}
			if !ok1 || !ok2 {
				return q, fail(errFilterByValue)
			}
			q.byValue, q.vmin, q.vmax = true, lo, hi
			i += 3
		case kw(a, "COUNT"):
			if more < 1 {
				return q, fail(errCount)
			}
			n, ok := resp.ParseInt(args[i+1])
			if !ok || n < 1 {
				return q, fail(errCount)
			}
			q.count = n
			i += 2
		case kw(a, "ALIGN"):
			if more < 1 {
				return q, fail(errAlign)
			}
			v := args[i+1]
			switch {
			case kw(v, "START") || (len(v) == 1 && v[0] == '-'):
				q.alignMode = alignStart
			case kw(v, "END") || (len(v) == 1 && v[0] == '+'):
				q.alignMode = alignEnd
			default:
				n, ok := resp.ParseInt(v)
				if !ok {
					return q, fail(errAlign)
				}
				q.alignMode, q.align = alignValue, n
			}
			q.sawAlign = true
			i += 2
		case kw(a, "AGGREGATION"):
			if more < 2 {
				return q, fail(errAgg)
			}
			aggs, err := parseAggs(args[i+1])
			if err != nil {
				return q, err
			}
			n, ok := resp.ParseInt(args[i+2])
			if !ok || n <= 0 {
				return q, fail(errBucket)
			}
			q.aggs, q.bucket = aggs, n
			i += 3
		case kw(a, "BUCKETTIMESTAMP"):
			if more < 1 {
				return q, fail(errBucketTS)
			}
			bt, ok := tsagg.ParseBucketTS(string(args[i+1]))
			if !ok {
				return q, fail(errBucketTS)
			}
			q.bucketTS, q.sawBucketTS = bt, true
			i += 2
		case kw(a, "EMPTY"):
			q.empty, sawEmpty = true, true
			i++
		case mr != nil && kw(a, "WITHLABELS"):
			if mr.labels.names != nil {
				return q, fail(errLabelChoice)
			}
			mr.labels.all = true
			i++
		case mr != nil && kw(a, "SELECTED_LABELS"):
			if mr.labels.all {
				return q, fail(errLabelChoice)
			}
			j := i + 1
			for ; j < len(args) && !mrangeKeyword(args[j]); j++ {
				mr.labels.names = append(mr.labels.names, args[j])
			}
			if j == i+1 {
				return q, &replyErr{r: resp.ErrSyntax}
			}
			i = j
		case mr != nil && kw(a, "FILTER"):
			j := i + 1
			for ; j < len(args) && bytes.IndexByte(args[j], '=') >= 0; j++ {
				mr.filter = append(mr.filter, args[j])
			}
			if j == i+1 {
				return q, fail(errMissingFilter)
			}
			sawFilter = true
			i = j
		case mr != nil && kw(a, "GROUPBY"):
			if more < 3 || !kw(args[i+2], "REDUCE") {
				return q, fail(errGroupBy)
			}
			r, ok := tsagg.ParseReducer(string(args[i+3]))
			if !ok {
				return q, fail(errReducer)
			}
			mr.groupBy, mr.reducer, mr.hasGroup = args[i+1], r, true
			i += 4
		case mr != nil && kw(a, "EXCLUDEEMPTY"):
			mr.excludeEmpty = true
			i++
		default:
			return q, &replyErr{r: resp.ErrSyntax}
		}
	}
	switch {
	case q.aggs == nil && q.sawAlign:
		return q, fail(errAlignNoAgg)
	case q.aggs == nil && q.sawBucketTS:
		return q, fail(errBucketTSNoAgg)
	case q.aggs == nil && sawEmpty:
		return q, fail(errEmptyNoAgg)
	case q.alignMode == alignStart && q.fromMin:
		return q, fail(errAlignStart)
	case q.alignMode == alignEnd && q.toMax:
		return q, fail(errAlignEnd)
	}
	switch q.alignMode {
	case alignStart:
		q.align = q.from
	case alignEnd:
		q.align = q.to
	}
	if mr != nil {
		switch {
		case !sawFilter:
			return q, fail(errMissingFilter)
		case mr.hasGroup && mr.excludeEmpty:
			return q, fail(errExcludeGroup)
		case mr.hasGroup && len(q.aggs) > 1:
			return q, fail(errGroupMultiAgg)
		}
	}
	return q, nil
}

// parseAggs reads AGGREGATION's comma-separated aggregator list.
func parseAggs(b []byte) ([]tsagg.Kind, error) {
	var out []tsagg.Kind
	for part := range bytes.SplitSeq(b, []byte{','}) {
		k, ok := tsagg.ParseKind(string(part))
		if !ok {
			return nil, fail(errAgg)
		}
		out = append(out, k)
	}
	return out, nil
}

// mrangeKeyword reports whether b is a keyword of TS.MRANGE or TS.MGET,
// which ends SELECTED_LABELS' list of names.
func mrangeKeyword(b []byte) bool {
	for _, k := range [...]string{"LATEST", "FILTER_BY_TS", "FILTER_BY_VALUE", "WITHLABELS", "SELECTED_LABELS",
		"COUNT", "ALIGN", "AGGREGATION", "BUCKETTIMESTAMP", "EMPTY", "FILTER", "GROUPBY", "REDUCE", "EXCLUDEEMPTY"} {
		if kw(b, k) {
			return true
		}
	}
	return false
}
