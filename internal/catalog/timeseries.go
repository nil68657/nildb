package catalog

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/layout"
)

// Time-series collections (docs/design/aliasing-and-timeseries.md sections
// 3.7, 3.9, 3.10 and 9.1). A time-series collection is an ordinary catalog
// collection whose record carries a timeseries sub-document; its rows live
// in the ts column family under its coll_id, which tsstore owns. The batch
// that records the first one also writes layout.LayoutMarker2 (decision
// A23) when the store's layout level is below 2, so a binary that predates
// time series refuses the directory. A store already at level 3 (after an
// alias, or a phase 2 seal) keeps LayoutMarker3, since level 3 allows
// time series too.

// TimeSeriesKind says who owns a time-series collection.
type TimeSeriesKind uint8

const (
	TSCollection TimeSeriesKind = iota + 1 // DOC.CREATE ... TIMESERIES
	TSRedis                                // the hidden <db>.__ts of TS.* keys
)

// kindName is the record spelling of k.
func kindName(k TimeSeriesKind) string {
	switch k {
	case TSCollection:
		return "collection"
	case TSRedis:
		return "redis"
	}
	return "kind" + strconv.Itoa(int(k))
}

func parseKind(s string) (TimeSeriesKind, bool) {
	switch s {
	case "collection":
		return TSCollection, true
	case "redis":
		return TSRedis, true
	}
	return 0, false
}

// TimeSeriesOptions are the options of a time-series collection.
//
// As input to ValidateTimeSeries, CreateTimeSeries and EnsureTimeSeries,
// zero means "not given": Kind 0 is TSCollection, Granularity "" with
// SpanSeconds 0 is granularity seconds, PartitionSeconds 0 is
// DefaultPartitionSeconds, ExpireAfterSeconds 0 is no TTL. A parser that
// reads BUCKETSPAN 0 or EXPIREAFTERSECONDS 0, or a value that is not an
// integer, passes -1 so ValidateTimeSeries refuses it with its text.
//
// (*Collection).TimeSeries returns the filled-in form: Granularity in
// lower case, or "" when only a span was given; SpanSeconds and
// PartitionSeconds always set. ValidateTimeSeries accepts the filled-in
// form too.
type TimeSeriesOptions struct {
	Kind               TimeSeriesKind
	TimeField          string
	MetaField          string // "" when none
	Granularity        string // "seconds" | "minutes" | "hours"; "" when BUCKETSPAN was given
	SpanSeconds        int64  // window width
	PartitionSeconds   int64
	ExpireAfterSeconds int64 // 0: no TTL
}

const (
	daySeconds          = 86400
	minSpanSeconds      = 60
	maxSpanSeconds      = 2592000 // 30 days, granularity hours
	maxPartitionSeconds = 2592000 // 30 days (decision A4)
	partitionsPerTTL    = 25      // Cassandra TWCS's 20 to 30 windows per retention (A4)
	// maxExpireAfterSeconds (2^31-1 s, about 68 years) keeps
	// ExpireAfterSeconds*1000 far from int64 overflow in tsstore.
	maxExpireAfterSeconds = math.MaxInt32

	redisNSSuffix = ".__ts"
)

// granularitySpan returns the window width of a GRANULARITY value (design
// section 9.1; hours is MongoDB's bucketMaxSpanSeconds for hours). g is
// matched ignoring ASCII case.
func granularitySpan(g string) (int64, bool) {
	switch strings.ToLower(g) {
	case "seconds":
		return 3600, true
	case "minutes":
		return daySeconds, true
	case "hours":
		return maxSpanSeconds, true
	}
	return 0, false
}

func invalidTS(msg string) error { return &doc.Error{Code: CodeInvalidOptions, Msg: msg} }

func checkTSField(name string) error {
	if strings.IndexByte(name, '.') >= 0 || strings.HasPrefix(name, "$") {
		return invalidTS("time-series field names cannot contain '.' or start with '$'")
	}
	if strings.IndexByte(name, 0) >= 0 {
		// BSON keys end at NUL, so such a name could never be stored.
		return invalidTS("time-series field names cannot contain a NUL byte")
	}
	return nil
}

// ValidateTimeSeries checks o against the rules of design section 9.1 and
// returns the first rule it breaks as a *doc.Error with code 72
// (InvalidOptions). Checks run in the order the design lists them: time
// field, meta field, field names, GRANULARITY, GRANULARITY with
// BUCKETSPAN, BUCKETSPAN, EXPIREAFTERSECONDS. Then come the two checks no
// DOC.CREATE option reaches: PartitionSeconds, when given, is a multiple of
// the span of at most 30 days, and Kind is known.
//
// GRANULARITY matches ignoring ASCII case. A SpanSeconds equal to the span
// its Granularity implies counts as one option, so the filled-in options of
// a collection pass.
func ValidateTimeSeries(o TimeSeriesOptions) error {
	if o.TimeField == "" {
		return invalidTS("TIMEFIELD is required for a time-series collection")
	}
	if o.MetaField == "_id" {
		return invalidTS("METAFIELD cannot be _id")
	}
	if o.MetaField == o.TimeField {
		return invalidTS("METAFIELD cannot be the same as TIMEFIELD")
	}
	if err := checkTSField(o.TimeField); err != nil {
		return err
	}
	if o.MetaField != "" {
		if err := checkTSField(o.MetaField); err != nil {
			return err
		}
	}
	span := int64(3600)
	if o.Granularity != "" {
		gs, ok := granularitySpan(o.Granularity)
		if !ok {
			return invalidTS("GRANULARITY must be seconds, minutes or hours")
		}
		if o.SpanSeconds != 0 && o.SpanSeconds != gs {
			return invalidTS("GRANULARITY and BUCKETSPAN cannot both be given")
		}
		span = gs
	}
	if o.SpanSeconds != 0 {
		s := o.SpanSeconds
		if s < minSpanSeconds || s > maxSpanSeconds || (daySeconds%s != 0 && s%daySeconds != 0) {
			return invalidTS("BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it")
		}
		span = s
	}
	if o.ExpireAfterSeconds < 0 {
		return invalidTS("EXPIREAFTERSECONDS must be a positive integer")
	}
	if o.ExpireAfterSeconds > maxExpireAfterSeconds {
		return invalidTS("EXPIREAFTERSECONDS must be at most 2147483647")
	}
	if p := o.PartitionSeconds; p < 0 || (p != 0 && (p%span != 0 || p > maxPartitionSeconds)) {
		return invalidTS("time-series partition width must be a multiple of the bucket span and at most 2592000 seconds")
	}
	if o.Kind > TSRedis {
		return invalidTS(fmt.Sprintf("unknown time-series kind %d", o.Kind))
	}
	return nil
}

// fillTimeSeries validates o and returns its filled-in form.
func fillTimeSeries(o TimeSeriesOptions) (TimeSeriesOptions, error) {
	if err := ValidateTimeSeries(o); err != nil {
		return TimeSeriesOptions{}, err
	}
	if o.Kind == 0 {
		o.Kind = TSCollection
	}
	o.Granularity = strings.ToLower(o.Granularity)
	if o.Granularity == "" && o.SpanSeconds == 0 {
		o.Granularity = "seconds"
	}
	if o.SpanSeconds == 0 {
		o.SpanSeconds, _ = granularitySpan(o.Granularity)
	}
	if o.PartitionSeconds == 0 {
		o.PartitionSeconds = DefaultPartitionSeconds(o.SpanSeconds, o.ExpireAfterSeconds)
	}
	return o, nil
}

// DefaultPartitionSeconds returns the partition width for windows of span
// seconds and a collection TTL of expireAfter seconds (decision A4). With
// no TTL (expireAfter <= 0) it is one day, or span when span is a multiple
// of a day. With a TTL it is TTL/25 rounded down to a multiple of span, so
// retention drops 25 or more partitions per TTL. Either way the result is
// a multiple of span, at least span and at most 30 days, for every span
// ValidateTimeSeries accepts. A span <= 0 gives 0.
func DefaultPartitionSeconds(span, expireAfter int64) int64 {
	if span <= 0 {
		return 0
	}
	ceiling := max(maxPartitionSeconds/span*span, span)
	var p int64
	if expireAfter > 0 {
		p = expireAfter / partitionsPerTTL / span * span
	} else {
		p = daySeconds
		if r := p % span; r != 0 {
			p += span - r
		}
	}
	return min(max(p, span), ceiling)
}

// RedisNS returns the namespace of the hidden collection that holds the
// TS.* keys of Redis database db: "0.__ts" to "15.__ts". IsRedisNS accepts
// only db < layout.NumDBs.
func RedisNS(db uint8) string { return strconv.Itoa(int(db)) + redisNSSuffix }

// IsRedisNS reports whether ns is RedisNS(db) for a database db below
// layout.NumDBs, written as RedisNS writes it (no sign, no leading zero).
func IsRedisNS(ns string) (db uint8, ok bool) {
	num, found := strings.CutSuffix(ns, redisNSSuffix)
	if !found || num == "" || len(num) > 2 || (len(num) > 1 && num[0] == '0') {
		return 0, false
	}
	n := 0
	for i := 0; i < len(num); i++ {
		if num[i] < '0' || num[i] > '9' {
			return 0, false
		}
		n = n*10 + int(num[i]-'0')
	}
	if n >= layout.NumDBs {
		return 0, false
	}
	return uint8(n), true
}

// checkKindNS enforces the namespace rules of the two kinds: a TSRedis
// collection is named RedisNS(db), and nothing else may take a name that
// ends in ".__ts" (design section 9.1). ts is nil for an ordinary
// collection.
func checkKindNS(ns string, ts *TimeSeriesOptions) error {
	if ts != nil && ts.Kind == TSRedis {
		if _, ok := IsRedisNS(ns); !ok {
			return &doc.Error{Code: CodeInvalidNamespace, Msg: "the TS.* keys of a database live in <db>.__ts, not " + ns}
		}
		return nil
	}
	if strings.HasSuffix(ns, redisNSSuffix) {
		return &doc.Error{Code: CodeInvalidNamespace, Msg: "namespaces ending in .__ts are reserved for TS.* keys"}
	}
	return nil
}

// TimeSeries returns the collection's time-series options, or nil for an
// ordinary collection. They never change; the value must not be modified.
func (c *Collection) TimeSeries() *TimeSeriesOptions { return c.ts }

// CreateTimeSeries records a time-series collection with options o, filled
// in as TimeSeriesOptions describes. It fails with code 72 for options
// ValidateTimeSeries refuses, code 73 for a namespace ValidateNS refuses
// or that breaks the kind's naming rule (TSRedis needs RedisNS(db), every
// other name must not end in ".__ts"), and code 48 when ns exists. The
// first time-series collection of a store also rewrites the layout marker
// to layout.LayoutMarker2 in the batch that records it, unless the marker
// is already at level 2 or 3.
func (c *Catalog) CreateTimeSeries(ns string, o TimeSeriesOptions) (*Collection, error) {
	opts, err := fillTimeSeries(o)
	if err != nil {
		return nil, err
	}
	coll, created, err := c.ensure(ns, &opts)
	if err != nil {
		return nil, err
	}
	if !created {
		return nil, &doc.Error{Code: CodeNamespaceExists, Msg: "Collection already exists. NS: " + ns}
	}
	return coll, nil
}

// EnsureTimeSeries is CreateTimeSeries for the hidden <db>.__ts: it returns
// the collection called ns, creating it with o when it does not exist.
// created reports whether this call created it. An existing collection
// keeps the options it was created with; one that is not a time-series
// collection of o's kind fails with code 48.
func (c *Catalog) EnsureTimeSeries(ns string, o TimeSeriesOptions) (coll *Collection, created bool, err error) {
	kind := o.Kind
	if kind == 0 {
		kind = TSCollection
	}
	if coll, ok := c.Resolve(ns); ok {
		if err := checkExistingKind(coll, kind); err != nil {
			return nil, false, err
		}
		return coll, false, nil
	}
	opts, err := fillTimeSeries(o)
	if err != nil {
		return nil, false, err
	}
	coll, created, err = c.ensure(ns, &opts)
	if err != nil {
		return nil, false, err
	}
	if !created {
		if err := checkExistingKind(coll, kind); err != nil {
			return nil, false, err
		}
	}
	return coll, created, nil
}

func checkExistingKind(coll *Collection, kind TimeSeriesKind) error {
	if ts := coll.TimeSeries(); ts == nil || ts.Kind != kind {
		return &doc.Error{Code: CodeNamespaceExists,
			Msg: coll.NS + " exists and is not a " + kindName(kind) + " time-series collection"}
	}
	return nil
}
