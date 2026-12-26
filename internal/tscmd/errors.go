package tscmd

import (
	"errors"

	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

// Error replies of the TS.* commands (design section 9.3). Each constant
// is the whole reply text with its code, so internal/resp writes it as
// "-ERR TSDB: ...\r\n" and INFO errorstats counts it under ERR. Texts that
// L6 F35 verified are used verbatim. The rest are NilDB wording, marked
// (N) in the design, and the baseline step compares them with Redis
// 8.10.2.
const (
	errKeyExists = "ERR TSDB: key already exists"
	errNoKey     = "ERR TSDB: the key does not exist" // (N) for TS.MADD, likely elsewhere
	errNotTSKey  = "ERR TSDB: the key is not a TSDB key"
	errTimestamp = "ERR TSDB: invalid timestamp"
	errValue     = "ERR TSDB: invalid value"
	errRetention = "ERR TSDB: Timestamp is older than retention"
	errDupBlock  = "ERR TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode"
	errIncrOlder = "ERR TSDB: timestamp must be equal to or higher than the maximum existing timestamp"
	errAgg       = "ERR TSDB: Unknown aggregation type"
	errNoMatcher = "ERR TSDB: please provide at least one matcher"
	errSubtype   = "ERR TSDB: unknown subtype, must be one of LABELS|VALUES"
	errSameKey   = "ERR TSDB: the source key and destination key should be different"
	errDstHasSrc = "ERR TSDB: the destination key already has a src rule"
	errNoRule    = "ERR TSDB: compaction rule does not exist"
	errIgnore    = "ERR TSDB: Couldn't parse IGNORE"
	errIgnoreNeg = "ERR TSDB: IGNORE arguments cannot be negative"

	// (N): NilDB wording.
	errRetentionArg  = "ERR TSDB: invalid retention value"
	errChunkSize     = "ERR TSDB: invalid chunk size"
	errDupPolicy     = "ERR TSDB: Unknown duplicate policy"
	errEncodingAlter = "ERR TSDB: ENCODING cannot be altered"
	errFilterNaN     = "ERR TSDB: FILTER_BY_VALUE bounds cannot be NaN"
	errFilter        = "ERR TSDB: failed parsing labels"
	errExcludeGroup  = "ERR TSDB: EXCLUDEEMPTY cannot be used with GROUPBY"
	errSrcHasSrc     = "ERR TSDB: the source key already has a src rule"
	errDstHasDst     = "ERR TSDB: the destination key already has a dst rule"
	errLabelNUL      = "ERR TSDB: label names may not contain NUL bytes" // lead decision 2
	errEncoding      = "ERR TSDB: unknown ENCODING parameter"
	errLabels        = "ERR TSDB: Couldn't parse LABELS"
	errBucket        = "ERR TSDB: bucketDuration must be greater than zero"
	errCount         = "ERR TSDB: Invalid COUNT value"
	errAlign         = "ERR TSDB: unknown ALIGN parameter"
	errAlignNoAgg    = "ERR TSDB: ALIGN parameter can only be used with AGGREGATION"
	errAlignStart    = "ERR TSDB: start alignment can only be used with explicit start timestamp"
	errAlignEnd      = "ERR TSDB: end alignment can only be used with explicit end timestamp"
	errBucketTS      = "ERR TSDB: unknown BUCKETTIMESTAMP parameter"
	errBucketTSNoAgg = "ERR TSDB: BUCKETTIMESTAMP can only be used with AGGREGATION"
	errEmptyNoAgg    = "ERR TSDB: EMPTY can only be used with AGGREGATION"
	errFilterByTS    = "ERR TSDB: Couldn't parse FILTER_BY_TS"
	errFilterByValue = "ERR TSDB: Couldn't parse FILTER_BY_VALUE"
	errMissingFilter = "ERR TSDB: missing FILTER argument"
	errReducer       = "ERR TSDB: Unknown reducer type"
	errGroupBy       = "ERR TSDB: GROUPBY needs a label and REDUCE with a reducer"
	errGroupMultiAgg = "ERR TSDB: GROUPBY cannot be used with more than one aggregator"
	errLabelChoice   = "ERR TSDB: WITHLABELS and SELECTED_LABELS cannot be used together"
	errDupNaN        = "ERR TSDB: DUPLICATE_POLICY MIN, MAX and SUM cannot combine NaN with a number"
	errIncrNaN       = "ERR TSDB: INCRBY and DECRBY cannot change a NaN value"
	errDelRetention  = "ERR TSDB: When a series has compactions, deleting samples or compaction buckets beyond the series retention period is not possible"
)

// errorTexts lists every constant above, for the compatibility document
// test (W6.2) and errors_test.go.
var errorTexts = []string{
	errKeyExists, errNoKey, errNotTSKey, errTimestamp, errValue, errRetention, errDupBlock,
	errIncrOlder, errAgg, errNoMatcher, errSubtype, errSameKey, errDstHasSrc, errNoRule,
	errIgnore, errIgnoreNeg, errRetentionArg, errChunkSize, errDupPolicy, errEncodingAlter,
	errFilterNaN, errFilter, errExcludeGroup, errSrcHasSrc, errDstHasDst, errLabelNUL,
	errEncoding, errLabels, errBucket, errCount, errAlign, errAlignNoAgg, errAlignStart,
	errAlignEnd, errBucketTS, errBucketTSNoAgg, errEmptyNoAgg, errFilterByTS, errFilterByValue,
	errMissingFilter, errReducer, errGroupBy, errGroupMultiAgg, errLabelChoice, errDupNaN,
	errIncrNaN, errDelRetention,
}

// storeErr turns a tsstore error into its reply. tsstore's texts are the
// RedisTimeSeries texts without "ERR "; anything else is an internal
// failure and goes out as "ERR <text>".
func storeErr(err error) resp.Reply {
	switch {
	case errors.Is(err, tsstore.ErrKeyExists):
		return resp.Err(errKeyExists)
	case errors.Is(err, tsstore.ErrNotTSKey):
		return resp.Err(errNotTSKey)
	case errors.Is(err, tsstore.ErrRetention):
		return resp.Err(errRetention)
	case errors.Is(err, tsstore.ErrDuplicate):
		return resp.Err(errDupBlock)
	case errors.Is(err, tsstore.ErrTimeRange):
		return resp.Err(errTimestamp)
	case errors.Is(err, tsstore.ErrFilter):
		return resp.Err(errFilter)
	case errors.Is(err, tsstore.ErrNoMatcher):
		return resp.Err(errNoMatcher)
	}
	return resp.Err("ERR " + err.Error())
}

// replyErr is the error a handler step returns: a ready reply.
type replyErr struct{ r resp.Reply }

func (e *replyErr) Error() string {
	t, _ := resp.ErrorText(e.r)
	return t
}

// fail wraps an error text as a Go error that toReply turns back into the
// reply.
func fail(text string) error { return &replyErr{r: resp.Err(text)} }

// toReply maps an error from a handler step to its reply.
func toReply(err error) resp.Reply {
	var re *replyErr
	if errors.As(err, &re) {
		return re.r
	}
	return storeErr(err)
}
