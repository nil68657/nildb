package tscmd

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

// respText returns the text of an error reply.
func respText(r resp.Reply) (string, bool) { return resp.ErrorText(r) }

// Every error text of design 9.3 reaches the wire as -ERR TSDB: <text>,
// and INFO errorstats counts it under ERR. WRONGTYPE and the MOVE refusal
// keep their own codes.
func TestErrorTextsOnTheWire(t *testing.T) {
	env := spawn(t, nil)
	conn := env.TCP(t)
	send := func(args ...string) string {
		t.Helper()
		return string(conn.Do(args...))
	}
	ok := func(args ...string) {
		t.Helper()
		if r := send(args...); strings.HasPrefix(r, "-") {
			t.Fatalf("%v: %q", args, r)
		}
	}
	errorstatERR := func() int {
		t.Helper()
		info := send("INFO", "errorstats")
		for _, line := range splitLines(info) {
			if n, found := strings.CutPrefix(line, "errorstat_ERR:count="); found {
				c, _ := strconv.Atoi(n)
				return c
			}
		}
		return 0
	}
	ok("TS.CREATE", "k")
	ok("TS.ADD", "k", "5", "1")
	ok("SET", "s", "v")
	ok("TS.CREATE", "r", "RETENTION", "10")
	ok("TS.ADD", "r", "100", "1")
	for _, k := range []string{"src1", "src2", "dst", "x"} {
		ok("TS.CREATE", k)
	}
	ok("TS.CREATERULE", "src1", "dst", "AGGREGATION", "avg", "10")
	ok("TS.CREATE", "mn", "DUPLICATE_POLICY", "MIN")
	ok("TS.ADD", "mn", "1", "1")
	ok("TS.ADD", "nn", "1", "nan")
	ok("TS.CREATE", "ds", "RETENTION", "10")
	ok("TS.CREATE", "dd")
	ok("TS.CREATERULE", "ds", "dd", "AGGREGATION", "sum", "10")
	ok("TS.MADD", "ds", "5", "5", "ds", "15", "15")
	cases := []struct {
		want string
		args []string
	}{
		{errKeyExists, []string{"TS.CREATE", "k"}},
		{errNoKey, []string{"TS.GET", "missing"}},
		{errNotTSKey, []string{"TS.GET", "s"}},
		{errTimestamp, []string{"TS.ADD", "k", "x", "1"}},
		{errValue, []string{"TS.ADD", "k", "1", "x"}},
		{errRetention, []string{"TS.ADD", "r", "50", "1"}},
		{errDupBlock, []string{"TS.ADD", "k", "5", "2"}},
		{errIncrOlder, []string{"TS.INCRBY", "k", "1", "TIMESTAMP", "1"}},
		{errAgg, []string{"TS.RANGE", "k", "-", "+", "AGGREGATION", "twa", "10"}},
		{errNoMatcher, []string{"TS.QUERYINDEX", "a!=1"}},
		{errSubtype, []string{"TS.QUERYLABELS", "NAMES"}},
		{errSameKey, []string{"TS.CREATERULE", "k", "k", "AGGREGATION", "avg", "10"}},
		{errDstHasSrc, []string{"TS.CREATERULE", "src2", "dst", "AGGREGATION", "avg", "10"}},
		{errNoRule, []string{"TS.DELETERULE", "src2", "dst"}},
		{errIgnore, []string{"TS.CREATE", "i", "IGNORE", "x", "1"}},
		{errIgnoreNeg, []string{"TS.CREATE", "i", "IGNORE", "-1", "1"}},
		{errRetentionArg, []string{"TS.CREATE", "i", "RETENTION", "-1"}},
		{errChunkSize, []string{"TS.CREATE", "i", "CHUNK_SIZE", "7"}},
		{errDupPolicy, []string{"TS.CREATE", "i", "DUPLICATE_POLICY", "x"}},
		{errEncodingAlter, []string{"TS.ALTER", "k", "ENCODING", "compressed"}},
		{errFilterNaN, []string{"TS.RANGE", "k", "-", "+", "FILTER_BY_VALUE", "nan", "1"}},
		{errFilter, []string{"TS.QUERYINDEX", "=x"}},
		{errExcludeGroup, []string{"TS.MRANGE", "-", "+", "FILTER", "a=1", "EXCLUDEEMPTY", "GROUPBY", "a", "REDUCE", "max"}},
		{errSrcHasSrc, []string{"TS.CREATERULE", "dst", "x", "AGGREGATION", "avg", "10"}},
		{errDstHasDst, []string{"TS.CREATERULE", "x", "src1", "AGGREGATION", "avg", "10"}},
		{errLabelNUL, []string{"TS.CREATE", "n", "LABELS", "a\x00", "v"}},
		{errEncoding, []string{"TS.CREATE", "i", "ENCODING", "x"}},
		{errLabels, []string{"TS.CREATE", "i", "LABELS", "a"}},
		{errBucket, []string{"TS.RANGE", "k", "-", "+", "AGGREGATION", "avg", "0"}},
		{errCount, []string{"TS.RANGE", "k", "-", "+", "COUNT", "0"}},
		{errAlign, []string{"TS.RANGE", "k", "-", "+", "AGGREGATION", "avg", "10", "ALIGN", "x"}},
		{errAlignNoAgg, []string{"TS.RANGE", "k", "-", "+", "ALIGN", "1"}},
		{errAlignStart, []string{"TS.RANGE", "k", "-", "+", "AGGREGATION", "avg", "10", "ALIGN", "start"}},
		{errAlignEnd, []string{"TS.RANGE", "k", "0", "+", "AGGREGATION", "avg", "10", "ALIGN", "end"}},
		{errBucketTS, []string{"TS.RANGE", "k", "-", "+", "AGGREGATION", "avg", "10", "BUCKETTIMESTAMP", "x"}},
		{errBucketTSNoAgg, []string{"TS.RANGE", "k", "-", "+", "BUCKETTIMESTAMP", "+"}},
		{errEmptyNoAgg, []string{"TS.RANGE", "k", "-", "+", "EMPTY"}},
		{errFilterByTS, []string{"TS.RANGE", "k", "-", "+", "FILTER_BY_TS"}},
		{errFilterByValue, []string{"TS.RANGE", "k", "-", "+", "FILTER_BY_VALUE", "1"}},
		{errMissingFilter, []string{"TS.MRANGE", "-", "+", "COUNT", "1"}},
		{errReducer, []string{"TS.MRANGE", "-", "+", "FILTER", "a=1", "GROUPBY", "a", "REDUCE", "first"}},
		{errGroupBy, []string{"TS.MRANGE", "-", "+", "FILTER", "a=1", "GROUPBY", "a"}},
		{errGroupMultiAgg, []string{"TS.MRANGE", "-", "+", "AGGREGATION", "min,max", "10", "FILTER", "a=1", "GROUPBY", "a", "REDUCE", "max"}},
		{errLabelChoice, []string{"TS.MGET", "WITHLABELS", "SELECTED_LABELS", "a", "FILTER", "a=1"}},
		{errDupNaN, []string{"TS.ADD", "mn", "1", "nan"}},
		{errIncrNaN, []string{"TS.INCRBY", "nn", "1", "TIMESTAMP", "2"}},
		{errDelRetention, []string{"TS.DEL", "ds", "5", "6"}},
		{errNoKey, []string{"TS.MADD", "k", "6", "1", "missing", "6", "1"}},
	}
	before := errorstatERR()
	covered := map[string]bool{}
	for _, c := range cases {
		if got, want := send(c.args...), "-"+c.want+"\r\n"; got != want {
			t.Errorf("%q: %q, want %q", c.args, got, want)
		}
		covered[c.want] = true
	}
	if got := errorstatERR() - before; got != len(cases) {
		t.Errorf("errorstat_ERR grew by %d, want %d", got, len(cases))
	}
	for _, text := range errorTexts {
		if !strings.HasPrefix(text, "ERR TSDB: ") {
			t.Errorf("%q does not start with ERR TSDB:", text)
		}
		if !covered[text] {
			t.Errorf("no case sends %q", text)
		}
	}
	if len(errorTexts) != len(slices.Compact(slices.Sorted(slices.Values(errorTexts)))) {
		t.Error("errorTexts lists a text twice")
	}
	// TS.MADD with a missing key wrote nothing (P5).
	if got := send("TS.RANGE", "k", "6", "6"); got != "*0\r\n" {
		t.Errorf("TS.MADD with a missing key wrote %q", got)
	}
	// Redis commands keep their codes on a time-series key.
	if got := send("HGET", "k", "f"); got != "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n" {
		t.Errorf("HGET: %q", got)
	}
	if got := send("MOVE", "k", "2"); got != "-ERR MOVE is not supported for time series keys\r\n" {
		t.Errorf("MOVE: %q", got)
	}
	if info := send("INFO", "errorstats"); !strings.Contains(info, "errorstat_WRONGTYPE:count=1") {
		t.Errorf("errorstats %q", info)
	}
}

func TestStoreErrMapping(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{tsstore.ErrKeyExists, errKeyExists},
		{tsstore.ErrNotTSKey, errNotTSKey},
		{tsstore.ErrRetention, errRetention},
		{tsstore.ErrDuplicate, errDupBlock},
		{tsstore.ErrTimeRange, errTimestamp},
		{tsstore.ErrFilter, errFilter},
		{tsstore.ErrNoMatcher, errNoMatcher},
		{fmt.Errorf("wrapped: %w", tsstore.ErrDuplicate), errDupBlock},
		{tsstore.ErrReadOnlyCall, "ERR tsstore: the store is read-only"},
		{errors.New("boom"), "ERR boom"},
	} {
		if got, _ := respText(storeErr(c.err)); got != c.want {
			t.Errorf("%v: %q, want %q", c.err, got, c.want)
		}
	}
	if got, _ := respText(toReply(fail(errCount))); got != errCount {
		t.Errorf("toReply(fail) = %q", got)
	}
	if fail(errCount).Error() != errCount {
		t.Error("replyErr.Error lost the text")
	}
}
