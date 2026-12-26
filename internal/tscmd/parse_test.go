package tscmd

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tsstore"
)

// argv splits a command line into arguments.
func argv(line string) [][]byte {
	var out [][]byte
	for _, f := range strings.Fields(line) {
		out = append(out, []byte(f))
	}
	return out
}

// errText returns the reply text of a parse error.
func errText(err error) string {
	if err == nil {
		return ""
	}
	var re *replyErr
	if errors.As(err, &re) {
		t, _ := resp.ErrorText(re.r)
		return t
	}
	return err.Error()
}

func TestParseCreateOptsAnyOrder(t *testing.T) {
	a := argv("TS.CREATE k labels a 1 b 2")
	o1, _, err := parseCreateOpts(argv("TS.CREATE k RETENTION 10 chunk_size 64 Duplicate_Policy last IGNORE 5 0.5 ENCODING uncompressed LABELS a 1"), 2, optEncoding)
	if err != nil {
		t.Fatal(err)
	}
	o2, _, err := parseCreateOpts(argv("TS.CREATE k uncompressed ignore 5 0.5 DUPLICATE_POLICY LAST chunk_size 64 retention 10 labels a 1"), 2, optEncoding)
	if err != nil {
		t.Fatal(err)
	}
	if o1.retention != 10 || o1.chunkSize != 64 || o1.dup != tsstore.DupLast || o1.ignoreMS != 5 || o1.ignoreVal != 0.5 ||
		o1.encoding != encUncompressed || len(o1.labels) != 1 {
		t.Fatalf("parsed %+v", o1)
	}
	if o1.retention != o2.retention || o1.chunkSize != o2.chunkSize || o1.dup != o2.dup || o1.encoding != o2.encoding ||
		o1.set != o2.set || o1.ignoreMS != o2.ignoreMS {
		t.Fatalf("order changed the result: %+v vs %+v", o1, o2)
	}
	o, _, err := parseCreateOpts(a, 2, optEncoding)
	if err != nil || len(o.labels) != 2 || string(o.labels[1].Name) != "b" {
		t.Fatalf("labels %+v %v", o.labels, err)
	}
	// The bare tokens the 2022 TSBS loader sends, in any case.
	for _, line := range []string{"TS.CREATE k compressed LABELS a 1", "TS.CREATE k COMPRESSED", "TS.CREATE k Uncompressed"} {
		o, x, err := parseCreateOpts(argv(line), 2, optEncoding)
		if err != nil || o.encoding == encUnset || !x.sawEnc {
			t.Fatalf("%s: %+v %v", line, o, err)
		}
	}
	// The defaults come from the knobs.
	cfg := config.Default()
	k := cfg.Knobs()
	k.TSDuplicatePolicy, k.TSRetentionPolicy, k.TSEncoding = "max", 77, "uncompressed"
	var none createOpts
	at := none.attrs(k)
	if at.Dup != tsstore.DupMax || at.Retention != 77 || !at.Uncompressed || at.ChunkSize != 4096 {
		t.Fatalf("defaults %+v", at)
	}
	at = o1.attrs(k)
	if at.Dup != tsstore.DupLast || at.Retention != 10 || !at.Uncompressed || at.ChunkSize != 64 || at.IgnoreMaxTime != 5 {
		t.Fatalf("given %+v", at)
	}
}

func TestParseCreateOptsErrors(t *testing.T) {
	for _, c := range []struct {
		line  string
		allow optSet
		want  string
	}{
		{"TS.CREATE k RETENTION", optEncoding, errRetentionArg},
		{"TS.CREATE k RETENTION -1", optEncoding, errRetentionArg},
		{"TS.CREATE k RETENTION x", optEncoding, errRetentionArg},
		{"TS.CREATE k CHUNK_SIZE 40", optEncoding, errChunkSize},
		{"TS.CREATE k CHUNK_SIZE 49", optEncoding, errChunkSize},
		{"TS.CREATE k CHUNK_SIZE 1048584", optEncoding, errChunkSize},
		{"TS.CREATE k CHUNK_SIZE", optEncoding, errChunkSize},
		{"TS.CREATE k DUPLICATE_POLICY never", optEncoding, errDupPolicy},
		{"TS.CREATE k DUPLICATE_POLICY", optEncoding, errDupPolicy},
		{"TS.CREATE k IGNORE 5", optEncoding, errIgnore},
		{"TS.CREATE k IGNORE x 1", optEncoding, errIgnore},
		{"TS.CREATE k IGNORE 5 y", optEncoding, errIgnore},
		{"TS.CREATE k IGNORE -1 1", optEncoding, errIgnoreNeg},
		{"TS.CREATE k IGNORE 1 -0.5", optEncoding, errIgnoreNeg},
		{"TS.CREATE k ENCODING gorilla", optEncoding, errEncoding},
		{"TS.CREATE k ENCODING", optEncoding, errEncoding},
		{"TS.ALTER k ENCODING compressed", 0, errEncodingAlter},
		{"TS.ALTER k uncompressed", 0, errEncodingAlter},
		{"TS.CREATE k LABELS a", optEncoding, errLabels},
		{"TS.CREATE k LABELS a 1 b", optEncoding, errLabels},
		{"TS.CREATE k ON_DUPLICATE last", optEncoding, "ERR syntax error"},
		{"TS.CREATE k TIMESTAMP 5", optEncoding, "ERR syntax error"},
		{"TS.CREATE k RETENTIONS 5", optEncoding, "ERR syntax error"},
		{"TS.ADD k 1 1 ON_DUPLICATE whatever", optEncoding | optOnDuplicate, errDupPolicy},
	} {
		at := 2
		if strings.HasPrefix(c.line, "TS.ADD") {
			at = 4
		}
		_, _, err := parseCreateOpts(argv(c.line), at, c.allow)
		if got := errText(err); got != c.want {
			t.Errorf("%s: %q, want %q", c.line, got, c.want)
		}
	}
}

// Lead decision 2: a label name with a NUL byte is refused, so two label
// pairs can never share one index key.
func TestParseLabelsRefuseNUL(t *testing.T) {
	args := [][]byte{[]byte("TS.CREATE"), []byte("k"), []byte("LABELS"), []byte("a\x00"), []byte("\xff")}
	if _, _, err := parseCreateOpts(args, 2, optEncoding); errText(err) != errLabelNUL {
		t.Fatalf("NUL in a name: %q", errText(err))
	}
	// NUL in a value is fine; an empty name is not; the last value of a
	// repeated name wins.
	args = [][]byte{[]byte("TS.CREATE"), []byte("k"), []byte("LABELS"), []byte("a"), []byte("\x00x"), []byte("a"), []byte("y")}
	o, _, err := parseCreateOpts(args, 2, optEncoding)
	if err != nil || len(o.labels) != 1 || string(o.labels[0].Value) != "y" {
		t.Fatalf("labels %+v %v", o.labels, err)
	}
	if _, _, err := parseCreateOpts([][]byte{[]byte("TS.CREATE"), []byte("k"), []byte("LABELS"), {}, []byte("v")}, 2, optEncoding); errText(err) != errLabels {
		t.Fatalf("empty name: %q", errText(err))
	}
}

func TestParseTimestampsAndValues(t *testing.T) {
	for _, c := range []struct {
		in   string
		ok   bool
		want int64
	}{{"*", true, 99}, {"0", true, 0}, {"1451606400000", true, 1451606400000}, {"4611686018427387904", true, maxTS},
		{"4611686018427387905", false, 0}, {"-1", false, 0}, {"1.5", false, 0}, {"", false, 0}, {"+5", false, 0}} {
		got, ok := parseTS([]byte(c.in), 99)
		if ok != c.ok || got != c.want {
			t.Errorf("parseTS(%q) = %d, %v", c.in, got, ok)
		}
	}
	if v, ok := parseRangeTS([]byte("-")); !ok || v != 0 {
		t.Error("- is not 0")
	}
	if v, ok := parseRangeTS([]byte("+")); !ok || v != maxTS {
		t.Error("+ is not the top")
	}
	for _, c := range []struct {
		in string
		ok bool
	}{{"1", true}, {"-2.5e3", true}, {"0x10", true}, {"nan", true}, {"NaN", true}, {"inf", false}, {"-Infinity", false},
		{"1e400", false}, {"abc", false}, {"", false}, {" 1", false}} {
		if _, ok := parseValue([]byte(c.in)); ok != c.ok {
			t.Errorf("parseValue(%q) ok %v", c.in, ok)
		}
	}
	if v, _ := parseValue([]byte("nan")); !math.IsNaN(v) {
		t.Error("nan does not parse to NaN")
	}
}

func TestParseRange(t *testing.T) {
	q, err := parseRange(argv("TS.RANGE k 10 100 latest filter_by_ts 30 10 20 10 FILTER_BY_VALUE 1 2 Count 3 ALIGN end AGGREGATION Min,max,COUNTNAN 5 bucketTimestamp ~ empty"), 2, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !q.latest || !slices.Equal(q.filterTS, []int64{10, 20, 30}) || !q.byValue || q.vmin != 1 || q.vmax != 2 || q.count != 3 ||
		q.alignMode != alignEnd || q.align != 100 || !slices.Equal(q.aggs, []tsagg.Kind{tsagg.Min, tsagg.Max, tsagg.CountNaN}) ||
		q.bucket != 5 || q.bucketTS != tsagg.StampMid || !q.empty || q.toMax {
		t.Fatalf("parsed %+v", q)
	}
	q, err = parseRange(argv("TS.RANGE k 7 9 AGGREGATION avg 10 ALIGN start"), 2, true, nil)
	if err != nil || q.align != 7 || !q.reverse {
		t.Fatalf("ALIGN start: %+v %v", q, err)
	}
	for _, c := range []struct{ line, want string }{
		{"TS.RANGE k x +", errTimestamp},
		{"TS.RANGE k - -5", errTimestamp},
		{"TS.RANGE k - + AGGREGATION twa 10", errAgg},
		{"TS.RANGE k - + AGGREGATION avg,twa 10", errAgg},
		{"TS.RANGE k - + AGGREGATION avg 0", errBucket},
		{"TS.RANGE k - + AGGREGATION avg x", errBucket},
		{"TS.RANGE k - + AGGREGATION avg", errAgg},
		{"TS.RANGE k - + COUNT 0", errCount},
		{"TS.RANGE k - + COUNT", errCount},
		{"TS.RANGE k - + ALIGN 5", errAlignNoAgg},
		{"TS.RANGE k - + AGGREGATION avg 5 ALIGN x", errAlign},
		{"TS.RANGE k - + AGGREGATION avg 5 ALIGN start", errAlignStart},
		{"TS.RANGE k - + AGGREGATION avg 5 ALIGN -", errAlignStart},
		{"TS.RANGE k 0 + AGGREGATION avg 5 ALIGN +", errAlignEnd},
		{"TS.RANGE k - + BUCKETTIMESTAMP +", errBucketTSNoAgg},
		{"TS.RANGE k - + AGGREGATION avg 5 BUCKETTIMESTAMP later", errBucketTS},
		{"TS.RANGE k - + EMPTY", errEmptyNoAgg},
		{"TS.RANGE k - + FILTER_BY_TS", errFilterByTS},
		{"TS.RANGE k - + FILTER_BY_TS -4", errTimestamp},
		{"TS.RANGE k - + FILTER_BY_VALUE 1", errFilterByValue},
		{"TS.RANGE k - + FILTER_BY_VALUE x 1", errFilterByValue},
		{"TS.RANGE k - + FILTER_BY_VALUE nan 1", errFilterNaN},
		{"TS.RANGE k - + FILTER_BY_VALUE 1 NaN", errFilterNaN},
		{"TS.RANGE k - + WITHLABELS", "ERR syntax error"},
		{"TS.RANGE k - + FILTER a=1", "ERR syntax error"},
		{"TS.RANGE k - + GARBAGE", "ERR syntax error"},
	} {
		_, err := parseRange(argv(c.line), 2, false, nil)
		if got := errText(err); got != c.want {
			t.Errorf("%s: %q, want %q", c.line, got, c.want)
		}
	}
}

func TestParseMrange(t *testing.T) {
	var mr mrangeOpts
	q, err := parseRange(argv("TS.MRANGE - + SELECTED_LABELS a b COUNT 2 FILTER x=1 y=(2,3) groupby a reduce MAX"), 1, false, &mr)
	if err != nil {
		t.Fatal(err)
	}
	if q.count != 2 || len(mr.labels.names) != 2 || len(mr.filter) != 2 || !mr.hasGroup || mr.reducer != tsagg.Max ||
		string(mr.groupBy) != "a" || mr.excludeEmpty {
		t.Fatalf("parsed %+v %+v", q, mr)
	}
	for _, c := range []struct{ line, want string }{
		{"TS.MRANGE - + COUNT 1", errMissingFilter},
		{"TS.MRANGE - + FILTER", errMissingFilter},
		{"TS.MRANGE - + FILTER a=1 EXCLUDEEMPTY GROUPBY a REDUCE max", errExcludeGroup},
		{"TS.MRANGE - + AGGREGATION min,max 10 FILTER a=1 GROUPBY a REDUCE max", errGroupMultiAgg},
		{"TS.MRANGE - + FILTER a=1 GROUPBY a", errGroupBy},
		{"TS.MRANGE - + FILTER a=1 GROUPBY a REDUCE first", errReducer},
		{"TS.MRANGE - + FILTER a=1 GROUPBY a REDUCER max", errGroupBy},
		{"TS.MRANGE - + WITHLABELS SELECTED_LABELS a FILTER a=1", errLabelChoice},
		{"TS.MRANGE - + SELECTED_LABELS a WITHLABELS FILTER a=1", errLabelChoice},
		{"TS.MRANGE - + SELECTED_LABELS FILTER a=1", "ERR syntax error"},
		{"TS.MRANGE - + FILTER a=1 junk", "ERR syntax error"},
	} {
		var mr mrangeOpts
		_, err := parseRange(argv(c.line), 1, false, &mr)
		if got := errText(err); got != c.want {
			t.Errorf("%s: %q, want %q", c.line, got, c.want)
		}
	}
}

func TestParseWriteCommands(t *testing.T) {
	for _, c := range []struct {
		parse parseFunc
		line  string
		want  string
	}{
		{parseAdd, "TS.ADD k x 1", errTimestamp},
		{parseAdd, "TS.ADD k -1 1", errTimestamp},
		{parseAdd, "TS.ADD k 1 inf", errValue},
		{parseAdd, "TS.ADD k 1 one", errValue},
		{parseAdd, "TS.ADD k * 1 LABELS a 1 ON_DUPLICATE sum", ""}, // LABELS takes the rest
		{parseMadd, "TS.MADD k 1 1 k 2", "ERR wrong number of arguments for 'ts.madd' command"},
		{parseMadd, "TS.MADD k 1 1 k x 2", errTimestamp},
		{parseMadd, "TS.MADD k 1 1 k 2 inf", errValue},
		{parseIncr, "TS.INCRBY k nan", errValue},
		{parseIncr, "TS.INCRBY k 1 TIMESTAMP x", errTimestamp},
		{parseIncr, "TS.INCRBY k 1 TIMESTAMP", errTimestamp},
		{parseIncr, "TS.INCRBY k 1 ON_DUPLICATE last", "ERR syntax error"},
		{parseDel, "TS.DEL k x 1", errTimestamp},
		{parseDel, "TS.DEL k - +", ""},
		{parseCreateRule, "TS.CREATERULE a b AGG avg 10", "ERR syntax error"},
		{parseCreateRule, "TS.CREATERULE a b AGGREGATION twa 10", errAgg},
		{parseCreateRule, "TS.CREATERULE a b AGGREGATION avg 0", errBucket},
		{parseCreateRule, "TS.CREATERULE a b AGGREGATION avg 10 x", errAlign},
		{parseCreateRule, "TS.CREATERULE a b AGGREGATION avg 10 5 6", "ERR syntax error"},
		{parseCreateRule, "TS.CREATERULE a b aggregation AVG 10 5", ""},
	} {
		_, _, err := c.parse(argv(c.line))
		if got := errText(err); got != c.want {
			t.Errorf("%s: %q, want %q", c.line, got, c.want)
		}
	}
	p, keys, err := parseMadd(argv("TS.MADD a 1 1 b 2 2 a 3 3"))
	if err != nil || len(p.([]maddSlot)) != 3 || len(keys) != 3 || string(keys[1]) != "b" {
		t.Fatalf("TS.MADD %v %v %v", p, keys, err)
	}
}

// The parse errors also reach the wire, before any key is created.
func TestParseErrorsOnTheWire(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	mustErr(t, c, errLabelNUL, "TS.CREATE", "k", "LABELS", "a\x00b", "v")
	mustErr(t, c, errLabelNUL, "TS.ADD", "k", 1, 1, "LABELS", "\x00", "v")
	mustOK(t, c, "TS.CREATE", "k")
	mustErr(t, c, errLabelNUL, "TS.ALTER", "k", "LABELS", "x\x00", "v")
	mustErr(t, c, errLabelNUL, "TS.INCRBY", "k2", 1, "LABELS", "x\x00", "v")
	mustErr(t, c, "ERR syntax error", "TS.CREATE", "k3", "NOPE")
	if _, ok := env.cat.Resolve("1.__ts"); ok {
		t.Fatal("1.__ts exists before any command ran there")
	}
	c = dbClient(t, env, 1)
	// A malformed write creates no hidden collection.
	mustErr(t, c, errTimestamp, "TS.ADD", "k", "x", 1)
	if _, ok := env.cat.Resolve("1.__ts"); ok {
		t.Fatal("a malformed TS.ADD created 1.__ts")
	}
	// Neither does a read.
	mustErr(t, c, errNoKey, "TS.GET", "k")
	mustOK(t, c, "TS.MGET", "FILTER", "a=1")
	if _, ok := env.cat.Resolve("1.__ts"); ok {
		t.Fatal("a read created 1.__ts")
	}
}
