// Ported from Apache Kvrocks, tests/gocase/unit/type/timeseries/timeseries_test.go
// at commit 44072d63306940b7d438bf0dd90b6a1c8febec78
// (https://raw.githubusercontent.com/apache/kvrocks/44072d63306940b7d438bf0dd90b6a1c8febec78/tests/gocase/unit/type/timeseries/timeseries_test.go).
// Licensed to the Apache Software Foundation (ASF) under the Apache
// License, Version 2.0; see LICENSE-kvrocks.txt and NOTICE-kvrocks.txt in
// this directory. Modified by NilDB: the cases run against an in-process
// NilDB over RESP2 with plain testing assertions instead of testify, the
// txn-context-enabled matrix (a Kvrocks setting) is gone, and every case
// where Kvrocks differs from the RedisTimeSeries documentation or from
// NilDB's design asserts NilDB's documented behaviour, with a comment
// naming the difference: error texts (design 9.3), the TS.INFO field list
// (14 fields, not Kvrocks' 12), the TS.GET and TS.MGET sample shape (a
// flat [ts, value]), CHUNK_SIZE limits (48 to 1048576, multiple of 8),
// chunk counts (NilDB seals by time window), TS.MADD with a missing key
// (P5), label lists with an empty value, and key order (version order).

package tscmd

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

func TestKvrocksTimeSeries(t *testing.T) {
	env := spawn(t, nil)
	rdb := env.Client(t, 2)
	mustOK(t, rdb, "FLUSHALL")

	key := "test_ts_key"
	contains := func(t *testing.T, v any, sub string) {
		t.Helper()
		e, ok := v.(goredis.Error)
		if !ok || !strings.Contains(e.Error(), sub) {
			t.Fatalf("reply %#v does not contain %q", v, sub)
		}
	}
	t.Run("TS.CREATE Basic Creation", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key, "retention", "3600", "chunk_size", "2048", "encoding", "uncompressed", "duplicate_policy", "last", "labels", "label1", "value1")
	})
	t.Run("TS.CREATE Invalid RETENTION", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		// Kvrocks: "Couldn't parse RETENTION".
		mustErr(t, rdb, errRetentionArg, "ts.create", key, "retention", "abc")
		mustErr(t, rdb, errRetentionArg, "ts.create", key, "retention", "-100")
	})
	t.Run("TS.CREATE Invalid CHUNK_SIZE", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		// Kvrocks: "invalid CHUNK_SIZE".
		mustErr(t, rdb, errChunkSize, "ts.create", key, "chunk_size", "abc")
		mustErr(t, rdb, errChunkSize, "ts.create", key, "chunk_size", "-1024")
	})
	t.Run("TS.CREATE Invalid ENCODING", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustErr(t, rdb, errEncoding, "ts.create", key, "encoding", "invalid")
	})
	t.Run("TS.CREATE Invalid DUPLICATE_POLICY", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustErr(t, rdb, errDupPolicy, "ts.create", key, "duplicate_policy", "invalid")
	})
	t.Run("TS.INFO Non-Existent Key", func(t *testing.T) {
		// Kvrocks: "the key is not a TSDB key"; the design's text for a
		// read of a missing key is "the key does not exist".
		mustErr(t, rdb, errNoKey, "ts.info", "test_info_key")
	})
	info := func(t *testing.T, k string) map[string]any {
		t.Helper()
		vals := mustOK(t, rdb, "ts.info", k).([]any)
		if len(vals) != 28 {
			t.Fatalf("TS.INFO has %d entries, want 28 (14 fields)", len(vals))
		}
		m := make(map[string]any)
		for i := 0; i < len(vals); i += 2 {
			m[vals[i].(string)] = vals[i+1]
		}
		return m
	}
	t.Run("TS.INFO Initial State", func(t *testing.T) {
		k := "test_info_key"
		// Kvrocks takes CHUNK_SIZE 3; RedisTimeSeries requires 48 to
		// 1048576 in multiples of 8.
		mustOK(t, rdb, "ts.create", k, "retention", "10", "chunk_size", "48", "labels", "k1", "v1", "k2", "v2")
		vals := mustOK(t, rdb, "ts.info", k).([]any)
		names := []string{"totalSamples", "memoryUsage", "firstTimestamp", "lastTimestamp", "retentionTime", "chunkCount",
			"chunkSize", "chunkType", "duplicatePolicy", "labels", "sourceKey", "rules", "ignoreMaxTimeDiff", "ignoreMaxValDiff"}
		for i, n := range names {
			if vals[2*i] != n {
				t.Fatalf("field %d is %v, want %s", i, vals[2*i], n)
			}
		}
		m := info(t, k)
		for _, c := range []struct {
			field string
			want  any
		}{{"totalSamples", int64(0)}, {"memoryUsage", int64(0)}, {"retentionTime", int64(10)}, {"chunkSize", int64(48)},
			// Kvrocks reports chunkType uncompressed by default; NilDB's
			// default is the ts-encoding knob, compressed.
			{"chunkType", "compressed"}, {"duplicatePolicy", "block"}} {
			if m[c.field] != c.want {
				t.Errorf("%s = %#v, want %#v", c.field, m[c.field], c.want)
			}
		}
		labels := m["labels"].([]any)
		if len(labels) != 2 {
			t.Fatalf("labels %v", labels)
		}
		for i, expected := range [][]string{{"k1", "v1"}, {"k2", "v2"}} {
			pair := labels[i].([]any)
			if pair[0] != expected[0] || pair[1] != expected[1] {
				t.Fatalf("label %d = %v, want %v", i, pair, expected)
			}
		}
		if m["sourceKey"] != nil {
			t.Fatalf("sourceKey %#v", m["sourceKey"])
		}
		if len(m["rules"].([]any)) != 0 {
			t.Fatalf("rules %v", m["rules"])
		}
	})
	t.Run("TS.INFO After Adding Data", func(t *testing.T) {
		k := "test_info_key"
		res := mustOK(t, rdb, "ts.madd", k, "1", "10", k, "3", "10", k, "2", "20",
			k, "3", "20", k, "4", "20", k, "13", "20", k, "1", "20", k, "14", "20").([]any)
		// (3, 20) is a duplicate under BLOCK and (1, 20) is older than the
		// retention bound once 13 is in: per-slot errors, the rest stored.
		for i, want := range []any{int64(1), int64(3), int64(2), "dup", int64(4), int64(13), "ret", int64(14)} {
			switch want {
			case "dup":
				if e, ok := res[i].(goredis.Error); !ok || e.Error() != errDupBlock {
					t.Fatalf("slot %d = %#v, want the BLOCK error", i, res[i])
				}
			case "ret":
				if e, ok := res[i].(goredis.Error); !ok || e.Error() != errRetention {
					t.Fatalf("slot %d = %#v, want the retention error", i, res[i])
				}
			default:
				if res[i] != want {
					t.Fatalf("slot %d = %#v, want %v", i, res[i], want)
				}
			}
		}
		m := info(t, k)
		if m["totalSamples"] != int64(6) || m["lastTimestamp"] != int64(14) {
			t.Fatalf("totalSamples %v lastTimestamp %v", m["totalSamples"], m["lastTimestamp"])
		}
		// Kvrocks reports firstTimestamp 4, the first sample inside the
		// retention bound, and chunkCount 2 for its 3-sample chunks.
		// NilDB reports the first timestamp written, as RedisTimeSeries'
		// lazy trimming keeps it until a chunk drops, and one chunk until
		// a window seals.
		if m["firstTimestamp"] != int64(1) || m["chunkCount"] != int64(1) {
			t.Fatalf("firstTimestamp %v chunkCount %v", m["firstTimestamp"], m["chunkCount"])
		}
		// Reads clamp to the retention bound: 14 - 10 = 4.
		got := samples(t, mustOK(t, rdb, "ts.range", k, "-", "+"))
		if !eqSamples(got, [][2]float64{{4, 20}, {13, 20}, {14, 20}}) {
			t.Fatalf("TS.RANGE %v", got)
		}
	})
	t.Run("TS.ALTER Verify Updates", func(t *testing.T) {
		mustOK(t, rdb, "ts.create", key, "retention", "3600", "chunk_size", "1024",
			"LABELS", "type", "runtime", "compiler", "gcc", "machine", "gcc")
		mustOK(t, rdb, "ts.alter", key, "retention", "200")
		if m := info(t, key); m["retentionTime"] != int64(200) {
			t.Fatalf("retentionTime %v", m["retentionTime"])
		}
	})
	t.Run("TS.ADD Basic Add", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		if v := mustOK(t, rdb, "ts.add", key, "1000", "12.3"); v != int64(1000) {
			t.Fatalf("TS.ADD %v", v)
		}
		if v := mustOK(t, rdb, "ts.add", "autocreate", "1000", "12.3"); v != int64(1000) {
			t.Fatalf("TS.ADD autocreate %v", v)
		}
	})
	t.Run("TS.ADD Invalid Timestamp", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		contains(t, do(t, rdb, "ts.add", key, "abc", "12.3"), "invalid timestamp")
		contains(t, do(t, rdb, "ts.add", key, "-100", "12.3"), "invalid timestamp")
	})
	t.Run("TS.ADD Invalid Value", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		contains(t, do(t, rdb, "ts.add", key, "1000", "abc"), "invalid value")
	})
	t.Run("TS.ADD Duplicate Policy Block", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key, "duplicate_policy", "block")
		mustOK(t, rdb, "ts.add", key, "1000", "12.3")
		contains(t, do(t, rdb, "ts.add", key, "1000", "13.4"), "update is not supported when DUPLICATE_POLICY is set to BLOCK mode")
	})
	t.Run("TS.ADD With Retention", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key, "retention", "1000")
		currentTs := time.Now().UnixMilli()
		if v := mustOK(t, rdb, "ts.add", key, strconv.FormatInt(currentTs, 10), "12.3"); v != currentTs {
			t.Fatalf("TS.ADD %v", v)
		}
		contains(t, do(t, rdb, "ts.add", key, strconv.FormatInt(currentTs-2000, 10), "12.3"), "Timestamp is older than retention")
	})
	t.Run("TS.MADD Basic Test", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		res := mustOK(t, rdb, "ts.madd", key, "1000", "12.3", key, "2000", "13.4").([]any)
		if !slices.Equal(res, []any{int64(1000), int64(2000)}) {
			t.Fatalf("TS.MADD %v", res)
		}
	})
	t.Run("TS.MADD Invalid Arguments", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		contains(t, do(t, rdb, "ts.madd", key, "abc", "12.3"), "invalid timestamp")
		contains(t, do(t, rdb, "ts.madd", key, "1000", "12.3", "invalidkey"), "wrong number of arguments")
	})
	t.Run("TS.MADD Duplicate Handling", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key, "duplicate_policy", "block")
		mustOK(t, rdb, "ts.add", key, "1000", "12.3")
		res := mustOK(t, rdb, "ts.madd", key, "1000", "13.4", key, "1000", "14.5").([]any)
		for i := range 2 {
			contains(t, res[i], "update is not supported when DUPLICATE_POLICY is set to BLOCK mode")
		}
	})
	t.Run("TS.MADD Nonexistent Key", func(t *testing.T) {
		mustOK(t, rdb, "DEL", "nonexistent", "existent")
		mustOK(t, rdb, "ts.create", "existent")
		// Kvrocks puts "the key is not a TSDB key" in the missing key's
		// slot and stores the other. The TS.MADD page describes one error
		// reply, which NilDB follows (P5): nothing is written.
		mustErr(t, rdb, errNoKey, "ts.madd", "nonexistent", "1000", "12.3", "existent", "1000", "13.4")
		if got := mustOK(t, rdb, "ts.range", "existent", "-", "+").([]any); len(got) != 0 {
			t.Fatalf("existent holds %v", got)
		}
	})
	t.Run("TS.RANGE Invalid Timestamp", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		// Kvrocks: "wrong fromTimestamp" and "wrong toTimestamp".
		mustErr(t, rdb, errTimestamp, "ts.range", key, "abc", "1000")
		mustErr(t, rdb, errTimestamp, "ts.range", key, "1000", "xyz")
	})
	t.Run("TS.RANGE No Data", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		if res := mustOK(t, rdb, "ts.range", key, "-", "+").([]any); len(res) != 0 {
			t.Fatalf("TS.RANGE %v", res)
		}
	})
	t.Run("TS.RANGE Nonexistent Key", func(t *testing.T) {
		mustOK(t, rdb, "DEL", "nonexistent")
		contains(t, do(t, rdb, "ts.range", "nonexistent", "-", "+"), "key does not exist")
	})
	t.Run("TS.RANGE Invalid Aggregation Type", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		// Kvrocks: "Invalid aggregator type".
		mustErr(t, rdb, errAgg, "ts.range", key, "-", "+", "AGGREGATION", "invalid", "1000")
	})
	t.Run("TS.RANGE Invalid Aggregation Duration", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		contains(t, do(t, rdb, "ts.range", key, "-", "+", "AGGREGATION", "avg", "0"), "bucketDuration must be greater than zero")
	})
	t.Run("TS.RANGE Invalid Count", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		contains(t, do(t, rdb, "ts.range", key, "-", "+", "COUNT", "0"), "Invalid COUNT value")
	})
	t.Run("TS.RANGE Invalid Align Parameter", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		contains(t, do(t, rdb, "ts.range", key, "-", "+", "AGGREGATION", "avg", "1000", "ALIGN", "invalid"), "unknown ALIGN parameter")
	})
	t.Run("TS.RANGE Align Without Aggregation", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		contains(t, do(t, rdb, "ts.range", key, "-", "+", "ALIGN", "1000"), "ALIGN parameter can only be used with AGGREGATION")
	})
	t.Run("TS.RANGE BucketTimestamp Without Aggregation", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		// Kvrocks: "BUCKETTIMESTAMP flag should be the 3rd or 4th flag
		// after AGGREGATION flag"; NilDB reads keywords in any order.
		mustErr(t, rdb, errBucketTSNoAgg, "ts.range", key, "-", "+", "BUCKETTIMESTAMP", "START")
	})
	t.Run("TS.RANGE Empty Without Aggregation", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key)
		mustErr(t, rdb, errEmptyNoAgg, "ts.range", key, "-", "+", "EMPTY")
	})
	t.Run("TS.RANGE Comprehensive Test", func(t *testing.T) {
		mustOK(t, rdb, "DEL", key)
		mustOK(t, rdb, "ts.create", key, "labels", "type", "stock", "name", "A")
		all := [][2]float64{{1000, 100}, {1010, 110}, {1020, 120}, {2000, 200}, {2010, 210}, {2020, 220}, {3000, 300}, {3010, 310}, {3020, 320}}
		for _, s := range all {
			if v := mustOK(t, rdb, "ts.add", key, int64(s[0]), s[1]); v != int64(s[0]) {
				t.Fatalf("TS.ADD %v", v)
			}
		}
		check := func(t *testing.T, got any, want [][2]float64) {
			t.Helper()
			if g := samples(t, got); !eqSamples(g, want) {
				t.Fatalf("got %v\nwant %v", g, want)
			}
		}
		check(t, mustOK(t, rdb, "ts.range", key, "-", "+"), all)
		rev := slices.Clone(all)
		slices.Reverse(rev)
		check(t, mustOK(t, rdb, "ts.revrange", key, "-", "+"), rev)
		check(t, mustOK(t, rdb, "ts.range", key, "-", "+", "AGGREGATION", "MIN", 20),
			[][2]float64{{1000, 100}, {1020, 120}, {2000, 200}, {2020, 220}, {3000, 300}, {3020, 320}})
		check(t, mustOK(t, rdb, "ts.range", key, "-", "+", "AGGREGATION", "MIN", 20, "ALIGN", 10),
			[][2]float64{{990, 100}, {1010, 110}, {1990, 200}, {2010, 210}, {2990, 300}, {3010, 310}})
		check(t, mustOK(t, rdb, "ts.range", key, "-", "+", "AGGREGATION", "MIN", 20, "ALIGN", 10, "BUCKETTIMESTAMP", "MID"),
			[][2]float64{{1000, 100}, {1020, 110}, {2000, 200}, {2020, 210}, {3000, 300}, {3020, 310}})
		check(t, mustOK(t, rdb, "ts.range", key, 1500, 2500, "AGGREGATION", "MIN", 5, "EMPTY"),
			[][2]float64{{2000, 200}, {2005, math.NaN()}, {2010, 210}, {2015, math.NaN()}, {2020, 220}})
		res := samples(t, mustOK(t, rdb, "ts.range", key, "-", "+", "AGGREGATION", "MIN", 20, "FILTER_BY_VALUE", 200, 300))
		if len(res) != 3 {
			t.Fatalf("FILTER_BY_VALUE buckets %v", res)
		}
		for _, s := range res {
			if s[1] < 200 || s[1] > 300 {
				t.Fatalf("FILTER_BY_VALUE kept %v", s)
			}
		}
		check(t, mustOK(t, rdb, "ts.range", key, "-", "+", "FILTER_BY_TS", "1000", "3000"), [][2]float64{{1000, 100}, {3000, 300}})
		if res := samples(t, mustOK(t, rdb, "ts.range", key, "-", "+", "AGGREGATION", "MIN", 20, "COUNT", 1)); len(res) != 1 {
			t.Fatalf("COUNT 1 gave %v", res)
		}
	})
	t.Run("TS.GET Basic", func(t *testing.T) {
		k := "test_get_key"
		mustOK(t, rdb, "DEL", k)
		mustOK(t, rdb, "ts.create", k)
		if res := mustOK(t, rdb, "ts.get", k).([]any); len(res) != 0 {
			t.Fatalf("TS.GET on an empty series %v", res)
		}
		mustOK(t, rdb, "ts.add", k, "1000", "12.3")
		mustOK(t, rdb, "ts.add", k, "2000", "15.6")
		// Kvrocks replies [[2000, 15.6]]; RedisTimeSeries and NilDB reply
		// the flat [2000, 15.6] (L6 F19).
		res := mustOK(t, rdb, "ts.get", k).([]any)
		if len(res) != 2 || res[0] != int64(2000) || num(t, res[1]) != 15.6 {
			t.Fatalf("TS.GET %v", res)
		}
		contains(t, do(t, rdb, "ts.get", "nonexistent_key"), "key does not exist")
	})
	t.Run("TS.CREATERULE Error Cases", func(t *testing.T) {
		srcKey, dstKey, anotherKey, anotherSrc, srcOfSrc := "error_src", "error_dst", "another_dst", "another_src", "src_of_src"
		t.Run("SourceEqualsDestination", func(t *testing.T) {
			contains(t, do(t, rdb, "ts.createrule", srcKey, srcKey, "aggregation", "avg", "1000"), "the source key and destination key should be different")
		})
		t.Run("SourceNotExists", func(t *testing.T) {
			mustOK(t, rdb, "DEL", srcKey)
			// Kvrocks: "the key is not a TSDB key".
			mustErr(t, rdb, errNoKey, "ts.createrule", srcKey, dstKey, "aggregation", "avg", "1000")
		})
		mustOK(t, rdb, "ts.create", srcKey)
		t.Run("DestinationNotExists", func(t *testing.T) {
			mustOK(t, rdb, "DEL", dstKey)
			mustErr(t, rdb, errNoKey, "ts.createrule", srcKey, dstKey, "aggregation", "avg", "1000")
		})
		mustOK(t, rdb, "ts.create", dstKey)
		t.Run("SourceHasSourceRule", func(t *testing.T) {
			mustOK(t, rdb, "ts.create", srcOfSrc)
			mustOK(t, rdb, "ts.createrule", srcOfSrc, srcKey, "aggregation", "avg", "1000")
			mustOK(t, rdb, "ts.create", anotherKey)
			// Kvrocks: "the source key already has a source rule".
			mustErr(t, rdb, errSrcHasSrc, "ts.createrule", srcKey, anotherKey, "aggregation", "avg", "1000")
		})
		t.Run("DestinationHasSourceRule", func(t *testing.T) {
			mustOK(t, rdb, "ts.create", "src_for_dst")
			mustOK(t, rdb, "ts.createrule", "src_for_dst", dstKey, "aggregation", "avg", "1000")
			mustOK(t, rdb, "ts.create", anotherSrc)
			contains(t, do(t, rdb, "ts.createrule", anotherSrc, dstKey, "aggregation", "avg", "1000"), "the destination key already has a src rule")
		})
		t.Run("DestinationHasDownstreamRules", func(t *testing.T) {
			mustOK(t, rdb, "ts.createrule", anotherSrc, anotherKey, "aggregation", "avg", "1000")
			contains(t, do(t, rdb, "ts.createrule", anotherSrc, srcOfSrc, "aggregation", "avg", "1000"), "the destination key already has a dst rule")
		})
		t.Run("MissAggregationKeyword", func(t *testing.T) {
			// Kvrocks: "AGGREGATION is required".
			mustErr(t, rdb, "ERR syntax error", "ts.createrule", srcKey, dstKey, "aggregation_miss", "sum", "10")
		})
	})
	t.Run("TS.CREATERULE Basic", func(t *testing.T) {
		src, dst := "test_createrule_basic_key_src", "test_createrule_basic_key_dst"
		mustOK(t, rdb, "DEL", src, dst)
		mustOK(t, rdb, "ts.create", src)
		mustOK(t, rdb, "ts.create", dst)
		mustOK(t, rdb, "ts.createrule", src, dst, "aggregation", "avg", "1000", "100")
		rules := info(t, src)["rules"].([]any)
		if len(rules) != 1 {
			t.Fatalf("rules %v", rules)
		}
		rule := rules[0].([]any)
		// Kvrocks reports the aggregator as "avg"; RedisTimeSeries' TS.INFO
		// uses upper case, as go-redis' Aggregator.String does.
		if len(rule) != 4 || rule[0] != dst || rule[1] != int64(1000) || rule[2] != "AVG" || rule[3] != int64(100) {
			t.Fatalf("rule %v", rule)
		}
	})
	t.Run("TS.CREATERULE DownStream Write", func(t *testing.T) {
		test2, test3 := "test2", "test3"
		// Kvrocks: CHUNK_SIZE 3, below RedisTimeSeries' minimum.
		mustOK(t, rdb, "ts.create", test2, "CHUNK_SIZE", "48")
		mustOK(t, rdb, "ts.create", test3)
		mustOK(t, rdb, "ts.createrule", test2, test3, "aggregation", "min", "10")
		res := mustOK(t, rdb, "ts.madd", test2, "1", "1", test2, "2", "2", test2, "3", "6", test2, "5", "7", test2, "10", "11", test2, "11", "17").([]any)
		if !slices.Equal(res, []any{int64(1), int64(2), int64(3), int64(5), int64(10), int64(11)}) {
			t.Fatalf("first TS.MADD %v", res)
		}
		res = mustOK(t, rdb, "ts.madd", test2, "4", "-0.2", test2, "12", "55", test2, "20", "65").([]any)
		if !slices.Equal(res, []any{int64(4), int64(12), int64(20)}) {
			t.Fatalf("second TS.MADD %v", res)
		}
		got := samples(t, mustOK(t, rdb, "ts.range", test3, "-", "+"))
		if !eqSamples(got, [][2]float64{{0, -0.2}, {10, 11}}) {
			t.Fatalf("destination %v", got)
		}
	})
	t.Run("TS.MGET Filter Expression Parsing", func(t *testing.T) {
		mustOK(t, rdb, "DEL", "temp:TLV", "temp:JLM")
		mustOK(t, rdb, "ts.create", "temp:TLV", "LABELS", "type", "temp", "location", "TLV")
		mustOK(t, rdb, "ts.create", "temp:JLM", "LABELS", "type", "temp", "location", "JLM")
		mustOK(t, rdb, "ts.add", "temp:TLV", "1000", "30")
		mustOK(t, rdb, "ts.add", "temp:JLM", "1005", "30")
		for _, tc := range []struct {
			name, err string
			filters   []any
			keys      []string
		}{
			{name: "Empty Filter", err: "wrong number of arguments"},
			{name: "No Matcher", filters: []any{"type="}, err: "please provide at least one matcher"},
			// Kvrocks accepts a trailing comma; tsstore's grammar refuses an
			// empty list value.
			{name: "Filter with trailing comma - type=(temp,)", filters: []any{"type=(temp,)"}, err: "failed parsing labels"},
			{name: "Basic equality - type=temp", filters: []any{"type=temp"}, keys: []string{"temp:JLM", "temp:TLV"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				v := do(t, rdb, append([]any{"ts.mget", "FILTER"}, tc.filters...)...)
				if tc.err != "" {
					contains(t, v, tc.err)
					return
				}
				var found []string
				for _, item := range v.([]any) {
					found = append(found, item.([]any)[0].(string))
				}
				slices.Sort(found)
				if !slices.Equal(found, tc.keys) {
					t.Fatalf("keys %v, want %v", found, tc.keys)
				}
			})
		}
		mgetItems := func(t *testing.T, args ...any) map[string][]any {
			t.Helper()
			out := make(map[string][]any)
			for _, item := range mustOK(t, rdb, args...).([]any) {
				a := item.([]any)
				if len(a) != 3 {
					t.Fatalf("item %v", a)
				}
				out[a[0].(string)] = a
			}
			return out
		}
		labelMap := func(t *testing.T, v any) map[string]string {
			t.Helper()
			m := make(map[string]string)
			for _, p := range v.([]any) {
				pair := p.([]any)
				m[pair[0].(string)] = pair[1].(string)
			}
			return m
		}
		wantSample := map[string][2]float64{"temp:TLV": {1000, 30}, "temp:JLM": {1005, 30}}
		t.Run("WITHLABELS Option", func(t *testing.T) {
			items := mgetItems(t, "ts.mget", "WITHLABELS", "FILTER", "type=temp")
			if len(items) != 2 {
				t.Fatalf("items %v", items)
			}
			for k, a := range items {
				lm := labelMap(t, a[1])
				if lm["type"] != "temp" || lm["location"] != strings.TrimPrefix(k, "temp:") {
					t.Fatalf("%s labels %v", k, lm)
				}
				// Kvrocks nests the sample as [[ts, v]]; NilDB writes [ts, v].
				s := a[2].([]any)
				if s[0] != int64(wantSample[k][0]) || num(t, s[1]) != wantSample[k][1] {
					t.Fatalf("%s sample %v", k, s)
				}
			}
		})
		t.Run("SELECTED_LABELS Option", func(t *testing.T) {
			for k, a := range mgetItems(t, "ts.mget", "SELECTED_LABELS", "location", "FILTER", "type=temp") {
				lm := labelMap(t, a[1])
				if len(lm) != 1 || lm["location"] != strings.TrimPrefix(k, "temp:") {
					t.Fatalf("%s labels %v", k, lm)
				}
				s := a[2].([]any)
				if s[0] != int64(wantSample[k][0]) || num(t, s[1]) != wantSample[k][1] {
					t.Fatalf("%s sample %v", k, s)
				}
			}
		})
	})
	t.Run("TS.MRange Test", func(t *testing.T) {
		t.Run("Error Case", func(t *testing.T) {
			// Kvrocks: "missing FILTER argument" for the unknown token
			// FILTER_miss; NilDB refuses an unknown token as a syntax error.
			mustErr(t, rdb, "ERR syntax error", "ts.mrange", "1000", "1005", "FILTER_miss", "type=temp")
			mustErr(t, rdb, errMissingFilter, "ts.mrange", "1000", "1005", "COUNT", "1")
		})
		group := func(t *testing.T, v any, name string, labels [][]any, want [][2]float64) {
			t.Helper()
			res := v.([]any)
			if len(res) != 1 {
				t.Fatalf("groups %v", res)
			}
			g := res[0].([]any)
			if g[0] != name {
				t.Fatalf("group name %v", g[0])
			}
			gotLabels := g[1].([]any)
			if len(gotLabels) != len(labels) {
				t.Fatalf("labels %v", gotLabels)
			}
			for i, l := range labels {
				if !slices.Equal(gotLabels[i].([]any), l) {
					t.Fatalf("label %d = %v, want %v", i, gotLabels[i], l)
				}
			}
			if s := samples(t, g[2]); !eqSamples(s, want) {
				t.Fatalf("samples %v, want %v", s, want)
			}
		}
		t.Run("Basic", func(t *testing.T) {
			keyA, keyB, label := "stock:A_MRange", "stock:B_MRange", "stock_MRange"
			mustOK(t, rdb, "ts.create", keyA, "LABELS", "type", label, "name", "A")
			mustOK(t, rdb, "ts.create", keyB, "LABELS", "type", label, "name", "B")
			mustOK(t, rdb, "ts.madd", keyA, "1000", "100", keyA, "1010", "110", keyA, "1020", "120")
			mustOK(t, rdb, "ts.madd", keyB, "1000", "120", keyB, "1010", "110", keyB, "1020", "100")
			// Kvrocks' reply nests the labels and the reducer in a
			// metadata array; NilDB writes RedisTimeSeries' RESP2 group
			// shape, [name, labels, samples], with __reducer__ and
			// __source__ among the labels.
			labels := [][]any{{"type", label}, {"__reducer__", "max"}, {"__source__", keyA + "," + keyB}}
			want := [][2]float64{{1000, 120}, {1010, 110}, {1020, 120}}
			group(t, mustOK(t, rdb, "ts.mrange", "-", "+", "WITHLABELS", "FILTER", "type="+label, "GROUPBY", "type", "REDUCE", "max"), "type="+label, labels, want)
			rev := slices.Clone(want)
			slices.Reverse(rev)
			group(t, mustOK(t, rdb, "ts.mrevrange", "-", "+", "WITHLABELS", "FILTER", "type="+label, "GROUPBY", "type", "REDUCE", "max"), "type="+label, labels, rev)
		})
		t.Run("With Aggregation", func(t *testing.T) {
			keyA, keyB, label := "stock:A_WithAggregation", "stock:B_WithAggregation", "stock_WithAggregation"
			mustOK(t, rdb, "ts.create", keyA, "LABELS", "type", label, "name", "A")
			mustOK(t, rdb, "ts.create", keyB, "LABELS", "type", label, "name", "B")
			for _, base := range []int{1000, 2000, 3000} {
				v := base / 10
				mustOK(t, rdb, "ts.madd", keyA, base, v, keyA, base+10, v+10, keyA, base+20, v+20)
				mustOK(t, rdb, "ts.madd", keyB, base, v+20, keyB, base+10, v+10, keyB, base+20, v)
			}
			labels := [][]any{{"type", label}, {"__reducer__", "max"}, {"__source__", keyA + "," + keyB}}
			want := [][2]float64{{1000, 110}, {2000, 210}, {3000, 310}}
			group(t, mustOK(t, rdb, "ts.mrange", "-", "+", "WITHLABELS", "AGGREGATION", "avg", "1000", "FILTER", "type="+label, "GROUPBY", "type", "REDUCE", "max"), "type="+label, labels, want)
			rev := slices.Clone(want)
			slices.Reverse(rev)
			group(t, mustOK(t, rdb, "ts.mrevrange", "-", "+", "WITHLABELS", "AGGREGATION", "avg", "1000", "FILTER", "type="+label, "GROUPBY", "type", "REDUCE", "max"), "type="+label, labels, rev)
		})
		t.Run("Filter By Value", func(t *testing.T) {
			keyA, keyB, label := "ts1_MRange_FilterByValue", "ts2_MRange_FilterByValue", "metric_MRange_FilterByValue"
			mustOK(t, rdb, "ts.add", keyA, "1548149180000", "90", "labels", "metric", label, "metric_name", "system")
			mustOK(t, rdb, "ts.add", keyB, "1548149180000", "99", "labels", "metric", label, "metric_name", "user")
			res := mustOK(t, rdb, "ts.mrange", "-", "+", "FILTER_BY_VALUE", "90", "100", "WITHLABELS", "FILTER", "metric="+label).([]any)
			if len(res) != 2 {
				t.Fatalf("series %v", res)
			}
			got := map[string][][2]float64{}
			for _, item := range res {
				a := item.([]any)
				got[a[0].(string)] = samples(t, a[2])
			}
			if !eqSamples(got[keyA], [][2]float64{{1548149180000, 90}}) || !eqSamples(got[keyB], [][2]float64{{1548149180000, 99}}) {
				t.Fatalf("samples %v", got)
			}
		})
	})
	t.Run("TS.INCRBY/DECRBY Test", func(t *testing.T) {
		k := "key_Incrby"
		mustOK(t, rdb, "DEL", k)
		const ts = int64(1657811829000)
		step := func(t *testing.T, cmd string, by string, want float64) {
			t.Helper()
			if v := mustOK(t, rdb, cmd, k, by, "TIMESTAMP", ts); v != ts {
				t.Fatalf("%s replied %v", cmd, v)
			}
			if got := samples(t, mustOK(t, rdb, "ts.range", k, "-", "+")); !eqSamples(got, [][2]float64{{float64(ts), want}}) {
				t.Fatalf("after %s %s: %v", cmd, by, got)
			}
		}
		step(t, "ts.incrby", "232", 232)
		step(t, "ts.incrby", "157", 389)
		step(t, "ts.incrby", "432", 821)
		contains(t, do(t, rdb, "ts.incrby", k, "100", "TIMESTAMP", "50"), "timestamp must be equal to or higher than the maximum existing timestamp")
		step(t, "ts.decrby", "432", 389)
	})
	t.Run("Add Current Timestamp Test", func(t *testing.T) {
		k := "key_AddCurrentTimestamp"
		nowMS := time.Now().UnixMilli()
		mustOK(t, rdb, "ts.add", k, "*", 10)
		res := samples(t, mustOK(t, rdb, "ts.range", k, "-", "+"))
		if len(res) != 1 || int64(res[0][0]) < nowMS || res[0][1] != 10 {
			t.Fatalf("TS.RANGE %v", res)
		}
		mustOK(t, rdb, "ts.incrby", k, 30)
		g := mustOK(t, rdb, "ts.get", k).([]any)
		if g[0].(int64) < int64(res[0][0]) || num(t, g[1]) != 40 {
			t.Fatalf("TS.GET %v", g)
		}
	})
	t.Run("TS.Del Test", func(t *testing.T) {
		src, dst := "del_test_src", "del_test_dst"
		mustOK(t, rdb, "ts.create", src, "retention", "10")
		mustOK(t, rdb, "ts.create", dst)
		mustOK(t, rdb, "ts.createrule", src, dst, "aggregation", "sum", "10")
		res := mustOK(t, rdb, "ts.madd", src, "5", "5", src, "8", "8", src, "12", "12", src, "13", "13", src, "15", "15").([]any)
		if !slices.Equal(res, []any{int64(5), int64(8), int64(12), int64(13), int64(15)}) {
			t.Fatalf("TS.MADD %v", res)
		}
		if n := mustOK(t, rdb, "ts.del", src, "11", "14"); n != int64(2) {
			t.Fatalf("TS.DEL deleted %v", n)
		}
		contains(t, do(t, rdb, "ts.del", src, "5", "8"), "When a series has compactions, deleting samples or compaction buckets beyond the series retention period is not possible")
		contains(t, do(t, rdb, "ts.del", src, "-", "+"), "When a series has compactions, deleting samples or compaction buckets beyond the series retention period is not possible")
	})
	t.Run("TS.QUERYINDEX", func(t *testing.T) {
		mustOK(t, rdb, "ts.create", "telemetry:study:temperature", "LABELS", "room", "study", "type", "temperature")
		mustOK(t, rdb, "ts.create", "telemetry:study:humidity", "LABELS", "room", "study", "type", "humidity")
		mustOK(t, rdb, "ts.create", "telemetry:kitchen:temperature", "LABELS", "room", "kitchen", "type", "temperature")
		mustOK(t, rdb, "ts.create", "telemetry:kitchen:humidity", "LABELS", "room", "kitchen", "type", "humidity")
		// Kvrocks replies in key order; NilDB in entity-version order, and
		// RedisTimeSeries promises none (design 5.8 step 5), so compare
		// sorted.
		for _, c := range []struct {
			filter string
			want   []string
		}{
			{"room=kitchen", []string{"telemetry:kitchen:humidity", "telemetry:kitchen:temperature"}},
			{"type=temperature", []string{"telemetry:kitchen:temperature", "telemetry:study:temperature"}},
		} {
			var got []string
			for _, k := range mustOK(t, rdb, "ts.queryindex", c.filter).([]any) {
				got = append(got, k.(string))
			}
			slices.Sort(got)
			if !slices.Equal(got, c.want) {
				t.Fatalf("%s: %v, want %v", c.filter, got, c.want)
			}
		}
	})
}
