// Ported from go-redis v9.22.0, timeseries_commands_test.go
// (https://raw.githubusercontent.com/redis/go-redis/v9.22.0/timeseries_commands_test.go),
// Copyright (c) 2013 The github.com/redis/go-redis Authors, BSD 2-Clause
// licence, see LICENSE-go-redis.txt in this directory. Modified by NilDB:
// the Ginkgo specs became plain testing tables run against an in-process
// server, so bsm/ginkgo and bsm/gomega stay out of go.mod; spec names are
// kept; specs of TS.NRANGE and TS.READ, which this round does not build,
// are skipped; assertions that pin RedisTimeSeries behaviour NilDB
// documents differently assert NilDB's documented behaviour, each with a
// comment.

package tscmd

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

type goRedisSpec struct {
	name string
	skip string
	run  func(t *testing.T, client *goredis.Client, protocol int)
}

func TestGoRedisTimeseries(t *testing.T) {
	env := spawn(t, nil)
	for _, protocol := range []int{2, 3} {
		t.Run(fmt.Sprintf("with protocol version %d", protocol), func(t *testing.T) {
			for _, s := range goRedisSpecs {
				t.Run(s.name, func(t *testing.T) {
					if s.skip != "" {
						t.Skip(s.skip)
					}
					client := env.Client(t, protocol)
					if err := client.FlushAll(context.Background()).Err(); err != nil {
						t.Fatal(err)
					}
					s.run(t, client, protocol)
				})
			}
		})
	}
}

// Assertions in the spirit of gomega's matchers.

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// equiv is BeEquivalentTo for the values these specs compare: numbers by
// value, everything else deeply.
func equiv(t *testing.T, got, want any) {
	t.Helper()
	if g, ok := asFloat(got); ok {
		if w, ok := asFloat(want); ok {
			if g != w && !(math.IsNaN(g) && math.IsNaN(w)) {
				t.Fatalf("got %v, want %v", got, want)
			}
			return
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v\nwant %#v", got, want)
	}
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

// consistOf is ConsistOf: the same elements in any order.
func consistOf(t *testing.T, got []any, want ...any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %#v, want the elements %#v", got, want)
	}
	used := make([]bool, len(got))
	for _, w := range want {
		found := false
		for i, g := range got {
			if !used[i] && reflect.DeepEqual(g, w) {
				used[i], found = true, true
				break
			}
		}
		if !found {
			t.Fatalf("got %#v, missing %#v", got, w)
		}
	}
}

// unknownAggregation is NilDB's reply to twa, which it does not offer
// (design 9.3, L6 F52).
const unknownAggregation = "ERR TSDB: Unknown aggregation type"

func mustTSError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || err.Error() != want {
		t.Fatalf("error %v, want %q", err, want)
	}
}

var goRedisSpecs = []goRedisSpec{
	{name: "should TSCreate and TSCreateWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		result, err := client.TSCreate(ctx, "1").Result()
		noErr(t, err)
		equiv(t, result, "OK")
		opt := &goredis.TSOptions{Retention: 5}
		result, err = client.TSCreateWithArgs(ctx, "2", opt).Result()
		noErr(t, err)
		equiv(t, result, "OK")
		opt = &goredis.TSOptions{Labels: map[string]string{"Redis": "Labs"}}
		result, err = client.TSCreateWithArgs(ctx, "3", opt).Result()
		noErr(t, err)
		equiv(t, result, "OK")
		opt = &goredis.TSOptions{Labels: map[string]string{"Time": "Series"}, Retention: 20}
		result, err = client.TSCreateWithArgs(ctx, "4", opt).Result()
		noErr(t, err)
		equiv(t, result, "OK")
		resultInfo, err := client.TSInfo(ctx, "4").Result()
		noErr(t, err)
		if protocol == 2 {
			equiv(t, resultInfo["labels"].([]any)[0], []any{"Time", "Series"})
		} else {
			equiv(t, resultInfo["labels"].(map[any]any)["Time"], "Series")
		}
		// Test chunk size
		opt = &goredis.TSOptions{ChunkSize: 128}
		result, err = client.TSCreateWithArgs(ctx, "ts-cs-1", opt).Result()
		noErr(t, err)
		equiv(t, result, "OK")
		resultInfo, err = client.TSInfo(ctx, "ts-cs-1").Result()
		noErr(t, err)
		equiv(t, resultInfo["chunkSize"], 128)
		// Test duplicate policy
		for _, dup := range []string{"BLOCK", "LAST", "FIRST", "MIN", "MAX"} {
			keyName := "ts-dup-" + dup
			opt = &goredis.TSOptions{DuplicatePolicy: dup}
			result, err = client.TSCreateWithArgs(ctx, keyName, opt).Result()
			noErr(t, err)
			equiv(t, result, "OK")
			resultInfo, err = client.TSInfo(ctx, keyName).Result()
			noErr(t, err)
			equiv(t, strings.ToUpper(resultInfo["duplicatePolicy"].(string)), dup)
		}
		// Test insertion filters
		opt = &goredis.TSOptions{IgnoreMaxTimeDiff: 5, DuplicatePolicy: "LAST", IgnoreMaxValDiff: 10.0}
		result, err = client.TSCreateWithArgs(ctx, "ts-if-1", opt).Result()
		noErr(t, err)
		equiv(t, result, "OK")
		for _, c := range []struct {
			ts    int
			v     float64
			reply int
		}{{1000, 1.0, 1000}, {1010, 11.0, 1010}, {1013, 10.0, 1010}, {1020, 11.5, 1020}, {1021, 22.0, 1021}} {
			resultAdd, err := client.TSAdd(ctx, "ts-if-1", c.ts, c.v).Result()
			noErr(t, err)
			equiv(t, resultAdd, c.reply)
		}
		rangePoints, err := client.TSRange(ctx, "ts-if-1", 1000, 1021).Result()
		noErr(t, err)
		equiv(t, len(rangePoints), 4)
		equiv(t, rangePoints, []goredis.TSTimestampValue{
			{Timestamp: 1000, Value: 1.0},
			{Timestamp: 1010, Value: 11.0},
			{Timestamp: 1020, Value: 11.5},
			{Timestamp: 1021, Value: 22.0}})
		// Test insertion filters with other duplicate policy
		opt = &goredis.TSOptions{IgnoreMaxTimeDiff: 5, IgnoreMaxValDiff: 10.0}
		result, err = client.TSCreateWithArgs(ctx, "ts-if-2", opt).Result()
		noErr(t, err)
		equiv(t, result, "OK")
		resultAdd1, err := client.TSAdd(ctx, "ts-if-1", 1000, 1.0).Result()
		noErr(t, err)
		equiv(t, resultAdd1, 1000)
		resultAdd1, err = client.TSAdd(ctx, "ts-if-1", 1010, 11.0).Result()
		noErr(t, err)
		equiv(t, resultAdd1, 1010)
		resultAdd1, err = client.TSAdd(ctx, "ts-if-1", 1013, 10.0).Result()
		noErr(t, err)
		equiv(t, resultAdd1, 1013)
		rangePoints, err = client.TSRange(ctx, "ts-if-1", 1000, 1013).Result()
		noErr(t, err)
		equiv(t, len(rangePoints), 3)
		equiv(t, rangePoints, []goredis.TSTimestampValue{
			{Timestamp: 1000, Value: 1.0},
			{Timestamp: 1010, Value: 11.0},
			{Timestamp: 1013, Value: 10.0}})
	}},
	{name: "should TSAdd and TSAddWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		result, err := client.TSAdd(ctx, "1", 1, 1).Result()
		noErr(t, err)
		equiv(t, result, 1)
		opt := &goredis.TSOptions{Retention: 10}
		result, err = client.TSAddWithArgs(ctx, "2", 2, 3, opt).Result()
		noErr(t, err)
		equiv(t, result, 2)
		opt = &goredis.TSOptions{Labels: map[string]string{"Redis": "Labs"}}
		result, err = client.TSAddWithArgs(ctx, "3", 3, 2, opt).Result()
		noErr(t, err)
		equiv(t, result, 3)
		opt = &goredis.TSOptions{Labels: map[string]string{"Redis": "Labs", "Time": "Series"}, Retention: 10}
		result, err = client.TSAddWithArgs(ctx, "4", 4, 2, opt).Result()
		noErr(t, err)
		equiv(t, result, 4)
		resultInfo, err := client.TSInfo(ctx, "4").Result()
		noErr(t, err)
		if protocol == 2 {
			if !slices.ContainsFunc(resultInfo["labels"].([]any), func(x any) bool { return reflect.DeepEqual(x, []any{"Time", "Series"}) }) {
				t.Fatalf("labels %v lack [Time Series]", resultInfo["labels"])
			}
		} else {
			equiv(t, resultInfo["labels"].(map[any]any)["Time"], "Series")
		}
		// Test chunk size
		opt = &goredis.TSOptions{ChunkSize: 128}
		result, err = client.TSAddWithArgs(ctx, "ts-cs-1", 1, 10, opt).Result()
		noErr(t, err)
		equiv(t, result, 1)
		resultInfo, err = client.TSInfo(ctx, "ts-cs-1").Result()
		noErr(t, err)
		equiv(t, resultInfo["chunkSize"], 128)
		// Test duplicate policy
		for _, c := range []struct {
			key, policy string
			want        float64
		}{{"tsal-1", "LAST", 10}, {"tsaf-1", "FIRST", 5}, {"tsam-1", "MAX", 10}, {"tsami-1", "MIN", 5}} {
			opt = &goredis.TSOptions{DuplicatePolicy: c.policy}
			result, err = client.TSAddWithArgs(ctx, c.key, 1, 5, opt).Result()
			noErr(t, err)
			equiv(t, result, 1)
			result, err = client.TSAddWithArgs(ctx, c.key, 1, 10, opt).Result()
			noErr(t, err)
			equiv(t, result, 1)
			resultGet, err := client.TSGet(ctx, c.key).Result()
			noErr(t, err)
			equiv(t, resultGet.Value, c.want)
		}
		// Insertion filters
		opt = &goredis.TSOptions{IgnoreMaxTimeDiff: 5, IgnoreMaxValDiff: 10.0, DuplicatePolicy: "LAST"}
		result, err = client.TSAddWithArgs(ctx, "ts-if-1", 1000, 1.0, opt).Result()
		noErr(t, err)
		equiv(t, result, 1000)
		result, err = client.TSAddWithArgs(ctx, "ts-if-1", 1004, 3.0, opt).Result()
		noErr(t, err)
		equiv(t, result, 1000)
		rangePoints, err := client.TSRange(ctx, "ts-if-1", 1000, 1004).Result()
		noErr(t, err)
		equiv(t, len(rangePoints), 1)
		equiv(t, rangePoints, []goredis.TSTimestampValue{{Timestamp: 1000, Value: 1.0}})
	}},
	{name: "should TSAlter", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		result, err := client.TSCreate(ctx, "1").Result()
		noErr(t, err)
		equiv(t, result, "OK")
		resultInfo, err := client.TSInfo(ctx, "1").Result()
		noErr(t, err)
		equiv(t, resultInfo["retentionTime"], 0)
		resultAlter, err := client.TSAlter(ctx, "1", &goredis.TSAlterOptions{Retention: 10}).Result()
		noErr(t, err)
		equiv(t, resultAlter, "OK")
		resultInfo, err = client.TSInfo(ctx, "1").Result()
		noErr(t, err)
		equiv(t, resultInfo["retentionTime"], 10)
		if protocol == 2 {
			equiv(t, resultInfo["labels"], []any{})
		} else {
			equiv(t, resultInfo["labels"], map[any]any{})
		}
		resultAlter, err = client.TSAlter(ctx, "1", &goredis.TSAlterOptions{Labels: map[string]string{"Time": "Series"}}).Result()
		noErr(t, err)
		equiv(t, resultAlter, "OK")
		resultInfo, err = client.TSInfo(ctx, "1").Result()
		noErr(t, err)
		if protocol == 2 {
			equiv(t, resultInfo["labels"].([]any)[0], []any{"Time", "Series"})
		} else {
			equiv(t, resultInfo["labels"].(map[any]any)["Time"], "Series")
		}
		equiv(t, resultInfo["retentionTime"], 10)
		// The spec's Redis 8 branch: a default series reports "block".
		equiv(t, resultInfo["duplicatePolicy"], "block")
		resultAlter, err = client.TSAlter(ctx, "1", &goredis.TSAlterOptions{DuplicatePolicy: "min"}).Result()
		noErr(t, err)
		equiv(t, resultAlter, "OK")
		resultInfo, err = client.TSInfo(ctx, "1").Result()
		noErr(t, err)
		equiv(t, resultInfo["duplicatePolicy"], "min")
		// Test insertion filters
		for _, c := range []struct {
			ts int
			v  float64
		}{{1000, 1.0}, {1010, 11.0}, {1013, 10.0}} {
			resultAdd, err := client.TSAdd(ctx, "ts-if-1", c.ts, c.v).Result()
			noErr(t, err)
			equiv(t, resultAdd, c.ts)
		}
		resultAlter, err = client.TSAlter(ctx, "ts-if-1", &goredis.TSAlterOptions{IgnoreMaxTimeDiff: 5, IgnoreMaxValDiff: 10.0, DuplicatePolicy: "LAST"}).Result()
		noErr(t, err)
		equiv(t, resultAlter, "OK")
		resultAdd, err := client.TSAdd(ctx, "ts-if-1", 1015, 11.5).Result()
		noErr(t, err)
		equiv(t, resultAdd, 1013)
		rangePoints, err := client.TSRange(ctx, "ts-if-1", 1000, 1013).Result()
		noErr(t, err)
		equiv(t, rangePoints, []goredis.TSTimestampValue{
			{Timestamp: 1000, Value: 1.0},
			{Timestamp: 1010, Value: 11.0},
			{Timestamp: 1013, Value: 10.0}})
	}},
	{name: "should TSCreateRule and TSDeleteRule", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		result, err := client.TSCreate(ctx, "1").Result()
		noErr(t, err)
		equiv(t, result, "OK")
		result, err = client.TSCreate(ctx, "2").Result()
		noErr(t, err)
		equiv(t, result, "OK")
		result, err = client.TSCreateRule(ctx, "1", "2", goredis.Avg, 100).Result()
		noErr(t, err)
		equiv(t, result, "OK")
		for i := 0; i < 50; i++ {
			resultAdd, err := client.TSAdd(ctx, "1", 100+i*2, 1).Result()
			noErr(t, err)
			equiv(t, resultAdd, 100+i*2)
			resultAdd, err = client.TSAdd(ctx, "1", 100+i*2+1, 2).Result()
			noErr(t, err)
			equiv(t, resultAdd, 100+i*2+1)
		}
		resultAdd, err := client.TSAdd(ctx, "1", 100*2, 1.5).Result()
		noErr(t, err)
		equiv(t, resultAdd, 100*2)
		resultGet, err := client.TSGet(ctx, "2").Result()
		noErr(t, err)
		equiv(t, resultGet.Value, 1.5)
		equiv(t, resultGet.Timestamp, 100)
		resultDeleteRule, err := client.TSDeleteRule(ctx, "1", "2").Result()
		noErr(t, err)
		equiv(t, resultDeleteRule, "OK")
		resultInfo, err := client.TSInfo(ctx, "1").Result()
		noErr(t, err)
		if protocol == 2 {
			equiv(t, resultInfo["rules"], []any{})
		} else {
			equiv(t, resultInfo["rules"], map[any]any{})
		}
	}},
	{name: "should TSIncrBy, TSIncrByWithArgs, TSDecrBy and TSDecrByWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		for i := 0; i < 100; i++ {
			_, err := client.TSIncrBy(ctx, "1", 1).Result()
			noErr(t, err)
		}
		result, err := client.TSGet(ctx, "1").Result()
		noErr(t, err)
		equiv(t, result.Value, 100)
		for i := 0; i < 100; i++ {
			_, err := client.TSDecrBy(ctx, "1", 1).Result()
			noErr(t, err)
		}
		result, err = client.TSGet(ctx, "1").Result()
		noErr(t, err)
		equiv(t, result.Value, 0)
		for _, c := range []struct {
			decr  bool
			by    float64
			ts    int
			value float64
		}{{false, 1.5, 5, 1.5}, {false, 2.25, 7, 3.75}, {true, 1.5, 15, 2.25}} {
			opt := &goredis.TSIncrDecrOptions{Timestamp: int64(c.ts)}
			if c.decr {
				_, err = client.TSDecrByWithArgs(ctx, "2", c.by, opt).Result()
			} else {
				_, err = client.TSIncrByWithArgs(ctx, "2", c.by, opt).Result()
			}
			noErr(t, err)
			result, err = client.TSGet(ctx, "2").Result()
			noErr(t, err)
			equiv(t, result.Timestamp, c.ts)
			equiv(t, result.Value, c.value)
		}
		// Test chunk size INCRBY and DECRBY
		_, err = client.TSIncrByWithArgs(ctx, "3", 10, &goredis.TSIncrDecrOptions{ChunkSize: 128}).Result()
		noErr(t, err)
		resultInfo, err := client.TSInfo(ctx, "3").Result()
		noErr(t, err)
		equiv(t, resultInfo["chunkSize"], 128)
		_, err = client.TSDecrByWithArgs(ctx, "4", 10, &goredis.TSIncrDecrOptions{ChunkSize: 128}).Result()
		noErr(t, err)
		resultInfo, err = client.TSInfo(ctx, "4").Result()
		noErr(t, err)
		equiv(t, resultInfo["chunkSize"], 128)
		// Test insertion filters INCRBY and DECRBY
		for _, c := range []struct {
			key   string
			decr  bool
			first float64
			after []float64
		}{{"ts-if-1", false, 1.0, []float64{1.0, 11.1}}, {"ts-if-2", true, -1.0, []float64{-1.0, -11.1}}} {
			call := client.TSIncrByWithArgs
			if c.decr {
				call = client.TSDecrByWithArgs
			}
			opt := &goredis.TSIncrDecrOptions{Timestamp: 1000, IgnoreMaxTimeDiff: 5, IgnoreMaxValDiff: 10.0, DuplicatePolicy: "LAST"}
			res, err := call(ctx, c.key, 1.0, opt).Result()
			noErr(t, err)
			equiv(t, res, 1000)
			for i, by := range []float64{3.0, 10.1} {
				res, err = call(ctx, c.key, by, &goredis.TSIncrDecrOptions{Timestamp: 1000}).Result()
				noErr(t, err)
				equiv(t, res, 1000)
				rangePoints, err := client.TSRange(ctx, c.key, 1000, 1004).Result()
				noErr(t, err)
				equiv(t, len(rangePoints), 1)
				if math.Abs(rangePoints[0].Value-c.after[i]) > 1e-9 || rangePoints[0].Timestamp != 1000 {
					t.Fatalf("%s after %v: %v, want %v", c.key, by, rangePoints, c.after[i])
				}
			}
		}
	}},
	{name: "should TSGet", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		resultGet, err := client.TSAddWithArgs(ctx, "foo", 2265985, 151, &goredis.TSOptions{DuplicatePolicy: "max"}).Result()
		noErr(t, err)
		equiv(t, resultGet, 2265985)
		result, err := client.TSGet(ctx, "foo").Result()
		noErr(t, err)
		equiv(t, result.Timestamp, 2265985)
		equiv(t, result.Value, 151)
	}},
	{name: "should TSGet Latest", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "tsgl-1").Err())
		noErr(t, client.TSCreate(ctx, "tsgl-2").Err())
		resultGet, err := client.TSCreateRule(ctx, "tsgl-1", "tsgl-2", goredis.Sum, 10).Result()
		noErr(t, err)
		equiv(t, resultGet, "OK")
		for _, s := range [][2]float64{{1, 1}, {2, 3}, {11, 7}, {13, 1}} {
			noErr(t, client.TSAdd(ctx, "tsgl-1", int(s[0]), s[1]).Err())
		}
		result, errGet := client.TSGet(ctx, "tsgl-2").Result()
		noErr(t, errGet)
		equiv(t, result.Timestamp, 0)
		equiv(t, result.Value, 4)
		result, errGet = client.TSGetWithArgs(ctx, "tsgl-2", &goredis.TSGetOptions{Latest: true}).Result()
		noErr(t, errGet)
		equiv(t, result.Timestamp, 10)
		equiv(t, result.Value, 8)
	}},
	{name: "should TSInfo", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		resultGet, err := client.TSAdd(ctx, "foo", 2265985, 151).Result()
		noErr(t, err)
		equiv(t, resultGet, 2265985)
		result, err := client.TSInfo(ctx, "foo").Result()
		noErr(t, err)
		equiv(t, result["firstTimestamp"], 2265985)
	}},
	{name: "should TSMAdd", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "a").Err())
		ktvSlices := make([][]any, 3)
		for i := 0; i < 3; i++ {
			ktvSlices[i] = make([]any, 3)
			ktvSlices[i][0] = "a"
			for j := 1; j < 3; j++ {
				ktvSlices[i][j] = (i + j) * j
			}
		}
		result, err := client.TSMAdd(ctx, ktvSlices).Result()
		noErr(t, err)
		equiv(t, result, []int64{1, 2, 3})
	}},
	{name: "should TSMGet and TSMGetWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreateWithArgs(ctx, "a", &goredis.TSOptions{Labels: map[string]string{"Test": "This"}}).Err())
		noErr(t, client.TSCreateWithArgs(ctx, "b", &goredis.TSOptions{Labels: map[string]string{"Test": "This", "Taste": "That"}}).Err())
		noErr(t, client.TSAdd(ctx, "a", "*", 15).Err())
		noErr(t, client.TSAdd(ctx, "b", "*", 25).Err())
		result, err := client.TSMGet(ctx, []string{"Test=This"}).Result()
		noErr(t, err)
		if protocol == 2 {
			equiv(t, result["a"][1].([]any)[1], "15")
			equiv(t, result["b"][1].([]any)[1], "25")
		} else {
			equiv(t, result["a"][1].([]any)[1], 15)
			equiv(t, result["b"][1].([]any)[1], 25)
		}
		result, err = client.TSMGetWithArgs(ctx, []string{"Test=This"}, &goredis.TSMGetOptions{WithLabels: true}).Result()
		noErr(t, err)
		if protocol == 2 {
			consistOf(t, result["b"][0].([]any), []any{"Test", "This"}, []any{"Taste", "That"})
		} else {
			equiv(t, result["b"][0], map[any]any{"Test": "This", "Taste": "That"})
		}
		noErr(t, client.TSCreate(ctx, "c").Err())
		noErr(t, client.TSCreateWithArgs(ctx, "d", &goredis.TSOptions{Labels: map[string]string{"is_compaction": "true"}}).Err())
		resultCreateRule, err := client.TSCreateRule(ctx, "c", "d", goredis.Sum, 10).Result()
		noErr(t, err)
		equiv(t, resultCreateRule, "OK")
		for _, s := range [][2]float64{{1, 1}, {2, 3}, {11, 7}, {13, 1}} {
			noErr(t, client.TSAdd(ctx, "c", int(s[0]), s[1]).Err())
		}
		result, err = client.TSMGet(ctx, []string{"is_compaction=true"}).Result()
		noErr(t, err)
		if protocol == 2 {
			equiv(t, result["d"][1], []any{int64(0), "4"})
		} else {
			equiv(t, result["d"][1], []any{int64(0), 4.0})
		}
		result, err = client.TSMGetWithArgs(ctx, []string{"is_compaction=true"}, &goredis.TSMGetOptions{Latest: true}).Result()
		noErr(t, err)
		if protocol == 2 {
			equiv(t, result["d"][1], []any{int64(10), "8"})
		} else {
			equiv(t, result["d"][1], []any{int64(10), 8.0})
		}
	}},
	{name: "should TSQueryIndex", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreateWithArgs(ctx, "a", &goredis.TSOptions{Labels: map[string]string{"Test": "This"}}).Err())
		noErr(t, client.TSCreateWithArgs(ctx, "b", &goredis.TSOptions{Labels: map[string]string{"Test": "This", "Taste": "That"}}).Err())
		result, err := client.TSQueryIndex(ctx, []string{"Test=This"}).Result()
		noErr(t, err)
		equiv(t, len(result), 2)
		result, err = client.TSQueryIndex(ctx, []string{"Taste=That"}).Result()
		noErr(t, err)
		equiv(t, len(result), 1)
	}},
	{name: "should TSDel and TSRange", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		for i := 0; i < 100; i++ {
			noErr(t, client.TSAdd(ctx, "a", i, float64(i%7)).Err())
		}
		resultDelete, err := client.TSDel(ctx, "a", 0, 21).Result()
		noErr(t, err)
		equiv(t, resultDelete, 22)
		resultRange, err := client.TSRange(ctx, "a", 0, 21).Result()
		noErr(t, err)
		equiv(t, resultRange, []goredis.TSTimestampValue{})
		resultRange, err = client.TSRange(ctx, "a", 22, 22).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 22, Value: 1})
	}},
	{name: "should TSRange, TSRangeWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		for i := 0; i < 100; i++ {
			noErr(t, client.TSAdd(ctx, "a", i, float64(i%7)).Err())
		}
		result, err := client.TSRange(ctx, "a", 0, 200).Result()
		noErr(t, err)
		equiv(t, len(result), 100)
		for i := 0; i < 100; i++ {
			client.TSAdd(ctx, "a", i+200, float64(i%7))
		}
		result, err = client.TSRange(ctx, "a", 0, 500).Result()
		noErr(t, err)
		equiv(t, len(result), 200)
		fts := make([]int, 0)
		for i := 10; i < 20; i++ {
			fts = append(fts, i)
		}
		result, err = client.TSRangeWithArgs(ctx, "a", 0, 500, &goredis.TSRangeOptions{FilterByTS: fts, FilterByValue: []int{1, 2}}).Result()
		noErr(t, err)
		equiv(t, len(result), 2)
		result, err = client.TSRangeWithArgs(ctx, "a", 0, 10, &goredis.TSRangeOptions{Aggregator: goredis.Count, BucketDuration: 10, Align: "+"}).Result()
		noErr(t, err)
		equiv(t, result, []goredis.TSTimestampValue{{Timestamp: 0, Value: 10}, {Timestamp: 10, Value: 1}})
		result, err = client.TSRangeWithArgs(ctx, "a", 0, 10, &goredis.TSRangeOptions{Aggregator: goredis.Count, BucketDuration: 10, Align: "5"}).Result()
		noErr(t, err)
		equiv(t, result, []goredis.TSTimestampValue{{Timestamp: 0, Value: 5}, {Timestamp: 5, Value: 6}})
		// The spec expects twa buckets {0: 2.55, 10: 3}; NilDB does not
		// offer twa and refuses it (design 9.3).
		_, err = client.TSRangeWithArgs(ctx, "a", 0, 10, &goredis.TSRangeOptions{Aggregator: goredis.Twa, BucketDuration: 10}).Result()
		mustTSError(t, err, unknownAggregation)
		// Test Range Latest
		noErr(t, client.TSCreate(ctx, "t1").Err())
		noErr(t, client.TSCreate(ctx, "t2").Err())
		resultRule, err := client.TSCreateRule(ctx, "t1", "t2", goredis.Sum, 10).Result()
		noErr(t, err)
		equiv(t, resultRule, "OK")
		for _, s := range [][2]float64{{1, 1}, {2, 3}, {11, 7}, {13, 1}} {
			noErr(t, client.TSAdd(ctx, "t1", int(s[0]), s[1]).Err())
		}
		resultRange, err := client.TSRange(ctx, "t1", 0, 20).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 1, Value: 1})
		resultRange, err = client.TSRangeWithArgs(ctx, "t2", 0, 10, &goredis.TSRangeOptions{Latest: true}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 0, Value: 4})
		// Test Bucket Timestamp and Empty
		for _, key := range []string{"t3", "t4"} {
			if key == "t3" {
				noErr(t, client.TSCreate(ctx, key).Err())
			}
			for _, s := range [][2]float64{{15, 1}, {17, 4}, {51, 3}, {73, 5}, {75, 3}} {
				noErr(t, client.TSAdd(ctx, key, int(s[0]), s[1]).Err())
			}
		}
		resultRange, err = client.TSRangeWithArgs(ctx, "t3", 0, 100, &goredis.TSRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 10, Value: 4})
		equiv(t, len(resultRange), 3)
		resultRange, err = client.TSRangeWithArgs(ctx, "t3", 0, 100, &goredis.TSRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10, BucketTimestamp: "+"}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 20, Value: 4})
		equiv(t, len(resultRange), 3)
		resultRange, err = client.TSRangeWithArgs(ctx, "t4", 0, 100, &goredis.TSRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 10, Value: 4})
		equiv(t, len(resultRange), 3)
		resultRange, err = client.TSRangeWithArgs(ctx, "t4", 0, 100, &goredis.TSRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10, Empty: true}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 10, Value: 4})
		equiv(t, len(resultRange), 7)
	}},
	{name: "should TSRangeWithArgs support multiple aggregators", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "multi-range").Err())
		_, err := client.TSMAdd(ctx, [][]any{
			{"multi-range", 1000, 100}, {"multi-range", 1010, 110}, {"multi-range", 1020, 120},
			{"multi-range", 1030, 130}, {"multi-range", 1040, 140}, {"multi-range", 1050, 150},
		}).Result()
		noErr(t, err)
		result, err := client.TSRangeWithArgs(ctx, "multi-range", 0, 2000, &goredis.TSRangeOptions{
			Aggregators: []goredis.Aggregator{goredis.Min, goredis.Max}, BucketDuration: 20,
		}).Result()
		noErr(t, err)
		equiv(t, result, []goredis.TSTimestampValue{
			{Timestamp: 1000, Values: []float64{100, 110}},
			{Timestamp: 1020, Values: []float64{120, 130}},
			{Timestamp: 1040, Values: []float64{140, 150}},
		})
		// The rest of the spec checks client-side argument validation.
		cmd := client.TSRangeWithArgs(ctx, "multi-range", 0, 2000, &goredis.TSRangeOptions{
			Aggregator: goredis.Avg, Aggregators: []goredis.Aggregator{goredis.Min, goredis.Max}, BucketDuration: 20,
		})
		mustTSError(t, cmd.Err(), "redis: setting both Aggregator and Aggregators is not allowed; use Aggregators instead because Aggregator is deprecated")
		cmd = client.TSRangeWithArgs(ctx, "multi-range", 0, 2000, &goredis.TSRangeOptions{
			Aggregators: []goredis.Aggregator{goredis.Min, goredis.Invalid, goredis.Max}, BucketDuration: 20,
		})
		mustTSError(t, cmd.Err(), "redis: invalid timeseries aggregator at index 1: Invalid (0)")
	}},
	{name: "should TSRevRange, TSRevRangeWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		for i := 0; i < 100; i++ {
			noErr(t, client.TSAdd(ctx, "a", i, float64(i%7)).Err())
		}
		result, err := client.TSRange(ctx, "a", 0, 200).Result()
		noErr(t, err)
		equiv(t, len(result), 100)
		for i := 0; i < 100; i++ {
			client.TSAdd(ctx, "a", i+200, float64(i%7))
		}
		result, err = client.TSRange(ctx, "a", 0, 500).Result()
		noErr(t, err)
		equiv(t, len(result), 200)
		result, err = client.TSRevRangeWithArgs(ctx, "a", 0, 500, &goredis.TSRevRangeOptions{Aggregator: goredis.Avg, BucketDuration: 10}).Result()
		noErr(t, err)
		equiv(t, len(result), 20)
		result, err = client.TSRevRangeWithArgs(ctx, "a", 0, 500, &goredis.TSRevRangeOptions{Count: 10}).Result()
		noErr(t, err)
		equiv(t, len(result), 10)
		fts := make([]int, 0)
		for i := 10; i < 20; i++ {
			fts = append(fts, i)
		}
		result, err = client.TSRevRangeWithArgs(ctx, "a", 0, 500, &goredis.TSRevRangeOptions{FilterByTS: fts, FilterByValue: []int{1, 2}}).Result()
		noErr(t, err)
		equiv(t, len(result), 2)
		result, err = client.TSRevRangeWithArgs(ctx, "a", 0, 10, &goredis.TSRevRangeOptions{Aggregator: goredis.Count, BucketDuration: 10, Align: "+"}).Result()
		noErr(t, err)
		equiv(t, result, []goredis.TSTimestampValue{{Timestamp: 10, Value: 1}, {Timestamp: 0, Value: 10}})
		result, err = client.TSRevRangeWithArgs(ctx, "a", 0, 10, &goredis.TSRevRangeOptions{Aggregator: goredis.Count, BucketDuration: 10, Align: "1"}).Result()
		noErr(t, err)
		equiv(t, result, []goredis.TSTimestampValue{{Timestamp: 1, Value: 10}, {Timestamp: 0, Value: 1}})
		// twa: refused, as in "should TSRange, TSRangeWithArgs".
		_, err = client.TSRevRangeWithArgs(ctx, "a", 0, 10, &goredis.TSRevRangeOptions{Aggregator: goredis.Twa, BucketDuration: 10}).Result()
		mustTSError(t, err, unknownAggregation)
		// Test Range Latest
		noErr(t, client.TSCreate(ctx, "t1").Err())
		noErr(t, client.TSCreate(ctx, "t2").Err())
		noErr(t, client.TSCreateRule(ctx, "t1", "t2", goredis.Sum, 10).Err())
		for _, s := range [][2]float64{{1, 1}, {2, 3}, {11, 7}, {13, 1}} {
			noErr(t, client.TSAdd(ctx, "t1", int(s[0]), s[1]).Err())
		}
		resultRange, err := client.TSRange(ctx, "t2", 0, 10).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 0, Value: 4})
		resultRange, err = client.TSRevRangeWithArgs(ctx, "t2", 0, 10, &goredis.TSRevRangeOptions{Latest: true}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 10, Value: 8})
		resultRange, err = client.TSRevRangeWithArgs(ctx, "t2", 0, 9, &goredis.TSRevRangeOptions{Latest: true}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 0, Value: 4})
		// Test Bucket Timestamp and Empty
		noErr(t, client.TSCreate(ctx, "t3").Err())
		for _, key := range []string{"t3", "t4"} {
			for _, s := range [][2]float64{{15, 1}, {17, 4}, {51, 3}, {73, 5}, {75, 3}} {
				noErr(t, client.TSAdd(ctx, key, int(s[0]), s[1]).Err())
			}
		}
		resultRange, err = client.TSRevRangeWithArgs(ctx, "t3", 0, 100, &goredis.TSRevRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 70, Value: 5})
		equiv(t, len(resultRange), 3)
		resultRange, err = client.TSRevRangeWithArgs(ctx, "t3", 0, 100, &goredis.TSRevRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10, BucketTimestamp: "+"}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 80, Value: 5})
		equiv(t, len(resultRange), 3)
		resultRange, err = client.TSRevRangeWithArgs(ctx, "t4", 0, 100, &goredis.TSRevRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 70, Value: 5})
		equiv(t, len(resultRange), 3)
		resultRange, err = client.TSRevRangeWithArgs(ctx, "t4", 0, 100, &goredis.TSRevRangeOptions{Aggregator: goredis.Max, Align: 0, BucketDuration: 10, Empty: true}).Result()
		noErr(t, err)
		equiv(t, resultRange[0], goredis.TSTimestampValue{Timestamp: 70, Value: 5})
		equiv(t, len(resultRange), 7)
	}},
	{name: "should TSRevRangeWithArgs support multiple aggregators", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "multi-revrange").Err())
		_, err := client.TSMAdd(ctx, [][]any{
			{"multi-revrange", 1000, 100}, {"multi-revrange", 1010, 110}, {"multi-revrange", 1020, 120},
			{"multi-revrange", 1030, 130}, {"multi-revrange", 1040, 140}, {"multi-revrange", 1050, 150},
		}).Result()
		noErr(t, err)
		result, err := client.TSRevRangeWithArgs(ctx, "multi-revrange", 0, 2000, &goredis.TSRevRangeOptions{
			Aggregators: []goredis.Aggregator{goredis.Min, goredis.Max}, BucketDuration: 20,
		}).Result()
		noErr(t, err)
		equiv(t, result, []goredis.TSTimestampValue{
			{Timestamp: 1040, Values: []float64{140, 150}},
			{Timestamp: 1020, Values: []float64{120, 130}},
			{Timestamp: 1000, Values: []float64{100, 110}},
		})
	}},
	{name: "should TSMRange and TSMRangeWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		mrangeSpec(t, client, protocol, false)
	}},
	{name: "should TSMRangeWithArgs Latest", run: func(t *testing.T, client *goredis.Client, protocol int) {
		mrangeLatestSpec(t, client, protocol, false)
	}},
	{name: "should TSMRangeWithArgs support multiple aggregators", run: func(t *testing.T, client *goredis.Client, protocol int) {
		mrangeMultiAggSpec(t, client, protocol, false)
	}},
	{name: "should TSMRevRange and TSMRevRangeWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		mrangeSpec(t, client, protocol, true)
	}},
	{name: "should TSMRevRangeWithArgs support multiple aggregators", run: func(t *testing.T, client *goredis.Client, protocol int) {
		mrangeMultiAggSpec(t, client, protocol, true)
	}},
	{name: "should TSMRange and TSMRevRange with ExcludeEmpty", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		for _, key := range []string{"s", "t", "u"} {
			noErr(t, client.TSCreateWithArgs(ctx, key, &goredis.TSOptions{Labels: map[string]string{"sensor": "1", "type": "demo"}}).Err())
		}
		_, err := client.TSMAdd(ctx, [][]any{
			{"s", 100, 100}, {"t", 100, 100}, {"s", 200, 200}, {"t", 300, 300},
			{"s", 400, 400}, {"t", 400, 400}, {"u", 2000, 2000},
		}).Result()
		noErr(t, err)
		result, err := client.TSMRange(ctx, 0, 500, []string{"sensor=1"}).Result()
		noErr(t, err)
		equiv(t, len(result), 3)
		if _, ok := result["u"]; !ok {
			t.Fatal("u missing without EXCLUDEEMPTY")
		}
		result, err = client.TSMRangeWithArgs(ctx, 0, 500, []string{"sensor=1"}, &goredis.TSMRangeOptions{WithLabels: true, ExcludeEmpty: true}).Result()
		noErr(t, err)
		_, hasS := result["s"]
		_, hasT := result["t"]
		_, hasU := result["u"]
		if len(result) != 2 || !hasS || !hasT || hasU {
			t.Fatalf("EXCLUDEEMPTY kept %v", result)
		}
		result, err = client.TSMRangeWithArgs(ctx, 0, 500, []string{"sensor=1"}, &goredis.TSMRangeOptions{Aggregator: goredis.Min, BucketDuration: 100, ExcludeEmpty: true}).Result()
		noErr(t, err)
		if _, hasU := result["u"]; len(result) != 2 || hasU {
			t.Fatalf("EXCLUDEEMPTY with AGGREGATION kept %v", result)
		}
		result, err = client.TSMRevRangeWithArgs(ctx, 0, 500, []string{"sensor=1"}, &goredis.TSMRevRangeOptions{ExcludeEmpty: true}).Result()
		noErr(t, err)
		if _, hasU := result["u"]; len(result) != 2 || hasU {
			t.Fatalf("TS.MREVRANGE EXCLUDEEMPTY kept %v", result)
		}
		result, err = client.TSMRangeWithArgs(ctx, 1, 50, []string{"sensor=1"}, &goredis.TSMRangeOptions{ExcludeEmpty: true}).Result()
		noErr(t, err)
		equiv(t, len(result), 0)
	}},
	{name: "should reject ExcludeEmpty combined with GroupBy", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		mrangeCmd := client.TSMRangeWithArgs(ctx, 0, 500, []string{"sensor=1"}, &goredis.TSMRangeOptions{ExcludeEmpty: true, GroupByLabel: "sensor", Reducer: "max"})
		mustTSError(t, mrangeCmd.Err(), "redis: EXCLUDEEMPTY is not allowed with GROUPBY")
		mrevrangeCmd := client.TSMRevRangeWithArgs(ctx, 0, 500, []string{"sensor=1"}, &goredis.TSMRevRangeOptions{ExcludeEmpty: true, GroupByLabel: "sensor", Reducer: "max"})
		mustTSError(t, mrevrangeCmd.Err(), "redis: EXCLUDEEMPTY is not allowed with GROUPBY")
	}},
	{name: "should TSMRevRangeWithArgs Latest", run: func(t *testing.T, client *goredis.Client, protocol int) {
		mrangeLatestSpec(t, client, protocol, true)
	}},
	{name: "should support NaN values in TSAdd and TSAddWithArgs", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		result, err := client.TSAdd(ctx, "nan-test-1", 1000, math.NaN()).Result()
		noErr(t, err)
		equiv(t, result, 1000)
		result, err = client.TSAddWithArgs(ctx, "nan-test-2", 2000, math.NaN(), &goredis.TSOptions{Labels: map[string]string{"sensor": "broken"}}).Result()
		noErr(t, err)
		equiv(t, result, 2000)
		getResult, err := client.TSGet(ctx, "nan-test-1").Result()
		noErr(t, err)
		equiv(t, getResult.Timestamp, 1000)
		if !math.IsNaN(getResult.Value) {
			t.Fatalf("TS.GET %v, want NaN", getResult.Value)
		}
	}},
	{name: "should support NaN values in TSMAdd", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "nan-madd-1").Err())
		noErr(t, client.TSCreate(ctx, "nan-madd-2").Err())
		result, err := client.TSMAdd(ctx, [][]any{
			{"nan-madd-1", 1000, 10.5}, {"nan-madd-1", 2000, math.NaN()},
			{"nan-madd-2", 1000, math.NaN()}, {"nan-madd-2", 2000, 20.3},
		}).Result()
		noErr(t, err)
		equiv(t, len(result), 4)
		rangeResult, err := client.TSRange(ctx, "nan-madd-1", 0, 3000).Result()
		noErr(t, err)
		equiv(t, len(rangeResult), 2)
		equiv(t, rangeResult[0].Value, 10.5)
		if !math.IsNaN(rangeResult[1].Value) {
			t.Fatalf("second sample %v, want NaN", rangeResult[1].Value)
		}
	}},
	{name: "should retrieve NaN values with TSGet and TSMGet", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		opt := &goredis.TSOptions{Labels: map[string]string{"type": "sensor"}}
		noErr(t, client.TSAddWithArgs(ctx, "sensor-1", 1000, math.NaN(), opt).Err())
		noErr(t, client.TSAddWithArgs(ctx, "sensor-2", 1000, 42.5, opt).Err())
		getResult, err := client.TSGet(ctx, "sensor-1").Result()
		noErr(t, err)
		if !math.IsNaN(getResult.Value) {
			t.Fatalf("TS.GET %v, want NaN", getResult.Value)
		}
		mgetResult, err := client.TSMGet(ctx, []string{"type=sensor"}).Result()
		noErr(t, err)
		equiv(t, len(mgetResult), 2)
		foundNaN, foundValue := false, false
		for _, v := range mgetResult {
			tsVal := v[1].([]any)
			if len(tsVal) != 2 {
				continue
			}
			switch val := tsVal[1].(type) {
			case string:
				if val == "nan" || val == "NaN" || val == "-nan" {
					foundNaN = true
				} else if f, err := strconv.ParseFloat(val, 64); err == nil && f == 42.5 {
					foundValue = true
				}
			case float64:
				if math.IsNaN(val) {
					foundNaN = true
				} else if val == 42.5 {
					foundValue = true
				}
			}
		}
		if !foundNaN || !foundValue {
			t.Fatalf("TS.MGET %v", mgetResult)
		}
	}},
	{name: "should support NaN values in TSRange and TSRevRange", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "mixed-values").Err())
		for _, s := range [][2]float64{{1000, 10}, {2000, math.NaN()}, {3000, 20}, {4000, math.NaN()}, {5000, 30}} {
			noErr(t, client.TSAdd(ctx, "mixed-values", int(s[0]), s[1]).Err())
		}
		check := func(got []goredis.TSTimestampValue, want ...float64) {
			t.Helper()
			equiv(t, len(got), len(want))
			for i, w := range want {
				equiv(t, got[i].Value, w)
			}
		}
		rangeResult, err := client.TSRange(ctx, "mixed-values", 0, 6000).Result()
		noErr(t, err)
		check(rangeResult, 10, math.NaN(), 20, math.NaN(), 30)
		revRangeResult, err := client.TSRevRange(ctx, "mixed-values", 0, 6000).Result()
		noErr(t, err)
		check(revRangeResult, 30, math.NaN(), 20, math.NaN(), 10)
	}},
	{name: "should support CountNaN and CountAll aggregators", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "agg-test").Err())
		for _, s := range [][2]float64{{1000, 10}, {2000, math.NaN()}, {3000, 20}, {4000, math.NaN()}, {5000, 30}} {
			noErr(t, client.TSAdd(ctx, "agg-test", int(s[0]), s[1]).Err())
		}
		for _, c := range []struct {
			agg  goredis.Aggregator
			want float64
		}{{goredis.CountNaN, 2}, {goredis.CountAll, 5}} {
			result, err := client.TSRangeWithArgs(ctx, "agg-test", 0, 10000, &goredis.TSRangeOptions{Aggregator: c.agg, BucketDuration: 10000}).Result()
			noErr(t, err)
			equiv(t, len(result), 1)
			equiv(t, result[0].Value, c.want)
		}
	}},
	{name: "should ignore NaN values in existing aggregators", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreate(ctx, "agg-ignore-nan").Err())
		for _, s := range [][2]float64{{1000, 10}, {2000, math.NaN()}, {3000, 20}, {4000, math.NaN()}, {5000, 30}} {
			noErr(t, client.TSAdd(ctx, "agg-ignore-nan", int(s[0]), s[1]).Err())
		}
		for _, c := range []struct {
			agg  goredis.Aggregator
			want float64
		}{{goredis.Avg, 20}, {goredis.Sum, 60}, {goredis.Min, 10}, {goredis.Max, 30}, {goredis.Count, 3}} {
			result, err := client.TSRangeWithArgs(ctx, "agg-ignore-nan", 0, 10000, &goredis.TSRangeOptions{Aggregator: c.agg, BucketDuration: 10000}).Result()
			noErr(t, err)
			equiv(t, len(result), 1)
			equiv(t, result[0].Value, c.want)
		}
	}},
	{name: "should support NaN values in TSMRange and TSMRevRange", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		opt := &goredis.TSOptions{Labels: map[string]string{"location": "sensor-room"}}
		noErr(t, client.TSCreateWithArgs(ctx, "mrange-1", opt).Err())
		noErr(t, client.TSCreateWithArgs(ctx, "mrange-2", opt).Err())
		noErr(t, client.TSAdd(ctx, "mrange-1", 1000, 10.0).Err())
		noErr(t, client.TSAdd(ctx, "mrange-1", 2000, math.NaN()).Err())
		noErr(t, client.TSAdd(ctx, "mrange-2", 1000, math.NaN()).Err())
		noErr(t, client.TSAdd(ctx, "mrange-2", 2000, 20.0).Err())
		mrangeResult, err := client.TSMRange(ctx, 0, 3000, []string{"location=sensor-room"}).Result()
		noErr(t, err)
		equiv(t, len(mrangeResult), 2)
		mrevrangeResult, err := client.TSMRevRange(ctx, 0, 3000, []string{"location=sensor-room"}).Result()
		noErr(t, err)
		equiv(t, len(mrevrangeResult), 2)
	}},
	{name: "should support NaN with CountNaN and CountAll in TSMRange", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		opt := &goredis.TSOptions{Labels: map[string]string{"device": "temp-sensor"}}
		noErr(t, client.TSCreateWithArgs(ctx, "multi-agg-1", opt).Err())
		noErr(t, client.TSCreateWithArgs(ctx, "multi-agg-2", opt).Err())
		for _, s := range [][2]float64{{1000, 10}, {2000, math.NaN()}, {3000, 20}} {
			noErr(t, client.TSAdd(ctx, "multi-agg-1", int(s[0]), s[1]).Err())
		}
		for _, s := range [][2]float64{{1000, math.NaN()}, {2000, math.NaN()}, {3000, 30}} {
			noErr(t, client.TSAdd(ctx, "multi-agg-2", int(s[0]), s[1]).Err())
		}
		for _, agg := range []goredis.Aggregator{goredis.CountNaN, goredis.CountAll} {
			result, err := client.TSMRangeWithArgs(ctx, 0, 10000, []string{"device=temp-sensor"}, &goredis.TSMRangeOptions{Aggregator: agg, BucketDuration: 10000}).Result()
			noErr(t, err)
			equiv(t, len(result), 2)
		}
	}},
	{name: "should handle duplicate policy with NaN values", run: func(t *testing.T, client *goredis.Client, protocol int) {
		ctx := context.Background()
		noErr(t, client.TSCreateWithArgs(ctx, "dup-block", &goredis.TSOptions{DuplicatePolicy: "BLOCK"}).Err())
		noErr(t, client.TSAdd(ctx, "dup-block", 1000, math.NaN()).Err())
		getResult, err := client.TSGet(ctx, "dup-block").Result()
		noErr(t, err)
		if !math.IsNaN(getResult.Value) {
			t.Fatalf("TS.GET %v, want NaN", getResult.Value)
		}
		if err := client.TSAdd(ctx, "dup-block", 1000, 20.0).Err(); err == nil {
			t.Fatal("a duplicate under BLOCK was accepted")
		}
		noErr(t, client.TSCreateWithArgs(ctx, "dup-min", &goredis.TSOptions{DuplicatePolicy: "MIN"}).Err())
		noErr(t, client.TSAdd(ctx, "dup-min", 1000, 10.0).Err())
		if err := client.TSAdd(ctx, "dup-min", 1000, math.NaN()).Err(); err == nil {
			t.Fatal("MIN combined NaN with a number")
		}
	}},
	{name: "should verify Aggregator.String() returns correct values for CountNaN and CountAll", run: func(t *testing.T, client *goredis.Client, protocol int) {
		for _, c := range []struct {
			agg  goredis.Aggregator
			want string
		}{{goredis.CountNaN, "COUNTNAN"}, {goredis.CountAll, "COUNTALL"}, {goredis.Avg, "AVG"}, {goredis.Sum, "SUM"}, {goredis.Count, "COUNT"}} {
			equiv(t, c.agg.String(), c.want)
		}
	}},
	{name: "should TSNRange, TSNRangeWithArgs", skip: skipNRange},
	{name: "should TSNRevRange, TSNRevRangeWithArgs", skip: skipNRange},
	{name: "should TSNRange preserve key order and support duplicate keys", skip: skipNRange},
	{name: "should TSNRange support multiple aggregators per key", skip: skipNRange},
	{name: "should TSNRangeWithArgs validate aggregator spec count", skip: skipNRange},
	{name: "should TSNRangeWithArgs reject empty aggregator specs", skip: skipNRange},
	{name: "should TSNRangeWithArgs reject Invalid aggregators", skip: skipNRange},
	{name: "should TSRead and TSReadWithArgs", skip: "TS.READ is a Redis 8.10 command this round does not build (build plan W4.2)"},
}

const skipNRange = "TS.NRANGE is a Redis 8.10 command this round does not build (build plan W4.2)"

// mrangeSpec is "should TSMRange and TSMRangeWithArgs" and its
// TS.MREVRANGE twin, which differ only in the order of samples.
func mrangeSpec(t *testing.T, client *goredis.Client, protocol int, rev bool) {
	ctx := context.Background()
	mr := func(from, to int, filter []string, opt *goredis.TSMRangeOptions) (map[string][]any, error) {
		if !rev {
			if opt == nil {
				return client.TSMRange(ctx, from, to, filter).Result()
			}
			return client.TSMRangeWithArgs(ctx, from, to, filter, opt).Result()
		}
		if opt == nil {
			return client.TSMRevRange(ctx, from, to, filter).Result()
		}
		return client.TSMRevRangeWithArgs(ctx, from, to, filter, &goredis.TSMRevRangeOptions{
			Latest: opt.Latest, FilterByTS: opt.FilterByTS, FilterByValue: opt.FilterByValue, WithLabels: opt.WithLabels,
			SelectedLabels: opt.SelectedLabels, Count: opt.Count, Align: opt.Align, Aggregator: opt.Aggregator,
			BucketDuration: opt.BucketDuration, GroupByLabel: opt.GroupByLabel, Reducer: opt.Reducer,
		}).Result()
	}
	samplesAt := func(entry []any) []any {
		if protocol == 2 {
			return entry[1].([]any)
		}
		return entry[2].([]any)
	}
	groupSamples := func(entry []any) []any {
		if protocol == 2 {
			return entry[1].([]any)
		}
		return entry[3].([]any)
	}
	val := func(f float64) any {
		if protocol == 2 {
			return strconv.FormatFloat(f, 'f', -1, 64)
		}
		return f
	}
	order := func(pairs ...[]any) []any {
		out := make([]any, len(pairs))
		for i, p := range pairs {
			out[i] = p
		}
		if rev {
			slices.Reverse(out)
		}
		return out
	}
	noErr(t, client.TSCreateWithArgs(ctx, "a", &goredis.TSOptions{Labels: map[string]string{"Test": "This", "team": "ny"}}).Err())
	noErr(t, client.TSCreateWithArgs(ctx, "b", &goredis.TSOptions{Labels: map[string]string{"Test": "This", "Taste": "That", "team": "sf"}}).Err())
	for i := 0; i < 100; i++ {
		noErr(t, client.TSAdd(ctx, "a", i, float64(i%7)).Err())
		noErr(t, client.TSAdd(ctx, "b", i, float64(i%11)).Err())
	}
	result, err := mr(0, 200, []string{"Test=This"}, nil)
	noErr(t, err)
	equiv(t, len(result), 2)
	equiv(t, len(samplesAt(result["a"])), 100)
	// Test Count
	result, err = mr(0, 200, []string{"Test=This"}, &goredis.TSMRangeOptions{Count: 10})
	noErr(t, err)
	equiv(t, len(samplesAt(result["a"])), 10)
	// Test Aggregation and BucketDuration
	for i := 0; i < 100; i++ {
		noErr(t, client.TSAdd(ctx, "a", i+200, float64(i%7)).Err())
	}
	result, err = mr(0, 500, []string{"Test=This"}, &goredis.TSMRangeOptions{Aggregator: goredis.Avg, BucketDuration: 10})
	noErr(t, err)
	equiv(t, len(result), 2)
	equiv(t, len(samplesAt(result["a"])), 20)
	// Test WithLabels
	if protocol == 2 {
		equiv(t, result["a"][0], []any{})
	} else {
		equiv(t, result["a"][0], map[any]any{})
	}
	result, err = mr(0, 200, []string{"Test=This"}, &goredis.TSMRangeOptions{WithLabels: true})
	noErr(t, err)
	if protocol == 2 {
		consistOf(t, result["a"][0].([]any), []any{"Test", "This"}, []any{"team", "ny"})
	} else {
		equiv(t, result["a"][0], map[any]any{"Test": "This", "team": "ny"})
	}
	// Test SelectedLabels
	result, err = mr(0, 200, []string{"Test=This"}, &goredis.TSMRangeOptions{SelectedLabels: []any{"team"}})
	noErr(t, err)
	if protocol == 2 {
		equiv(t, result["a"][0].([]any)[0], []any{"team", "ny"})
		equiv(t, result["b"][0].([]any)[0], []any{"team", "sf"})
	} else {
		equiv(t, result["a"][0], map[any]any{"team": "ny"})
		equiv(t, result["b"][0], map[any]any{"team": "sf"})
	}
	// Test FilterBy
	fts := make([]int, 0)
	for i := 10; i < 20; i++ {
		fts = append(fts, i)
	}
	result, err = mr(0, 200, []string{"Test=This"}, &goredis.TSMRangeOptions{FilterByTS: fts, FilterByValue: []int{1, 2}})
	noErr(t, err)
	equiv(t, samplesAt(result["a"]), order([]any{int64(15), val(1)}, []any{int64(16), val(2)}))
	// Test GroupBy
	for _, c := range []struct {
		label, reducer string
		groups         []string
		want           []float64
	}{
		{"Test", "sum", []string{"Test=This"}, []float64{0, 2, 4, 6}},
		{"Test", "max", []string{"Test=This"}, []float64{0, 1, 2, 3}},
		{"team", "min", []string{"team=ny", "team=sf"}, []float64{0, 1, 2, 3}},
	} {
		result, err = mr(0, 3, []string{"Test=This"}, &goredis.TSMRangeOptions{GroupByLabel: c.label, Reducer: c.reducer})
		noErr(t, err)
		equiv(t, len(result), len(c.groups))
		var want [][]any
		for i, v := range c.want {
			want = append(want, []any{int64(i), val(v)})
		}
		for _, g := range c.groups {
			equiv(t, groupSamples(result[g]), order(want...))
		}
	}
	// Test Align
	alignMinus := []any{[]any{int64(0), val(10)}, []any{int64(10), val(1)}}
	align := []any{[]any{int64(0), val(5)}, []any{int64(5), val(6)}}
	var alignValue any = 5
	if rev {
		alignMinus = []any{[]any{int64(10), val(1)}, []any{int64(0), val(10)}}
		align = []any{[]any{int64(1), val(10)}, []any{int64(0), val(1)}}
		alignValue = 1
	}
	result, err = mr(0, 10, []string{"team=ny"}, &goredis.TSMRangeOptions{Aggregator: goredis.Count, BucketDuration: 10, Align: "-"})
	noErr(t, err)
	equiv(t, samplesAt(result["a"]), alignMinus)
	result, err = mr(0, 10, []string{"team=ny"}, &goredis.TSMRangeOptions{Aggregator: goredis.Count, BucketDuration: 10, Align: alignValue})
	noErr(t, err)
	equiv(t, samplesAt(result["a"]), align)
}

// mrangeLatestSpec is "should TSMRangeWithArgs Latest" and its
// TS.MREVRANGE twin.
func mrangeLatestSpec(t *testing.T, client *goredis.Client, protocol int, rev bool) {
	ctx := context.Background()
	noErr(t, client.TSCreate(ctx, "a").Err())
	noErr(t, client.TSCreateWithArgs(ctx, "b", &goredis.TSOptions{Labels: map[string]string{"is_compaction": "true"}}).Err())
	noErr(t, client.TSCreate(ctx, "c").Err())
	noErr(t, client.TSCreateWithArgs(ctx, "d", &goredis.TSOptions{Labels: map[string]string{"is_compaction": "true"}}).Err())
	noErr(t, client.TSCreateRule(ctx, "a", "b", goredis.Sum, 10).Err())
	noErr(t, client.TSCreateRule(ctx, "c", "d", goredis.Sum, 10).Err())
	for _, key := range []string{"a", "c"} {
		for _, s := range [][2]float64{{1, 1}, {2, 3}, {11, 7}, {13, 1}} {
			noErr(t, client.TSAdd(ctx, key, int(s[0]), s[1]).Err())
		}
	}
	var result map[string][]any
	var err error
	if rev {
		result, err = client.TSMRevRangeWithArgs(ctx, 0, 10, []string{"is_compaction=true"}, &goredis.TSMRevRangeOptions{Latest: true}).Result()
	} else {
		result, err = client.TSMRangeWithArgs(ctx, 0, 10, []string{"is_compaction=true"}, &goredis.TSMRangeOptions{Latest: true}).Result()
	}
	noErr(t, err)
	var first, second []any
	if protocol == 2 {
		first, second = []any{int64(0), "4"}, []any{int64(10), "8"}
	} else {
		first, second = []any{int64(0), 4.0}, []any{int64(10), 8.0}
	}
	want := []any{first, second}
	if rev {
		want = []any{second, first}
	}
	for _, key := range []string{"b", "d"} {
		if protocol == 2 {
			equiv(t, result[key][1], want)
		} else {
			equiv(t, result[key][2], want)
		}
	}
}

// mrangeMultiAggSpec is "should TSMRangeWithArgs support multiple
// aggregators" and its TS.MREVRANGE twin.
func mrangeMultiAggSpec(t *testing.T, client *goredis.Client, protocol int, rev bool) {
	ctx := context.Background()
	prefix := "multi-mrange-"
	if rev {
		prefix = "multi-mrevrange-"
	}
	noErr(t, client.TSCreateWithArgs(ctx, prefix+"a", &goredis.TSOptions{Labels: map[string]string{"type": "sensor", "name": "a"}}).Err())
	noErr(t, client.TSCreateWithArgs(ctx, prefix+"b", &goredis.TSOptions{Labels: map[string]string{"type": "sensor", "name": "b"}}).Err())
	_, err := client.TSMAdd(ctx, [][]any{
		{prefix + "a", 1000, 10}, {prefix + "a", 1010, 20}, {prefix + "a", 1020, 30}, {prefix + "a", 1030, 40},
		{prefix + "b", 1000, 15}, {prefix + "b", 1010, 25}, {prefix + "b", 1020, 35}, {prefix + "b", 1030, 45},
	}).Result()
	noErr(t, err)
	var result map[string][]any
	if rev {
		result, err = client.TSMRevRangeWithArgs(ctx, 0, 2000, []string{"type=sensor"}, &goredis.TSMRevRangeOptions{
			WithLabels: true, Aggregators: []goredis.Aggregator{goredis.Min, goredis.Max}, BucketDuration: 20}).Result()
	} else {
		result, err = client.TSMRangeWithArgs(ctx, 0, 2000, []string{"type=sensor"}, &goredis.TSMRangeOptions{
			WithLabels: true, Aggregators: []goredis.Aggregator{goredis.Min, goredis.Max}, BucketDuration: 20}).Result()
	}
	noErr(t, err)
	equiv(t, len(result), 2)
	row := func(ts int64, a, b float64) []any {
		if protocol == 2 {
			return []any{ts, strconv.FormatFloat(a, 'f', -1, 64), strconv.FormatFloat(b, 'f', -1, 64)}
		}
		return []any{ts, a, b}
	}
	wantA := []any{row(1000, 10, 20), row(1020, 30, 40)}
	wantB := []any{row(1000, 15, 25), row(1020, 35, 45)}
	if rev {
		slices.Reverse(wantA)
		slices.Reverse(wantB)
	}
	idx := 1
	if protocol == 3 {
		idx = 2
	}
	equiv(t, result[prefix+"a"][idx], wantA)
	equiv(t, result[prefix+"b"][idx], wantB)
	var cmd *goredis.MapStringSliceInterfaceCmd
	if rev {
		cmd = client.TSMRevRangeWithArgs(ctx, 0, 2000, []string{"type=sensor"}, &goredis.TSMRevRangeOptions{
			Aggregators: []goredis.Aggregator{goredis.Avg, goredis.Count}, BucketDuration: 20, GroupByLabel: "type", Reducer: "max"})
	} else {
		cmd = client.TSMRangeWithArgs(ctx, 0, 2000, []string{"type=sensor"}, &goredis.TSMRangeOptions{
			Aggregators: []goredis.Aggregator{goredis.Avg, goredis.Count}, BucketDuration: 20, GroupByLabel: "type", Reducer: "max"})
	}
	mustTSError(t, cmd.Err(), "redis: GROUPBY is not allowed when multiple aggregators are specified")
}
