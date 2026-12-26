package tscmd

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

// Eight readers miss the name cache over and over while writers add
// samples, delete and rename the keys. Once the writers stop, every key
// reads the same outside EXEC (through the cache) as inside EXEC (through
// the transaction's reader, which never uses the cache): no stale entry
// survived.
func TestRaceCacheNeverStale(t *testing.T) {
	env := spawn(t, nil)
	const nkeys = 6
	keys := make([]string, nkeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("rk%d", i)
	}
	setup := env.Client(t, 2)
	for _, k := range keys {
		mustOK(t, setup, "TS.ADD", k, 1, 1, "LABELS", "grp", "r")
	}
	var stop atomic.Bool
	var readers, writers sync.WaitGroup
	for g := range 8 {
		c := env.Client(t, 2)
		readers.Add(1)
		go func() {
			defer readers.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 7))
			for !stop.Load() {
				if rng.IntN(2) == 0 {
					do(t, c, "TS.GET", keys[rng.IntN(nkeys)])
				} else {
					do(t, c, "TS.MGET", "FILTER", "grp=r")
				}
			}
		}()
	}
	for g := range 2 {
		c := env.Client(t, 2)
		writers.Add(1)
		go func() {
			defer writers.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 11))
			for i := range 300 {
				k := keys[rng.IntN(nkeys)]
				switch rng.IntN(4) {
				case 0:
					do(t, c, "DEL", k)
				case 1:
					do(t, c, "RENAME", k, keys[rng.IntN(nkeys)])
				default:
					do(t, c, "TS.ADD", k, 10+i, i, "LABELS", "grp", "r")
				}
			}
		}()
	}
	writers.Wait()
	stop.Store(true)
	readers.Wait()
	c := env.Client(t, 2)
	for _, k := range keys {
		outside := do(t, c, "TS.GET", k)
		inside := exec(t, c, []any{"TS.GET", k})[0]
		if !reflect.DeepEqual(outside, inside) {
			t.Fatalf("%s: TS.GET %#v outside EXEC, %#v inside", k, outside, inside)
		}
	}
	mg := do(t, c, "TS.MGET", "FILTER", "grp=r")
	if mi := exec(t, c, []any{"TS.MGET", "FILTER", "grp=r"})[0]; !reflect.DeepEqual(mg, mi) {
		t.Fatalf("TS.MGET %#v outside EXEC, %#v inside", mg, mi)
	}
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			line := s[start:i]
			if len(line) > 0 && line[len(line)-1] == '\r' {
				line = line[:len(line)-1]
			}
			out = append(out, line)
			start = i + 1
		}
	}
	return out
}

// With a 1 MiB cache and 10,000 keys, tails get evicted, but a sample at
// an existing unsealed timestamp still meets BLOCK and TS.GET still has
// the true last sample (design 4.4).
func TestRaceTinyCache(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	mustOK(t, c, "CONFIG", "SET", "nildb.ts-cache-mb", "1")
	const n = 10000
	ctx := context.Background()
	for base := 0; base < n; base += 500 {
		_, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error {
			for i := base; i < base+500; i++ {
				p.Do(ctx, "TS.ADD", fmt.Sprintf("tc%d", i), 1000, i, "LABELS", "set", "tiny")
				p.Do(ctx, "TS.ADD", fmt.Sprintf("tc%d", i), 2000, i+1)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if s := infoField(t, c, "timeseries", "ts_tail_evictions"); s == "0" {
		t.Fatal("a 1 MiB cache over 10,000 keys evicted no tail; the test would not exercise eviction")
	}
	for _, i := range []int{0, 1, 4999, 9998, 9999} {
		k := fmt.Sprintf("tc%d", i)
		mustErr(t, c, errDupBlock, "TS.ADD", k, 2000, 7)
		mustErr(t, c, errDupBlock, "TS.ADD", k, 1000, 7)
		g := mustOK(t, c, "TS.GET", k).([]any)
		if g[0] != int64(2000) || num(t, g[1]) != float64(i+1) {
			t.Fatalf("%s: TS.GET %v, want [2000 %d]", k, g, i+1)
		}
	}
}

// infoField returns one field of an INFO section.
func infoField(t testing.TB, c *goredis.Client, section, field string) string {
	t.Helper()
	s, err := c.Info(context.Background(), section).Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range splitLines(s) {
		if len(line) > len(field) && line[:len(field)] == field && line[len(field)] == ':' {
			return line[len(field)+1:]
		}
	}
	t.Fatalf("INFO %s has no %s:\n%s", section, field, s)
	return ""
}

// TS.DEL in a loop against NIL.TSADMIN SEAL * never lets a deleted sample
// come back: the collection lock fences the markers (design 4.9).
func TestRaceDelAgainstSeal(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	sealer := env.Client(t, 2)
	var stop atomic.Bool
	var seals atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			mustOK(t, sealer, "NIL.TSADMIN", "SEAL", "*")
			seals.Add(1)
		}
	}()
	mustOK(t, c, "TS.CREATE", "d", "DUPLICATE_POLICY", "LAST")
	hour := int64(3600000)
	for round := range int64(60) {
		base := round * 10
		// Samples in two windows, so markers land in each.
		mustOK(t, c, "TS.MADD", "d", base, 1, "d", base+1, 2, "d", hour+base, 3, "d", hour+base+1, 4)
		if n := mustOK(t, c, "TS.DEL", "d", base, base+1); n != int64(2) {
			t.Fatalf("round %d: TS.DEL %v", round, n)
		}
		if n := mustOK(t, c, "TS.DEL", "d", hour+base, hour+base+1); n != int64(2) {
			t.Fatalf("round %d: second TS.DEL %v", round, n)
		}
		if s := mustOK(t, c, "TS.RANGE", "d", "-", "+").([]any); len(s) != 0 {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("round %d: deleted samples visible: %v", round, s)
		}
	}
	stop.Store(true)
	wg.Wait()
	mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
	if s := mustOK(t, c, "TS.RANGE", "d", "-", "+").([]any); len(s) != 0 {
		t.Fatalf("after the last seal: %v", s)
	}
	if seals.Load() == 0 {
		t.Fatal("no seal pass ran")
	}
}
