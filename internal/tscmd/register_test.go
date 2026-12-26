package tscmd

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/redis"
	"github.com/nil68657/nildb/internal/testutil"
	"github.com/nil68657/nildb/internal/tsstore"
	goredis "github.com/redis/go-redis/v9"
)

// tsEnv is a server with the Redis commands (with the key hook) and the
// TS.* commands registered over one tsstore.
type tsEnv struct {
	*testutil.Env
	ts  *tsstore.Store
	cat *catalog.Catalog
}

// spawn starts a server for the test. mutate may change the configuration.
func spawn(t testing.TB, mutate func(*config.Config)) *tsEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("opens a store engine")
	}
	te := &tsEnv{}
	env := testutil.Spawn(t, func(c *config.Config) {
		c.WriteBufferMB = 160
		if mutate != nil {
			mutate(c)
		}
	}, func(r *command.Registry, e *testutil.Env) error {
		cat, err := catalog.Open(e.Store)
		if err != nil {
			return err
		}
		ts, err := tsstore.Open(e.Store, cat, e.Cfg)
		if err != nil {
			return err
		}
		te.ts, te.cat = ts, cat
		if err := redis.Register(r, redis.WithKeyHook(KeyHook(ts))); err != nil {
			return err
		}
		return Register(r, e.Server, e.Cfg, ts)
	})
	te.Env = env
	// Cleanups run last first: tsstore closes before Spawn's Stop closes
	// the store.
	t.Cleanup(func() { te.ts.Close() })
	return te
}

// do runs one command and fails the test on a transport error. An error
// reply comes back as a goredis.Error value.
func do(t testing.TB, c *goredis.Client, args ...any) any {
	t.Helper()
	v, err := c.Do(context.Background(), args...).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		var re goredis.Error
		if errors.As(err, &re) {
			return re
		}
		t.Fatalf("%v: %v", args, err)
	}
	return v
}

// mustOK runs a command that must not reply an error.
func mustOK(t testing.TB, c *goredis.Client, args ...any) any {
	t.Helper()
	v := do(t, c, args...)
	if e, ok := v.(goredis.Error); ok {
		t.Fatalf("%v: %v", args, e)
	}
	return v
}

// mustErr runs a command that must reply exactly the error text want.
func mustErr(t testing.TB, c *goredis.Client, want string, args ...any) {
	t.Helper()
	v := do(t, c, args...)
	e, ok := v.(goredis.Error)
	if !ok {
		t.Fatalf("%v: replied %#v, want error %q", args, v, want)
	}
	if e.Error() != want {
		t.Fatalf("%v: error %q, want %q", args, e.Error(), want)
	}
}

// num reads a sample value as go-redis returns it: a string in RESP2, a
// float64 in RESP3.
func num(t testing.TB, v any) float64 {
	t.Helper()
	switch x := v.(type) {
	case string:
		f, err := strconv.ParseFloat(x, 64)
		if err != nil {
			if strings.EqualFold(x, "nan") {
				return math.NaN()
			}
			t.Fatalf("value %q: %v", x, err)
		}
		return f
	case float64:
		return x
	case int64:
		return float64(x)
	}
	t.Fatalf("value %#v is not a number", v)
	return 0
}

// samples turns a TS.RANGE reply into [ts, v] pairs of int64 and float64.
func samples(t testing.TB, v any) [][2]float64 {
	t.Helper()
	arr, ok := v.([]any)
	if !ok {
		t.Fatalf("range reply %#v", v)
	}
	out := make([][2]float64, len(arr))
	for i, s := range arr {
		p := s.([]any)
		out[i] = [2]float64{float64(p[0].(int64)), num(t, p[1])}
	}
	return out
}

// eqSamples compares sample lists, NaN equal to NaN.
func eqSamples(a, b [][2]float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i][0] != b[i][0] || !(a[i][1] == b[i][1] || math.IsNaN(a[i][1]) && math.IsNaN(b[i][1])) {
			return false
		}
	}
	return true
}

// dbClient returns a RESP2 client of database db.
func dbClient(t testing.TB, env *tsEnv, db int) *goredis.Client {
	c := goredis.NewClient(&goredis.Options{Addr: env.Addr, DB: db, Protocol: 2, MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// both runs fn once per protocol.
func both(t *testing.T, env *tsEnv, fn func(t *testing.T, c *goredis.Client, proto int)) {
	for _, proto := range []int{2, 3} {
		t.Run(fmt.Sprintf("resp%d", proto), func(t *testing.T) {
			c := env.Client(t, proto)
			mustOK(t, c, "FLUSHALL")
			fn(t, c, proto)
		})
	}
}

func TestRegisterCommands(t *testing.T) {
	r := command.NewRegistry()
	if err := Register(r, r, nil, nil); err != nil {
		t.Fatal(err)
	}
	want := []string{"ts.create", "ts.alter", "ts.add", "ts.madd", "ts.incrby", "ts.decrby", "ts.del",
		"ts.createrule", "ts.deleterule", "ts.get", "ts.mget", "ts.range", "ts.revrange", "ts.mrange",
		"ts.mrevrange", "ts.info", "ts.queryindex", "ts.querylabels", "nil.tsadmin"}
	var got []string
	for _, s := range r.Specs() {
		got = append(got, s.Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("commands %v\nwant %v", got, want)
	}
	for _, s := range r.Specs() {
		switch {
		case s.Name == "nil.tsadmin":
			if s.Flags&command.Admin == 0 || s.Flags&command.NoMulti == 0 || len(s.Subs()) != 4 {
				t.Errorf("nil.tsadmin flags %b, %d subcommands", s.Flags, len(s.Subs()))
			}
		case s.Group != "timeseries" || s.Since != "1.1.0":
			t.Errorf("%s: group %q since %q", s.Name, s.Group, s.Since)
		}
		write := s.Flags&command.Write != 0
		read := s.Flags&command.ReadOnly != 0
		if s.Name != "nil.tsadmin" && write == read {
			t.Errorf("%s: write %v readonly %v", s.Name, write, read)
		}
		if write && s.Keys == nil {
			t.Errorf("%s writes but takes no locks", s.Name)
		}
	}
	madd, _ := r.LookupFullName("ts.madd")
	if madd.FirstKey != 1 || madd.LastKey != -1 || madd.KeyStep != 3 {
		t.Errorf("ts.madd key spec %d %d %d, want 1 -1 3", madd.FirstKey, madd.LastKey, madd.KeyStep)
	}
	for _, name := range []string{"ts.mget", "ts.mrange", "ts.mrevrange", "ts.queryindex", "ts.querylabels"} {
		if s, _ := r.LookupFullName(name); s.FirstKey != 0 {
			t.Errorf("%s names a key at %d; filter commands name none", name, s.FirstKey)
		}
	}
	// A second Register into the same registry reports the duplicate.
	if err := Register(r, r, nil, nil); err == nil {
		t.Fatal("second Register: no error")
	}
}

func TestSmoke(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "k", "LABELS", "a", "1")
		if v := mustOK(t, c, "TS.ADD", "k", 10, 1.5); v != int64(10) {
			t.Fatalf("TS.ADD replied %v", v)
		}
		mustOK(t, c, "TS.ADD", "k", 20, 2.5)
		got := samples(t, mustOK(t, c, "TS.RANGE", "k", "-", "+"))
		if !eqSamples(got, [][2]float64{{10, 1.5}, {20, 2.5}}) {
			t.Fatalf("TS.RANGE %v", got)
		}
		g := mustOK(t, c, "TS.GET", "k").([]any)
		if g[0] != int64(20) || num(t, g[1]) != 2.5 {
			t.Fatalf("TS.GET %v", g)
		}
	})
}
