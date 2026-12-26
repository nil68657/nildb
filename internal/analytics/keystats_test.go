package analytics_test

import (
	"testing"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

// TestKeyStatsTimeSeries: a raw type-6 metadata entry in the scanned
// range counts under TSDB-TYPE. Before the array grew to
// layout.TTimeSeries+1, decoding one indexed past it and the command
// replied ERR internal error.
func TestKeyStatsTimeSeries(t *testing.T) {
	e := spawn(t, nil)
	c := e.Client(t, 3)
	do(t, c, "SET", "s", "v")
	txn := e.Store.Begin()
	txn.Put(store.CFMeta, layout.MetaKey(nil, 2, []byte("ts")), layout.Meta{Type: layout.TTimeSeries, Version: 11}.Encode(nil))
	txn.Put(store.CFMeta, layout.MetaKey(nil, 2, []byte("ts-expired")), layout.Meta{Type: layout.TTimeSeries, ExpireMS: 1, Version: 12}.Encode(nil))
	txn.Put(store.CFMeta, layout.VersionKey(nil, 11), layout.VersionEntry{DB: 2, Key: []byte("ts")}.Encode(nil))
	if err := txn.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]any{{"NIL.KEYSTATS"}, {"NIL.KEYSTATS", "2"}} {
		got := do(t, c, args...)
		if n := field(t, got, "TSDB-TYPE"); n != int64(1) {
			t.Errorf("%v TSDB-TYPE = %v, want 1 (%v)", args, n, got)
		}
	}
	got := do(t, c, "NIL.KEYSTATS")
	for k, want := range map[string]int64{"keys": 2, "string": 1, "hash": 0, "list": 0, "set": 0, "zset": 0} {
		if n := field(t, got, k); n != want {
			t.Errorf("NIL.KEYSTATS %s = %v, want %d (%v)", k, n, want, got)
		}
	}
	if n := field(t, do(t, c, "NIL.KEYSTATS", "0"), "TSDB-TYPE"); n != int64(0) {
		t.Errorf("db 0 TSDB-TYPE = %v, want 0", n)
	}
}
