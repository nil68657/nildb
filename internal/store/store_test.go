package store

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/linxGnu/grocksdb"
	"github.com/nil68657/nildb/internal/layout"
)

func TestOpenCloseTwice(t *testing.T) {
	if testing.Short() {
		t.Skip("opens RocksDB")
	}
	cfg := testConfig(t, nil)
	for round := range 2 {
		s, err := Open(cfg)
		if err != nil {
			t.Fatalf("Open round %d: %v", round, err)
		}
		key := []byte{byte('a' + round)}
		txn := s.Begin()
		txn.Put(CFDoc, key, []byte("v"))
		commit(t, txn)
		wantValue(t, s, CFDefault, layout.LayoutMarkerKey, []byte(layout.LayoutMarker))
		if round == 1 {
			wantValue(t, s, CFDoc, []byte("a"), []byte("v"))
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close round %d: %v", round, err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("second Close round %d: %v", round, err)
		}
		if _, _, err := s.Get(CFDoc, key); err != ErrClosed {
			t.Fatalf("Get after Close: %v, want ErrClosed", err)
		}
	}
}

func TestNineColumnFamilies(t *testing.T) {
	s := openTest(t, nil)
	want := []string{"default", "meta", "sub", "zscore", "doc", "idx", "geo", "col", "ts"}
	if got := s.CFNames(); !slices.Equal(got, want) {
		t.Fatalf("CFNames = %v, want %v", got, want)
	}
	if CFTS != 8 || NumCFs != 9 {
		t.Fatalf("CFTS = %d, NumCFs = %d; want 8 and 9", CFTS, NumCFs)
	}
	if !s.hasCF(CFTS) {
		t.Fatal("a read-write open lacks ts")
	}
	for i, name := range want {
		cf, ok := ParseCF(name)
		if !ok || cf != CF(i) || cf.String() != name {
			t.Errorf("ParseCF(%q) = %v, %v", name, cf, ok)
		}
		txn := s.Begin()
		txn.Put(cf, []byte("k"), []byte(name))
		commit(t, txn)
	}
	for i, name := range want {
		wantValue(t, s, CF(i), []byte("k"), []byte(name))
	}
	if _, ok := ParseCF("nope"); ok {
		t.Error("ParseCF(nope) succeeded")
	}
	t.Run("rocksdb families", func(t *testing.T) {
		rocksOnly(t, "lists the column families with grocksdb")
		if got := rocksFamilyNames(t, s.Config().Dir); !slices.Equal(got, sortedNames(want)) {
			t.Fatalf("ListColumnFamilies = %v, want %v", got, sortedNames(want))
		}
		for i, name := range want {
			if h := s.Handle(CF(i)).(*grocksdb.ColumnFamilyHandle); h.Name() != name {
				t.Errorf("Handle(%s).Name() = %q", CF(i), h.Name())
			}
		}
	})
}

func sortedNames(names []string) []string {
	out := slices.Clone(names)
	slices.Sort(out)
	return out
}

// rocksFamilyNames lists a RocksDB directory's column families, sorted.
func rocksFamilyNames(t *testing.T, dir string) []string {
	t.Helper()
	opts := grocksdb.NewDefaultOptions()
	defer opts.Destroy()
	got, err := grocksdb.ListColumnFamilies(opts, dir)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	return got
}

// eightFamilyRows are what writeEightFamilyDir stores, one per family it
// writes.
var eightFamilyRows = map[CF][2]string{
	CFMeta: {"\x00k", "meta value"},
	CFDoc:  {"\x00\x00\x00\x01id", "row"},
}

// writeEightFamilyDir writes a database as the binaries before CFTS did:
// the eight older families, the layout marker and eightFamilyRows. It also
// checkpoints that store into cp, which then has eight families too.
func writeEightFamilyDir(t *testing.T) (cfg Config, cp string) {
	t.Helper()
	if testing.Short() {
		t.Skip("opens the engine")
	}
	legacyFamilies = true
	defer func() { legacyFamilies = false }()
	cfg = testConfig(t, nil)
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.hasCF(CFTS) {
		t.Fatal("legacyFamilies opened ts")
	}
	txn := s.Begin()
	for cf, kv := range eightFamilyRows {
		txn.Put(cf, []byte(kv[0]), []byte(kv[1]))
	}
	commit(t, txn)
	txn = s.Begin()
	txn.Put(CFTS, []byte("k"), []byte("v"))
	if err := txn.Commit(); err == nil || !strings.Contains(err.Error(), "column family ts does not exist") {
		t.Fatalf("write to ts in an eight-family store: %v", err)
	}
	cp = filepath.Join(t.TempDir(), "cp")
	if err := s.Checkpoint(cp); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if TestEngine() == EngineRocksDB {
		eight := sortedNames(cfNames[:CFTS])
		for _, dir := range []string{cfg.Dir, cp} {
			if got := rocksFamilyNames(t, dir); !slices.Equal(got, eight) {
				t.Fatalf("%s has families %v, want %v", dir, got, eight)
			}
		}
	}
	return cfg, cp
}

func wantEightFamilyRows(t *testing.T, r Reader) {
	t.Helper()
	for cf, kv := range eightFamilyRows {
		wantValue(t, r, cf, []byte(kv[0]), []byte(kv[1]))
	}
}

// TestEightFamilyDirectoryGainsTS opens a directory written before CFTS
// read-write: the open creates ts, the old rows stay, and ts takes writes.
func TestEightFamilyDirectoryGainsTS(t *testing.T) {
	cfg, _ := writeEightFamilyDir(t)
	for round := range 2 {
		s, err := Open(cfg)
		if err != nil {
			t.Fatalf("Open round %d: %v", round, err)
		}
		if !s.hasCF(CFTS) {
			t.Fatalf("Open round %d did not open ts", round)
		}
		wantEightFamilyRows(t, s)
		if round == 0 {
			txn := s.Begin()
			txn.Put(CFTS, layout.TSEpochKey(1), []byte{0, 0, 0, 1})
			commit(t, txn)
		}
		wantValue(t, s, CFTS, layout.TSEpochKey(1), []byte{0, 0, 0, 1})
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if TestEngine() == EngineRocksDB {
		if got, want := rocksFamilyNames(t, cfg.Dir), sortedNames(cfNames[:]); !slices.Equal(got, want) {
			t.Errorf("families after the read-write open = %v, want %v", got, want)
		}
	}
}

// wantEmptyTS checks every read path of r on CFTS finds nothing.
func wantEmptyTS(t *testing.T, r Reader) {
	t.Helper()
	key := layout.TSEpochKey(1)
	wantAbsent(t, r, CFTS, key)
	if ok, err := r.GetPinned(CFTS, key, func([]byte) error {
		t.Error("GetPinned on ts called fn")
		return nil
	}); ok || err != nil {
		t.Errorf("GetPinned on ts = %v, %v", ok, err)
	}
	vals, err := r.MultiGet(CFTS, [][]byte{key, []byte("x")})
	if err != nil || len(vals) != 2 || vals[0] != nil || vals[1] != nil {
		t.Errorf("MultiGet on ts = %q, %v; want two nils", vals, err)
	}
	for _, bounds := range [][2][]byte{{nil, nil}, {[]byte{0}, []byte{0xff}}} {
		it := r.Iter(CFTS, bounds[0], bounds[1], IterOpts{TotalOrderSeek: true})
		it.SeekToFirst()
		first := it.Valid()
		it.SeekToLast()
		last := it.Valid()
		it.Seek(key)
		seek := it.Valid()
		if first || last || seek || it.Err() != nil || it.Key() != nil {
			t.Errorf("iterator over ts [%x, %x): valid %v %v %v, err %v", bounds[0], bounds[1], first, last, seek, it.Err())
		}
		it.Close()
	}
}

// TestReadOnlyWithoutTS opens a directory from before CFTS, and a
// checkpoint of it, read-only: the open creates no family and serves ts as
// empty.
func TestReadOnlyWithoutTS(t *testing.T) {
	cfg, cp := writeEightFamilyDir(t)
	for _, dir := range []string{cp, cfg.Dir} {
		for round := range 2 {
			ro, err := OpenReadOnly(Config{Dir: dir, Engine: cfg.Engine, BlockCacheBytes: 8 << 20, WriteBufferBytes: 16 << 20})
			if err != nil {
				t.Fatalf("OpenReadOnly(%s) round %d: %v", dir, round, err)
			}
			// A second read-only open finds ts still missing: the first
			// created nothing.
			if ro.hasCF(CFTS) {
				t.Fatalf("OpenReadOnly(%s) round %d found ts", dir, round)
			}
			wantEightFamilyRows(t, ro)
			wantEmptyTS(t, ro)
			lease, err := ro.Lease("readonly", 0)
			if err != nil {
				t.Fatal(err)
			}
			wantEmptyTS(t, ro.At(lease))
			ro.Release(lease)
			if v, ok := ro.Property(CFTS, "rocksdb.estimate-num-keys"); ok {
				t.Errorf("Property on ts = %q, want none", v)
			}
			if n, ok := ro.IntProperty(CFTS, "rocksdb.estimate-num-keys"); ok {
				t.Errorf("IntProperty on ts = %d, want none", n)
			}
			if sizes, err := ro.ApproxSizes(CFTS, [][2][]byte{{{0}, {0xff}}}); err != nil || len(sizes) != 1 || sizes[0] != 0 {
				t.Errorf("ApproxSizes on ts = %v, %v", sizes, err)
			}

			txn := ro.Begin()
			wantEmptyTS(t, txn)
			txn.Put(CFTS, []byte("k"), []byte("v"))
			if err := txn.Commit(); err == nil {
				t.Error("a write to ts on a read-only store succeeded")
			}
			// EXEC's transaction reads its own writes, ts included, and
			// cannot commit them.
			itx := ro.BeginIndexed()
			itx.Put(CFTS, []byte("k"), []byte("v"))
			wantValue(t, itx, CFTS, []byte("k"), []byte("v"))
			wantAbsent(t, itx, CFTS, []byte("other"))
			if err := itx.Commit(); err == nil {
				t.Error("an indexed write to ts on a read-only store succeeded")
			}
			if err := ro.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if TestEngine() == EngineRocksDB {
			if got, want := rocksFamilyNames(t, dir), sortedNames(cfNames[:CFTS]); !slices.Equal(got, want) {
				t.Errorf("%s gained a family under read-only opens: %v", dir, got)
			}
		}
	}
}

// TestReadOnlyWithTS opens a checkpoint of a nine-family store read-only.
func TestReadOnlyWithTS(t *testing.T) {
	s := openTest(t, nil)
	txn := s.Begin()
	txn.Put(CFTS, layout.TSEpochKey(7), []byte{0, 0, 0, 3})
	txn.Put(CFDoc, []byte("\x00\x00\x00\x07id"), []byte("row"))
	commit(t, txn)
	cp := filepath.Join(t.TempDir(), "cp")
	if err := s.Checkpoint(cp); err != nil {
		t.Fatal(err)
	}
	ro, err := OpenReadOnly(Config{Dir: cp, Engine: s.Engine(), BlockCacheBytes: 8 << 20, WriteBufferBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if !ro.hasCF(CFTS) {
		t.Fatal("read-only open of a nine-family checkpoint lacks ts")
	}
	wantValue(t, ro, CFTS, layout.TSEpochKey(7), []byte{0, 0, 0, 3})
	wantValue(t, ro, CFDoc, []byte("\x00\x00\x00\x07id"), []byte("row"))
	it := ro.Iter(CFTS, nil, nil, IterOpts{})
	defer it.Close()
	it.SeekToFirst()
	if got := collect(t, it, true); len(got) != 1 || got[0] != string(layout.TSEpochKey(7)) {
		t.Errorf("ts in the checkpoint holds %q", got)
	}
}

// TestReadOnlyNeedsOlderFamilies refuses a read-only open of a RocksDB
// directory that lacks one of the eight families before ts.
func TestReadOnlyNeedsOlderFamilies(t *testing.T) {
	rocksOnly(t, "writes the directory with grocksdb")
	if testing.Short() {
		t.Skip("opens RocksDB")
	}
	dir := t.TempDir()
	opts := grocksdb.NewDefaultOptions()
	opts.SetCreateIfMissing(true)
	db, err := grocksdb.OpenDb(opts, dir)
	if err != nil {
		t.Fatal(err)
	}
	wo := grocksdb.NewDefaultWriteOptions()
	if err := db.Put(wo, layout.LayoutMarkerKey, []byte(layout.LayoutMarker)); err != nil {
		t.Fatal(err)
	}
	wo.Destroy()
	db.Close()
	opts.Destroy()
	_, err = OpenReadOnly(Config{Dir: dir, BlockCacheBytes: 8 << 20})
	if err == nil || !strings.Contains(err.Error(), `has no column family "meta"; a read-only open may miss only ts`) {
		t.Fatalf("OpenReadOnly of a one-family directory: %v", err)
	}
}

func TestEngineMarker(t *testing.T) {
	if testing.Short() {
		t.Skip("opens the engine")
	}
	engine := TestEngine()
	cfg := testConfig(t, nil)
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s.Engine() != engine || s.EngineVersion() == "" {
		t.Fatalf("Engine() = %q, EngineVersion() = %q", s.Engine(), s.EngineVersion())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(cfg.Dir, "ENGINE")); err != nil || string(b) != engine+"\n" {
		t.Fatalf("ENGINE file = %q, %v; want %q", b, err, engine+"\n")
	}

	// A directory another engine's marker names opens with that one only.
	other := EngineLSM
	if engine == EngineLSM {
		other = EngineBTree
	}
	foreign := testConfig(t, nil)
	if err := os.WriteFile(filepath.Join(foreign.Dir, "ENGINE"), []byte(other+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, open := range []func(Config) (*Store, error){Open, OpenReadOnly} {
		if _, err := open(foreign); err == nil || !strings.Contains(err.Error(), "open it with --engine "+other) {
			t.Fatalf("open of a %s directory with engine %s: %v", other, engine, err)
		}
	}
	// A directory with files and no marker is a RocksDB directory from
	// before the marker existed.
	if engine != EngineRocksDB {
		legacy := testConfig(t, nil)
		if err := os.WriteFile(filepath.Join(legacy.Dir, "CURRENT"), []byte("MANIFEST-000005\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(legacy); err == nil || !strings.Contains(err.Error(), "open it with --engine rocksdb") {
			t.Fatalf("open of an unmarked directory with %s: %v", engine, err)
		}
	}
	if _, err := Open(Config{Dir: t.TempDir(), Engine: "leveldb"}); err == nil || !strings.Contains(err.Error(), "want rocksdb, lsm, btree or pgheap") {
		t.Fatalf("Open with an unknown engine: %v", err)
	}
}

func TestLayoutMarkerChecks(t *testing.T) {
	if testing.Short() {
		t.Skip("opens RocksDB")
	}
	t.Run("wrong marker", func(t *testing.T) {
		cfg := testConfig(t, nil)
		s, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		txn := s.Begin()
		txn.Put(CFDefault, layout.LayoutMarkerKey, []byte("nildb-layout-0"))
		commit(t, txn)
		s.Close()
		if _, err := Open(cfg); err == nil || !strings.Contains(err.Error(), "layout marker") {
			t.Fatalf("Open with a wrong marker: %v", err)
		}
	})
	t.Run("foreign data", func(t *testing.T) {
		rocksOnly(t, "writes the foreign database with grocksdb")
		cfg := testConfig(t, nil)
		opts := grocksdb.NewDefaultOptions()
		opts.SetCreateIfMissing(true)
		db, err := grocksdb.OpenDb(opts, cfg.Dir)
		if err != nil {
			t.Fatal(err)
		}
		wo := grocksdb.NewDefaultWriteOptions()
		if err := db.Put(wo, []byte("x"), []byte("y")); err != nil {
			t.Fatal(err)
		}
		db.Close()
		if _, err := Open(cfg); err == nil || !strings.Contains(err.Error(), "no layout marker") {
			t.Fatalf("Open of a foreign database: %v", err)
		}
	})
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	c, err := Config{Dir: "x"}.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	if c.BlockCacheBytes != 512<<20 || c.AnalyticsCacheBytes != 64<<20 || c.WriteBufferBytes != 256<<20 ||
		c.BgIOBytesPerSec != 200<<20 || c.Fsync != FsyncEverySec || c.MaxSnapshots != 32 ||
		c.LeaseTTL != 60*time.Second || c.LeaseMax != 600*time.Second || c.Clock == nil {
		t.Fatalf("defaults = %+v", c)
	}
	for _, bad := range []Config{
		{},
		{Dir: "x", Fsync: "sometimes"},
		{Dir: "x", BlockCacheBytes: -1},
		{Dir: "x", MaxSnapshots: -1},
	} {
		if _, err := bad.withDefaults(); err == nil {
			t.Errorf("withDefaults(%+v) accepted", bad)
		}
	}
}

func TestFsyncPolicy(t *testing.T) {
	for _, tc := range []struct {
		fsync string
		sync  bool
	}{{FsyncAlways, true}, {FsyncEverySec, false}, {FsyncNo, false}} {
		s := openTest(t, func(c *Config) { c.Fsync = tc.fsync })
		if got := s.WriteOpts(); got != tc.sync {
			t.Errorf("Fsync %q: WriteOpts() = %v, want %v", tc.fsync, got, tc.sync)
		}
		txn := s.Begin()
		txn.Put(CFMeta, []byte("\x00k"), []byte("v"))
		commit(t, txn)
		if err := s.FlushWAL(true); err != nil {
			t.Errorf("Fsync %q: FlushWAL: %v", tc.fsync, err)
		}
	}
}

func TestVersionSeedPersists(t *testing.T) {
	if testing.Short() {
		t.Skip("opens RocksDB")
	}
	cfg := testConfig(t, nil)
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	for range 5 {
		last = s.VersionGen().Next(time.Now())
	}
	// A version-map entry above anything issued also raises the seed.
	mapped := last + 1000
	txn := s.Begin()
	txn.Put(CFMeta, layout.VersionKey(nil, mapped), layout.VersionEntry{Key: []byte("k")}.Encode(nil))
	commit(t, txn)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	v, ok := mustGet(t, s, CFDefault, layout.SeqKey(layout.SeqVersion))
	if !ok || binary.BigEndian.Uint64(v) != last {
		t.Fatalf("s/version = %x, %v; want %d", v, ok, last)
	}
	if got := s.VersionGen().Last(); got != mapped {
		t.Fatalf("seed after reopen = %d, want the version-map maximum %d", got, mapped)
	}
	// A clock far in the past still yields versions above every old one.
	if n := s.VersionGen().Next(time.Unix(0, 0)); n <= mapped {
		t.Fatalf("Next after reopen = %d, want > %d", n, mapped)
	}
}

func TestVersion(t *testing.T) {
	major, minor, patch := Version()
	if major < 9 || minor < 0 || patch < 0 {
		t.Fatalf("Version() = %d.%d.%d", major, minor, patch)
	}
	t.Logf("RocksDB headers %d.%d.%d", major, minor, patch)
}
