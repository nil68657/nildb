// Package store is NilDB's storage layer and the only package that imports
// grocksdb or internal/nilengine. It opens one engine with nine column
// families: RocksDB with the options of architecture.md section 2 and
// aliasing-and-timeseries.md decision A29, or,
// built with -tags nilengine, one of the Rust engines (lsm, btree,
// pgheap). On top of the engine it provides transactions over plain and
// indexed write batches, live and snapshot readers, bounded iterators,
// counted snapshot leases, the lock manager, the three compaction filters
// on RocksDB and the sweeper that replaces them elsewhere, the
// nildb.i64add merge operator, range drops and the admin calls behind
// ROCKS.*.
//
// Lifetime rule: Close must run after every Reader call, Iterator and Txn
// of the store has finished. Calls made after Close return ErrClosed, but a
// call racing with Close is not protected. CancelReads, which may race with
// anything, makes the reads still running end early so that Close can run.
package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nil68657/nildb/internal/layout"
)

// CF names a column family.
type CF uint8

// The nine column families, in the order Open opens them.
const (
	CFDefault CF = iota // catalog, layout marker
	CFMeta              // Redis metadata, string payloads, version map
	CFSub               // hash fields, set members, list elements, zset member->score
	CFZScore            // zset score index, Redis GEO
	CFDoc               // BSON rows
	CFIdx               // secondary indexes (btree, unique, TTL)
	CFGeo               // 2dsphere cells
	CFCol               // columnar projections; opened with its options, unused in v1
	CFTS                // time series: chunks, head rows, entities, labels (layout/ts.go)
)

// NumCFs is the number of column families.
const NumCFs = 9

var cfNames = [NumCFs]string{"default", "meta", "sub", "zscore", "doc", "idx", "geo", "col", "ts"}

// legacyFamilies makes a read-write Open pass the engine only the eight
// families before CFTS, as binaries before time series did. Tests in this
// package set it to write the directories those binaries left behind.
var legacyFamilies bool

// openNames returns the family names a read-write open passes the engine.
func openNames() []string {
	if legacyFamilies {
		return cfNames[:CFTS]
	}
	return cfNames[:]
}

// errMissingCF is the error of a write to a family the open did not find.
// Only a read-only open (or a test with legacyFamilies) lacks a family,
// and only CFTS may be missing.
func errMissingCF(cf CF) error {
	return fmt.Errorf("store: column family %s does not exist in this directory (opened read-only)", cf)
}

// String returns the RocksDB name of the column family.
func (cf CF) String() string {
	if int(cf) < NumCFs {
		return cfNames[cf]
	}
	return fmt.Sprintf("CF(%d)", uint8(cf))
}

// ParseCF returns the column family with the given RocksDB name.
func ParseCF(name string) (CF, bool) {
	for i, n := range cfNames {
		if n == name {
			return CF(i), true
		}
	}
	return 0, false
}

func checkCF(cf CF) {
	if int(cf) >= NumCFs {
		panic(fmt.Sprintf("store: unknown column family %d", cf))
	}
}

// Type is the Redis type of a metadata entry.
type Type = layout.Type

// Fsync policies for Config.Fsync.
const (
	FsyncAlways   = "always"   // every commit syncs the WAL
	FsyncEverySec = "everysec" // the caller runs FlushWAL(true) once a second
	FsyncNo       = "no"       // the WAL is written to the OS and never synced by NilDB
)

// Defaults applied by Open to zero Config fields.
const (
	DefaultBlockCacheBytes     = 512 << 20
	DefaultAnalyticsCacheBytes = 64 << 20
	DefaultWriteBufferBytes    = 256 << 20
	DefaultBgIOBytesPerSec     = 200 << 20
	DefaultMaxSnapshots        = 32
	DefaultLeaseTTL            = 60 * time.Second
	DefaultLeaseMax            = 600 * time.Second
)

// Config configures Open. Zero numeric fields take the defaults above, an
// empty Engine means EngineRocksDB, an empty Fsync means FsyncEverySec,
// an empty RateLimiterMode means "all-io" and a nil Clock means time.Now.
//
// The Rust engines have one cache and one memtable budget: BlockCacheBytes
// sizes the block cache, page cache or buffer pool, WriteBufferBytes the
// LSM's memtable. AnalyticsCacheBytes, BgIOBytesPerSec, RateLimiterMode,
// RateLimiterNoAutoTune and Statistics apply to RocksDB only, and Open
// refuses ManualWALFlush on the Rust engines.
type Config struct {
	Dir                 string
	Engine              string        // "rocksdb" | "lsm" | "btree" | "pgheap"
	BlockCacheBytes     int64         // main HyperClockCache, default 512 MiB
	AnalyticsCacheBytes int64         // col cache, default 64 MiB
	WriteBufferBytes    int64         // WriteBufferManager cap, default 256 MiB
	BgIOBytesPerSec     int64         // rate limiter, default 200 MiB/s
	Fsync               string        // "always" | "everysec" | "no"
	MaxSnapshots        int           // leases + cursors, default 32
	LeaseTTL, LeaseMax  time.Duration // 60 s, 600 s
	Statistics          bool          // --rocks-stats
	Clock               func() time.Time

	// RateLimiterMode is the I/O the rate limiter counts: "all-io" (the
	// default), "writes-only" or "reads-only".
	RateLimiterMode string
	// RateLimiterNoAutoTune keeps the limiter at BgIOBytesPerSec. The zero
	// value keeps RocksDB's auto-tuning between 1/20 of it and all of it.
	RateLimiterNoAutoTune bool
	// ManualWALFlush sets RocksDB's manual_wal_flush: commits leave the WAL
	// in a memory buffer until FlushWAL, which the caller runs once a
	// second. A process crash can lose about a second of acknowledged
	// writes. Open refuses it with Fsync "always" and on the Rust engines.
	ManualWALFlush bool
}

// Rate limiter modes for Config.RateLimiterMode.
const (
	rateLimiterAllIO      = "all-io"
	rateLimiterWritesOnly = "writes-only"
	rateLimiterReadsOnly  = "reads-only"
)

func (c Config) withDefaults() (Config, error) {
	if c.Dir == "" {
		return c, errors.New("store: Config.Dir is empty")
	}
	if c.Engine == "" {
		c.Engine = EngineRocksDB
	}
	if err := checkEngine(c.Engine); err != nil {
		return c, err
	}
	def := func(v *int64, d int64, name string) error {
		switch {
		case *v == 0:
			*v = d
		case *v < 0:
			return fmt.Errorf("store: Config.%s is negative", name)
		}
		return nil
	}
	for _, f := range []struct {
		v    *int64
		d    int64
		name string
	}{
		{&c.BlockCacheBytes, DefaultBlockCacheBytes, "BlockCacheBytes"},
		{&c.AnalyticsCacheBytes, DefaultAnalyticsCacheBytes, "AnalyticsCacheBytes"},
		{&c.WriteBufferBytes, DefaultWriteBufferBytes, "WriteBufferBytes"},
		{&c.BgIOBytesPerSec, DefaultBgIOBytesPerSec, "BgIOBytesPerSec"},
	} {
		if err := def(f.v, f.d, f.name); err != nil {
			return c, err
		}
	}
	switch c.Fsync {
	case "":
		c.Fsync = FsyncEverySec
	case FsyncAlways, FsyncEverySec, FsyncNo:
	default:
		return c, fmt.Errorf("store: Config.Fsync %q: want always, everysec or no", c.Fsync)
	}
	switch c.RateLimiterMode {
	case "":
		c.RateLimiterMode = rateLimiterAllIO
	case rateLimiterAllIO, rateLimiterWritesOnly, rateLimiterReadsOnly:
	default:
		return c, fmt.Errorf("store: Config.RateLimiterMode %q: want all-io, writes-only or reads-only", c.RateLimiterMode)
	}
	if c.ManualWALFlush {
		switch {
		case c.Engine != EngineRocksDB:
			return c, fmt.Errorf("store: Config.ManualWALFlush is RocksDB's manual_wal_flush; engine %s has none", c.Engine)
		case c.Fsync == FsyncAlways:
			return c, errors.New("store: Config.ManualWALFlush needs Fsync everysec or no; with always every commit syncs the WAL anyway")
		}
	}
	switch {
	case c.MaxSnapshots == 0:
		c.MaxSnapshots = DefaultMaxSnapshots
	case c.MaxSnapshots < 0:
		return c, errors.New("store: Config.MaxSnapshots is negative")
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.LeaseMax <= 0 {
		c.LeaseMax = DefaultLeaseMax
	}
	if c.LeaseTTL > c.LeaseMax {
		c.LeaseTTL = c.LeaseMax
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	return c, nil
}

// Errors returned by the store.
var (
	ErrRangeInIndexedTxn = errors.New("store: DeleteRange is not supported inside an indexed transaction")
	ErrTooManySnapshots  = errors.New("store: too many open snapshots")
	ErrLeaseExpired      = errors.New("store: snapshot lease expired")
	ErrClosed            = errors.New("store: closed")
	// ErrShutdown is the error of every read after CancelReads.
	ErrShutdown = errors.New("store: reads canceled for shutdown")
)

// janitorInterval is how often the janitor releases expired leases. Tests
// in this package shorten it before Open.
var janitorInterval = time.Second

// Store is an open NilDB database.
type Store struct {
	cfg      Config
	readOnly bool
	kv       kv

	live atomic.Pointer[liveSetBox] // the LiveSet idFilter and the sweeper read

	vgen  *layout.VersionGen
	vseed uint64 // version seed read at Open

	level atomic.Int32 // the highest layout.LayoutLevel the store has read

	locks   lockManager
	snaps   snapRegistry
	compact compactor
	sweep   sweeper

	closeMu  sync.Mutex
	closed   atomic.Bool
	canceled atomic.Bool // set by CancelReads and never cleared; iterators hold a pointer
	stop     chan struct{}
	janitor  sync.WaitGroup
}

// Open opens (creating if needed) the database in cfg.Dir with all nine
// column families. A new database gets layout.LayoutMarker; an existing
// one must carry it, layout.LayoutMarker2 or layout.LayoutMarker3, and
// Open refuses a non-empty database without a marker. The directory must
// belong to cfg.Engine (see engineFile).
//
// A directory written before time series has eight families; Open creates
// CFTS in it. From then on a RocksDB binary without CFTS refuses the
// directory ("Column families not opened: ts"), whatever its layout
// marker says.
func Open(cfg Config) (*Store, error) { return open(cfg, false) }

// OpenReadOnly opens an existing database, typically a checkpoint, without
// write access. Writes fail (RocksDB's "not supported in read only mode"
// error, or "store: opened read-only"), no RocksDB compaction runs, and
// Close persists nothing. The Rust engines open the directory with their
// normal open, which may replay a log or write an end-of-recovery
// checkpoint into it; the store refuses writes on top.
//
// OpenReadOnly opens the families the directory has and creates none. A
// directory from before time series has no CFTS; the store then serves
// CFTS as empty: Get reports not found, MultiGet returns nils, iterators
// hold no entry, properties are absent and sizes are 0.
func OpenReadOnly(cfg Config) (*Store, error) { return open(cfg, true) }

func open(cfg Config, readOnly bool) (*Store, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if err := engineAvailable(cfg.Engine); err != nil {
		return nil, err
	}
	if err := checkEngineMarker(cfg.Dir, cfg.Engine, readOnly); err != nil {
		return nil, err
	}
	s := &Store{cfg: cfg, readOnly: readOnly, stop: make(chan struct{})}
	s.kv, err = openKV(cfg, readOnly, s)
	if err != nil {
		return nil, err
	}
	if err := s.checkLayout(); err != nil {
		_ = s.kv.close()
		return nil, err
	}
	seed, err := s.loadVersionSeed()
	if err != nil {
		_ = s.kv.close()
		return nil, err
	}
	s.vseed = seed
	s.vgen = layout.NewVersionGen(seed)
	s.snaps.init()
	s.compact.init(s.runCompact)
	s.kv.bind(s)

	s.janitor.Add(1)
	go s.runJanitor(janitorInterval)
	if s.kv.sweeps() && !readOnly {
		s.janitor.Add(1)
		go s.runSweeper()
	}
	return s, nil
}

// checkLayout verifies the layout marker, accepting every marker
// layout.LayoutLevel knows, and writes LayoutMarker into an empty
// database.
func (s *Store) checkLayout() error {
	v, ok, err := s.Get(CFDefault, layout.LayoutMarkerKey)
	if err != nil {
		return fmt.Errorf("store: read layout marker: %w", err)
	}
	if ok {
		n := layout.LayoutLevel(string(v))
		if n == 0 {
			return fmt.Errorf("store: %s has layout marker %q, want %q, %q or %q", s.cfg.Dir, v,
				layout.LayoutMarker, layout.LayoutMarker2, layout.LayoutMarker3)
		}
		s.level.Store(int32(n))
		return nil
	}
	if s.readOnly {
		return fmt.Errorf("store: %s has no layout marker %q", s.cfg.Dir, layout.LayoutMarker)
	}
	for cf := range CF(NumCFs) {
		it := s.Iter(cf, nil, nil, IterOpts{TotalOrderSeek: true})
		it.SeekToFirst()
		nonEmpty, err := it.Valid(), it.Err()
		it.Close()
		if err != nil {
			return fmt.Errorf("store: scan %s: %w", cf, err)
		}
		if nonEmpty {
			return fmt.Errorf("store: %s holds data in %s but no layout marker %q; refusing to open", s.cfg.Dir, cf, layout.LayoutMarker)
		}
	}
	if err := s.putSynced(CFDefault, layout.LayoutMarkerKey, []byte(layout.LayoutMarker)); err != nil {
		return fmt.Errorf("store: write layout marker: %w", err)
	}
	s.level.Store(1)
	return nil
}

// LayoutLevel returns the level of the store's layout marker, 1 to
// layout.MaxLayoutLevel. Other packages raise the marker in ordinary
// batches (the catalog for time series and aliases, tsstore's seal), so
// below the highest level each call reads the marker key. The store keeps
// the highest level it has read, because nothing lowers the marker: a
// failed read, a missing key or a value LayoutLevel does not know reports
// that level.
//
// The marker read ignores CancelReads. Callers write a marker when the
// level is below one they need, so a level that stopped rising because
// reads were canceled could make the catalog write nildb-layout-2 over a
// stored nildb-layout-3.
func (s *Store) LayoutLevel() int {
	cur := s.level.Load()
	if cur >= layout.MaxLayoutLevel || s.closed.Load() {
		return int(cur)
	}
	v, ok, err := s.kv.get(nil, CFDefault, layout.LayoutMarkerKey)
	if err != nil || !ok {
		return int(cur)
	}
	n := int32(layout.LayoutLevel(string(v)))
	for n > cur {
		if s.level.CompareAndSwap(cur, n) {
			return int(n)
		}
		cur = s.level.Load()
	}
	return int(cur)
}

// LayoutMarker returns the marker of LayoutLevel: layout.LayoutMarker,
// layout.LayoutMarker2 or layout.LayoutMarker3.
func (s *Store) LayoutMarker() string { return layout.LayoutMarkerOf(s.LayoutLevel()) }

// putSynced writes one key and syncs, whatever Config.Fsync says: the
// store's own records (the layout marker, the version seed) must survive.
func (s *Store) putSynced(cf CF, key, val []byte) error {
	b := s.kv.newBatch()
	defer b.destroy()
	b.put(cf, key, val)
	return s.kv.write(b, true)
}

// loadVersionSeed returns the highest collection version known to the
// database: the larger of the saved s/version value and the last key of
// the version map. The generator starts above it.
func (s *Store) loadVersionSeed() (uint64, error) {
	var seed uint64
	v, ok, err := s.Get(CFDefault, layout.SeqKey(layout.SeqVersion))
	if err != nil {
		return 0, fmt.Errorf("store: read version seed: %w", err)
	}
	if ok {
		if len(v) != 8 {
			return 0, fmt.Errorf("store: %w: s/version of %d bytes", layout.ErrCorrupt, len(v))
		}
		seed = binary.BigEndian.Uint64(v)
	}
	it := s.Iter(CFMeta, []byte{layout.VersionMapPrefix}, []byte{layout.VersionMapPrefix + 1}, IterOpts{})
	defer it.Close()
	it.SeekToLast()
	if it.Valid() {
		if ver, ok := layout.SplitVersionKey(it.Key()); ok && ver > seed {
			seed = ver
		}
	}
	if err := it.Err(); err != nil {
		return 0, fmt.Errorf("store: scan version map: %w", err)
	}
	return seed, nil
}

// saveVersion writes the generator's last version to s/version.
func (s *Store) saveVersion() error {
	last := s.vgen.Last()
	if last == s.vseed {
		return nil
	}
	val := binary.BigEndian.AppendUint64(nil, last)
	if err := s.putSynced(CFDefault, layout.SeqKey(layout.SeqVersion), val); err != nil {
		return fmt.Errorf("store: save version seed: %w", err)
	}
	return nil
}

// Close stops the janitor and the sweeper, cancels pending scheduled
// compactions, saves the version generator, releases every snapshot and
// closes the database. A second Close returns nil.
func (s *Store) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed.Load() {
		return nil
	}
	s.closed.Store(true)
	close(s.stop)
	s.janitor.Wait()
	s.kv.stopBackground()
	s.compact.close()
	var err error
	if !s.readOnly {
		err = s.saveVersion()
	}
	s.releaseAll()
	if cerr := s.kv.close(); err == nil {
		err = cerr
	}
	return err
}

// CancelReads stops the store's reads so that a shutdown does not wait for
// long ones. It cannot be undone, a second call does nothing, and it may
// run concurrently with every other call, Close included. From the call
// on:
//
//   - Get, GetPinned and MultiGet return ErrShutdown, on the live store,
//     on At(snap) and on the transactions of Begin and BeginIndexed;
//   - Iter returns an iterator that holds no entry and whose Err is
//     ErrShutdown;
//   - an open iterator reads the flag on its first move and on every
//     64th move after it, so it turns invalid within 64 moves, and its Err
//     is ErrShutdown from then on, also after Close.
//
// Commits still run, so a writer that holds locks finishes or fails and
// releases them. The lifetime rule holds as before: Close must run after
// the canceled reads have returned. Three reads still answer: LayoutLevel
// reads the marker; an overlay transaction (BeginIndexed on the Rust
// engines) answers the keys it wrote from memory; and on RocksDB, Get and
// MultiGet of a BeginIndexed transaction that has written go through its
// write batch, which the flag does not reach.
func (s *Store) CancelReads() { s.canceled.Store(true) }

// Clock returns the store's clock (Config.Clock or time.Now).
func (s *Store) Clock() func() time.Time { return s.cfg.Clock }

// VersionGen returns the collection version generator. Open seeds it above
// every version the database holds (the saved s/version value and the
// version map); Close saves its last version to s/version.
func (s *Store) VersionGen() *layout.VersionGen { return s.vgen }

// WriteOpts reports whether commits sync the WAL (Fsync "always").
func (s *Store) WriteOpts() (sync bool) { return s.syncCommits() }

// Config returns the configuration Open used, defaults applied.
func (s *Store) Config() Config { return s.cfg }

// ReadOnly reports whether the store was opened with OpenReadOnly.
func (s *Store) ReadOnly() bool { return s.readOnly }

// Engine returns the name of the engine the store runs on: "rocksdb",
// "lsm", "btree" or "pgheap".
func (s *Store) Engine() string { return s.cfg.Engine }

// EngineVersion returns the version of the engine library: RocksDB's
// "11.8.1" from <rocksdb/version.h>, or nil_version() of the Rust engines.
func (s *Store) EngineVersion() string { return s.kv.version() }

// ShimActive reports whether IterOpts.LowPriority reaches a rate limiter,
// and if not, why: the package-level ShimActive under RocksDB, and false
// with "engine lsm has no rate limiter" (or btree, pgheap) otherwise.
func (s *Store) ShimActive() (bool, error) { return s.kv.shimActive() }

// hasCF reports whether the open found cf. Only a read-only open of a
// directory from before time series (or legacyFamilies) lacks one: CFTS.
func (s *Store) hasCF(cf CF) bool {
	m, ok := s.kv.(interface{ missing(CF) bool })
	return !ok || !m.missing(cf)
}

// Handle returns the engine's handle of cf: a *grocksdb.ColumnFamilyHandle
// on RocksDB. It exists for tests inside this package; other packages must
// not use it.
func (s *Store) Handle(cf CF) any {
	checkCF(cf)
	return s.kv.handle(cf)
}

// TestEngine returns the engine the test suites of every package run on:
// $NILDB_TEST_ENGINE, or rocksdb when it is unset. `make test-engines`
// sets it once per engine.
func TestEngine() string {
	if e := os.Getenv("NILDB_TEST_ENGINE"); e != "" {
		return e
	}
	return EngineRocksDB
}
