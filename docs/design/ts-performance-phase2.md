# Time-series performance, phase 2: defaults, filters, slow paths and baselines

Written 2026-10-21 for decisions 3 to 6 of [phase2-decisions-2026-10-21.md](phase2-decisions-2026-10-21.md). Decision 1 (server-side field aliases) and decision 2 (zone data) are designed in [server-aliases.md](server-aliases.md), whose tasks AL1 to AL8 share files with the tasks here (section 7.1). This file builds on [aliasing-and-timeseries.md](aliasing-and-timeseries.md) (the design; "design §5.4" points there), its build plan, and doc 11 (`docs/research/findings/11-aliasing-and-time-series.md`). The evidence is the four reports `bench/results/2026-10-20-{rocksdb,lsm,btree,pgheap}.md`, the engineer notes in `tmp/build-notes/`, and the code in the working tree of `nc_nildb_feature_20261005_b1` as the wave 6 exit gate left it, read on 2026-10-21. A claim marked (likely) is derived from measurements and code but not confirmed by a profile or a run; everything else was read in the code or the reports.

Other agents loaded the machine during the 2026-10-20 runs (load averages 2 to 11), so the targets below compare ratios and orders of magnitude, and the benchmark task repeats any headline number that moves by more than 1.5 times.

## 1. What changes

| Decision | Change | Section |
| --- | --- | --- |
| 3 | `rate-limiter-auto-tune` defaults to `no` | 2.1 |
| 4 | `ts-scan-io-low` defaults to `no` | 2.2 |
| 4 | per-entity seeks first, then three filter candidates, each kept only if its benchmark shows a gain | 3 |
| 4 | a fix for each of the seven slow paths decision 4 lists | 4 |
| 5 | `manual-wal-flush` stays an opt-in, documented with what it can lose | 2.3 |
| 6 | Redis 8 with RedisTimeSeries, `mongo:9.0.4`, the TSBS fork and PR #173, on spare ports, plus a NilDB re-run | 5 |

The rules of the build plan still hold: no git command in the NilDB repository, go through the Makefile with `PATH=/opt/homebrew/bin:$PATH` and `GOPROXY=off`, no change to `go.mod` or `go.sum`, servers on free ports only (checked with `lsof`), Docker Desktop's Redis on 6379 and MongoDB on 27017 never touched, iCloud `name 2` copies moved to `tmp/icloud-copies-2026-10-20/`, prose by the no-ai-slop skill. Each task records its measurements, deviations and open items in its own `tmp/build-notes/phase2-<task>.md` (for example `phase2-T3.md`), so parallel tasks never write one file.

## 2. New defaults

### 2.1 Rate limiter auto-tune off

`config.Default()` sets `RateLimiterAutoTune: false`. The limiter keeps its mode (`all-io`) and its rate (`bg-io-mb-per-sec` 200), so flushes and compactions get a fixed 200 MiB/s instead of a rate RocksDB tunes between 10 and 200 MiB/s. `store.Config.RateLimiterNoAutoTune` keeps its name; `cmd/nildb` and `internal/testutil` already map the config knob onto it, so a store opened by a test without config keeps the auto-tuned limiter, and every server and `testutil.Spawn` gets the new default.

Evidence: the full 2-day `TS.MADD` load at scale 4,000 on RocksDB ran at 615,048 samples/s with 15 write stops (220 s) and L0 at 32 files under the auto-tuned limiter, and at 747,698 samples/s with 0 stops and L0 at 23 with `--rate-limiter-auto-tune=no`. `DOC.INSERT` rose from 1,948,090 to 2,160,310 samples/s.

What else moves: reads that ask for IO_LOW are charged to the same limiter. After 2.2 those are the analytical reads of ordinary collections (`query/readopts.go` sets `LowPriority` for every `Analytic` run) and `NIL.KEYSTATS`. They now see a fixed 200 MiB/s instead of a tuned rate that can fall to a twentieth of it, which bears on W5's 11,781 ns per document through `NIL.AGGREGATE` against 256 ns through `DOC.AGGREGATE`.

The 2M samples/s ingest target stays missed after this change; the benchmark task records how far. The next levers, `bg-io-mb-per-sec` and pipelined commit sharing, are Arka's to choose and are not built here.

### 2.2 Time-series scans without IO_LOW

`config.Default()` sets `TSScanIOLow: false`. Analytical views of `ts` (`tsstore.ReadOpts.Analytic`) then read at RocksDB's default priority, which the limiter does not charge, and body-decoding plans on RocksDB use the store-wide worker pool (`ts-agg-workers` 4) instead of one worker (`workers: 1 (io-low)` in EXPLAIN). The knob stays, runtime-settable, for an operator who wants the old profile.

Evidence:

- L10 M3 (design §9.5): a scan of TSBS chunk bodies took 1.55 s at IO_LOW, 710 ms without it on one goroutine and 84 ms on the pool.
- Doc high-cpu-1 reads one host's 12 hours. It took 1,367 ms at p50 on RocksDB and 13.7 ms on the LSM, which has no limiter. The RocksDB data holds four times as many hosts, which a header walk pays for, but that accounts for a factor of 4, not 100 (likely the limiter).
- In the wave 6 gate's RocksDB W4 runs, stack samples after a seal found reads waiting in `rocksdb::RateLimiter::RequestToken` under iterator seeks in 26% to 76% of samples.
- The 500K W4 run with 120 s phases held 500,000 samples/s in T-D, the phase with IO_LOW off and no byte bucket, against 291,586 in T-B.

The guards left on analytical time-series reads are the Go byte bucket (`analytics-read-bps`, 256 MiB/s per `NIL.*` command, one bucket that every `TS.MRANGE` shares), the 4-slot worker pool, `analytics-max-concurrent` 2 and the `TS.MRANGE` admission queue. Design §5.11's "IO priority" column becomes "normal (knob)" for `TS.MRANGE` and `NIL.*`.

### 2.3 The `manual-wal-flush` opt-in

The default stays durable: `manual-wal-flush` is `no`. With `--manual-wal-flush=yes` RocksDB keeps WAL records in a process buffer, and the WAL ticker in `cmd/nildb` writes the buffer once a second, synced under `fsync everysec` and unsynced under `fsync no`. The flag is refused with `fsync always` and on the Rust engines, as today.

What a crash can lose, for the documents and the flag text:

| Event | Without the opt-in (`fsync everysec`) | With the opt-in (`fsync everysec`) |
| --- | --- | --- |
| Process crash (SIGKILL, panic, OOM kill) | nothing: each commit wrote its WAL record to the OS before replying | about 1 s of acknowledged writes of every kind (`SET`, `DOC.INSERT`, `TS.MADD`, ...): everything committed after the last tick, plus the time the tick's write takes |
| OS crash or power loss | about 1 s, as today | about 1 s |
| `SHUTDOWN`, SIGTERM, SIGINT, or the forced exit of section 4.7 | nothing: shutdown runs `FlushWAL(true)` before the store closes, and the forced exit runs it too (`TestShutdownWatchdog`, 4.7) | nothing, for the same reason |

Under `fsync no`, with or without the opt-in, an OS crash loses what the OS had not written; the opt-in adds up to 1 s on a process crash.

Measured: one RocksDB writer went from 224K to 1.71M commits/s (L11 M6). The full 2-day `TS.MADD` load did not gain (610,677 against 615,048 samples/s) because write stops under the auto-tuned limiter bounded both runs; `DOC.INSERT` rose from 1,948,090 to 2,341,441. The benchmark task measures it again with auto-tune off, and measures the loss window with `tsbench recovery -allow-loss` (section 5.6).

Where it is written down: the flag's usage text (already says it), a startup log line when the flag is on (`manual-wal-flush is on: a process crash can lose about 1 s of acknowledged writes`), `INFO rocksdb` `rocksdb_manual_wal_flush` (exists), the knob table of `docs/compat/timeseries.md` section 4, design §9.5 and HANDOVER.

### 2.4 Knobs

| Name | Default | Runtime | Effect | Task |
| --- | --- | --- | --- | --- |
| `rate-limiter-auto-tune` | `no` (was `yes`) | no | 2.1 | T1 |
| `ts-scan-io-low` | `no` (was `yes`) | yes | 2.2 | T1 |
| `ts-seal-mem-mb` | 512 | yes | memory a seal pass may hold for one window's encoded parts before it splits the window into entity-range sub-passes (4.4) | T1 |
| `shutdown-timeout` | 30s | no | longest shutdown before the server logs every goroutine, syncs the WAL and exits with status 2 (4.7) | T1 |
| `ts-prefix-bloom` | `no` | no | RocksDB only: the chunk-key prefix extractor of candidate B1 on `ts`, whose prefixes go into the table filters; refused on the Rust engines. Tests turn it on with `NILDB_TEST_TS_PREFIX_BLOOM=1` (3.3). Removed with B1, test switch, knob table row and `TestInfoWriteKnobs` entry included, if B1 does not measure faster | T9 |

`internal/tscmd/compat_doc_test.go` fails when a `nildb.ts-*` knob or a write-path knob lacks a row in the compatibility document's knob table, or when a row's default differs from `CONFIG GET`, and `TestInfoWriteKnobs` in `internal/admin/admin_test.go` compares the whole `CONFIG GET nildb.ts-*` map. So a task that adds or changes a knob updates the table row and that map in the same edit as the flag. T9 added `ts-prefix-bloom` to `internal/config` before either, and on 2026-10-26 and again on 2026-10-30 both tests failed on the current tree: `TestCompatDoc` with `knob nildb.ts-prefix-bloom has no row in the document's knob table` (`compat_doc_test.go:292`), `TestInfoWriteKnobs` on the extra `nildb.ts-prefix-bloom:no` (`admin_test.go:635`). T9's first edit adds the row to section 4 of `docs/compat/timeseries.md` and the `nildb.ts-prefix-bloom` entry, `no`, to the `TestInfoWriteKnobs` map; if B1 is deleted, T9 removes both again. Until T9's gate passes, other gates treat these two failures by the rerun rule of section 7.

## 3. Filters that skip work

### 3.1 Where a filter can help in this layout

A bloom filter answers "this key or prefix is not in this file". It saves work only where a read would otherwise open a block that turns out to hold nothing it wants. Three properties of the `ts` layout (design §3.2) limit that:

- Chunk keys are partition-major, `| coll | 'C' | partition | kind | entity | window | part |`, and head keys time-major. RocksDB already skips every SST file whose key range misses the seek target, so files of other partitions, and flush files that hold only head keys, never get opened by a chunk seek.
- TSBS series are dense: every entity has parts in every window of every partition. A file whose range covers an entity's prefix almost always holds that prefix.
- The B+ tree and pgheap have no levels. A seek reads one root-to-leaf path, which no filter shortens.

So the measured slow paths in section 4 are ordering and access-pattern problems: a label filter starts from the wrong posting list, a walk reads every header of a partition to use a few, a head scan reads a whole window to find one entity's rows. Section 3.2 fixes those first. The candidates after it are measured against that fixed code, so a gain is credited to the filter alone.

### 3.2 P0: seek before filtering (control, always built)

- `View.Headers` with a small entity set seeks to each entity's header range in each partition (`layout.TSEntityChunkBounds`) instead of walking `TSHeaderBounds(coll, p)` and dropping the other entities. It switches to seeking when the set holds at most an eighth of the collection's entities; the view finds the set's members by testing `Has` over its sorted entity list. Today a one-host query walks all 4,000 hosts' headers of each partition (W4.1 morsel note).
- `View.Head` with a small entity set uses the skip-scan of section 4.5.
- Label filters intersect posting lists with seeks (section 4.1).
- A new `View.NewestParts(ents, to, fn)` gives each entity's newest stored part at or before `to` with one `SeekForPrev` per entity in its newest partition; entities whose newest window holds a delete marker (`mayHoldMarker`) keep today's walk. The lastpoint rewrite (`query/ts_lastpoint.go` `runLastpoint`) reads through it instead of walking every header of the range with `View.Headers` (4.3). T4 builds `NewestParts` and T6 wires it. It is always built: B3 (3.5) measures with it on in both runs, and deleting B3 keeps it.

Numbers P0 must move, from the 2026-10-20 reports (p50): doc single-groupby-1-1-1 25.3 ms (RocksDB) and 8.6 ms (LSM), SQL 25.0 and 8.6 ms, to at most 2 ms on both; doc cpu-max-all-1 28.2 and 10.0 ms to at most 2 ms. Doc 11's target for single-groupby-1-1-1 is 0.5 ms.

### 3.3 B1: prefix blooms on the `ts` column family

Built behind `--ts-prefix-bloom` (RocksDB only), measured, and kept or deleted by the rule of section 3.7.

Keys that get a prefix: chunk keys only. A C slice transform, written in C inside the cgo preamble of a new `internal/store/ts_prefix.go` and created with `rocksdb_slicetransform_create`, so RocksDB never calls back into Go:

- in domain: a key of at least 22 bytes whose byte 4 is `'C'`;
- transform: the first 22 bytes, `| coll | 'C' | partition | kind | entity |`;
- every other key family (`W`, `L`, `E`, `T`, ...) is out of domain and gets no prefix entry;
- name `nildb.ts.chunk-entity.v1`, so files written under another rule are read without their prefix filter.

Label keys stay out. A byte rule cannot find where `esc(value)` ends in a full key whose version starts with `0xFF`, because `0x00 0xFF` also encodes a NUL inside a value; and label index entries are written once per `TS.CREATE`, into few files. Head keys stay out: they are time-major, so an entity prefix does not exist, and a time prefix is what the key range already gives.

Read side:

- every `CFTS` iterator sets `auto_prefix_mode` through the cgo shim in `cgo_readopts.go` (`rocksdb_readoptions_set_auto_prefix_mode`, declared in Homebrew's 11.8.1 `c.h`; grocksdb v1.11.1 has no wrapper). A transform made with `rocksdb_slicetransform_create` has no `SliceTransform::FullLengthEnabled`, so RocksDB 11.8.1 consults the prefix filter only for a `Seek` whose upper bound starts with the same 22 bytes as the seek key; an upper bound at the prefix's successor gets no filtering (Homebrew's `slice_transform.h`, lines 72 to 87). Every other seek reads in total order, `SeekForPrev` included, so header walks, head scans and label scans keep their results. The `TSPrefixFilter` comment in T9's `internal/store/ts_prefix.go` and `ts_prefix_probe_test.go` already record this;
- when the shim is off (`-tags nildb_no_shim`, or its self-check failed) every `CFTS` iterator sets `total_order_seek`, and the filter is never consulted;
- with the knob on or off, the single-entity chunk iterators keep `layout.TSEntityChunkBounds` as their upper bound. That bound ends inside the window field, so it starts with the seek key's 22 bytes, which is the form RocksDB filters. These iterators are `entityHeaders` (`series.go`), `maxAbsorbedAt` (`headscan.go`), the sealer's `partHeaders` and `readParts` (`seal_merge.go`), and the header iterator of a one-entity `Cursor`, which every `View.Series` call opens. Today a one-entity cursor opens its iterator over `TSHeaderBounds(coll, p)` as a multi-entity one does (`Cursor.headers`, `cursor.go`); T9 gives it the entity's `TSEntityChunkBounds` instead, and no other per-entity iterator changes;
- multi-entity `Cursor` iterators, `seekHeaders` (the P0 header seeks of 3.2, `view.go`) and `NewestParts` read in total order, and B1 cannot speed them up. The cursor and `seekHeaders` share one iterator per partition across entities, bounded by `TSHeaderBounds`; `TestCursorSharesHeaderIterators` (`cursor_test.go:173`) asserts 2 iterators for 30 keys in 2 partitions, which rules out an iterator per entity. `NewestParts` finds each entity's newest part with `SeekForPrev` through the same kind of shared iterator;
- memtables get no prefix bloom. RocksDB's memtable iterator skips the memtable prefix bloom under `auto_prefix_mode` (likely), so the `memtable_prefix_bloom_size_ratio` of 0.05 that T9's interrupted code sets (`tsMemtablePrefixBloom` in `ts_prefix.go`, applied in `options.go`) would add insert cost to B1's 3% ingest rule and give seeks nothing. T9 removes it, and the `--ts-prefix-bloom` usage text in `internal/config/flags.go` and the `TSPrefixBloom` comments in `internal/config/config.go` and `internal/store/store.go` stop naming memtables. The whole-key Ribbon filter stays for `Get`.

Correctness with the knob on. A prefix extractor on `ts` puts every `CFTS` iterator that sets neither `auto_prefix_mode` nor `total_order_seek` into prefix mode, which can drop rows from header walks, head scans and label scans without an error. The default suites run with the knob off and would not see it. T9 adds a test switch: with `NILDB_TEST_TS_PREFIX_BLOOM=1` and the RocksDB engine, a new `store.TestTSPrefixBloom()` returns true, and every test that opens a store for time-series data sets the knob from it: `testutil.Spawn` (the config field before `mutate` runs, then `store.Config`), `storeConfig` in `internal/tsstore/store_test.go`, the time-series environment in `internal/query/ts_test.go`, and `start` in `cmd/nildb/main_test.go`, which adds `--ts-prefix-bloom=yes`. T9's gate runs the time-series suites once more with the switch on.

The other engines: the Rust LSM has a whole-key bloom per table for `Get` only, and its per-iterator cost is the range-tombstone fragment rebuild (engine backlog item 2), which a prefix filter does not touch; it gets no prefix bloom in this phase. If B1 measures a gain on RocksDB that comes from skipped L0 files, an LSM prefix bloom becomes a backlog item, since the LSM's L0 has the same shape. The B+ tree and pgheap get none (3.1).

Prediction, written down before the measurement: no gain on TSBS data, because the files a per-entity chunk seek opens almost always hold the entity (3.1), and a cost at flush, where run B's stack samples already showed Ribbon filter construction.

B1's keep rule needs a ticker that counts filtered seeks. Homebrew 11.8.1's `statistics.h` (lines 118 to 123) counts `BLOOM_FILTER_PREFIX_*` for point lookups (`Get`, `MultiGet`) only and sends iterator stats to `*_LEVEL_SEEK_*`. Chunk `Get`s go through the whole-key filter first, so `rocksdb.bloom.filter.prefix.useful` stays 0 for B1's seeks. The keep rule of 3.7 reads `rocksdb.last.level.seek.filtered` and `rocksdb.non.last.level.seek.filtered` instead, the tickers `ts_prefix_probe_test.go` already reads.

### 3.4 B2: label postings in memory (built when a query shape passes 100 µs)

After the leapfrog of section 4.1, `Collection.Query` reads about as many label index entries as its shortest posting list times the number of positive matchers. B2 keeps a per-collection map from `(name, value)` to the sorted entity versions, maintained where attributes change (`CreateKey`, `TS.ALTER`, entity install, the sweeper), and intersects in memory for readers outside `EXEC`; readers inside `EXEC` keep the store path, since they must see their own uncommitted labels.

T3 measures `BenchmarkLabelQuery` first. B2 is built (task T10) when any of the three `BenchmarkLabelQuery` shapes of 3.7 takes more than 100 µs per `Query` on RocksDB, at 40,000 series and 12 labels per series; 100 µs is a fifth of the 0.5 ms single-groupby-1-1-1 target. On 2026-10-21 single-groupby-1-1-1 took about 18 µs, cpu-max-all-1 about 29 µs and cpu-max-all-8 about 198 µs (`tmp/build-notes/phase2-T3.md`), so T10 builds it. T10's interrupted run of 2026-10-21 had already started building it and left no notes saying why: `labelIndex` in `labels.go`, the `labels` field at line 52 of `collection.go`, and the code that keeps it current in `redis.go` and `sweeper.go`. This rule is the reason; the rerun keeps that code and finishes it.

B2 replaces only the intersection. Of cpu-max-all-8's 198 µs, the intersection takes about 73 µs and `liveRefs` about 125 µs (80 keys at about 1.55 µs each, most of it `Entity.Attributes()` copying 12 labels), so B2 can save at most about 37% of that shape. The keep rule of 3.7 therefore times the whole `Query`, intersection plus `liveRefs`, per shape.

### 3.5 B3: per-part string summaries

The doc-path TSBS pipelines filter `measurement: "cpu"`, a top-level string field that is the same in every row. A measurement filter rules out header answers (design §5.3), and string columns carry no statistics today (`tscodec/header.go`; `pruneHeader` can prune a string column only by an operator no string passes). That is why doc double-groupby-all decoded all 5,200,000 parts of its 100 draws and answered none from headers, and why doc lastpoint decoded the newest part of every host (400,000 over 100 draws) for its `$first` of `measurement`.

Header change, behind a new flag bit `FlagStrStats` (`1 << 2`) so parts sealed before phase 2 still parse:

```
column header, KindString, when FlagStrStats is set, after the NaN count:
| distinct (uv) | k (uv) | k x ( length (uv) | bytes ) | cut (1) |
```

- `distinct` counts the column's distinct values up to 5; 5 means five or more.
- When the part holds at most 4 distinct values, each at most 64 bytes, `k` is the distinct count and the values follow in bytewise order (exact).
- Otherwise `k` is 2: the minimum and the maximum, each cut to 64 bytes. `cut` bit 0 marks a cut minimum, bit 1 a cut maximum; a cut maximum gives no upper bound.
- The `Builder` tracks up to 5 distinct values per string column while it encodes, then only the minimum and maximum.
- A phase 1 binary reads a header with the new bit as `ErrCorrupt` (`knownFlags` in `tscodec/header.go` holds only `FlagDuplicates` and `FlagMerged`), but only when a seal or a query reaches that part, so it would open the store at `nildb-layout-2` and then fail partway through. The seal batch that commits the first part with `FlagStrStats` therefore writes `layout.LayoutMarker3` when `store.LayoutLevel()` is below 3 (`sealBatch` in `tsstore/sealer.go`; server-aliases.md 3.2 defines level 3 as the phase 2 format), and a phase 1 binary refuses the store at open. `internal/tsstore/strstats_marker_test.go` seals the first B3 part of a `-2` store and asserts, from the `seal:batch` test hook that runs right after the batch commits, that the stored marker already reads `nildb-layout-3` and `LayoutLevel()` is 3; a later seal and a store already at level 3 write no marker. If B3 is deleted, the marker write and this test go with it.

Query side, for the comparisons `blockCmp` already parses on string fields (`$eq`, `$ne`, `$in`, `$nin` with string constants):

| Operator | Every row passes when | No row passes when |
| --- | --- | --- |
| `$eq v` | `present == rows`, exact, one value, equal to `v` | exact and `v` not listed, or `v` outside `[min, max]` |
| `$in S` | `present == rows`, exact, every value in `S` | exact and no value in `S`, or `S` outside `[min, max]` |
| `$ne v` | exact and `v` not listed, or `v` outside `[min, max]` (missing rows pass `$ne`) | `present == rows`, exact, one value, equal to `v` |
| `$nin S` | exact and no value in `S`, or `S` outside `[min, max]` | `present == rows`, exact, every value in `S` |

A part where every conjunct passes for every row, under a `$match` that `cmps` express completely (`blockOK`), counts as unfiltered: header answers apply to it and `blockFilter` skips it. A part where some conjunct passes for no row is pruned. `$first` and `$last` of a string field come from the header when the column is exact with one value and `present == rows`; `$min` and `$max` when the bound they need is exact and not cut. In the lastpoint rewrite this answers `$first` of `measurement` from the header of the part `View.NewestParts` (3.2) found, without decoding its body.

The B3 measurement compares runs with string summaries used and ignored. The switch is a new bit `rewriteTSStrStats` in the existing `disable` mask of `query.Options` (`internal/query/plan.go`, beside `rewriteTSHeaders` and `rewriteTSLastpoint`), set only by `ts_bench_test.go` and `ts_strstats_test.go`. It turns off string-summary pruning and string header answers and nothing else; `NewestParts` stays on in both runs, so the lastpoint gain B3 claims comes from the summaries alone.

Not built: a bloom over each string column's distinct values when there are more than 4. No recorded query filters a high-cardinality string field, so no benchmark could show its gain.

### 3.6 Not built, with reasons

| Candidate | Why not |
| --- | --- |
| Per-partition entity filter (a bloom of the entities with parts in a partition, to skip partitions for sparse series) | TSBS series are dense, and partition-major keys already let RocksDB skip files of other partitions by range; no workload in the suite can show a gain |
| Bloom over numeric values per part | numeric columns already have min and max; the recorded filters are ranges (`usage_user > 90`), which a bloom cannot answer |
| Prefix bloom on head keys | head keys are time-major; an exact `(ts, entity)` lookup is a seek that the key range already narrows to one file (4.5) |
| Prefix bloom in the Rust LSM | see 3.3 |

### 3.7 Measurement and keep rules

Each candidate is measured in its own task against the same build with the candidate on and off, on data shaped like TSBS and sealed the way the server seals it. A candidate that fails its rule is deleted in its task, code, knob, documentation row and tests together, and its numbers go into the task's notes file; T13 copies the outcome into this table. Deleting B3 keeps `NewestParts` and its use in the lastpoint rewrite (3.2).

The benchmark task (T14) then runs each kept candidate end to end (section 5.6) and adds an "End to end" column to this table with the server-level numbers next to the rule. When a kept candidate misses its rule end to end, also after the repeat that section 5.6 requires for a number that moved more than 1.5 times, T14 records the task-level and end-to-end numbers here and in the results file and adds an item under HANDOVER's "Arka decides". T14 does not delete code.

| Candidate | Benchmark (package) | Data | Kept when | Outcome |
| --- | --- | --- | --- | --- |
| B1 | `BenchmarkTSSeriesSeek`, `BenchmarkTSIngestSeal` (`internal/tsstore`, RocksDB) | 4,000 `TS.*` series × 48 hourly windows in 2 daily partitions, 36 samples per window (100 s apart, one part per series and window), each window sealed then flushed, so L0 and L1 both hold parts; reads of 1,000 random (entity, 1-hour range) pairs, each through `View.Series` (a one-entity cursor, 3.3); ingest of 2.4M samples in 1,000-sample commits with seals and flushes | `BenchmarkTSSeriesSeek` at least 15% faster, ingest within 3%, `ts` SST bytes within 2%, and `rocksdb.last.level.seek.filtered` plus `rocksdb.non.last.level.seek.filtered` is above 0 during `BenchmarkTSSeriesSeek` | to fill in |
| B2 | `BenchmarkLabelQuery` (`internal/tsstore`) | 40,000 series × 12 labels, the fork's filter shapes: single-groupby-1-1-1 `measurement=cpu fieldname=usage_user hostname=h`, cpu-max-all-1 `measurement=cpu hostname=h`, cpu-max-all-8 `measurement=cpu hostname=(h1,...,h8)` | built when any shape takes more than 100 µs per `Query` on RocksDB (3.4; cpu-max-all-8 took 198 µs on 2026-10-21); kept when the whole `Query`, intersection plus `liveRefs`, is at least 20% faster on two of the three shapes, and B2 holds at most 16 MiB at 40,000 series | to fill in |
| B3 | `BenchmarkTSDocPipelines` (`internal/query`), `size_test.go` (`internal/tsstore`) | `tsbs.cpu` shape, 400 hosts × 12 h, sealed; tsbench's doc pipelines for double-groupby-all, lastpoint and cpu-max-all-1, with string summaries used and ignored (the `rewriteTSStrStats` bit of `Options.disable`, 3.5), `NewestParts` on in both runs | double-groupby-all decodes at least 50% fewer bodies and runs at least 20% faster, lastpoint at least 2 times faster, header bytes rise by at most 0.01 B per sample (from 0.052 on the wide shape), seal time within 3% | to fill in |

## 4. The slow paths decision 4 lists

Each subsection gives the cause, the change, and the numbers the change must move. Numbers are p50 from the 2026-10-20 reports unless marked; scales are RocksDB 4,000 hosts × 2 days (40,000 `TS.*` series), LSM 1,000 × 2 days, B+ tree and pgheap 100 × 1 day.

### 4.1 Label filters start from the wrong posting list

Cause. `tsstore.Collection.Query` scans the label index entries of the positive matcher with the fewest listed values. Every fork query lists one value per matcher, so the first matcher wins the tie, and the fork puts `measurement=cpu` first, which every series carries. Each `TS.MRANGE` and `TS.MGET` at scale 4,000 therefore reads 40,000 index entries, then a version-map `MultiGet` and an attribute check for each.

Change. `Query` intersects the posting lists of every positive matcher (`l=v`, and `l=(a,b)` as the merge of its values' lists) by leapfrogging: each list is an iterator over `TSLabelPrefix(coll, name, value)` in version order, and the intersection repeatedly seeks every iterator to the largest current version. It reads about as many entries as the shortest list times the number of positive matchers, whichever matcher comes first, and needs no list sizes. Negative matchers and `liveRefs` then run on the survivors only, as today. Results keep version order.

Numbers to move:

| Query (ts path) | RocksDB | LSM | B+ tree | pgheap | Bar |
| --- | --- | --- | --- | --- | --- |
| single-groupby-1-1-1 | 109.6 ms | 14.2 ms | 1.1 ms | 1.7 ms | at most 1 ms on every engine (doc 11 target 0.5 ms) |
| cpu-max-all-1 | 221.3 ms | 14.2 ms | 1.5 ms | 2.1 ms | at most 2 ms |
| high-cpu-1 | 70.8 ms | 16.7 ms | 1.6 ms | 2.4 ms | at most 5 ms |
| index entries read per single-groupby-1-1-1 | 40,000 | 10,000 | 1,000 | 1,000 | at most 40 (`BenchmarkLabelQuery` counts them) |

lastpoint (`TS.MGET ... FILTER measurement=cpu hostname!=`) has one positive matcher that every series matches, so the leapfrog does not change it (4.8).

### 4.2 The SQL translator's `$ifNull` group key blocks header answers

Cause. `sqlfront/aggregate.go` `addKey` wraps every column key in `{$ifNull: ["$<path>", null]}`, so a missing field and null fall in one group, as SQL's NULL does. `query/block_group.go` `bgSpec.keyOK` accepts only constants, meta paths and `$dateTrunc` of the time field, so the plan falls to `executor: rows` and unpacks every row to BSON: 17.28M rows for double-groupby-all at scale 4,000. On the scale-100 data the same 1,200 groups took 219 ms with the `$ifNull` key and 3.5 ms with a plain `$tags.hostname` key (`executor: headers`).

Change. `keyOK` accepts `$ifNull` when every argument passes `keyOK` and none is a `$dateTrunc`. Such a key reads only meta paths and constants, so it is constant per entity, and the block group already evaluates `_id` once per entity over a synthetic `{time, meta}` document (`bgSink.slot`), which computes `$ifNull` correctly. Header answers and the lastpoint rewrite take it for the same reason. The translator keeps emitting `$ifNull`: its semantics are right, and a MongoDB client that writes the same key gets the same plan.

Numbers to move: SQL double-groupby-all 32,346 ms (RocksDB), 8,087 ms (LSM), 826 ms (B+ tree), 826 ms (pgheap), to at most the doc path on the same data (2,533, 329, 49.5 and 46.9 ms today, lower if B3 is kept), with EXPLAIN `executor: headers` or `block`. Doc 11's target is 100 ms of engine work.

### 4.3 SQL lastpoint fails on every draw

Cause. The translation of `SELECT hostname, MAX(time), usage_user, ... GROUP BY hostname` is `[{$sort: {time: -1}}, {$group: {_id: {k1: {$ifNull: ["$tags.hostname", null]}}, _2: {$max: "$time"}, _b1: {$first: "$usage_user"}, ...}}, ...]` (`bareSort` sorts by the `MAX` column so bare columns come from that row, as SQLite does). The lastpoint rewrite (`query/ts_lastpoint.go` `newLPSpec`) needs a plain meta key and accepts only `$first`. Either one keeps it off, so the `$sort` runs over every row in memory and fails `MAXMEM`.

Change. `newLPSpec` accepts the `$ifNull` keys of 4.2 and `$max` of the time field, which after a descending sort on time equals `$first` of it. `$min` of the time field stays a row plan. `runLastpoint` reads each entity's newest part through `View.NewestParts` (3.2) instead of walking every header of the range with `View.Headers`. T6 makes all three changes, after T4 has built `NewestParts`.

Numbers to move: SQL lastpoint failed 100 of 100 draws with `ERR $sort exceeded memory limit of 104857600 bytes` on all four engines; the bar is 0 errors and a doc = sql cross-check that compares 100 of 100 draws (today 0 compared, 100 skipped). Latency bar for doc and SQL lastpoint with `NewestParts`, measured on the build T14 runs (B3 on if it was kept): at most 25 ms at 4,000 hosts (doc today 549 ms), at most 10 ms at 1,000 (99 ms), at most 3 ms at 100 (6.3 ms). Doc 11's 5 ms target is met at scales 100 and 1,000 if these bars hold, and not claimed at 4,000.

### 4.4 `sealWindow` loads a whole window into memory

Cause. `tsstore.sealWindow` reads every head row of the window into a map of 32-byte row descriptors per entity plus one value arena, then builds each entity's parts. Run B's 01:00 window held about 400 million rows from the 500K phases, and sealing it took the server to 20.8 GB RSS and the machine to 8.97 GB of swap. Recovery's `rebuild` reads each remaining head window the same way (`windowRows`), so a restart after a crash in a 500K-samples/s hour would do the same before the server listens. Design §4.6 step 2 already asks for streaming ("memory at the encoded bytes, about 10 MB per TSBS window"); the code does not stream.

Change, in a new `tsstore/seal_stream.go`:

1. Read the window's head through one iterator per epoch present (the window table lists them), merged by `(ts, entity, cmdseq, row)`, as design §4.6 step 2 says.
2. For `<db>.__ts`, check the liveness of every entity in the window's `ents` set with one version-map `MultiGet` before the pass; rows of dead `TS.*` keys are skipped as they stream.
3. Keep per entity a `tscodec.Builder` for its current part, the rows of its current timestamp, its active delete markers, and its finished parts, encoded. The rows of one timestamp are held until the time moves on, so that for `TS.*` keys the highest `(cmdseq, row)` wins, and so that a marker hides the rows of its entity in `[its time, its to]` with a lower `(cmdseq, row)`, including rows of its own timestamp that came before it. A part closes when `Builder.Full` says so (design §3.4).
4. An entity whose `(entity, window)` already has parts (a late re-seal, or a pass repeated after a crash) goes to the buffered path that exists today (`buildWindow` with its rows collected); the window table's `mayParts` flag skips that lookup for a window no pass has touched.
5. Hold every entity's finished parts until the window's head is read to the end, then commit them in today's batches (4 MiB or 1,024 entities, each entity's parts and `T` record in one batch). All of an entity's parts commit together, which keeps the crash argument of design §4.6 step 4: a repeated pass skips head rows at or below the parts' absorbed gen, so writing some of an entity's parts and not the others would lose rows.
6. Before the pass, estimate the encoded bytes as the window's head rows times the collection's sealed bytes per row (from its entities' `T` records; 8 bytes per row when nothing is sealed yet). When the estimate exceeds `ts-seal-mem-mb`, split the window's entities into version ranges that fit and run one sub-pass per range; each reads the window's head again and keeps its range only.
7. Recovery's `rebuild` streams the same way: tails are rebuilt within `ts-cache-mb` (entities past the budget stay "tail incomplete"), unsealed counts and the last sample are tracked per entity as rows pass, and only an entity whose newest window holds a delete marker falls back to today's per-entity read.

`INFO timeseries` gains `ts_seal_peak_bytes` (encoded bytes the last pass held) and `ts_seal_subpasses`.

Numbers to move: peak RSS while sealing a window of about 400 million rows, 20.8 GB, to at most 6 GB over the whole W4 run at 500K with 300 s phases (the run keeps a 16 GB RSS watchdog); seal time per million head rows at most 0.6 s (27.4 s for 47 million and 16.7 s for 31 million in the wave 6 gate's runs), measured by the benchmark task, not by a test. A new long test, `TestSealWindowMemory` in `seal_mem_test.go`, seals a 20-million-row window and asserts that the Go heap (`runtime.MemStats.HeapInuse`) grows by at most `ts-seal-mem-mb` plus 64 MiB and that every head row reached a part. It skips unless `NILDB_LONG_TESTS=1` (section 7), because at pgheap and B+ tree ingest rates and under `-race` it could pass go test's 10-minute default timeout.

This settles HANDOVER's "W4 at 500K and above needs a design decision"; T13 rewrites that sentence in HANDOVER's Benchmark section. Sealing no longer depends on the window's row count. The other half of that note stays true by design: tails are a cache, and at about 2 B per sample for an hour plus the 60 s grace, 256 MiB of `ts-cache-mb` covers about 36,000 samples/s. Above that, tails are evicted and reads of evicted entities go through the bounded head reads of 4.5. W4 runs again at 500K and 1M with 300 s phases and records `ts_tail_evictions`; a larger `ts-cache-mb` default is not part of this phase.

### 4.5 Per-series head scans on tail-less reads

Cause. `Collection.scanEntityHead` reads every row of every window in `[wlo, whi]`, all epochs, and filters by entity in Go, with no seek by time or entity. Three readers pay it:

- every `Series` call of an entity without a complete tail: evicted tails (4.4), a seal that ran after the view copied tails, reader views (`DOC.STATS` counts every entity this way, `cmddoc/timeseries.go`), and every series on a read-only store, which marks every tail incomplete;
- `TS.ADD` and `TS.MADD` at or before a series' last timestamp, which look up the stored value with `Series(e, ts, ts)` under their key locks: in W6.1's run A one such lookup scanned 288.9 million rows while 487 goroutines waited in `lockManager.lock`;
- `TS.MRANGE` over 400 series on a read-only LSM checkpoint took 29.1 s, against 0.4 to 0.8 s read-write and 0.4 to 0.6 s on the other engines read-only. The compatibility document blames the LSM's per-iterator range-tombstone rebuild; the 400 extra head iterators, each over the whole head, are what read-only adds.

Change:

1. `scanEntityHead` becomes a skip-scan per (window, epoch). It seeks to `TSHeadKey(coll, w, gen, from, entity, 0, 0)`, reads the entity's rows of that timestamp, and moves on with up to 16 `Next` calls before it seeks to the next timestamp with the entity's version in the key; it stops past `to`. Keys order rows by time, then entity, so one seek per distinct timestamp reaches the entity's rows, and the `Next` budget keeps jittered data (one row per timestamp) from paying a seek per row. In a window that may hold a delete marker (`mayHoldMarker`) the scan starts at the window's start instead of `from`, as `View.Head` does, because a marker older than `from` can reach into the range. `Series(e, ts, ts)` becomes one seek per epoch.
2. A read-only `tsstore.Open` builds tails like a read-write one, within `ts-cache-mb` (4.4 step 7 does the work). Nothing commits on a read-only store, so tails built at open stay valid.
3. The cursor of 4.6 reads the head once for the entities of a multi-series read that lack a complete tail, when more than 16 of them do and the window table puts their head rows at no more than a quarter of `ts-cache-mb`; otherwise each falls back to step 1.
4. `View.Head` with a small entity set (3.2) uses the same skip-scan.

The helpers other tasks use keep their signatures: `parseURow`, `sortBySeq`, `urow`, `mergeWindow`, `liveRows`.

Numbers to move: the read-only LSM `TS.MRANGE` over 400 series, 29.1 s, to at most 1.6 s (twice read-write's 0.8 s); a new `BenchmarkTailLessRange` (one series, one hour, tail evicted, 10 million head rows in the window) from about one window scan to at most 1 ms, with a `point` sub-benchmark for `Series(e, ts, ts)` that times the stored-value lookup under key locks against the same 1 ms bar. The millisecond bars stay in the benchmark and the results file.

Tests assert counted work instead of time. The skip-scan counts its seeks, `Next` calls and head rows read. `TestStoredValueLookupWork` (`skipscan_test.go`) writes at an existing timestamp of a series with an evicted tail in a 10-million-row window and asserts one seek per epoch, at most 16 `Next` calls per timestamp, and at most 16 head rows read per epoch beyond the series' own rows at that timestamp, whatever the window holds. It is a long test (`NILDB_LONG_TESTS=1`, section 7); the same assertions on a 100,000-row window run in the default suites.

### 4.6 Queries over every series slow down after a seal

Cause. In both wave 6 gate runs on RocksDB at 100K samples/s, once a window of `2.__ts` was sealed, `TS.MRANGE` double-groupby-all over every series went from about 1.1 s to 51.3 s (run 1, T-C) and to the 60 s client timeout (run 2, T-B), and was still 3.5 to 3.7 times slower in T-D 15 minutes later; run 2's `NIL.AGGREGATE` buckets query timed out too. The B+ tree, which also sealed in T-B, kept `TS.MRANGE` p99 at 1.5 s. Before the seal, the open partition holds no parts; after it, each of the 40,000 series of a `TS.MRANGE` does, at IO_LOW and with `fill_cache` off:

- `View.partitions`, an iterator with one seek per partition, once per series although every series asks for the same range;
- `entityHeaders`, a fresh iterator per (series, partition). The `ts` CF uses 64 KiB ZSTD blocks, and a block of headers holds a few hundred entities' headers, so without the block cache each series decompresses again the block its neighbour read a moment before (likely; the stack samples cannot see Go frames);
- each block read waits for limiter tokens under `all-io` with auto-tune on, which the stack samples show for 26% to 76% of samples.

Two other per-series costs show on every engine, seal or not. `TS.MREVRANGE ... COUNT 5` (groupby-orderby-limit) reads the headers of every partition of the range before it emits its first window, although it needs only the newest window of each series: 4,865 ms on RocksDB and 274.7 ms on the LSM. `tscmd/mrange.go` `groupReply` finds each series' group by a linear search over the groups (`slices.IndexFunc`), about 8 × 10^7 byte comparisons for 40,000 series in 4,000 groups (likely about 0.25 s of double-groupby-all's 8,791 ms on RocksDB).

Change:

1. The defaults of 2.1 and 2.2 take the limiter off these reads.
2. A view computes `partitions(from, to)` once per range and keeps it.
3. Header iterators of analytical views fill the block cache; head and body reads keep today's options (bodies are `Get`s with default read options). Headers are a few percent of the bytes (9.6 MB for 48,000 hourly TSBS headers, design §3.3).
4. A new `tsstore.Cursor` serves multi-series reads:

   ```go
   // Cursor reads many series of one view in entity-version order. It
   // keeps one header iterator per partition and seeks it forward from
   // series to series. Not safe for concurrent use; Close releases it.
   func (v *View) Cursor(ents []*Entity, from, to int64) *Cursor
   func (c *Cursor) Series(e *Entity, from, to int64, reverse bool, fields []uint32,
       headerOK func(*tscodec.Header) bool, fn func(*tscodec.Header, *tscodec.Block) error) error
   func (c *Cursor) Close()
   // NewestParts visits each entity's newest stored part at or before to (3.2).
   func (v *View) NewestParts(ents EntitySet, to int64, fn func(*ChunkRef) error) error
   ```

   `View.Series` becomes a one-entity cursor, so there is one read path. A call for an entity below the previous one still works; it reopens the iterator.
5. `Series` reads partitions in the scan direction and stops when `fn` returns `errStop`, so a reverse read with `COUNT` reads the newest partition first and no more than it needs.
6. `TS.MRANGE` and `TS.MREVRANGE` read their series through one cursor (`q.run` takes the cursor), and `DOC.STATS` counts a time-series collection through one (`cmddoc/timeseries.go`).
7. `groupReply` finds groups through a map keyed by label value; the reply order stays bytewise by value.

Numbers to move:

| Measure | 2026-10-20 | Bar |
| --- | --- | --- |
| W4 at 100K on RocksDB, `TS.MRANGE` double-groupby-all in phases after a seal | 51,271 ms (run 1 T-C), 59,861 ms timeout (run 2 T-B), 35,165 ms (run 2 T-C) | at most 1.7 s in every phase (1.5 times the 1.06 to 1.12 s measured before any seal), no timeout |
| W4 at 100K on RocksDB, `NIL.AGGREGATE` buckets after a seal | 59,861 ms (run 2 T-B) | at most 9 s, the best value seen away from a seal |
| W2 ts double-groupby-all | 8,791 ms (RocksDB), 396 ms (LSM) | at most 1,500 ms and 150 ms |
| W2 ts groupby-orderby-limit | 4,865 ms (RocksDB), 274.7 ms (LSM) | at most 500 ms and 60 ms |
| W4 at 500K, 120 s phases, T-B ingest drop | 41.7% | at most 20% (the T-B target) |

Doc 11's 100 ms for double-groupby-all is a target for the doc and SQL paths, whose header answers cover every series in one scan (4.2, 3.5). On the `TS.*` path the fork asks for 40,000 separate series and the reply carries all of them, so this phase sets the bar above at 1,500 ms and does not claim 100 ms there.

### 4.7 The server does not stop within 60 s of SIGTERM

Cause. Nobody looked at what shutdown waited for after W6.1's run B and the gate's run 1, so the cause is not observed. The code shows three waits with no time limit:

- `server.Serve` waits for every connection's current command (`s.wg.Wait()` after `drainConns`). Closing a socket after the 5 s grace does not stop a running command, and the server keeps running analytic queries after their clients time out (likely: the B+ tree report traces T-D's misses to T-C queries still holding both analytics slots).
- `tsstore.Store.Close` waits for the sealer, retention job and sweeper, which check `s.stop` only between passes; a seal pass took 16.7 s to 27.4 s at 100K and 262 s during the full load.
- `store.Close` calls `CancelAllBackgroundWork(true)`, which waits for running flushes and compactions.

Change:

1. A new `store.(*Store).CancelReads()`: from then on every open and new iterator turns invalid within 64 moves with `Err() == ErrShutdown`, on RocksDB and the Rust engines (`iterator` and `nilIter` count moves, as `nilIter` already does for its deadline), and `Get` and `MultiGet` return `ErrShutdown`. Commits still run, so writers that hold locks finish or fail and release them.
2. `server.drainConns` calls `CancelReads` when the 5 s grace ends, gives commands one more second to reply with the error, then closes the sockets.
3. The sealer, retention job and sweeper check `s.stop` between entities while they read and before each batch commit, and abandon the pass. An abandoned pass is a crash with nothing lost (design §4.6), which the next `Open` repeats.
4. `cmd/nildb` logs each stage's elapsed time (server drained, query engine closed, time-series store closed, WAL synced, store closed) and starts a watchdog at the signal. When `shutdown-timeout` (30 s) passes, it writes every goroutine's stack to the log (`runtime/pprof` goroutine profile, debug 2); if the store close has not begun, it runs `FlushWAL(true)` with a 5 s limit; then it exits with status 2 without closing the store. `FlushWAL(true)` syncs the WAL under every fsync policy, so the next start recovers as after a crash and no acknowledged write is lost; under `manual-wal-flush` it also writes the buffer (2.3).
5. `NIL.DEBUG READ-LOOP <seconds>` (only with `--enable-debug-commands`, `internal/server/debug.go`) iterates the default column family until the time passes or its reads are canceled, so a test can hold a long read deterministically.

Numbers to move: two of the RocksDB W4 runs did not exit within 60 s of SIGTERM and were killed. The bar is at most 10 s from SIGTERM to exit for every server the benchmark task stops, and a long test, `TestShutdownUnderLoad` in `cmd/nildb/main_test.go`, that sends SIGTERM to the built binary during a `NIL.DEBUG READ-LOOP 120`, a `NIL.TSADMIN SEAL *` of 5 million head rows and a `TS.MADD` load, asserts exit within 10 s, and after a restart counts every acknowledged sample. It skips unless `NILDB_LONG_TESTS=1` (section 7); `internal/server/shutdown_test.go` covers the cancel-after-grace path in the default suites.

`TestShutdownUnderLoad` exits through the `CancelReads` path within 10 s and never reaches `shutdown-timeout`, so the forced exit of step 4 gets its own test, `TestShutdownWatchdog` in `cmd/nildb/main_test.go`. It runs in the default suites on RocksDB and skips on the Rust engines, which refuse `--manual-wal-flush`. It starts the built binary with `--shutdown-timeout=1s --manual-wal-flush=yes --enable-debug-commands`, holds shutdown with `NIL.DEBUG READ-LOOP 120` on one connection (the 5 s grace of step 2 outlasts the 1 s timeout, so the watchdog fires first), sends `TS.MADD` writes on another and counts the samples they acknowledge, then sends SIGTERM. It asserts exit status 2 and a goroutine profile in the log, then restarts the binary on the same directory and asserts that every acknowledged sample is counted, which is the claim 2.3 makes for the forced exit under `manual-wal-flush`.

### 4.8 Recorded misses outside decision 4's list

Decision 4 lists the seven paths above. The reports also recorded these; this phase does not change them, except as noted. T13 adds an item under HANDOVER's "Arka decides" that lists every row below with its measured value and the fix this table proposes, since two of them still fail or miss by far: doc and SQL groupby-orderby-limit fail 29 of 100 draws, and ts lastpoint takes 137.4 ms against a 5 ms target.

| Miss | Measured | Cause, where known | This phase |
| --- | --- | --- | --- |
| ts lastpoint (`TS.MGET` over every series) | 137.4 ms at 40,000 series (RocksDB) | one positive matcher that every series matches; a version-map read and a reply entry per series | unchanged; the in-memory key cache could replace the version-map read for readers outside `EXEC` |
| groupby-orderby-limit on the doc and SQL paths | 29 of 100 draws failed `analytics row limit reached` (RocksDB) | a range from the dataset start covers more than 50M rows; minute bins inside hour parts need decoding | unchanged; a top-k plan that reads windows newest first for a `$sort` on a monotone time key plus `$limit` is the fix |
| Retention drop | 8 to 13 ms (RocksDB), 2 to 7 (LSM), 12 to 85 (B+ tree), 213 to 2,751 ms (pgheap) against 2 ms | `dropPartition` parses every header of the partition to update `T` records before its range delete; pgheap's sub-ranges hold its writer lock | unchanged |
| pgheap `TS.MADD` p99 under T-B | 30 to 39 times T-A | one writer lock shared by ingest, sealing and maintenance | unchanged |
| B+ tree data file growth | 75.9 GB for about 216 million samples | freed pages not reused, not investigated | unchanged |
| Durable ingest at 1,000 samples per command | 747,698 samples/s with auto-tune off (target 2M) | see 2.1 | defaults only |
| LSM SST bytes per sample | 6.0 | no compression in the Rust engines (backlog 4) | unchanged |

## 5. Baselines (decision 6)

### 5.1 What runs where

| System | Version | Address | Durability | Data and tools |
| --- | --- | --- | --- | --- |
| NilDB | this branch, `make build-engines` | 127.0.0.1:6380 | `fsync everysec` | a fresh `--dir` under `<S>` per load, named in 5.4 and 5.5 |
| Redis with RedisTimeSeries | `brew install redis` (8.10.2 when the research read the formula; record `redis-server --version` and `redis-cli -p 6391 MODULE LIST`) | 127.0.0.1:6391 | `--appendonly yes --appendfsync everysec --save ""` | a fresh, empty `--dir <S>/redis-<run>` per load, `<run>` one of `compat`, `compat2`, `t1`, `t2` |
| MongoDB | container `mongo:9.0.4`, name `nildb-bench-mongo` | 127.0.0.1:27018 | default journal (`w:1`) | inside the container; a fresh container before the tier 2 load; removed after |
| TSBS fork | `RedisTimeSeries/tsbs` branch `redistimeseries-v1.4` at 69be47c90e38 | | | `<S>/tsbs-fork`, binaries in `<S>/bin-fork` |
| TSBS PR #173 | `gregorynoma/tsbs` at ed5fe4db800a | | | `<S>/tsbs-pr173`, binaries in `<S>/bin-pr173` |

`<S>` is the benchmark task's scratchpad directory, outside `~/Documents`, because iCloud syncs `~/Documents` and the scale-4,000 data file alone is about 36 GB (L13 I8). Only the results files go into `bench/results/`.

Before each start, `lsof -nP -iTCP:<port> -sTCP:LISTEN` must print nothing. Redis starts as

```
redis-server --port 6391 --bind 127.0.0.1 --loadmodule <path> --appendonly yes --appendfsync everysec --save "" --dir <S>/redis-<run> --daemonize yes --logfile <S>/redis-<run>.log
```

with the module path from `find "$(brew --prefix redis)" -name 'redistimeseries*.so'` and `<S>/redis-<run>` created empty just before, and stops with `redis-cli -p 6391 shutdown nosave`. Every `redis-cli` call passes `-p 6391`. MongoDB starts as `docker run -d --name nildb-bench-mongo -p 127.0.0.1:27018:27017 mongo:9.0.4` and goes with `docker rm -f -v nildb-bench-mongo`; no other container is started, stopped or inspected. `mongosh` runs only as `docker exec nildb-bench-mongo mongosh ...`, where its default address is that container's own server; no `mongosh` or MongoDB driver on the host connects to anything but `mongodb://127.0.0.1:27018/`. NilDB servers start as `bin/nildb --dir <S>/<dir> --engine <engine> --addr 127.0.0.1:6380 --rocks-stats --enable-debug-commands` on a directory that does not exist yet, stop with SIGTERM, and the task records the seconds to exit (4.7). Docker Desktop runs MongoDB in a VM behind a port forwarder (L13 I6), which the results file states next to every MongoDB number; Redis and NilDB share the native loopback path.

### 5.2 Installs and builds

1. `HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_INSTALL_UPGRADE=1 HOMEBREW_NO_INSTALLED_DEPENDENTS_CHECK=1 brew install redis`, so Homebrew neither updates itself nor upgrades installed formulae and their dependents; the NilDB build links Homebrew RocksDB 11.8.1. Then check that `brew list --versions rocksdb` still prints `rocksdb 11.8.1` and that `make build` links, and stop if either fails. Start Redis on 6391 (5.1) and check that `redis-cli -p 6391 MODULE LIST` shows `timeseries`.
2. `docker pull mongo:9.0.4`.
3. Clone both TSBS trees into `<S>` and pin the commits. Build the fork's `tsbs_generate_data`, `tsbs_generate_queries`, `tsbs_load_redistimeseries` and `tsbs_run_queries_redistimeseries`, and PR #173's `tsbs_generate_data`, `tsbs_generate_queries`, `tsbs_load_mongo` and `tsbs_run_queries_mongo`. These are not NilDB builds and need the module proxy: run them in `<S>` with `GOPROXY=https://proxy.golang.org,direct` set on the command line, outside the sandbox, never in a shell that ran a gate's `export GOPROXY=off`. If Go 1.27 fails on the 2021 module pins, retry with `GOTOOLCHAIN=go1.22.12` in the same environment, which downloads that toolchain through the proxy; if PR #173's mongo-driver v1.4.6 cannot handshake with 9.0, bump the driver in the scratch copy only and record the version (L13 open questions 3 and 4).
4. Read every tool's `-h` and record the flags used. The commands in 5.5 take their flag names from L13 (`tmp/research-11/gap-5.md` B2, D2, H1, H4): `--host` for the fork's loader and runner, whose default is `localhost:6379`, and `--url` for PR #173's, whose default names port 27017. If `-h` prints another name, the task uses the printed one, records it, and keeps the address rule of 5.5.

### 5.3 Generator cross-check

`tsbench gen -format ts -scale 10 -duration 24h -seed 123` against the fork's `tsbs_generate_data --use-case cpu-only --format redistimeseries --scale 10 --seed 123 --timestamp-start 2016-01-01T00:00:00Z --timestamp-end 2016-01-02T00:00:00Z --log-interval 10s`, compared with `cmp`; on a difference, the first differing line goes into the results file. This settles W3.2's open item that the generator was never compared with a TSBS build. A difference does not block the run: the baselines load the fork's own files.

### 5.4 Settling design section 1.3

First the MongoDB container: check that `lsof -nP -iTCP:27018 -sTCP:LISTEN` prints nothing, run the `docker run -d --name nildb-bench-mongo -p 127.0.0.1:27018:27017 mongo:9.0.4` line of 5.1, then repeat `docker exec nildb-bench-mongo mongosh --quiet --eval 'db.runCommand({ping: 1})'` until it answers. Rows P1 and P10 below run in this container, and tier 1 of 5.5 loads into it. No step of 5.4 or 5.5 touches the host's ports 6379 or 27017.

`tsbench compat` (task T11) sends each line of a command script to two servers, in RESP2 and in RESP3 (`HELLO 3`), and writes both raw replies and whether their bytes match. T14 runs it against a NilDB RocksDB server on `<S>/nildb-compat` and Redis on `<S>/redis-compat`:

```
bin/tsbench compat -nildb 127.0.0.1:6380 -redis 127.0.0.1:6391 -script <S>/compat.txt -out <S>/compat-replies.txt
```

`-redis` has no default, and the command refuses an address on port 6379 or 27017 before it dials (T11). The script leaves keys behind (`s`, `k`, `fresh`), so both servers are stopped after it and the loads of 5.5 start on fresh directories. T14 writes the script; it covers:

| Row | Commands | Against |
| --- | --- | --- |
| P2 RESP2 value text | `TS.ADD` of 58, 1.5, 0.5, 0.1, 1e21, 1e-7, 123456789012345678, 1.7976931348623157e308, 5e-324, -0.0 and NaN, then `TS.RANGE` | Redis |
| P3 error prefix | `TS.CREATE` of an existing key | Redis |
| P4 wrong type | `SET s x`, then `TS.ADD s 1 1`, `TS.RANGE s - +`, `TS.INFO s` | Redis |
| P5 missing key in `TS.MADD` | `TS.MADD missing 1 1 k 1 1` with `k` existing, then `TS.RANGE k - +` | Redis |
| P6 `TS.DECRBY` on an empty series | `TS.DECRBY fresh 5`, `TS.GET fresh` | Redis |
| P7 `FILTER_BY_TS` limit | 200 timestamps in one `TS.RANGE` | Redis |
| P8 `SELECTED_LABELS` case | `SELECTED_LABELS HostName` against a `hostname` label | Redis |
| P9 read clamp | `RETENTION 1000`, samples at 1 and 5000, `TS.RANGE - +` | Redis |
| every (N) text of design §9.3 and `tscmd/errors.go` | one command per text | Redis |
| `docs/compat/timeseries.md` section 6 list | `sum` of a NaN-only bucket, `std.s` and `var.s` of one sample, `EMPTY` fills of `countnan`, `countall`, `var.p`, `var.s`, RESP3 aggregator spellings, `TS.INFO` field types in RESP2, `chunkCount` of an empty series | Redis |
| P1 `$dateTrunc` sub-day bins in a zone | 2-hour bins in America/New_York across 2026-03-08 and 2026-11-01 | MongoDB through `docker exec nildb-bench-mongo mongosh --quiet --eval ...`, in database `compat` (the PR #173 loader drops every collection of `benchmark`, L13 H5) |
| P10 meta field order | insert a document with meta `{b: 1, a: 2}` into a time-series collection of database `compat`, read it back | MongoDB, the same way |

Each row ends in one of three states, written into design §1.3 and `docs/compat/timeseries.md` section 6:

- verified: the replies match;
- changed: NilDB now sends Redis's or MongoDB's bytes or behaviour. This is the rule for reply text and number format (P2, P3, P4, the (N) texts, the section 6 list) and for argument handling that the TSBS fork's comparison depends on (P5, P6, P7, P8), when the fix stays inside one file of `internal/tscmd`;
- kept: NilDB keeps its behaviour, with Redis's or MongoDB's recorded, when matching would change storage or more than one package (P10 if MongoDB keeps insertion order; P1 if the fix is outside `internal/datefn`). Arka decides those later.

Tests that pinned the provisional behaviour change with it (`errors_test.go`, the reply goldens, the go-redis and Kvrocks ports where they assert NilDB wording, `compat_doc_test.go`). This step runs before the performance runs, so they measure the final code: after the fixes, T14 rebuilds with `make build-engines`, runs the compat script again with NilDB on `<S>/nildb-compat2` and Redis on `<S>/redis-compat2`, and only then starts 5.5.

### 5.5 Workloads and scales

The fork's queries are its own commands (L13 E1); for double-groupby-all, high-cpu-1 and groupby-orderby-limit they compute something other than TSBS asks (L13 E5), so those compare NilDB with Redis only.

| Tier | Data | Systems and paths | Expected time |
| --- | --- | --- | --- |
| 1 (required) | cpu-only, scale 100, 3 days (2.59M rows, 25.9M samples, about 1.4 GB in the fork's format) | Redis: fork loader and fork query runner. NilDB on all four engines: the same fork loader and runner against 6380, plus `tsbench all -skip w3,w4,w5 -sweep 0 -scale 100 -duration 72h` for the TS, DOC/NIL and SQL paths. MongoDB: PR #173 loader with `--timeseries-collection --document-per-event` and its naive query runner | about 45 minutes |
| 2 (when tier 1 ends within 2 hours) | scale 4,000, 2 days, for Redis and NilDB RocksDB through the fork; scale 1,000, 1 day, for MongoDB and NilDB's doc path | as tier 1 | about 90 minutes |

Loader settings are the fork's script defaults for both Redis and NilDB (`--workers 8 --batch-size 10000 --pipeline 100 --connections 50`, checked against `-h`), and PR #173's loader gets the same workers and batch size. The fork's lines carry 10 samples per `TS.MADD` and each command commits on its own in NilDB (design G3), so NilDB's fork-loader rate is expected well below its 1,000-samples-per-command `tsbench` rate (the W1 sweep ran 72,322 samples/s at 1 per command and 704,946 at 100); the results file prints both. Query runs use `--workers 1` and 1,000 generated queries per type, seed 123, the same files for Redis and NilDB. Any load still running after 60 minutes is stopped and its partial rate recorded.

**Addresses.** The fork's loader and runner default to `localhost:6379` and PR #173's tools to port 27017 (5.2 step 4). On this Mac those are Docker Desktop's Redis and MongoDB: a fork load would write 2.59M `TS.MADD` lines into that Redis, and the PR #173 loader drops every collection of database `benchmark` (L13 H5). So every tool line below names its address and runs as written, with only `<S>`, `<engine>`, `<type>` (the six W2 query types: single-groupby-1-1-1, cpu-max-all-1, double-groupby-all, high-cpu-1, lastpoint, groupby-orderby-limit) and the tier filled in. The fork's `scripts/*.sh` never run, because they default to localhost:6379. Before each loader, query-runner, `tsbench` or `redis-cli` run, the task checks the address in the line: it must be `127.0.0.1:6380`, `127.0.0.1:6391` or `mongodb://127.0.0.1:27018/`, and such a line that names 6379 or 27017, or no address, does not run. The `tsbs_generate_*` lines take no address and connect to nothing, so the check does not apply to them. In a script:

```sh
case "$addr" in
127.0.0.1:6380|127.0.0.1:6391|mongodb://127.0.0.1:27018/) ;;
*) echo "refusing $addr" >&2; false ;;
esac && <the tool line, with "$addr" as its address>
```

**Data and queries**, generated once per tier into `<S>/data` and `<S>/queries`. Tier 1 is shown; tier 2 sets the fork's files to `--scale 4000 --timestamp-end 2016-01-03T00:00:00Z` and PR #173's to `--scale 1000 --timestamp-end 2016-01-02T00:00:00Z`, and names them `t2`.

```
<S>/bin-fork/tsbs_generate_data --use-case cpu-only --format redistimeseries --scale 100 --seed 123 --timestamp-start 2016-01-01T00:00:00Z --timestamp-end 2016-01-04T00:00:00Z --log-interval 10s > <S>/data/fork-t1.txt
<S>/bin-fork/tsbs_generate_queries --use-case cpu-only --format redistimeseries --scale 100 --seed 123 --timestamp-start 2016-01-01T00:00:00Z --timestamp-end 2016-01-04T00:00:00Z --queries 1000 --query-type <type> > <S>/queries/fork-t1-<type>.dat
<S>/bin-pr173/tsbs_generate_data --use-case cpu-only --format mongo --scale 100 --seed 123 --timestamp-start 2016-01-01T00:00:00Z --timestamp-end 2016-01-04T00:00:00Z --log-interval 10s > <S>/data/mongo-t1.dat
<S>/bin-pr173/tsbs_generate_queries --use-case cpu-only --format mongo --mongo-use-naive=true --scale 100 --seed 123 --timestamp-start 2016-01-01T00:00:00Z --timestamp-end 2016-01-04T00:00:00Z --queries 1000 --query-type <type> > <S>/queries/mongo-t1-<type>.dat
```

`--mongo-use-naive` is the naive-query switch PR #173 added (L13 H4); `-h` shows which tool takes it.

**Redis**, for each tier `<run>` (`t1`, then `t2`). Before the load, the server of the previous run (`compat2` of 5.4 before `t1`) stops with `redis-cli -p 6391 shutdown nosave`, `<S>/redis-<run>` is created empty, and Redis starts on it as 5.1 shows. A second load into a server that holds the keys fails on `TS.CREATE`, since the fork's `dbCreator` methods do nothing and nothing flushes (L13 D4).

```
<S>/bin-fork/tsbs_load_redistimeseries --host 127.0.0.1:6391 --file <S>/data/fork-<run>.txt --workers 8 --batch-size 10000 --pipeline 100 --connections 50
<S>/bin-fork/tsbs_run_queries_redistimeseries --host 127.0.0.1:6391 --file <S>/queries/fork-<run>-<type>.dat --workers 1
```

Redis keeps running with this run's data until the NilDB RocksDB comparison below is done.

**NilDB**, for each tier and engine (tier 2: RocksDB only), on two servers, each started on its own fresh directory as 5.1 shows. The first, on `<S>/nildb-<engine>-<run>-fork`, takes the fork's load and queries:

```
<S>/bin-fork/tsbs_load_redistimeseries --host 127.0.0.1:6380 --file <S>/data/fork-<run>.txt --workers 8 --batch-size 10000 --pipeline 100 --connections 50
<S>/bin-fork/tsbs_run_queries_redistimeseries --host 127.0.0.1:6380 --file <S>/queries/fork-<run>-<type>.dat --workers 1
bin/tsbench compat -tsbs -nildb 127.0.0.1:6380 -redis 127.0.0.1:6391 -script <S>/compat-tsbs-<run>.txt -out <S>/compat-tsbs-<run>-replies.txt
```

The last line runs on RocksDB only. For one draw of each query type it compares the parsed replies of Redis and NilDB on the same loaded data (numbers by value, series as a set, since neither system orders them, L6 F52), which checks that the fork runs unchanged against NilDB and gets the same answers. T14 writes `<S>/compat-tsbs-<run>.txt` with the first command of each query file and records how it read them. The server then stops by SIGTERM, and the second, on `<S>/nildb-<engine>-<run>-tsbench`, runs the `tsbench` paths, whose `FLUSHDB` and collection drops would otherwise remove the fork's data:

```
bin/tsbench all -addr 127.0.0.1:6380 -label <engine> -skip w3,w4,w5 -sweep 0 -scale 100 -duration 72h -seed 123 -out <S>/tsbench-<engine>-t1.md
bin/tsbench all -addr 127.0.0.1:6380 -label rocksdb -skip w3,w4,w5 -sweep 0 -scale 1000 -duration 24h -seed 123 -out <S>/tsbench-rocksdb-t2.md
```

The first line is tier 1, the second tier 2's doc path at MongoDB's scale. Both pass `-seed 123`, the seed of the fork's data and queries; `tsbench`'s own default is 1 (`cmd/tsbench/gen.go:75`), which would give the "NilDB TS.* (tsbench)" column of 5.7 item 3 other data than the "NilDB TS.* (fork)" column. The cross-check of 5.3 remains the proof that the two generators agree. `-out` keeps these reports out of `bench/results/`, where 5.6 writes the engine reports; their numbers go into the baselines file.

**MongoDB.** Tier 1 loads into the container that 5.4 started, which holds only database `compat`:

```
<S>/bin-pr173/tsbs_load_mongo --url mongodb://127.0.0.1:27018/ --file <S>/data/mongo-<run>.dat --timeseries-collection --document-per-event --workers 8 --batch-size 10000
<S>/bin-pr173/tsbs_run_queries_mongo --url mongodb://127.0.0.1:27018/ --file <S>/queries/mongo-<run>-<type>.dat --workers 1
```

Before tier 2, the container is replaced: `docker rm -f -v nildb-bench-mongo`, then the `docker run` line of 5.1 again, then `docker exec nildb-bench-mongo mongosh --quiet --eval 'db.runCommand({ping: 1})'` until it answers, then the same two lines with `t2`.

### 5.6 NilDB re-run with the new defaults

On fresh servers with every knob at its new default and the 2026-10-20 scales: `tsbench all` on RocksDB (scale 4,000, 48 h), LSM (1,000, 48 h), B+ tree and pgheap (100, 24 h). W5 reads the `shop` database, which a fresh server lacks, and `runAll` only notes a W5 error (`cmd/tsbench/main.go:289-296`; `alias.go:245` says to fill it with `make nlq-eval-load`). So after each server starts and before `tsbench all`, the task runs `make nlq-eval-load NLQ_NILDB=127.0.0.1:6380 NLQ_SQLITE=<S>/shop-<engine>.db`, a NilDB build that takes the gates' `PATH` and `GOPROXY=off` and runs outside the sandbox; without it the rerun drops W5 and the 11,781 ns `NIL.AGGREGATE` figure of 2.1. W4 runs at 100K on every engine and at 500K and 1M with 300 s phases on RocksDB, under a shell loop that samples the server's RSS every 5 s and kills it above 16 GB. Then on RocksDB: one W1 full load with `--manual-wal-flush=yes`; `tsbench recovery` with and without it, the first with `-allow-loss` (T11), which reports acknowledged, counted and lost samples and the lost seconds at the measured rate; and, if B1 was kept, W1 and W2 with `--ts-prefix-bloom=yes` and `no`. Every server stop is timed (4.7). Load averages go next to every run, and a headline number that moved more than 1.5 times against 2026-10-20 runs twice.

Expected time: about 2.5 hours for RocksDB, 50 minutes for the LSM, 35 for the B+ tree, 40 for pgheap, 60 for the knob and recovery runs.

### 5.7 The results

`bench/results/<date>-<engine>.md` per engine, as `tsbench all` writes them with the hand-written header the 2026-10-20 reports have, and `bench/results/<date>-baselines.md` with:

1. Versions and settings: machine, Redis and RedisTimeSeries versions, MongoDB version, TSBS commits and flags, NilDB build time, load averages.
2. Ingest: system, path, loader, scale and days, samples, wall seconds, samples/s, rows/s, client settings, durability, peak RSS, bytes on disk after a flush (`du` of NilDB's directory after `NIL.TSADMIN SEAL *` and `ROCKS.COMPACT`; Redis `used_memory` and AOF size; MongoDB `collStats` storage size).
3. Queries: one row per TSBS query, columns Redis (fork), NilDB TS.* (fork), NilDB TS.* (tsbench), NilDB DOC/NIL (tsbench), NilDB SQL (tsbench), MongoDB (PR #173), each p50 with p95; an E5 mark where the fork computes something else.
4. NilDB before and after: every number sections 3 and 4 name, 2026-10-20 against this run, per engine, with its bar and met or missed.
5. The section 1.3 rows and the section 6 list: command, Redis or MongoDB reply, NilDB reply before, state.
6. The generator cross-check.
7. Knob runs: auto-tune, IO_LOW, manual WAL flush with its loss window, and `ts-prefix-bloom` if kept.
8. Doc 11 section 7's targets with met or missed per engine (section 6 below).

### 5.8 Cleanup

Stop every server the task started and only those: NilDB by SIGTERM, Redis by `redis-cli -p 6391 shutdown nosave`, the container by `docker rm -f -v nildb-bench-mongo`. Check that 6380, 6391 and 27018 have no listener. Leave `<S>` in place for a repeat run, and give its size in the results file.

## 6. Targets

Doc 11 section 7's targets, with this phase's bars from sections 3 and 4.

| Target | Value | 2026-10-20 (RocksDB) | Phase 2 bar |
| --- | --- | --- | --- |
| Durable ingest, 1,000 samples per command | RocksDB and LSM 2M samples/s, B+ tree 0.9M, pgheap 0.35M | 615,048 (747,698 with auto-tune off) | reported, not claimed (2.1) |
| Wide-row ingest (stretch) | 320K TSBS rows/s | 194,809 rows/s full load | reported |
| Stored size | at most 1 B per sample | 0.520 wide, 1.044 narrow (W3.1) | wide stays at most 0.53 after B3 |
| single-groupby-1-1-1 | 0.5 ms | ts 109.6, doc 25.3, SQL 25.0 ms | at most 1 ms ts (4.1), 2 ms doc and SQL (3.2) |
| double-groupby-all | 100 ms of engine work | ts 8,791, doc 2,533, SQL 32,346 ms | doc and SQL at most 100 ms at scale 100 and reported at 4,000; ts at most 1,500 ms (4.6) |
| lastpoint | 5 ms | ts 137.4, doc 549.5 ms, SQL failed | doc and SQL at most 25 ms at 4,000, 10 at 1,000, 3 at 100 (4.3); ts reported (4.8) |
| Retention drop | 2 ms per partition, opens unchanged | 8 to 13 ms | reported (4.8) |
| Under T-B | ingest drop at most 20%, p99 at most 2 times, no stops, freshness 0 | met at 100K after the wave 6 read fix; 41.7% drop at 500K | met at 100K and 500K on RocksDB; reported at 1M |

## 7. Tasks

Tasks of one wave touch different files and can run in parallel once the tasks they depend on are done, including the `server-aliases.md` tasks in their "Depends on" column (7.1). Every task records numbers and deviations in `tmp/build-notes/phase2-<task>.md`. A gate that fails inside a package another running task is editing is rerun after that task ends. A gate that fails in `TestCompatDoc` or `TestInfoWriteKnobs` while T1 or T9 is open is rerun after that task's gate passes: those two tests compare every knob with the compatibility document's knob table and the `CONFIG GET nildb.ts-*` map (2.4), so T9's new flag fails the gates of T8 and T10, which run `internal/tscmd` tests, although T9 edits neither `internal/tscmd` nor their files. T14 depends on every other task of both documents.

Status on 2026-10-30; no file under `internal` or `cmd` changed after 2026-10-21 23:58. T1 to T5 passed their gates on 2026-10-21; their notes give times and deviations. Wave 3 (T6, T8, T9, T10, T11) started that night and stopped at about 23:57 with files partly written and no notes file, so each rerun reads its files and continues; the interrupted T9 also wrote `internal/store/ts_prefix_probe_test.go`, which T9 keeps, folds into `ts_prefix_test.go` or deletes. T7, T12, T13 and T14 have not started. These findings bear on later tasks:

- T4's skip-scan seeks twice per timestamp in dense data, so `BenchmarkTailLessRange` read a range in 38.4 ms against the 1 ms bar of 4.5 (the point lookup took 0.237 ms); T14 reports it.
- T5's sealer plans to hold 40% of `ts-seal-mem-mb`, not all of it; T13 writes that into the knob's row in `docs/compat/timeseries.md`, the 2.4 row and 4.4 step 6.
- T3 measured one `Query` at about 18 µs for single-groupby-1-1-1, 29 µs for cpu-max-all-1 and 198 µs for cpu-max-all-8. cpu-max-all-8 passes the 100 µs of 3.4, so T10 builds B2, as its interrupted run had begun to.
- T10's interrupted run edited `internal/tsstore/collection.go`, a file of AL5, at 23:56:57, before AL5's gate reran (7.1).
- T9's `ts-prefix-bloom` flag makes `TestCompatDoc` and `TestInfoWriteKnobs` fail until T9 adds the knob's table row and map entry (2.4).

| Wave | Tasks |
| --- | --- |
| 1 | T1 |
| 2 | T2, T3, T4, T5 |
| 3 | T6, T8, T9, T10, T11 |
| 4 | T7, T12 |
| 5 | T13 |
| 6 | T14 |

| Task | What | Files | Depends on |
| --- | --- | --- | --- |
| T1 | New defaults and knobs (2.1, 2.2, 2.4), the manual WAL startup line, tests that pinned the old defaults, the knob table | `internal/config/{config.go, flags.go, config_test.go}`, `internal/admin/admin_test.go`, `internal/query/ts_limits_test.go`, `cmd/nildb/{main.go, ts_integration_test.go}`, `docs/compat/timeseries.md` | none |
| T2 | `store.CancelReads` (4.7 step 1) | `internal/store/{store.go, iterator.go, kv_rocks.go, kv_nil.go, reader.go, cancel_test.go}` | T1, AL1 |
| T3 | Leapfrog label intersection (4.1) and `BenchmarkLabelQuery` (3.4) | `internal/tsstore/{labels.go, labels_test.go, labels_bench_test.go}` | T1 |
| T4 | P0 seeks, `NewestParts` (3.2), skip-scan with its seek and row counters, `TestStoredValueLookupWork`, cursor, header cache fill, partition cache, lazy reverse reads (4.5, 4.6) | `internal/tsstore/{view.go, series.go, headscan.go, cursor.go, cursor_test.go, headseek_test.go, view_test.go, skipscan_test.go, tailless_bench_test.go}` | T1 |
| T5 | Streaming seal and recovery, `TestSealWindowMemory`, read-only tails, maintenance stops, INFO lines (4.4, 4.5 step 2, 4.7 step 3) | `internal/tsstore/{sealer.go, seal_stream.go, seal_merge.go, recovery.go, retention.go, sweeper.go, stats.go, sealer_test.go, recovery_test.go, crash_test.go, seal_mem_test.go, maintstop_test.go}` | T1 |
| T6 | `$ifNull` keys, `$max` of time and `NewestParts` in the lastpoint rewrite (3.2, 4.2, 4.3) | `internal/query/{block_group.go, ts_lastpoint.go, block_diff_test.go, ts_ifnull_test.go, ts_newest_test.go}` | T1, T4 |
| T7 | B3 string summaries (3.5), the `rewriteTSStrStats` bit, the `nildb-layout-3` write in the seal batch, with its benchmark and keep rule. Any new EXPLAIN entry goes before `aliases` (`plan.go`), which AL4 put last and `TestExplainAliasesBytes` pins byte for byte (`tmp/build-notes/phase2-AL4.md`); keep the name and type of `tsbsFields` in `size_test.go`, which `labels_test.go` (T3, T10) reads | `internal/tscodec/{header.go, stats.go, builder.go, string.go, const.go, header_test.go, stats_test.go, fuzz_test.go}`, `internal/query/{plan.go, ts_split.go, block_filter.go, ts_source.go, block_group.go, ts_lastpoint.go, ts_strstats_test.go, ts_bench_test.go}`, `internal/tsstore/{sealer.go, size_test.go, strstats_marker_test.go}` | T4, T5, T6, AL1, AL4 |
| T8 | `TS.MRANGE` and `DOC.STATS` through the cursor, `GROUPBY` by map (4.6 steps 6 and 7) | `internal/tscmd/{mrange.go, range.go, mrange_test.go, mrange_bench_test.go}`, `internal/cmddoc/timeseries.go` | T3, T4 |
| T9 | B1 prefix bloom behind `--ts-prefix-bloom` (3.3): the knob's row in `docs/compat/timeseries.md` section 4 and its `TestInfoWriteKnobs` entry in the same edit as the flag (2.4), the one-entity cursor's `TSEntityChunkBounds`, no memtable prefix bloom, the `NILDB_TEST_TS_PREFIX_BLOOM` test switch, `BenchmarkTSSeriesSeek` (each pair read through `View.Series`) and `BenchmarkTSIngestSeal`, with the keep rule of 3.7. If B1 is deleted, T9 removes the row and the map entry again | `internal/store/{options.go, ts_prefix.go, ts_prefix_test.go, ts_prefix_probe_test.go, cgo_readopts.go, cgo_readopts_noshim.go, iterator.go, store.go}`, `internal/tsstore/{cursor.go, prefix_bench_test.go, store_test.go}`, `internal/query/ts_test.go`, `internal/config/{config.go, flags.go, config_test.go}`, `internal/admin/admin_test.go`, `internal/testutil/server.go`, `cmd/nildb/{main.go, main_test.go, ts_integration_test.go}`, `docs/compat/timeseries.md` | T2, T4, T5 |
| T10 | B2 in-memory postings (3.4: cpu-max-all-8 passed the 100 µs threshold, so T10 builds it), with the keep rule of 3.7 timed on the whole `Query` per shape | `internal/tsstore/{labels.go, collection.go, redis.go, sweeper.go, labels_test.go, labels_bench_test.go}` | T3, T4, T5; AL5 built (7.1) |
| T11 | `tsbench recovery -allow-loss` with a unit test of its loss arithmetic, `tsbench compat` with its address flags and comparator tests (below), report rows for the new INFO lines | `cmd/tsbench/{main.go, spawn.go, spawn_test.go, compat.go, compat_test.go, report.go, metrics.go, queries_test.go}` | T5 |
| T12 | Shutdown: cancel after grace, stage log, watchdog, `NIL.DEBUG READ-LOOP`, `TestShutdownUnderLoad` and `TestShutdownWatchdog` (4.7 steps 2, 4, 5) | `internal/server/{server.go, debug.go, shutdown_test.go}`, `cmd/nildb/{main.go, main_test.go}` | T2, T5, T9 |
| T13 | Documents. Design: §1.1 G3 and G4; §2.3, the `tsstore.Open` comment (line 683) that says a read-only open builds no tails; §3.3 (if B3 kept); §3.10, where `checkLayout` accepts three markers and both `-3` triggers are named (the first alias, and the first `FlagStrStats` seal if B3 is kept); §4.6, whose recovery paragraph (line 1389) still says a read-only store builds no tails; §4.10, §5.4, §5.8, §5.11, §9.5; §9.6, whose `INFO timeseries` list gains `ts_seal_peak_bytes` and `ts_seal_subpasses`; A29 (if B1 kept). Compatibility document sections 3, 4 and 7. HANDOVER: "Arka decides" items 2, 3 and 4; item 6 marked approved by decision 6, which T14 settles; the "W4 at 500K and above needs a design decision" sentence of the Benchmark section (4.4); the Open items bullets on the slow read-only LSM `TS.MRANGE`, head scans that read whole windows, the SIGTERM stop and `tsbench recovery` having no test; a new "Arka decides" item listing the rows of 4.8 with their measured values and proposed fixes; the `FlagStrStats` trigger in the layout-marker line under Environment if B3 is kept. This file: the 2.4 `ts-seal-mem-mb` row and 4.4 step 6, which say the sealer splits once the estimate exceeds the knob where T5 plans at 40% of it, and the section 3.7 outcomes. `internal/tsstore/store.go`, comments only: the package comment (line 16) and the `Open` comment (line 66) still say a read-only store builds no tails | `docs/design/aliasing-and-timeseries.md`, `docs/design/ts-performance-phase2.md`, `docs/compat/timeseries.md`, `docs/HANDOVER.md`, `internal/tsstore/store.go` | T2 to T12, AL8 |
| T14 | Baselines and benchmarks (section 5), settling section 1.3 with the reply fixes it implies; the long tests; the "End to end" column of 3.7 and an "Arka decides" item for each kept candidate that misses its rule end to end. In HANDOVER: the Redis tools line under Environment (Homebrew Redis, with the version `redis-server --version` printed), the Ports line (the baselines on 6391 and 27018), engine backlog item 8 closed or reworded, and "Arka decides" item 6 settled with a link to `bench/results/<date>-baselines.md` | `bench/results/<date>-{rocksdb,lsm,btree,pgheap,baselines}.md`, `internal/tscmd/{errors.go, double.go, madd.go, incr.go, parse.go, filter.go, mget.go, mrange.go, errors_test.go, reply_golden_test.go, goredis_conformance_test.go, kvrocks_port_test.go, compat_doc_test.go}`, `internal/datefn/{trunc.go, trunc_test.go}` (only if P1 changes), `docs/design/aliasing-and-timeseries.md`, `docs/design/ts-performance-phase2.md`, `docs/compat/timeseries.md`, `docs/HANDOVER.md` | every other task of both documents |

**`tsbench compat` flags (T11).** `-nildb` (default `127.0.0.1:6380`, as every other subcommand's `-addr`), `-redis` (no default, required), `-script` (required), `-tsbs` (compare parsed values instead of bytes, 5.5) and `-out` (default standard output). Before it dials either server, the command splits both addresses with `net.SplitHostPort` and refuses a missing `-redis` and any address whose port is 6379 or 27017, whatever the host. `compat_test.go` replaces the dial function (`compatDial`) and asserts that a missing `-redis`, `-redis 127.0.0.1:6379` and `-nildb localhost:27017` each fail without a dial.

T14 settles every 1.3 row and section 6 item with this comparator, so `compat_test.go` also tests it against two fake servers behind `compatDial`: equal bytes match; `1.5` against `1.50` mismatches by bytes and matches under `-tsbs`; `TS.MRANGE` replies that hold the same series in different orders match only under `-tsbs`; without `-tsbs` the RESP2 connection selects database 0 and the RESP3 one (`HELLO 3`) database 1, and with `-tsbs` both select database 0, where the fork loads (`openCompat`). A new `cmd/tsbench/spawn_test.go` tests the loss report of `tsbench recovery -allow-loss` without a server: from fixed `recoveryResult` values it checks acknowledged, counted and lost samples, the lost seconds at the measured rate, `-1` when the count was not read, and that `check` fails on a loss only without `-allow-loss`. HANDOVER lists `tsbench recovery` as untested, and this is its first test.

**Long tests.** `TestStoredValueLookupWork` (T4), `TestSealWindowMemory` (T5) and `TestShutdownUnderLoad` (T12) skip unless `NILDB_LONG_TESTS=1`. Each reads the variable itself, so no shared test helper changes. Without the guard they would run in every `make test`, `make test-race` and four-engine `make test-engines`, where pgheap and B+ tree ingest rates and `-race` can pass go test's 10-minute default timeout. Each runs once in its task's gate on RocksDB with `-timeout 30m`, and all three run again in T14's gate. Tests assert counted work (seeks, `Next` calls, rows, heap bytes); millisecond bars stay in the benchmarks and the results files, and the SIGTERM test's 10 s exit bar is the one time limit a test checks. `TestShutdownWatchdog` (T12, 4.7) is not a long test: it holds a 1 s shutdown timeout and runs in the default suites.

Gates run outside the sandbox, which blocks the Go build cache and local port binding, and call go only through the Makefile, which exports the cgo flags. Each starts with

```
test -z "$(find . \( -name '* 2' -o -name '* 2.*' \) -not -path './models/*' -not -path './tmp/*' -not -path './models.nosync/*' -not -path './tmp.nosync/*')" && export PATH=/opt/homebrew/bin:$PATH GOPROXY=off &&
```

The iCloud check also catches copies of directories (`internal/tsstore 2`) and of files without an extension (`Makefile 2`). A hit, including one under the ignored `rust/target/`, is moved, never deleted, into `tmp/icloud-copies-2026-10-20/` under its relative path, and the gate runs again. Since 2026-10-30, `tmp`, `models`, `bin`, `data` and `rust/target` are symlinks to `*.nosync` directories, which iCloud Drive does not sync (`.gitignore`). `find` does not follow the symlinks and walks the `*.nosync` directories, so the check leaves out `./tmp.nosync` and `./models.nosync` by name; without that, copies moved into `tmp/icloud-copies-2026-10-20/` would fail every later gate. Inside `PKG`, make expands `$`, so an anchor in a `-run` or `-fuzz` pattern is written `$$` and reaches go test as `$`; a lone `$` followed by a space is an empty make variable and takes the space with it (`make -n` shows `-fuzz ^FuzzParseHeader$ -fuzztime` arriving as `-fuzz ^FuzzParseHeader-fuzztime`). The anchors matter for `^FuzzDecode$$`, since `FuzzDecodeTimes`, `FuzzDecodeInts` and `FuzzDecodeFloats` also match `FuzzDecode`. The gate continues:

| Task | Gate after the common start |
| --- | --- |
| T1 | `test -z "$(gofmt -l internal/config internal/admin internal/query cmd/nildb)" && make vet PKG='./internal/config/... ./internal/admin/... ./internal/query/... ./cmd/nildb/...' && make test PKG='./internal/config/... ./internal/admin/... ./internal/query/... ./internal/tscmd/... ./cmd/nildb/...' && make build-engines && make test-engines ENGINE_PKGS='./internal/query/... ./cmd/nildb/...'` |
| T2 | `test -z "$(gofmt -l internal/store)" && make vet PKG=./internal/store/... && make test PKG='./internal/store/... ./internal/tsstore/...' && make test-race PKG=./internal/store/... && make build-engines && make test-engines ENGINE_PKGS=./internal/store/...` |
| T3 | `test -z "$(gofmt -l internal/tsstore)" && make vet PKG=./internal/tsstore/... && make test PKG='./internal/tsstore/... ./internal/tscmd/...' && make test-race PKG=./internal/tsstore/... && make test PKG='-run XNONE -bench BenchmarkLabelQuery -benchtime 1x ./internal/tsstore/' && make build-engines && make test-engines ENGINE_PKGS='./internal/tsstore/... ./internal/tscmd/...'` |
| T4 | `test -z "$(gofmt -l internal/tsstore)" && make vet PKG=./internal/tsstore/... && make test PKG='./internal/tsstore/... ./internal/query/... ./internal/tscmd/... ./internal/cmddoc/...' && make test-race PKG=./internal/tsstore/... && NILDB_LONG_TESTS=1 make test PKG='-run TestStoredValueLookupWork -timeout 30m ./internal/tsstore/' && make test PKG='-run XNONE -bench BenchmarkTailLessRange -benchtime 1x ./internal/tsstore/' && make build-engines && make test-engines ENGINE_PKGS='./internal/tsstore/... ./internal/query/... ./internal/tscmd/...'` |
| T5 | `test -z "$(gofmt -l internal/tsstore)" && make vet PKG=./internal/tsstore/... && make test PKG='./internal/tsstore/... ./cmd/nildb/...' && make test-race PKG=./internal/tsstore/... && NILDB_LONG_TESTS=1 make test PKG='-run TestSealWindowMemory -timeout 30m ./internal/tsstore/' && make build-engines && make test-engines ENGINE_PKGS='./internal/tsstore/... ./cmd/nildb/...'` |
| T6 | `test -z "$(gofmt -l internal/query)" && make vet PKG=./internal/query/... && make test PKG='./internal/query/... ./internal/sqlfront/... ./cmd/nlq-eval/... ./cmd/nildb/...' && make test-race PKG=./internal/query/... && make build-engines && make test-engines ENGINE_PKGS=./internal/query/...` |
| T7 | `test -z "$(gofmt -l internal/tscodec internal/query internal/tsstore)" && make vet PKG='./internal/tscodec/... ./internal/query/... ./internal/tsstore/...' && make test PKG='./internal/tscodec/... ./internal/query/... ./internal/tsstore/...' && make test PKG='-run XNONE -fuzz ^FuzzParseHeader$$ -fuzztime 30s ./internal/tscodec/' && make test PKG='-run XNONE -fuzz ^FuzzDecode$$ -fuzztime 30s ./internal/tscodec/' && make test-race PKG=./internal/query/... && make test PKG='-run XNONE -bench BenchmarkTSDocPipelines -benchtime 1x ./internal/query/' && make build-engines && make test-engines ENGINE_PKGS='./internal/query/... ./internal/tsstore/...'` |
| T8 | `test -z "$(gofmt -l internal/tscmd internal/cmddoc)" && make vet PKG='./internal/tscmd/... ./internal/cmddoc/...' && make test PKG='./internal/tscmd/... ./internal/cmddoc/... ./cmd/nildb/...' && make test-race PKG=./internal/tscmd/... && make build-engines && make test-engines ENGINE_PKGS='./internal/tscmd/... ./internal/cmddoc/...'` |
| T9 | `test -z "$(gofmt -l internal/store internal/tsstore internal/query internal/config internal/admin internal/testutil cmd/nildb)" && make vet PKG='./internal/store/... ./internal/tsstore/... ./internal/query/... ./internal/config/... ./internal/admin/... ./internal/testutil/... ./cmd/nildb/...' && make vet PKG='-tags nildb_no_shim ./internal/store/...' && make test PKG='./internal/store/... ./internal/tsstore/... ./internal/query/... ./internal/config/... ./internal/admin/... ./internal/testutil/... ./internal/tscmd/... ./cmd/nildb/...' && NILDB_TEST_TS_PREFIX_BLOOM=1 make test PKG='./internal/tsstore/... ./internal/tscmd/... ./internal/query/... ./cmd/nildb/...' && NILDB_TEST_TS_PREFIX_BLOOM=1 make test PKG='-tags nildb_no_shim ./internal/tsstore/...' && make test PKG='-tags nildb_no_shim ./internal/store/...' && make test-race PKG=./internal/store/... && make build-engines && make test-engines ENGINE_PKGS='./internal/store/... ./internal/tsstore/...'` |
| T10 | `test -z "$(gofmt -l internal/tsstore)" && make vet PKG=./internal/tsstore/... && make test PKG='./internal/tsstore/... ./internal/tscmd/...' && make test-race PKG=./internal/tsstore/... && make build-engines && make test-engines ENGINE_PKGS='./internal/tsstore/... ./internal/tscmd/...'` |
| T11 | `test -z "$(gofmt -l cmd/tsbench)" && make vet PKG=./cmd/tsbench/... && make test PKG=./cmd/tsbench/... && make test-race PKG=./cmd/tsbench/... && make tsbench` |
| T12 | `test -z "$(gofmt -l internal/server cmd/nildb)" && make vet PKG='./internal/server/... ./cmd/nildb/...' && make test PKG='./internal/server/... ./cmd/nildb/...' && make test-race PKG=./internal/server/... && NILDB_LONG_TESTS=1 make test PKG='-run TestShutdownUnderLoad -timeout 30m ./cmd/nildb/' && make build-engines && make test-engines ENGINE_PKGS='./internal/server/... ./cmd/nildb/...'` |
| T13 | `test -z "$(gofmt -l internal/tsstore)" && make vet PKG=./internal/tsstore/... && make test PKG='-run CompatDoc ./internal/tscmd/...' && ! grep -n 'to fill in' docs/design/ts-performance-phase2.md` |
| T14 | `test -z "$(gofmt -l ./internal ./cmd)" && make vet PKG='./internal/... ./cmd/...' && make test PKG='./internal/... ./cmd/...' && make test-race PKG='./internal/... ./cmd/...' && make build-engines && make test-engines ENGINE_PKGS='./internal/... ./cmd/...' && NILDB_LONG_TESTS=1 make test PKG='-run TestStoredValueLookupWork -timeout 30m ./internal/tsstore/' && NILDB_LONG_TESTS=1 make test PKG='-run TestSealWindowMemory -timeout 30m ./internal/tsstore/' && NILDB_LONG_TESTS=1 make test PKG='-run TestShutdownUnderLoad -timeout 30m ./cmd/nildb/' && make tsbench && ls bench/results/*-baselines.md && grep -q 'End to end' docs/design/ts-performance-phase2.md && ! lsof -nP -iTCP:6380 -sTCP:LISTEN && ! lsof -nP -iTCP:6391 -sTCP:LISTEN && ! lsof -nP -iTCP:27018 -sTCP:LISTEN` |

No gate holds a `|` character, so each cell pastes into a shell as written. T14's gate names `./internal/... ./cmd/...` instead of the Makefile's default `./...`, which also reaches the scratch packages under `tmp`: `tmp/t5probe/probe_test.go`, a T5 probe left there on 2026-10-21, calls `tscodec.NewBuilder`, so a change T7 makes to the `Builder` would fail T14 in a file no task owns. Every NilDB package lives under `internal` or `cmd`.

### 7.1 Dependencies on the alias tasks

This list is the same in `server-aliases.md` section 12. It was checked against the file lists of both task tables; any file not listed here is edited by tasks of one document only.

| File or API | Tasks, in order | Dependency |
| --- | --- | --- |
| `internal/store/store.go` | AL1, T2, T9 | T2 depends on AL1; T9 depends on T2 and so on AL1 |
| `internal/query/plan.go` | AL4, T7 | T7 depends on AL4 |
| `internal/tsstore/collection.go` | AL5 (built), T10, AL5 (gate rerun) | T10 depends on AL5 built; AL5's gate reruns after the T9 and T10 gates pass, and AL6 waits for that rerun. T10's interrupted run edited this file (`labels`, line 52) at 23:56:57 on 2026-10-21, before AL5's gate reran |
| `internal/cmddoc/timeseries.go` | T8, AL6 | AL6 depends on T8 |
| `docs/HANDOVER.md` | AL8, T13, T14 | T13 depends on AL8; T14 depends on T13 |
| `layout.LayoutMarker3` and `store.LayoutLevel` (no shared file) | AL1, T7 | T7 depends on AL1, because its seal batch writes the marker (server-aliases.md 3.2, ts-performance-phase2.md 3.5) |
| every file | T14 last | T14 depends on every AL and T task |

A task never edits a file that a task of the other document lists until that task's gate has passed. T10's edit of `collection.go` broke that rule. AL5's code is complete and changes only if its own gate fails, and any such fix stays in AL5's files, so T10 needs only AL5 built; AL5's gate also runs every `tsstore` and `docstore` test, T10's half-written B2 and T9's `internal/store` changes included, so it reruns after both of their gates pass. On 2026-10-26, and again on 2026-10-30, `make test` of `tsstore`, `docstore` and `catalog` passed on RocksDB.
