# Column aliasing and time-series storage: architecture

Written 2026-10-20 for Arka's request "I want column/case aliasing and seamless performance for time series data." It turns `docs/research/findings/11-aliasing-and-time-series.md` (doc 11) into contracts an engineer can build against, on top of `docs/design/architecture.md` (the v1 contracts, which still hold where this file says nothing), `docs/design/rust-engines.md` and `docs/research/findings/10-text-to-query.md` (doc 10). The build order is in [aliasing-and-timeseries-build-plan.md](aliasing-and-timeseries-build-plan.md).

Citations: `§4a` is a section of doc 11; `[L1]` to `[L14]` are the raw files in `tmp/research-11/` that doc 11 section 10.2 lists (L1 `code-query-aliasing.md`, L2 `code-storage-timeseries.md`, L3 `sql-aliasing.md`, L4 `field-aliases-docdb.md`, L5 `timeseries-mongodb-elastic.md`, L6 `timeseries-redis.md`, L7 `timeseries-lsm-storage.md`, L8 `time-functions.md`, L9 `gap-1.md`, L10 `gap-2.md`, L11 `gap-3.md`, L12 `gap-4.md`, L13 `gap-5.md`, L14 `gap-6.md`); `L6 F23` is finding F23 of L6; `[T24]`, `[D2]`, `[Q15]`, `[B9]`, `[R12]` are the web sources of doc 11 section 10.3. A choice with no citation is an engineering decision made here, and its reason is given next to it.

Code facts were read on 2026-10-20 at branch `nc_nildb_feature_20261005_b1` (main 760405d plus the uncommitted `internal/nlq` and `cmd/nlq-eval`).

## 1. Scope and decisions

### 1.1 Decisions Arka took

| # | Decision | Basis |
| --- | --- | --- |
| G1 | Aliasing is reading A only. A Go package that `cmd/nlq-eval` imports now and nildb-ui later accepts `AS` column aliases, table aliases, CASE and IIF, identifiers in any letter case, the double-quoted-literal fallback, and child-table joins as `$unwind`, with SQLite's binding order. Phase 1 kept no field aliases in the server; on 2026-10-21 Arka chose server-side aliases as well (phase 2 decision 1), which [server-aliases.md](server-aliases.md) specifies. | §1, §4a, §4b; cryptic names cost Arctic at most 1 of 60 questions [L14]; Arka, 2026-10-21 |
| G2 | Time series in the order of §1: (1) date operators and embedded zone data, (2) planner work on ordinary collections, (4) one bucket store in a new `ts` column family behind MongoDB-style time-series collections, (5) a block executor for `NIL.AGGREGATE`, (6) `TS.*` as narrow views on the same store with Redis 8.10 reply shapes, so the RedisTimeSeries TSBS fork runs unchanged. | §1, §5 |
| G3 | Step 3 of §1 adds knobs only, each defaulting to today's behaviour: a rate-limiter mode and auto-tune knob, an IO_LOW knob for time-series scans, and an opt-in `manual_wal_flush` that can lose about 1 s of acknowledged writes on a process crash. No default changes. No pipelined commit sharing. | §9 questions 2 to 5; L12 G1, B7; L11 M6 |
| G4 | No outside installs. `cmd/tsbench` generates TSBS cpu-only data and runs W1 to W5 of §7 against a running NilDB over RESP. Redis, MongoDB and TSBS baselines are a later, approved step. | §7; L13 |
| G5 | Rollup rules beyond `TS.CREATERULE`, gap filling (`$densify`, `$fill`, SQL gapfill) and buffered ingest are later. | §1 item 7 |
| G6 | Code is copied only from the permissive sources of §8, each with its licence file and, for an Apache-2.0 source that ships one, its NOTICE file carried verbatim; every copied file starts with a "modified by NilDB" header (Apache-2.0 §4(b), §4(d)). RedisTimeSeries and MongoDB behaviour is reimplemented from their documentation; section 1.3 lists each behaviour this design first read in their source and how it is settled. One copy is outside §8's list: Go `lib/time/zoneinfo.zip`, IANA tz data (public domain) packaged by Go under BSD-3-Clause, which `tzdb` embeds (A26); approved by the lead on 2026-10-20 and confirmed by Arka on 2026-10-21 (phase 2 decision 2 in [phase2-decisions-2026-10-21.md](phase2-decisions-2026-10-21.md)). | §8; Arka, 2026-10-21 |
| G7 | Everything stays uncommitted on the current branch. | Arka |

### 1.2 Decisions taken in this design

| # | Decision | Reason | Basis |
| --- | --- | --- | --- |
| A1 | Four new leaf packages: `tzdb` (embedded zones), `datefn` (pure date math, MongoDB and SQLite semantics), `tscodec` (column codecs), `tsagg` (RedisTimeSeries aggregators). Three new upper packages: `tsstore`, `tscmd`, `sqlfront`. | `query`, `sqlfront`, `tscmd` and `tsstore` all need date math or codecs; a leaf keeps them testable without a store and keeps the import graph a DAG. | §5c ("encode in Go so all four engines store the same bytes"); L6 implication 6 |
| A2 | Every `ts` key starts with the 4-byte `coll_id`, then a one-byte record tag. | `DOC.DROP` of a time-series collection is one range delete over `[coll_id, coll_id+1)` (sub-ranges on pgheap, 4.8). `col`'s `idFilter` deleted a prototype's chunks because it reads the first 4 bytes, so time series gets its own CF. | L10 F26; architecture.md §5 drops |
| A3 | Chunk keys are partition-major: `coll | 'C' | partition | kind | entity | window | part`. Headers (`kind 'h'`) and bodies (`kind 'b'`) share every other key byte. | Retention is one range delete per expired partition on every engine (0.05 to 1.7 ms for a 3,000-row partition; sub-ranges of at most 4,096 keys on pgheap, 4.8) and covers headers and bodies at once. Header-only plans read 9.9 MB where bodies are 309 MB. | L11 M1; L10 M3, M4 |
| A4 | Windows are epoch-aligned, 3600 s by default; a span must divide 86,400 s or be a multiple of it. Partitions are a multiple of the span: 1 day by default; with a TTL, TTL/25 rounded down to a multiple of the span, between one span and 30 days. | Hour-aligned windows let hourly aggregates decode no chunk, for 5.9% more chunks. Cassandra TWCS advises 20 to 30 windows per retention. | L10 M1, M2; [T60]; L5 M4 |
| A5 | Head keys are time-ordered inside a window: `coll | 'W' | window | gen | ts | entity | cmdseq | row`. One sealer goroutine per store seals whole windows. A per-collection epoch (`gen`) and a brief exclusive collection lock fence each seal pass, and each chunk records the highest epoch it absorbed, so a seal can be repeated after a crash. | Time-ordered head keys with one range delete per window were the fastest durable path on every engine (2.31M, 2.03M, 0.98M, 0.40M samples/s). One store-wide sealer kept the LSM at one tombstone per window, where 32 workers left 384. | L11 M2, M6 |
| A6 | Each entity keeps an in-memory tail of its unsealed rows, encoded with the chunk codecs, for OLTP reads. A read falls back to scanning the head when a tail is missing. | Head keys are ordered by time, so one entity's rows are spread among every other entity's rows of the window: one `TS.RANGE` would scan 1.44M keys for TSBS at 4,000 hosts. Encoded tails hold about 2 bytes per sample. | L11 M2 measured sealed reads only; L11 M7 |
| A7 | Caches gain entries only after the batch commits, through a new `command.TxnState.AfterCommit` that the executor and `EXEC` run after the commit and before unlocking, whenever the command did not fail. An invalidation may also run before the commit, and then runs again after it; a cache fill that read the store before an invalidation never installs its result (section 4.4). | A sample is acknowledged only after `DB.Write` returns, and a cache must never show an uncommitted row or a row a committed command removed. | L12 implication 12 |
| A8 | No acknowledged sample lives only in Go memory. | A Go-memory head is outside every RocksDB snapshot and breaks freshness 0. | L12 (c), implication 13; G5 |
| A9 | Codecs per column per chunk, chosen by an encoding byte: delta-of-delta timestamps (Prometheus buckets), delta-zigzag-simple8b integers, integral doubles through the integer codec, Prometheus XOR for other doubles, plus bool, string-dictionary, raw-BSON and constant columns. | TSBS values are integers: simple8b stored 0.544 B/pt against Gorilla's 0.964 and decoded in 6.9 ns against 15.5 ns. With timestamp jitter Gorilla's delta-of-delta won (1.26 against 1.86 B/pt). | L11 M7; §5c; [T36], [T47] |
| A10 | A chunk body is split into parts at the first of two limits: the engine's value threshold (60 KiB on RocksDB and the LSM, 980 B on the B+ tree, 1,900 B on pgheap) or 4,096 rows (`tscodec.MaxPartRows`). Tail segments use the same limits. Each part has its own header. | The B+ tree moves values past about a quarter page minus the key to overflow chains; pgheap TOASTs tuples past 2,032 B. Without a row cap a constant series sampled every millisecond packs about 490,000 rows into 60 KiB, past `Block.Sel`'s uint16 range, and the per-worker scratch charge (5.4) assumes a bounded block. L2 pairs the byte cap with a sample cap. | §2; L2 C15, C16; L9 W3 |
| A11 | No compaction filter on `ts`. Collection TTL drops each expired partition with exactly one range delete and records the drop in a per-collection mark (section 4.8); per-key `RETENTION` deletes whole chunks with point deletes from a Go sweeper. Every read clamps to retention. | A retention compaction filter removed 500 of 1,000 chunks from under a held snapshot; ordinary deletes respect snapshots on all four engines. | §2; L12 G3, (d); [T24] |
| A12 | A late sample is written to the head of its own window and folded in when that window is sealed again. A sealed chunk is never rewritten inline. | Inline read-modify-write cost 40 to 67% of ingest at 10% late; late samples in head keys kept RocksDB at 1.49M samples/s. | L11 M3, implication 7 |
| A13 | `TS.DEL` and `DOC.DELETE` write delete markers into the head. Only the sealer rewrites chunk keys. | One writer of chunk keys means foreground commands and the sealer never race on a chunk, and a delete is one ordinary commit that also works inside `MULTI`. | engineering |
| A14 | A `TS.*` key is a Redis key of a new collection type `TTimeSeries` (6) with a version and a version-map entry. `TYPE` replies `TSDB-TYPE`. The key's version is its entity version. Key names are read from the version map, so `RENAME` needs no time-series code; `MOVE` of a time-series key is refused. | `DEL`, `RENAME`, `EXPIRE`, `FLUSHDB`, `SCAN`, `KEYS` and `EXISTS` keep Redis semantics through code that exists. | L9 F21; L6 F36, F43 |
| A15 | The label index lives in `ts` per hidden collection, byte-exact; a filter scans its smallest positive matcher and tests the rest. | RedisTimeSeries matches labels byte-exact, and folding would merge `Region=EU` with `region=EU`. | L6 F41, implication 5; L14 C3, implication 11 |
| A16 | `DUPLICATE_POLICY` defaults to `BLOCK` for `TS.*` keys (`nildb.ts-duplicate-policy`); collections keep duplicates. | RedisTimeSeries' default and MongoDB's behaviour. | §5f; L6 F9 |
| A17 | Time-series rows get no generated `_id`. A client-supplied `_id` is stored as an ordinary measurement field. `DOC.GET` is refused. | MongoDB drivers generate `_id` client-side; RESP clients do not, and an ObjectId costs about 12 B per row. | L9 open question 6 |
| A18 | On a time-series collection `DOC.UPDATE`, `DOC.REPLACE`, `DOC.CREATEINDEX` and `DOC.DROPINDEX` are refused; `DOC.DELETE` takes only filters on the meta field and time field. | MongoDB restricts updates to the meta field and builds indexes on buckets; NilDB's meta filters run over the entity list, which is in memory. | L5 M17, M21 |
| A19 | The block executor runs eligible pipeline prefixes on column blocks, answers chunks from headers where the conditions of §5.3 hold, and unpacks to BSON rows otherwise. | Blocks ran 24 to 48 times faster than unpacking in memory; hour-aligned headers answered Q10 over 17.28M rows in 17.8 ms. | L10 M1, M2 |
| A20 | The row cap is charged once per decoded block; a header-answered chunk counts as one row. | The overshoot stays under one chunk per worker, and a year of hourly headers does not hit the cap that bounds decoding. | L10 implication 5 |
| A21 | `MAXMEM` is charged per group slot and once per worker for scratch. The `Accountant` becomes atomic. Workers come from one store-wide pool of `nildb.ts-agg-workers` slots (default 4) that every analytic command shares. A plan runs on one worker when it is header-only, and when it decodes bodies on RocksDB while `nildb.ts-scan-io-low` is yes. | Block group state cost 80 to 152 B per group against 239 to 663 B in `groupOp`. Header-only plans got slower past 2 goroutines. Q10 over stored bodies at IO_LOW took 1,524 ms on 1 goroutine and 1,585 ms on 12, because the limiter binds; each command would otherwise multiply `analytics-max-concurrent`. | L10 M1, M2, M3, F21, implication 7 |
| A22 | `TS.GET`, `TS.RANGE`, `TS.REVRANGE`, `TS.MGET`, `TS.INFO`, `TS.QUERYINDEX` and `TS.QUERYLABELS` are OLTP reads with no semaphore and no lease. `TS.MRANGE` and `TS.MREVRANGE` wait at most 1 s for one of 4 slots, then run anyway, and never take a counted lease. `NIL.AGGREGATE` stays `Analytic`. | go-redis retries a timed-out read 3 times and never retries `ERR too many analytical queries`; dashboards must not exhaust the 32 leases. | L12 (a), D3, implication 4; [T38] |
| A23 | The layout marker becomes `nildb-layout-2` in the batch that creates the first time-series collection. The new binary accepts both markers; an older binary refuses `-2`. The first read-write open by the new binary also creates the `ts` column family, and from then on an older RocksDB binary cannot open the directory even at `nildb-layout-1` (`Column families not opened: ts`), so that open rules out a downgrade. A read-only open (`--readonly`) creates nothing: it opens the families that exist and serves a missing `ts` as empty. | A pre-time-series binary would read the collection record without its `timeseries` options and answer queries with no rows. Checkpoints taken before the upgrade have eight families and must stay readable. | L14 B12, B13, implication 8; `cmd/nildb/main.go` `openStore` |
| A24 | The SQL front end binds as SQLite does, keeps the double-quote fallback on by default with a warning, translates `LIKE` with SQLite's ASCII case folding (an `i` regex, so no index bounds), and translates comparisons between a date column and a text literal so they return what SQLite returns on the eval's text copy, with a lint warning. | The eval compares NilDB answers with SQLite's; the fallback recovers XiYan-7B's 3 lost answers and changes no Arctic or Kwai answer. | §4a; L3 F3.10; L8 §8; doc 10 §2a |
| A25 | `$strftime` is a NilDB-only expression that implements SQLite's `date.c` substitutions and modifiers. The translator maps `strftime()`, `date()`, `time()`, `datetime()`, `julianday()` and `unixepoch()` onto it one to one, and a `GROUP BY` on a fixed-width calendar prefix becomes `$dateTrunc`, formatted with `$strftime` at the end. | One operator reproduces SQLite text exactly; `$dateTrunc` keys are monotone in time, which streaming `$group` and header answers need. | L8 implication 2; §6 |
| A26 | `tzdb` embeds a copy of Go 1.27.1's `lib/time/zoneinfo.zip` (tzdata 2026c, 598 zones) and reads it with its own stored-zip reader. | Zone names then match case-insensitively on every host; `archive/zip` fails on this Mac through a bad module-index entry. | L8 §6, implication 10; [D18] |
| A27 | The index-against-rowscan cost check uses constants measured in L1 and is skipped when the size estimate fell back to the document count. | Without sizes (data still in memtables) the estimate is the whole collection and the check would wrongly pick a rowscan. | L1 §7; `planner.go` `estimate` |
| A28 | `cmd/nlq-eval` gains a `translate` mode (gold SQL through the translator, run on NilDB, compared with SQLite) and `run -exec nildb` (the model's SQL on NilDB), and it refuses a `sqlite3` older than 3.46.0 for questions tagged `week`. | The translator is tested before any model run (doc 10 §8); the miniconda 3.45.3 returns NULL for `%U`, `%V`, `%G`. | L8 implication 13 |
| A29 | `ts` CF options: the main block cache, 64 KiB blocks, ZSTD on every level including the bottommost, a Ribbon whole-key filter, four memtables of 32 MiB inside the shared 256 MiB budget, no prefix extractor, no compaction filter, no periodic compaction. | Sealing and WAL-off runs stopped on the two-memtable limit. One compression on every level keeps trivial moves possible. | L12 implication 8; L7 implication 2, 7 |
| A30 | The TS loader path never returns a per-slot error on valid TSBS input, and loads start from an empty store. | One error element in one `TS.MADD` reply aborts the 2022 TSBS loader. | L13 D3, D4 |
| A31 | RESP2 doubles are simple strings, as the redis.io command pages state. Their text is provisional (section 1.3): integers without a decimal point, other values in fixed notation when the integer part is non-empty and the exponent fits, otherwise `E` notation with no `+`. That form was read in RedisTimeSeries' dragonbox source, so it becomes a test oracle only after the approved baseline step compares it with Redis 8.10.2. | go-redis parses either form; TSBS never compares value text. | L13 F2, F5, open question 5 |
| A32 | `cmd/tsbench` gates only on correctness assertions (freshness 0, no admission refusals, all samples counted); throughput and latency are reported against the §7 targets. | With today's auto-tuned limiter, ingest above 500K samples/s stalls; the targets are evidence for Arka's limiter decision, not a pass/fail on defaults. | L12 G1 |
| A33 | `TS.RANGE ... EMPTY` ships with the Redis surface. Document-side gap filling stays later (G5). | `EMPTY` is one branch of the bucket loop and is part of the Redis 8.10 argument grammar the fork may send. | L6 implication 2 |
| A34 | A collection entity is (`coll_id`, canonical meta bytes with object fields sorted at every level). Lookup is xxhash64 plus a byte-equality check. A `LockDoc` stripe on (`coll_id`, hash) serialises the creation of one entity. | MongoDB's normalisation and Prometheus' series map; a cache hit costs 8.7 to 14.7 ns against 0.76 µs for a `Get`. | L9 F2, F15, W4 |
| A35 | The field dictionary is per collection, one record per field id. | Concurrent inserts that add different fields write different keys and never lose each other's ids. | engineering |
| A36 | `DOC.COUNT` and `DOC.STATS` on a time-series collection sum header row counts and head rows under a snapshot; no `n/<coll_id>` counter is kept for them. | `DEL` of a `TS.*` key and partition drops would otherwise have to adjust a counter they cannot see. | engineering |

### 1.3 Behaviour first read in RedisTimeSeries or MongoDB source

The research read RedisTimeSeries (RSALv2/SSPLv1/AGPLv3) and MongoDB (SSPL) source for behaviour only (§8). Each behaviour below came from that reading. A row is documented, with the page that states it, or provisional: the code and its tests follow what the documentation says, and the approved baseline step (G4) settles the row with black-box calls to Redis 8.10.2 or `mongo:9.0.4` before any test uses the source reading as an oracle. The baseline step diffs every provisional row together with the error texts marked (N) in section 9.3.

| # | Behaviour (where used) | Read in | What the documentation says | Status and tests until the baseline step |
| --- | --- | --- | --- | --- |
| P1 | `$dateTrunc` sub-day bins in a zone count fixed milliseconds from 2000-01-01T00:00 local time, so New York 2-hour bins sit on even EST hours all year (6.2) | MongoDB `date_time_support.cpp` [D2] | The `$dateTrunc` page names the reference date 2000-01-01T00:00:00Z and does not say how sub-day bins align in a zone (L8 §2.3, open question 1) | provisional. W1.2's New York tests pin NilDB's rule as a NilDB test, not a MongoDB parity claim. |
| P2 | RESP2 value text (A31) | RedisTimeSeries `dragonbox.cpp` [L13 F5] | The `TS.RANGE` and `TS.MRANGE` pages: values are simple strings (L13 F2, L6 F18) | provisional. Reply goldens check the simple-string type and compare the value by `strconv.ParseFloat` result, not by bytes. |
| P3 | Error replies are `-ERR TSDB: <text>` (9.3) | RedisTimeSeries `module.c` prefixes texts with the `RTS_ERR` code [L13 F4]; the TSBS fork declares `errors.New("ERR TSDB: key already exists")` [L13 D4] | not stated: the texts L6 F35 lists start `TSDB: ` and show no code | likely. Goldens use `-ERR TSDB: `. |
| P4 | A `TS.*` command on a key of another type replies `TSDB: the key is not a TSDB key` (9.3) | RedisTimeSeries' key lookup [L6 F12] | not stated | provisional. Tests check for an `ERR TSDB: ` error and no write. |
| P5 | `TS.MADD` with a missing key (4.2, 9.3) | `module.c` puts `TSDB: the key is not a TSDB key` in that slot [L6 F12] | The `TS.MADD` page describes one error reply for a missing key (L6 F12) | NilDB follows the page: the whole command fails with `TSDB: the key does not exist` (N) and writes nothing. Tests check for an error reply and no write. |
| P6 | `TS.DECRBY k 5` on an empty series stores −5 (4.2) | `tsdb.c`: last value 0 minus the subtrahend [L6 F13] | The `TS.DECRBY` page says the value "is set to subtrahend" (L6 F13) | provisional. NilDB stores 0 − subtrahend. Tests check that the key exists with one sample at the given timestamp and leave the sign to the baseline step. |
| P7 | `FILTER_BY_TS` honours at most 128 timestamps (5.7) | `query_language.h` `MAX_TS_VALUES_FILTER` [B23, L13 F3] | The `TS.RANGE` page describes a list of timestamps with no limit | NilDB honours every listed timestamp. Tests check that 200 timestamps all filter. |
| P8 | `SELECTED_LABELS` compares names ignoring ASCII case (5.8) | `reply.c` `strcasecmp` [L13 F2] | The `TS.MRANGE` page: the option names a subset of labels and a missing label reports nil (L6 F23); no case rule | NilDB compares names byte-exact, as every label match does (A15). Tests check exact names and nil for a missing label. |
| P9 | The `TS.*` read clamp `max(from, last − retention)` (5.10) | `tsdb.c` `SeriesQuery` [L12 D2] | The `TS.CREATE` page: retention is "compared to the highest reported timestamp" (L12 D2) | documented; https://redis.io/docs/latest/commands/ts.create/ |
| P10 | A collection entity is keyed by its meta value with object fields sorted, so rows read back with sorted meta fields (A34, 3.6, 5.5) | MongoDB `src/mongo/db/timeseries/README.md` [L9 F15] | the research cites only that README | provisional. Tests pin NilDB's rule as a NilDB test; the baseline step compares the meta value MongoDB returns for an insert with unsorted meta fields. |

## 2. Package layout

### 2.1 Packages and imports

Import edges point downward, as in architecture.md §1. New packages are marked **new**.

| Package | Status | Responsibility | Internal imports |
| --- | --- | --- | --- |
| `internal/tzdb` | **new** | Embedded zone database, case-insensitive Olson lookup, UTC offsets. | none |
| `internal/datefn` | **new** | Pure date math: `$dateTrunc`, `$dateAdd`, `$dateDiff`, date parts, `$dateToString` format, SQLite time-value parsing, modifiers and `strftime`, a sorted-input bin cache. | tzdb |
| `internal/tscodec` | **new** | Column codecs, chunk headers and bodies, head-row values, streaming appenders, decoded blocks. Pure. | none |
| `internal/tsagg` | **new** | RedisTimeSeries aggregators and reducers (NaN rules, Welford variance, compensated sums), bucket grid, `BUCKETTIMESTAMP`, `EMPTY` fill values. | tscodec |
| `internal/keyenc` | changed | Exports `AppendEscaped`, the string escaping `ts` keys use. | none |
| `internal/layout` | changed | `TTimeSeries` metadata type, `LayoutMarker2`, every `ts` key builder and parser (`ts.go`). | keyenc |
| `internal/store` | changed | `CFTS`, `NumCFs = 9`, `ts` CF options, rate-limiter mode and auto-tune, `manual_wal_flush`, acceptance of both layout markers, read-only opens of directories without `ts`. | layout |
| `internal/config` | changed | New flags and runtime knobs (§9.5); an adjustable clock under `--enable-debug-commands`. | none |
| `internal/command` | changed | `TxnState` with after-commit hooks and per-transaction values, `Ctx.State`. | resp, store, config |
| `internal/server` | changed | Runs after-commit hooks in autocommit and `EXEC`; `tzdata_version` in `INFO server`. | resp, command, store, config, tzdb |
| `internal/redis` | changed | The `WithKeyHook` registration option, `TYPE` name for time-series keys, `MOVE` refusal. | command, resp, store, layout, geohash |
| `internal/docstore` | changed | `DOC.DROP` of a time-series collection deletes its `ts` range in the drop batch (section 4.8). | store, layout, keyenc, catalog, doc, geo (unchanged) |
| `internal/doc` | changed | `Matcher.CoveredBy` for covered index scans. | keyenc |
| `internal/catalog` | changed | `TimeSeriesOptions` in the collection record, `CreateTimeSeries`, `EnsureTimeSeries`, hidden `<db>.__ts` names. | store, layout, doc, geo |
| `internal/tsstore` | **new** | Entity records and cache, tails, head writes, windows and epochs, sealer, partitions, retention, sweeper, delete markers, label index, rule records, snapshot views over chunks and head. | store, layout, keyenc, catalog, doc, config, tscodec |
| `internal/query` | changed | New date expressions, `$switch`, `$strftime`, `$$NOW` through a compile context, timezone fix, streaming `$group`, covered scans, cost check, atomic `Accountant`, time-series plans and the block executor. | store, layout, keyenc, catalog, doc, geo, config, tsstore, tscodec, datefn |
| `internal/cmddoc` | changed | `DOC.CREATE ... TIMESERIES`, `DOC.*` routing and refusals for time-series collections. | command, resp, store, catalog, docstore, query, doc, layout, geo, tsstore |
| `internal/analytics` | changed | Block-executor counters in `INFO analytics`, `ts_bytes_since_created` in `NIL.SNAPSHOT LIST`, a `TSDB-TYPE` count in `NIL.KEYSTATS`. | command, resp, store, catalog, query, config, doc, tsstore |
| `internal/tscmd` | **new** | The 18 `TS.*` commands, `NIL.TSADMIN`, `INFO timeseries`, the `TS.MRANGE` admission queue, the Redis key hook. | command, resp, store, layout, catalog, config, redis, tsstore, tscodec, tsagg, query |
| `internal/nlq` | changed | DDL unique under ASCII case folding; case-insensitive table and column lookup; exported `Cell`; sampling of time-series collections. | doc (unchanged) |
| `internal/sqlfront` | **new** | Lexer, parser, AST, binder, translator from SQLite `SELECT` to `DOC.*`/`NIL.*` arguments, result conversion. | nlq, datefn |
| `internal/testutil` | changed | Passes the new store options. | server, store, config, command |
| `cmd/nildb` | changed | Opens `tsstore` before `redis.Register`, passes `tscmd.KeyHook` to it, registers `tscmd`, passes knobs, runs the WAL ticker under `manual_wal_flush`. | everything above |
| `cmd/nlq-eval` | changed | `translate` and `run -exec nildb` modes, `sqlite3` selection. | nlq, sqlfront |
| `cmd/tsbench` | **new** | TSBS cpu-only generator and workloads W1 to W5 over RESP. | nlq, sqlfront |

Leaves: `tzdb`, `tscodec`, `config` (and the existing `resp`, `keyenc`, `geohash`, `geo`); `nlq` imports only `doc`. `tsstore` never imports `query`, `command` or `redis`: it receives an `AfterCommit` registrar as an interface, and `tscmd.KeyHook` builds the hook that `cmd/nildb` passes to `redis.Register` (section 4.4). `query` reads time-series data only through `tsstore.View`. `sqlfront` emits command arguments and never imports a server package, so nildb-ui can import it.

### 2.2 Files

| Package | Files |
| --- | --- |
| `tzdb` | `tzdb.go` (Load, Canonical, Names, offsets), `zip.go` (stored-zip central directory reader), `zoneinfo.zip` (copy of `$GOROOT/lib/time/zoneinfo.zip`), `version.go` (`Version`, SHA-256 of the zip), `LICENSE-go.txt`, `tzdb_test.go` |
| `datefn` | `unit.go`, `trunc.go`, `add.go`, `diff.go`, `part.go`, `mongofmt.go`, `sqlite.go` (time values, modifiers), `strftime.go` (port of SQLite `date.c`, public-domain notice kept), `bincache.go`, one `_test.go` per file |
| `tscodec` | `doc.go`, `bstream.go` (bit stream), `time.go`, `simple8b.go`, `int.go`, `xor.go`, `floatint.go`, `bool.go`, `string.go`, `bsoncol.go`, `const.go`, `bitmap.go`, `stats.go`, `header.go`, `body.go`, `builder.go`, `appender.go`, `decode.go`, `headrow.go`, `block.go`, `LICENSE-prometheus.txt`, `NOTICE-prometheus.txt` (Prometheus' NOTICE, verbatim), `NOTICE-go-tsz.txt`, `LICENSE-jwilder-encoding.txt`, tests and fuzz targets per file; `bstream.go`, `time.go` and `xor.go` start with a "modified by NilDB" header |
| `tsagg` | `kind.go`, `state.go`, `grid.go`, `bucketts.go`, `reduce.go`, `empty.go`, tests |
| `keyenc` | `encode.go` (`AppendEscaped`), `golden_test.go` |
| `layout` | `ts.go` (new), `ts_test.go` (new), `redis.go`, `catalog.go` |
| `store` | `store.go`, `options.go`, `kv_rocks.go`, `kv_nil.go` (read-only opens without `ts`), `sweeper.go` (comment: `ts` is not swept), `store_test.go`, `knobs_test.go` (new) |
| `config` | `config.go`, `flags.go` (`Parse` installs an `OffsetClock` under `--enable-debug-commands`), `config_test.go` |
| `command` | `txnstate.go` (new), `ctx.go`, `txnstate_test.go` (new) |
| `server` | `exec.go`, `multi.go`, `info.go` (`tzdata_version`), `afterhook_test.go` (new) |
| `redis` | `register.go` (`Option`, `WithKeyHook`), `keyhook.go` (new), `common.go`, `generic.go`, `keyhook_test.go` (new) |
| `doc` | `match.go`, `match_test.go` |
| `catalog` | `timeseries.go` (new), `record.go`, `catalog.go`, `timeseries_test.go` (new) |
| `tsstore` | `store.go`, `options.go`, `collection.go`, `entity.go`, `meta.go`, `cache.go`, `tail.go`, `write.go`, `redis.go` (key create, alter, sample add), `window.go`, `sealer.go`, `seal_merge.go`, `recovery.go`, `retention.go`, `sweeper.go`, `delete.go`, `labels.go`, `rules.go`, `view.go`, `headscan.go`, `series.go`, `stats.go`, tests including `crash_test.go` |
| `query` | `expr.go`, `expr_date.go`, `expr_switch.go`, `expr_strftime.go`, `cost.go`, `planner.go`, `pipeline.go`, `op_group.go`, `op_addfields.go`, `op_geonear.go`, `op_unwind.go` (stage parsers take the compile context), `op_group_stream.go`, `scan_covered.go`, `distinct.go`, `plan.go`, `mem.go`, `op.go`, `ts_plan.go`, `ts_split.go`, `ts_source.go`, `block.go`, `block_filter.go`, `block_group.go`, `block_acc.go`, `ts_unpack.go`, `ts_lastpoint.go`, `ts_parallel.go`, `ts_pool.go` (the store-wide worker pool), tests |
| `cmddoc` | `ddl.go`, `write.go`, `find.go`, `register.go`, `timeseries.go` (new), `timeseries_test.go` (new) |
| `analytics` | `info.go`, `snapshot.go`, `register.go`, `keystats.go` (`TTimeSeries` count) |
| `docstore` | `drop.go` (`ts` range in `dropRanges`) |
| `tscmd` | `register.go`, `parse.go`, `filter.go`, `create.go`, `add.go`, `madd.go`, `incr.go`, `del.go`, `alter.go`, `get.go`, `mget.go`, `range.go`, `mrange.go`, `info.go`, `queryindex.go`, `querylabels.go`, `rules.go`, `reply.go`, `double.go`, `admission.go`, `admin.go`, `infosec.go`, `errors.go`, `keyhook.go`, tests, `goredis_conformance_test.go` (the go-redis specs ported to `testing` tables) with `LICENSE-go-redis.txt`, `kvrocks_port_test.go` (with a "modified by NilDB" header) with `LICENSE-kvrocks.txt` and `NOTICE-kvrocks.txt` (Kvrocks' NOTICE, verbatim) |
| `nlq` | `schema.go` (`Cell`), `sample.go`, `nlq_test.go` |
| `sqlfront` | `doc.go`, `token.go`, `lexer.go`, `ast.go`, `parser.go`, `errors.go`, `scope.go`, `bind.go`, `translate.go`, `filter.go`, `expr.go`, `dates.go`, `aggregate.go`, `join.go`, `command.go`, `result.go`, tests, `testdata/` |
| `cmd/nlq-eval` | `main.go`, `translate.go` (new), `exec.go` (new), `sqlite.go` (new), `main_test.go` |
| `cmd/tsbench` | `main.go`, `gen.go`, `tags.go`, `load.go`, `queries.go`, `retention.go`, `htap.go`, `alias.go`, `metrics.go`, `report.go`, `spawn.go`, `LICENSE-tsbs.txt`, tests |

### 2.3 Exported API

#### `internal/tzdb`

```go
package tzdb

// Version is the IANA release of the embedded database.
const Version = "2026c"

// ErrUnknown reports a name that is neither a zone nor an offset.
var ErrUnknown = errors.New("tzdb: unknown time zone")

// Load resolves an Olson name, ignoring ASCII case, or a UTC offset in one
// of the forms +hh:mm, +hhmm, +hh (hours 00-23, minutes 00-59; the sign is
// required). Locations are cached; the returned *time.Location is shared.
func Load(name string) (*time.Location, error)

// Canonical returns the database's spelling of name ("america/new_york"
// gives "America/New_York").
func Canonical(name string) (string, bool)

// Names returns every zone name, sorted.
func Names() []string
```

#### `internal/datefn`

```go
package datefn

type Unit uint8

const (
	Year Unit = iota + 1
	Quarter
	Month
	Week
	Day
	Hour
	Minute
	Second
	Millisecond
)

func ParseUnit(s string) (Unit, bool)            // MongoDB spellings: "year" ... "millisecond"
func ParseWeekday(s string) (time.Weekday, bool) // "monday" or "mon" ..., ASCII case ignored

// Trunc is $dateTrunc: the lower bound of ms's bin (section 6.2).
func Trunc(ms int64, u Unit, binSize int64, loc *time.Location, startOfWeek time.Weekday) (int64, error)
// Add is $dateAdd: month and larger units clamp to the month's last day.
func Add(ms int64, u Unit, amount int64, loc *time.Location) (int64, error)
// Diff is $dateDiff: unit boundaries crossed from start to end.
func Diff(startMS, endMS int64, u Unit, loc *time.Location, startOfWeek time.Weekday) int64

type Part uint8

const (
	PartYear Part = iota + 1
	PartMonth
	PartDayOfMonth
	PartHour
	PartMinute
	PartSecond
	PartMillisecond
	PartDayOfWeek    // 1 Sunday .. 7 Saturday
	PartDayOfYear    // 1 .. 366
	PartWeek         // 0 .. 53, strftime %U
	PartISOWeek      // 1 .. 53
	PartISOWeekYear
	PartISODayOfWeek // 1 Monday .. 7 Sunday
)

func DatePart(ms int64, p Part, loc *time.Location) int32

// FormatMongo is $dateToString's format language. zoned selects the
// default format without the trailing Z.
func FormatMongo(ms int64, format string, loc *time.Location) (string, error)
func DefaultMongoFormat(zoned bool) string

// SQLite date.c semantics. ms values are Unix milliseconds; the valid range
// is 0000-01-01 to 9999-12-31.
func ParseSQLiteTime(s string) (ms int64, ok bool)              // time-value formats 1 to 10, with Z or +HH:MM
func SQLiteNumber(f float64, unixepoch bool) (ms int64, ok bool) // a Julian day, or seconds with 'unixepoch'
func ApplyModifiers(ms int64, mods []string, nowMS int64) (int64, error)
func Strftime(ms int64, format string) (s string, ok bool)       // ok false: SQLite returns NULL
func JulianDay(ms int64) float64
func UnixEpoch(ms int64) int64 // floor(ms / 1000)

// ErrZoneModifier refuses 'localtime' and 'utc', which follow the server's zone.
var ErrZoneModifier = errors.New("datefn: the localtime and utc modifiers depend on the server's time zone")
// ErrModifier wraps any other modifier SQLite would answer with NULL.
var ErrModifier = errors.New("datefn: modifier not understood")

// BinCache truncates sorted input, recomputing only when a value leaves
// the cached [lo, hi): 0.8 ns per value against 40 ns for a New York day
// start (L8 §6).
type BinCache struct{ /* unit, size, loc, start of week, lo, hi */ }

func NewBinCache(u Unit, binSize int64, loc *time.Location, startOfWeek time.Weekday) *BinCache
func (c *BinCache) Trunc(ms int64) int64
```

#### `internal/tscodec`

```go
package tscodec

// FormatVersion is the first byte of every header and body.
const FormatVersion = 1

type Encoding uint8

const (
	EncTime     Encoding = 0x01 // delta-of-delta, Prometheus bucket widths
	EncInt      Encoding = 0x02 // first value, then simple8b words of zigzag(delta)
	EncFloat    Encoding = 0x03 // Prometheus XOR
	EncFloatInt Encoding = 0x04 // integral float64 values through EncInt
	EncBool     Encoding = 0x05 // bitmap
	EncString   Encoding = 0x06 // dictionary plus simple8b codes
	EncBSON     Encoding = 0x07 // raw BSON values
	EncConst    Encoding = 0x08 // one value for every present row
)

type Kind uint8

const (
	KindInt32 Kind = iota + 1
	KindInt64
	KindDouble
	KindDate
	KindBool
	KindString
	KindBSON // mixed kinds, objects, arrays, ObjectIds, anything else
)

var ErrCorrupt = errors.New("tscodec: corrupt data")

// MaxPartRows bounds the rows of one chunk part and one tail segment
// (decision A10), so Block.Sel indexes fit a uint16 and a decoded block's
// size is bounded for the per-worker scratch charge.
const MaxPartRows = 4096

// Low-level codecs. Append* append to dst; Decode* append n values to dst.
func AppendTimes(dst []byte, ts []int64) []byte
func DecodeTimes(dst []int64, src []byte, n int) ([]int64, error)
func AppendInts(dst []byte, v []int64) []byte
func DecodeInts(dst []int64, src []byte, n int) ([]int64, error)
func AppendFloats(dst []byte, v []float64) []byte
func DecodeFloats(dst []float64, src []byte, n int) ([]float64, error)
func Integral(v []float64) bool // every value has an exact int64 form and none is -0
func Simple8bPack(dst []uint64, src []uint64) ([]uint64, error) // values below 2^60
func Simple8bUnpack(dst []uint64, src []uint64) ([]uint64, error)
func ZigZag(v int64) uint64
func UnZigZag(u uint64) int64

type Bitmap []uint64

func (b Bitmap) Get(i int) bool
func (b *Bitmap) Set(i int)
func (b Bitmap) Count(n int) int

// FieldValue is one measurement field of one row.
type FieldValue struct {
	Field uint32
	V     bson.RawValue
}

// Column holds one field's decoded values. Present is nil when every row
// has the field. Exactly one value slice is set, by Kind.
type Column struct {
	Field   uint32
	Kind    Kind
	Present Bitmap
	Ints    []int64 // KindInt32, KindInt64, KindDate
	Floats  []float64
	Bools   Bitmap
	Strs    [][]byte
	Raw     []bson.RawValue
}

// Block is one decoded chunk part: rows in time order.
type Block struct {
	N    int
	Time []int64
	Cols []Column
	Sel  []uint16 // selected rows after a filter; nil means all; N <= MaxPartRows
}

func (b *Block) Value(col, row int) bson.RawValue // BSON form of one cell, zero when absent
func (b *Block) Reset()

// Stats are one column's statistics in a header. Integer kinds use the I
// fields and doubles the F fields; NaN is counted, never folded into F.
type Stats struct {
	Present, NaN       uint32
	IMin, IMax, ISum   int64
	IOverflow          bool
	IFirst, ILast      int64
	FMin, FMax         float64
	FSum, FComp, FSumSq float64 // Neumaier sum and its compensation
	FFirst, FLast      float64
}

type ColumnHeader struct {
	Field uint32
	Kind  Kind
	Enc   Encoding
	Stats Stats
}

type HeaderFlags uint8

const (
	FlagDuplicates HeaderFlags = 1 << iota // two rows share a timestamp
	FlagMerged                             // late rows were merged in
)

type Header struct {
	Flags            HeaderFlags
	AbsorbedGen      uint32
	Rows             uint32
	MinTime, MaxTime int64
	BodyLen, BodyCRC uint32 // CRC-32C of the body
	Cols             []ColumnHeader
}

func (h *Header) Append(dst []byte) []byte
func ParseHeader(b []byte, h *Header) error // reuses h.Cols; ErrCorrupt when Rows > MaxPartRows
func (h *Header) Col(field uint32) (*ColumnHeader, bool)

// Builder encodes rows that arrive in time order into one chunk part.
type Builder struct{ /* per-field column builders */ }

func NewBuilder() *Builder
func (b *Builder) Add(ts int64, vals []FieldValue) // panics on a full builder
func (b *Builder) Rows() int
func (b *Builder) EstimatedBytes() int
// Full reports Rows() == MaxPartRows or EstimatedBytes() >= byteCap.
func (b *Builder) Full(byteCap int) bool
func (b *Builder) Finish(absorbedGen uint32) (Header, []byte, error)
func (b *Builder) Reset()

// Decode decodes the fields named (nil means all) of one part into dst;
// ErrCorrupt when h.Rows > MaxPartRows.
func Decode(h *Header, body []byte, fields []uint32, dst *Block) error

// Appender is a growing, append-only encoded column set: one segment of
// the in-memory tail. Rows older than its last row go to a sorted side
// list. A tail starts a new segment once Full reports true.
type Appender struct{ /* encoders, pending simple8b words, side list */ }

func NewAppender() *Appender
func (a *Appender) Add(ts int64, vals []FieldValue) // panics on a full segment
func (a *Appender) Rows() int
func (a *Appender) Bytes() int
func (a *Appender) Full(byteCap int) bool // Rows() == MaxPartRows or Bytes() >= byteCap
func (a *Appender) Decode(fields []uint32, dst *Block) error // merged with the side list, in time order

// Head-row values (section 3.5).
type RowKind uint8

const (
	RowSample RowKind = 0
	RowDelete RowKind = 1
)

func AppendHeadRow(dst []byte, vals []FieldValue) []byte
func AppendDeleteMarker(dst []byte, toMS int64) []byte
func ParseHeadRow(b []byte, vals []FieldValue) (kind RowKind, out []FieldValue, toMS int64, err error)
```

#### `internal/tsagg`

```go
package tsagg

type Kind uint8

const (
	Avg Kind = iota + 1
	Sum
	Min
	Max
	Range
	Count
	First
	Last
	StdP
	StdS
	VarP
	VarS
	CountNaN
	CountAll
)

// ParseKind accepts RedisTimeSeries' names in any letter case; "twa"
// reports false.
func ParseKind(s string) (Kind, bool)
func (k Kind) String() string // the lowercase name RESP3 metadata uses

// State is one bucket of one series. Every kind except CountNaN and
// CountAll skips NaN. Sums are compensated; variance is Welford's.
type State struct{ /* counts, sums, mean, m2, min, max, first, last, timestamps */ }

func (s *State) Add(ts int64, v float64)
func (s *State) AddHeader(st tscodec.Stats, minTS, maxTS int64) bool // false when the header cannot stand in for the rows
func (s *State) Merge(o *State)
func (s *State) Result(k Kind) (v float64, ok bool) // ok false: no sample in the bucket
func (s *State) Reset()

// Grid is TS.RANGE's bucket layout: starts are multiples of Bucket with
// remainder Align mod Bucket, so the epoch is the default origin.
type Grid struct{ Bucket, Align int64 }

func (g Grid) Start(ts int64) int64

type BucketTS uint8

const (
	StampStart BucketTS = iota
	StampEnd
	StampMid
)

func ParseBucketTS(s string) (BucketTS, bool) // -, start, +, end, ~, mid
func (b BucketTS) Stamp(start, bucket int64) int64

// EmptyValue is what EMPTY reports for a bucket with no sample.
func EmptyValue(k Kind, prevLast float64, havePrev bool) float64

// ParseReducer accepts the GROUPBY reducers: avg sum min max range count
// countNaN countAll std.p std.s var.p var.s.
func ParseReducer(s string) (Kind, bool)
```

#### `internal/layout` additions

```go
package layout

const TTimeSeries Type = 6 // String() "TSDB-TYPE"; IsCollection() true; CollMetaLen value

const LayoutMarker2 = "nildb-layout-2"

// Record tags in the ts column family (section 3.2).
const (
	TSChunk   byte = 'C'
	TSEntity  byte = 'E'
	TSField   byte = 'F'
	TSLabel   byte = 'L'
	TSMeta    byte = 'M'
	TSRule    byte = 'R'
	TSEpoch   byte = 'S'
	TSStats   byte = 'T'
	TSHead    byte = 'W'
	TSDropped byte = 'X' // retention's dropped-through mark (section 4.8)
	TSRuleDst byte = 'r'

	ChunkHeader byte = 'h'
	ChunkBody   byte = 'b'
)

// AppendTime appends t8(ms): binary.BigEndian.AppendUint64(dst,
// keyenc.SortableInt64(ms)), 8 bytes. Not keyenc.AppendInt64, which
// writes a type byte, a class byte and a SortableDouble payload.
func AppendTime(dst []byte, ms int64) []byte
func TSCollBounds(coll uint32) (lo, hi []byte)
func TSChunkKey(dst []byte, coll uint32, partition int64, kind byte, entity uint64, window int64, part uint16) []byte
func SplitTSChunkKey(k []byte) (coll uint32, partition int64, kind byte, entity uint64, window int64, part uint16, ok bool)
func TSPartitionBounds(coll uint32, partition int64) (lo, hi []byte)       // headers and bodies of one partition
func TSHeaderBounds(coll uint32, partition int64) (lo, hi []byte)          // headers only
func TSEntityChunkBounds(coll uint32, partition int64, kind byte, entity uint64, fromWindow, toWindow int64) (lo, hi []byte)
func TSHeadKey(dst []byte, coll uint32, window int64, gen uint32, ts int64, entity, cmdSeq uint64, row uint32) []byte
func SplitTSHeadKey(k []byte) (coll uint32, window int64, gen uint32, ts int64, entity, cmdSeq uint64, row uint32, ok bool)
func TSHeadWindowBounds(coll uint32, window int64, maxGen uint32) (lo, hi []byte) // gens 0..maxGen
func TSHeadBounds(coll uint32) (lo, hi []byte)
func TSEntityKey(dst []byte, coll uint32, version uint64) []byte
func TSMetaKey(dst []byte, coll uint32, hash uint64) []byte
func TSFieldKey(dst []byte, coll uint32, id uint32) []byte
func TSLabelKey(dst []byte, coll uint32, name, value []byte, version uint64) []byte
func TSLabelPrefix(dst []byte, coll uint32, name []byte, value []byte) []byte // value nil: every value of name
func SplitTSLabelKey(k []byte) (coll uint32, name, value []byte, version uint64, ok bool)
func TSRuleKey(dst []byte, coll uint32, src, dst2 uint64) []byte
func TSRuleDstKey(dst []byte, coll uint32, dstVersion uint64) []byte
func TSEpochKey(coll uint32) []byte
func TSStatsKey(dst []byte, coll uint32, version uint64) []byte
func TSDroppedKey(coll uint32) []byte
```

Label names and values go through `keyenc.AppendEscaped`, exported for this:

```go
package keyenc

// AppendEscaped appends s with every 0x00 written as 0x00 0xFF, then the
// 0x00 terminator. It is the unexported appendEscaped that AppendString
// uses after its TString byte.
func AppendEscaped(dst []byte, s []byte) []byte
```

#### `internal/store` additions

```go
package store

const CFTS CF = 8 // "ts"
const NumCFs = 9

type Config struct {
	// ... existing fields ...
	RateLimiterMode        string // "" or "all-io" (today), "writes-only", "reads-only"; RocksDB only
	RateLimiterNoAutoTune  bool   // false keeps today's auto-tuned limiter; RocksDB only
	ManualWALFlush         bool   // RocksDB only; Open refuses it with Fsync "always" or a Rust engine
}

// LayoutMarker returns the marker the store holds: layout.LayoutMarker or
// layout.LayoutMarker2.
func (s *Store) LayoutMarker() string
```

`checkLayout` accepts either marker. The catalog writes `LayoutMarker2` itself, in the batch that records the first time-series collection.

`OpenReadOnly` opens only the families that exist: on RocksDB it reads them with `grocksdb.ListColumnFamilies` and passes that list to `OpenDbForReadOnlyColumnFamilies`; on the Rust engines it retries `nilengine.Open` with the eight older names after `ErrNotFound`. A directory without `ts` then serves `CFTS` as empty: `Get` reports not found, `MultiGet` returns nils and iterators are empty. A read-write `Open` creates `ts` (decision A23).

#### `internal/config` additions

The `Config` fields and `Knobs` fields of section 9.5, with `flags.go` entries.

#### `internal/command` additions

```go
package command

// TxnState is shared by every command of one transaction: one autocommit
// command, or every queued command of one EXEC.
type TxnState struct{ /* hooks, values */ }

func NewTxnState() *TxnState
// AfterCommit queues fn to run once the command has finished without
// failing, while its locks are still held: after a successful commit, or
// when the command wrote nothing through Ctx.Txn (FLUSHDB and FLUSHALL,
// which commit through Store.DeleteRanges, and every read). It does not
// run after a commit error, a handler panic or a discarded EXEC.
func (s *TxnState) AfterCommit(fn func())
func (s *TxnState) Value(key any) any
func (s *TxnState) SetValue(key, v any)
// RunAfterCommit runs the queued hooks in order; the server calls it.
func (s *TxnState) RunAfterCommit()

// Ctx gains:
//	State *TxnState
```

#### `internal/redis` additions

```go
package redis

// Option configures one Register call.
type Option func(*options)

// WithKeyHook makes every command this Register call adds call fn
// whenever it writes or deletes the metadata of key in db: from writeMeta
// and deleteKey (DEL, UNLINK, RENAME for both names, EXPIRE, PERSIST, SET
// over a key, ...) before the commit, and from FLUSHDB (key nil) and
// FLUSHALL (db 255) after Store.DeleteRanges returns. c is the running
// command, so fn can reach c.State.
func WithKeyHook(fn func(c *command.Ctx, db uint8, key []byte)) Option

// Register is variadic, so the three existing callers compile unchanged.
func Register(r *command.Registry, opts ...Option) error
```

The hook belongs to one registry, never to the package: `Register` wraps the `Run` of each spec it adds so the handler finds `fn` in `c.State` under an unexported slot key, and `writeMeta`, `deleteKey`, `cmdFlushdb` and `cmdFlushall` call it from there. Two servers in one test binary keep separate hooks, and a command without `c.State` (a test that builds a `Ctx` by hand) calls none.

#### `internal/doc` addition

```go
// CoveredBy reports whether every node of the filter is a predicate on one
// of fields that index bounds express exactly: $eq, $in without null or
// regex values, $gt, $gte, $lt, $lte, joined by implicit or explicit $and.
func (m *Matcher) CoveredBy(fields []string) bool
```

#### `internal/catalog` additions

```go
package catalog

type TimeSeriesKind uint8

const (
	TSCollection TimeSeriesKind = iota + 1 // DOC.CREATE ... TIMESERIES
	TSRedis                                // the hidden <db>.__ts of TS.* keys
)

type TimeSeriesOptions struct {
	Kind               TimeSeriesKind
	TimeField          string
	MetaField          string // "" when none
	Granularity        string // "seconds" | "minutes" | "hours"; "" when BUCKETSPAN was given
	SpanSeconds        int64  // window width
	PartitionSeconds   int64
	ExpireAfterSeconds int64 // 0: no TTL
}

func (c *Collection) TimeSeries() *TimeSeriesOptions // nil for an ordinary collection

func ValidateTimeSeries(o TimeSeriesOptions) error
func DefaultPartitionSeconds(span, expireAfter int64) int64
func RedisNS(db uint8) string // "0.__ts" ... "15.__ts"
func IsRedisNS(ns string) (db uint8, ok bool)

// CreateTimeSeries records a time-series collection; code 48 when ns
// exists. The first one also rewrites the layout marker to
// layout.LayoutMarker2 in the same batch.
func (c *Catalog) CreateTimeSeries(ns string, o TimeSeriesOptions) (*Collection, error)
// EnsureTimeSeries is CreateTimeSeries for the hidden <db>.__ts; created
// reports whether this call created it.
func (c *Catalog) EnsureTimeSeries(ns string, o TimeSeriesOptions) (coll *Collection, created bool, err error)
```

#### `internal/tsstore`

```go
package tsstore

// Store owns the time-series state of one database: collections, the
// entity cache, tails, the sealer, the retention job and the sweeper.
type Store struct{ /* ... */ }

// Open loads every time-series collection, deletes the ts keys of coll_ids
// the catalog no longer has, bumps each epoch, seals the windows a crash
// left behind and rebuilds the open windows' tails (section 4.6). It starts
// the background goroutines. On a read-only store (st.ReadOnly()) it writes
// nothing and starts nothing: no orphan delete, no epoch bump, no recovery
// seal, no goroutines. It still scans the open windows for watermarks and
// last samples, but builds no tails, so every entity is "tail incomplete"
// and reads scan the head through their snapshot.
func Open(st *store.Store, cat *catalog.Catalog, cfg *config.Config) (*Store, error)
func (s *Store) Close() error

func (s *Store) Collection(coll *catalog.Collection) (*Collection, error)
// Redis returns <db>.__ts, creating it (and the layout marker) on first use.
func (s *Store) Redis(db uint8) (*Collection, error)
// DropCollection drops a time-series collection. The caller holds coll's
// exclusive lock. It marks the collection dropped, so the sealer, the
// retention job and the sweeper stop before their next batch (section 4.8),
// calls drop (cmddoc passes ds.DropCollection, whose batch holds the
// collection's ts range except on pgheap), deletes the ts range in
// sub-ranges on pgheap, and clears the collection's maps once drop has
// returned nil. It never takes the maintenance mutex (section 4.6).
func (s *Store) DropCollection(coll *catalog.Collection, drop func() error) error

// Hooks for the Redis key hook (section 4.4). Each bumps the generation of
// the key's stripe (or of the database) and drops the cached mapping.
func (s *Store) InvalidateKey(db uint8, key []byte)
func (s *Store) InvalidateDB(db uint8) // 255: every database

// Maintenance behind NIL.TSADMIN.
type SealStats struct {
	Windows, Entities, Chunks, Parts int
	Rows                             int64
	Elapsed                          time.Duration
}
type RetainStats struct {
	Partitions, Windows int
	Rows                int64
	Elapsed             time.Duration
}
type SweepStats struct {
	Chunks, Labels, Entities int
	Elapsed                  time.Duration
}

func (s *Store) Seal(coll *catalog.Collection, includeOpen bool) (SealStats, error) // nil coll: every collection
func (s *Store) Retain(coll *catalog.Collection) (RetainStats, error)
func (s *Store) Sweep(coll *catalog.Collection) (SweepStats, error)
func (s *Store) Info(b *strings.Builder)                                 // INFO timeseries body
func (s *Store) BytesWrittenSince(t time.Time) int64                     // ts CF bytes, 1 s resolution

// CollStats is NIL.TSADMIN STATS and DOC.STATS's timeseries sub-document.
type CollStats struct {
	Epoch                                                         uint32
	Entities, WindowsOpen, SealableWindows, Partitions            int
	HeadRows, TailBytes, Parts, HeaderBytes, BodyBytes, Watermark int64
}

// Collection is the runtime state of one time-series collection.
type Collection struct {
	Coll *catalog.Collection
	Opts catalog.TimeSeriesOptions
	// unexported: entity maps, field dictionary, windows, epoch, tails
}

func (c *Collection) Window(ts int64) int64    // floor to the span
func (c *Collection) Partition(ts int64) int64 // floor to the partition width
func (c *Collection) Fields() Dict
// Stats reads parts, header and body bytes and partitions through r (a
// snapshot) and takes the epoch, entity, window, head-row, tail and
// watermark counts from memory.
func (c *Collection) Stats(r store.Reader) (CollStats, error)

type Dict interface {
	ID(name string) (uint32, bool)
	Name(id uint32) (string, bool)
	Len() int
}

type DupPolicy uint8

const (
	DupBlock DupPolicy = iota + 1
	DupFirst
	DupLast
	DupMin
	DupMax
	DupSum
)

func ParseDupPolicy(s string) (DupPolicy, bool)

type Label struct{ Name, Value []byte }

// Attrs are a TS.* key's settable attributes, kept in its entity record.
type Attrs struct {
	Retention     int64 // ms; 0 keeps everything
	Dup           DupPolicy
	ChunkSize     int64 // bytes, reported by TS.INFO; sealing is by time window
	Uncompressed  bool  // reported by TS.INFO; NilDB encodes every chunk
	IgnoreMaxTime int64
	IgnoreMaxVal  float64
	Labels        []Label
}

type Entity struct {
	Version uint64
	Coll    uint32
	Meta    bson.RawValue // canonical meta of a collection entity; zero for a TS.* key
	Attrs   *Attrs        // TS.* keys only
	Floor   int64         // TS.* keys: the lowest timestamp a raised RETENTION may show
	Created int64
	// unexported: tail, last sample, counters, rules
}

func (e *Entity) Last() (ts int64, v float64, ok bool) // TS.* keys; the live cache value
func (e *Entity) Samples() int64                       // sealed rows plus tail rows

// EntityInfo is TS.INFO's counts: memoryUsage is SealedBytes + TailBytes,
// chunkCount is SealedParts (at least 1 once there is a sample).
type EntityInfo struct {
	First, Last, SealedRows, SealedParts, SealedBytes, TailRows, TailBytes int64
}

func (e *Entity) Info() EntityInfo

// CommitHooks is implemented by *command.TxnState.
type CommitHooks interface{ AfterCommit(fn func()) }

// WriteCtx binds one command's writes.
type WriteCtx struct {
	Txn    store.Txn    // Ctx.Txn
	Reader store.Reader // Ctx.Reader(): the indexed batch inside EXEC
	Hooks  CommitHooks  // Ctx.State
	Now    time.Time
	Seq    uint64       // store.VersionGen().Next(Now), once per command
	State  TxnValues    // Ctx.State: the per-transaction overlay of last samples
}

// TxnValues is implemented by *command.TxnState.
type TxnValues interface {
	Value(key any) any
	SetValue(key, v any)
}

// Collections (DOC.INSERT).
type InsertError struct {
	Index int
	Code  int
	Msg   string
}

// LockKeys returns the LockDoc stripes that serialise entity creation for
// the documents' meta values; the KeysFunc adds them to the collection lock.
func (c *Collection) LockKeys(docs []bson.Raw) []store.LockKey
func (c *Collection) Insert(w *WriteCtx, docs []bson.Raw, ordered bool) (n int, errs []InsertError)

// TS.* keys.
func (c *Collection) Key(r store.Reader, db uint8, key []byte, nowMS int64) (*Entity, bool, error)
func (c *Collection) CreateKey(w *WriteCtx, db uint8, key []byte, a Attrs) (*Entity, error)
func (c *Collection) AlterKey(w *WriteCtx, e *Entity, a Attrs, set AlterMask) error

// AlterMask says which fields of Attrs TS.ALTER named.
type AlterMask uint8

const (
	AlterRetention AlterMask = 1 << iota
	AlterChunkSize
	AlterDup
	AlterIgnore
	AlterLabels
)

type AddResult struct {
	Stored  int64 // the timestamp TS.ADD replies
	Ignored bool  // IGNORE dropped the sample
}

func (c *Collection) AddSample(w *WriteCtx, e *Entity, ts int64, v float64, onDup DupPolicy) (AddResult, error)
func (c *Collection) DeleteRange(w *WriteCtx, e *Entity, from, to int64) (deleted int64, err error)

// Rules.
type Rule struct {
	Src, Dst uint64
	Agg      uint8 // tsagg.Kind
	Bucket   int64
	Align    int64
	Current  int64 // start of the open bucket; math.MinInt64 before the first sample
}

func (c *Collection) Rules(r store.Reader, src *Entity) ([]Rule, error)
func (c *Collection) SourceOf(r store.Reader, dst *Entity) (Rule, bool, error)
func (c *Collection) PutRule(w *WriteCtx, rule Rule)
func (c *Collection) DeleteRule(w *WriteCtx, src, dst uint64) (bool, error)

// Label filters (section 9.3).
type MatchOp uint8

const (
	MatchEq      MatchOp = iota + 1 // l=v
	MatchNe                         // l!=v
	MatchIn                         // l=(a,b)
	MatchNotIn                      // l!=(a,b)
	MatchAbsent                     // l=
	MatchPresent                    // l!=
)

type Matcher struct {
	Name   []byte
	Op     MatchOp
	Values [][]byte
}

func ParseFilter(exprs [][]byte) ([]Matcher, error)

type KeyRef struct {
	Entity *Entity
	Key    []byte // current name from the version map
}

func (c *Collection) Query(r store.Reader, db uint8, f []Matcher, nowMS int64) ([]KeyRef, error)
func (c *Collection) LabelNames(r store.Reader, db uint8, f []Matcher, nowMS int64) ([][]byte, error)
func (c *Collection) LabelValues(r store.Reader, db uint8, name []byte, f []Matcher, nowMS int64) ([][]byte, error)

// Reads.
type ByteTaker interface{ Take(n int) } // *query.Bucket

type ReadOpts struct {
	Analytic    bool          // fill_cache off; IO_LOW when nildb.ts-scan-io-low
	Deadline    time.Duration
	Bucket      ByteTaker
	AsOf        time.Time     // clamp time for TTL collections: the lease's creation time
}

// View is one consistent read. NewView copies the tails it may need, then
// takes the reader's state: r is a snapshot reader, nil for a
// command-scoped snapshot the view takes and Close releases, or inside EXEC
// Ctx.Reader(), the transaction's read-your-writes reader. Through that
// reader, entities the transaction wrote (recorded in its TxnState) are read
// from their head rows first and their parts second, never from the tail or
// the cache (section 5.1).
type View struct{ /* ... */ }

func (c *Collection) NewView(r store.Reader, o ReadOpts) (*View, error)
func (v *View) Close()

type EntitySet interface{ Has(version uint64) bool } // nil: every entity

func (v *View) Entities() ([]*Entity, error)

type ChunkRef struct {
	Entity            uint64
	Partition, Window int64
	Part              uint16
	Header            *tscodec.Header // valid until the callback returns
}

// Headers visits the headers of chunks that overlap [from, to], partition
// by partition, entity by entity, window by window.
func (v *View) Headers(ents EntitySet, from, to int64, fn func(*ChunkRef) error) error
func (v *View) Body(ref *ChunkRef) ([]byte, error)

type HeadRow struct {
	Entity   uint64
	TS       int64
	Gen      uint32
	CmdSeq   uint64 // the writing command's VersionGen value
	Row      uint32 // the row's index within that command
	Kind     tscodec.RowKind
	Vals     []tscodec.FieldValue
	DeleteTo int64
}

// Before orders rows by (CmdSeq, Row), the byte order of the head key's
// last 12 bytes. CmdSeq is about 2^61.7 in 2026 (unix_micros << 11), so no
// rule may pack both into one uint64.
func (a *HeadRow) Before(b *HeadRow) bool

// Head visits unsealed rows in [from, to] that no chunk absorbed, window
// by window, in time order inside a window (its epochs merged).
func (v *View) Head(ents EntitySet, from, to int64, fn func(*HeadRow) error) error

// Series reads one entity's rows in [from, to], chunks and head merged,
// markers and supersession applied, in time order (reverse for REVRANGE),
// one block per chunk part or tail segment. headerOK lets the caller take
// a whole part from its header instead (fn then gets b == nil).
func (v *View) Series(e *Entity, from, to int64, reverse bool, fields []uint32,
	headerOK func(*tscodec.Header) bool, fn func(h *tscodec.Header, b *tscodec.Block) error) error

// Clamp is the lowest timestamp a read of e may return (section 5.10). An
// analytic view derives last, retention and floor through its own reader
// and caches them for its life; an OLTP view uses the copies it took.
func (v *View) Clamp(e *Entity) int64
```

#### `internal/query` additions

```go
package query

// AttachTimeSeries connects the time-series store. Plans over collections
// with TimeSeries() != nil read through it.
func (e *Engine) AttachTimeSeries(ts *tsstore.Store)
func (e *Engine) TimeSeries() *tsstore.Store

type Options struct {
	// ... existing fields ...
	Now     time.Time // $$NOW and the TTL clamp; zero means time.Now at plan time
	Workers int       // block executor workers; 0 uses nildb.ts-agg-workers, capped by the pool (5.4)
}

// Stage parsers take the plan's compile context (section 6.1):
//
//	type compileCtx struct{ now time.Time }
//	type stageParser func(arg bson.RawValue, cc *compileCtx) (*stage, error)
//
// CompileExpr keeps its signature and compiles with now = time.Now().

type Plan struct {
	// ... existing fields ...
	Executor string // "rows" | "block" | "headers" | "covered" (EXPLAIN "executor", time-series and covered plans only)
	Workers  int
}

type Stats struct {
	Rows, Bytes                                    atomic.Int64
	Blocks, ChunksDecoded, ChunksFromHeaders, HeadRows atomic.Int64
	LastMemPeak                                    atomic.Int64
}

// Accountant is safe for concurrent use.
func (a *Accountant) Grow(stage string, n int64) error
func (a *Accountant) Shrink(n int64)
```

#### `internal/sqlfront`

```go
package sqlfront

// Parse reads exactly one SQLite SELECT statement in the accepted subset
// (section 8.2).
func Parse(sql string) (*Select, error)

type Options struct {
	DoubleQuoteFallback bool      // default true
	Now                 time.Time // folds 'now'
	DefaultLimit        int64     // 0: none
}

func DefaultOptions() Options

// Bound is a statement whose names resolved against a schema.
type Bound struct{ /* ... */ }

func Bind(sel *Select, s *nlq.Schema, o Options) (*Bound, error)
func Translate(b *Bound) (*Translation, error)
// Compile is Parse, Bind and Translate.
func Compile(sql string, s *nlq.Schema, o Options) (*Translation, error)

type Kind uint8

const (
	KindFind Kind = iota + 1 // DOC.FIND
	KindCount                // DOC.COUNT
	KindAggregate            // NIL.AGGREGATE or DOC.AGGREGATE
)

type Route uint8

const (
	RouteOLTP Route = iota // DOC.FIND, DOC.COUNT, DOC.AGGREGATE
	RouteAnalytic          // NIL.COUNT, NIL.AGGREGATE
)

type Warning struct {
	Code string // "dq-literal", "date-text-compare", "like-no-index", "int-division", ...
	Msg  string
}

type Translation struct {
	NS         string
	Kind       Kind
	Filter     bson.Raw // KindFind, KindCount
	Projection bson.Raw // KindFind
	Sort       bson.Raw // KindFind
	Skip       int64
	Limit      int64 // 0: none
	Pipeline   bson.Raw // KindAggregate
	Columns    []string // SQL result labels, in order
	Fields     []string // BSON field holding each column: "_1", "_2", ... or a path for KindFind
	EmptyRow   []any    // the row SQLite returns over empty input; nil when none
	Warnings   []Warning
}

// Command returns the full argument vector, the command name first:
// ["NIL.AGGREGATE", ns, pipeline-json] or ["DOC.FIND", ns, filter, "PROJECT", ...].
func (t *Translation) Command(r Route) []string
// Explain is Command's dry run: the EXPLAIN form, or NIL.EXPLAIN for counts.
func (t *Translation) Explain(r Route) []string
// Row converts one result document to SQLite-shaped values in Columns
// order: dates as nlq.DateText, booleans as 1 or 0, ObjectIds as hex,
// arrays and documents as JSON text through nlq.Cell, missing as nil.
func (t *Translation) Row(d bson.Raw) []any

// Error is a parse, bind or translation refusal; Msg is the exact text of
// section 8.14.
type Error struct {
	Msg string
	Pos int // byte offset in the SQL, -1 when none
}

func (e *Error) Error() string
```

#### `internal/nlq` additions

```go
func (s *Schema) FindTable(name string) *Table  // ASCII case ignored
func (t *Table) FindColumn(name string) *Column // ASCII case ignored

// Cell is today's unexported cell, exported: the SQL literal the SQLite
// copy stores for one BSON value (an array as quoted JSON text, a scalar
// through Literal, anything else NULL). Translation.Row returns the value
// that literal stores, so NilDB and SQLite rows compare equal.
func Cell(v bson.RawValue) string
```

`Sample` changes for time-series collections, whose rows have no `_id` (A17): when `DOC.STATS` carries a `timeseries` sub-document, `sampleCollection` sends `DOC.FIND ns {} LIMIT -n BATCH n` (scan order, no `SORT`) and `DOC.FIND ns {<timeField>: {$gte: <watermark − span>}} LIMIT -n BATCH n`, and drops duplicates by raw document bytes instead of by `_id`. Ordinary collections keep today's two `_id`-ordered reads.

#### `internal/tscmd`

```go
package tscmd

// Register adds the TS.* commands and NIL.TSADMIN and the "timeseries"
// INFO section.
func Register(r *command.Registry, info command.InfoRegistrar, cfg *config.Config, ts *tsstore.Store) error

// KeyHook is the hook cmd/nildb passes to redis.WithKeyHook (section 4.4).
func KeyHook(ts *tsstore.Store) func(c *command.Ctx, db uint8, key []byte)

// FormatDouble is the RESP2 text of a sample value (decision A31).
func FormatDouble(v float64) string
```

#### `internal/cmddoc` and `internal/analytics` changes

Both gain variadic options, so the six existing callers (`cmd/nildb`, `cmd/nildb-ui`, `cmd/nlq-eval` and three test files) compile unchanged:

```go
package cmddoc

type Option func(*handlers)

func WithTimeSeries(ts *tsstore.Store) Option
func Register(r *command.Registry, cat *catalog.Catalog, ds *docstore.Store, q *query.Engine, opts ...Option)

package analytics

type Option func(*Analytics)

func WithTimeSeries(ts *tsstore.Store) Option // NIL.SNAPSHOT LIST ts_bytes_since_created
func Register(r *command.Registry, info command.InfoRegistrar, cfg *config.Config, cat *catalog.Catalog, q *query.Engine, opts ...Option) *Analytics
```

Without `WithTimeSeries`, `DOC.CREATE ... TIMESERIES` replies `ERR time-series collections are not enabled in this server`.

## 3. Byte layouts

### 3.1 Conventions

- Integers are big-endian unless marked LE.
- `t8(ms)` is an int64 millisecond time written big-endian with the sign bit flipped, exactly 8 bytes: `binary.BigEndian.AppendUint64(dst, keyenc.SortableInt64(ms))` (`layout.AppendTime`). It equals the payload keyenc writes after a Date's `TDate` byte. It is not `keyenc.AppendInt64`, which writes `TNumber`, a class byte and, for small positive values, a `SortableDouble` payload, and would break the 32- and 45-byte key sizes and `SplitTSChunkKey`. Bytewise order equals time order for negative and positive times, so 1969 sorts before 1970 and `SeekForPrev` works across the epoch. Hex goldens in `layout/ts_test.go` pin it.
- `uv` is an unsigned LEB128 varint (`binary.AppendUvarint`); `zv` is a zigzag varint (`binary.AppendVarint`).
- `esc(s)` is `keyenc.AppendEscaped`: `0x00` becomes `0x00 0xFF`, then a `0x00` terminator, so a label name can never run into its value. It is the escape loop `keyenc.AppendString` runs after its `TString` byte, exported without that byte; hex goldens pin it.
- A window start is `ts - floorMod(ts, span)` and a partition start is `ts - floorMod(ts, partition)`, both in ms. The span divides the partition, so a window never crosses a partition.

### 3.2 Key families in the `ts` column family

Every key starts `| coll_id (4) | tag (1) |`, so `[coll_id, coll_id+1)` holds a collection's whole state (decision A2).

| Tag | Key after `coll_id` | Value | Written by | Removed by |
| --- | --- | --- | --- | --- |
| `C` | `\| 'C' (1) \| t8(partition start) (8) \| kind 'h' or 'b' (1) \| entity version (8) \| t8(window start) (8) \| part (2) \|` | header (3.3) or body (3.4) | sealer | retention (range per partition), sweeper (point), sealer (rewrites), drop |
| `E` | `\| 'E' \| entity version (8) \|` | entity record (3.6) | `DOC.INSERT` (new entity), `TS.CREATE`, `TS.ALTER` | sweeper (dead `TS.*` keys), drop |
| `F` | `\| 'F' \| field id (4) \|` | field name, UTF-8 | `DOC.INSERT` (new field) | drop |
| `L` | `\| 'L' \| esc(label name) \| esc(label value) \| entity version (8) \|` | empty | `TS.CREATE`, `TS.ALTER`, `TS.ADD` that creates | `TS.ALTER`, sweeper (dead keys), drop |
| `M` | `\| 'M' \| xxhash64(canonical meta) (8) \|` | one or more `\| version (8) \| length (4) \| canonical meta bytes \|` | `DOC.INSERT` (new entity) | drop |
| `R` | `\| 'R' \| src version (8) \| dst version (8) \|` | rule (3.8) | `TS.CREATERULE`, `TS.ADD` on src (bucket advance) | `TS.DELETERULE`, sweeper |
| `S` | `\| 'S' \|` | epoch, u32 | sealer, `Open` | drop |
| `T` | `\| 'T' \| entity version (8) \|` | sealed statistics (3.6) | sealer, sweeper | sweeper, drop |
| `W` | `\| 'W' \| t8(window start) (8) \| gen (4) \| t8(ts) (8) \| entity version (8) \| cmdseq (8) \| row (4) \|` | head row (3.5) | `DOC.INSERT`, `TS.ADD`, `TS.MADD`, `TS.INCRBY`, `TS.DECRBY`, `TS.DEL`, `DOC.DELETE`, rules | sealer (range per window and epoch ceiling; a window below the `X` mark is deleted without sealing), retention, drop |
| `X` | `\| 'X' \|` | dropped-through mark: the end of the newest partition retention has dropped, int64 BE (8); absent before the first drop | retention, in the batch of each partition's range delete (4.8) | drop |
| `r` | `\| 'r' \| dst version (8) \|` | src version (8) | `TS.CREATERULE` | `TS.DELETERULE`, sweeper |

Key sizes: chunk keys 32 bytes (4 + 1 + 8 + 1 + 8 + 8 + 2), head keys 45 bytes (4 + 1 + 8 + 4 + 8 + 8 + 8 + 4). A head sample of a `TS.*` key is a 45-byte key plus a 12-byte value, close to the 57 WAL bytes per sample L12 measured for head keys with point deletes.

Inside a partition, headers of one entity are contiguous and ordered by window, so one entity's range read is one seek per partition crossed (L11 M1: under 30 µs for one hour on every engine). A cross-entity window query iterates `TSHeaderBounds(coll, partition)` and filters windows.

### 3.3 Chunk header

```
| format = 0x01 (1) | flags (1) | absorbed gen (4) | rows (4) |
| min time int64 (8) | max time int64 (8) | body length (4) | body CRC-32C (4) |
| column count (uv) | column header ... |

column header:
| field id (uv) | kind (1) | encoding (1) | present (uv) | NaN count (uv) | stats |

stats for KindInt32, KindInt64, KindDate:
| min (zv) | max (zv) | sum (zv) | overflow (1) | first (zv) | last (zv) |
stats for KindDouble (NaN excluded from min, max, sums):
| min f64 LE (8) | max (8) | sum (8) | compensation (8) | sum of squares (8) | first (8) | last (8) |
stats for every other kind: none
```

- The time column is field id 0 and has no column header; `min time` and `max time` stand for it.
- `first` and `last` are the values of the earliest and latest present rows, ordered by time, then by `(cmdseq, row)` as the sealer merged them (3.5).
- A TSBS row with 10 integer fields gives a header of about 200 bytes, so 48,000 hourly headers (4,000 hosts, 12 h) read about 9.6 MB, about 37 ms at the 256 MiB/s byte bucket (L10 M5 projected 150 ms for 275-byte headers of floats).
- `absorbed gen` is the highest head epoch whose rows this part contains (section 4.6).

### 3.4 Chunk body

```
| format = 0x01 (1) | column count n (uv) | end offset of column i (uv) x n | column 0 | ... | column n-1 |

column blob:
| encoding (1) | presence (1): 0x00 every row, 0x01 run lengths |
| [ run count (uv) | run lengths (uv) ..., starting with a present run ] |
| values |
```

Column 0 is the time column (`EncTime`). The other columns are in field-id order and match the header's column headers one to one. Values by encoding:

| Encoding | Values | Source |
| --- | --- | --- |
| `EncTime` 0x01 | `\| first ts (zv) \| first delta (zv) \|` then delta-of-delta in Prometheus' buckets (1 bit for 0, then 14, 17, 20 or 64 bits), MSB first | Prometheus `chunkenc/xor.go` timestamp half (Apache-2.0, from BSD-2 go-tsz) [T36] |
| `EncInt` 0x02 | `\| first value (zv) \| word count (uv) \|` then simple8b words (u64 LE) of `zigzag(delta)` | jwilder/encoding simple8b (MIT) [T47]; InfluxDB's delta-zigzag order [L11 X16] |
| `EncFloat` 0x03 | first value (64 bits), then XOR with the previous value: `0` equal, `10` same window, `11` + 5-bit leading zeros + 6-bit length + bits | Prometheus `xor.go` value half [T36] |
| `EncFloatInt` 0x04 | `EncInt` over `int64(v)`, chosen when `tscodec.Integral` holds for the part | L11 M7 |
| `EncBool` 0x05 | bitmap of present rows, LSB first | |
| `EncString` 0x06 | `\| dictionary size (uv) \|` entries `\| length (uv) \| bytes \|`, then `EncInt` over code ids | |
| `EncBSON` 0x07 | per present row `\| BSON type (1) \| length (uv) \| value bytes \|` | |
| `EncConst` 0x08 | `\| BSON type (1) \| length (uv) \| value bytes \|` once | |

A field whose values in a part are all int32 is `KindInt32`; all int64 `KindInt64`; all doubles `KindDouble`; all dates `KindDate`; any mixture, including int32 with int64, is `KindBSON`, so a stored value comes back with its exact BSON type. MongoDB closes a bucket on a type change for the same reason (L5 M14).

Part sizing: the sealer stops a part at a row boundary when `Builder.Full(cap)` reports true, that is when the part holds `MaxPartRows` (4,096) rows or `EstimatedBytes` reaches the engine cap of decision A10, finishes it, and starts the next part with part number + 1. Every part of a window has its own header. An hour of a constant `TS.*` series sampled every millisecond (3.6M rows at about 1 bit per value) therefore seals into at least 879 parts, not one 60 KiB part of 490,000 rows. A tail segment follows the same two limits (`Appender.Full`). `ParseHeader` and `Decode` refuse a part with more than 4,096 rows with `ErrCorrupt`.

### 3.5 Head row value

```
sample:  | 0x00 (1) | field count (uv) | field ... |
field:   | field id (uv) | BSON type (1) | payload |
payload: double: f64 LE (8); int32, int64, date: zv; bool: 1 byte;
         string: | length (uv) | bytes |; anything else: | length (uv) | raw BSON value |
marker:  | 0x01 (1) | to: int64 BE (8) |
```

The time is the key's `ts`; the meta value is the entity's. A `TS.*` sample is `| 0x00 | 0x01 | 0x01 | 0x01 | f64 |`, 12 bytes (field id 1 is `value`).

A delete marker hides the entity's rows with timestamps in `[key ts, to]` that are older than the marker: chunk rows of parts whose absorbed gen is below the marker's gen, and head rows whose `(cmdseq, row)` is below the marker's `(cmdseq, row)`, compared lexicographically. The marker for one window carries `ts = max(from, window start)`.

`cmdseq` is one `VersionGen.Next` per command, so it orders commands that hold the same key lock (`TS.*`) or the collection's exclusive lock (`DOC.DELETE`); `row` numbers the rows of one command. Every rule that orders rows by sequence (markers here, supersession in 4.2 and 4.6 step 3, late rows in 4.7, `Row.ID` in 5.5) compares the pair `(cmdseq, row)` lexicographically, which is the byte order of the head key's last 12 bytes. No rule packs the pair into one uint64: `cmdseq` is `unix_micros << 11` (`internal/layout/version.go`), about 2^61.7 in 2026, so `cmdseq << 32 | row` would keep only its low 32 bits, which wrap every 2^21 µs (about 2.1 s) and order rows written more than 2 s apart at random.

### 3.6 Entity records and sealed statistics

The entity record is BSON:

```
collection entity:  {meta: <canonical meta value>, created_ms: int64}
TS.* key entity:    {created_ms, retention: int64, dup: string, chunk_size: int64, uncompressed: bool,
                     ignore_ms: int64, ignore_val: double, floor: int64,
                     labels: [[BinData name, BinData value], ...]}
```

A `TS.*` entity record does not hold the key name: the version map entry `| 'v' | version |` holds `(expire_ms, db, key)` and `RENAME` already rewrites it (architecture.md §3).

Canonical meta: the meta field's value with object fields sorted bytewise at every nesting level, arrays in order, scalars as their BSON bytes (MongoDB's normalisation, L9 F15). The canonical form serves identity only; a `$match` on the whole meta object stays field-order sensitive, as in MongoDB.

Sealed statistics (`T`):

```
| format = 0x01 (1) | sealed rows (uv) | sealed parts (uv) | sealed bytes (uv) |
| first ts (zv) | last sealed ts (zv) | last sealed value f64 LE (8, TS.* keys only) |
```

### 3.7 The hidden collection and the label index

Each Redis database `n` that holds a `TS.*` key has a catalog collection `n.__ts` (`catalog.RedisNS(n)`) with `Kind TSRedis`, `TimeField "time"`, `MetaField "meta"`, span 3,600 s and partition 86,400 s. Its entities are the keys. Through `DOC.FIND` and `NIL.AGGREGATE` one sample reads as:

```
{time: Date, value: double, meta: {__key: <key>, <label name>: <label value>, ...}}
```

`meta` is built at read time from the version map and the entity record, so it shows the current name and labels. Label names and values that are valid UTF-8 become strings; others become BinData subtype 0.

Label index entries `| coll | 'L' | esc(name) | esc(value) | version |` match byte-exact (A15). A filter's matcher `l=v` scans `TSLabelPrefix(coll, l, v)`, `l=(a,b)` scans each value, and `l!=` (has the label) scans `TSLabelPrefix(coll, l, nil)`. Each candidate version is checked against the version map (live, not expired, in this db) and then against every other matcher using the labels in its entity record.

### 3.8 Compaction rules

```
| coll | 'R' | src (8) | dst (8) |  ->  | aggregator (1) | bucket ms int64 (8) | align ms int64 (8) | current bucket start int64 (8) |
| coll | 'r' | dst (8) |            ->  | src (8) |
```

`current bucket start` changes once per bucket, written by the `TS.ADD` that opens the next bucket, so a rule costs one extra put per bucket, not per sample.

### 3.9 Catalog record and Redis metadata

The collection record `'c' | ns` gains a sub-document:

```
{coll_id, created_ms, timeseries: {kind: "collection"|"redis", timeField, metaField,
  granularity, bucketSpanSeconds: int64, partitionSeconds: int64, expireAfterSeconds: int64}}
```

A `TS.*` key's metadata uses the collection layout with the new type:

```
| flags: type 6, layout version 0 (1) | expire_ms (8) | version (8) | size = 0 (8) |
```

`size` stays 0 because the sample count changes with every write; `TS.INFO` reads counts from the entity cache. `layout.Type(6).IsCollection()` is true, so `writeMeta`, `deleteKey`, `FLUSHDB` and the version-map compaction filter treat it as a collection with no `sub` entries. `NIL.KEYSTATS` counts keys in `[layout.TZSet + 1]int64` and loops `TString..TZSet` today (`internal/analytics/keystats.go:43, 72, 88`), so once `DecodeMeta` accepts type 6 a time-series key would index past the array and the panic would reply `ERR internal error`; the array becomes `[layout.TTimeSeries + 1]int64`, the loop runs to `TTimeSeries`, and the reply gains a `TSDB-TYPE` count.

### 3.10 Layout marker

`| 0x00 |` in `default` holds `nildb-layout-1` until the batch that records the first time-series collection, which also puts `nildb-layout-2` (A23). `store.checkLayout` accepts both; nothing ever writes `-1` back.

## 4. Write path

### 4.1 `DOC.INSERT` on a time-series collection

KeysFunc (`cmddoc/timeseries.go`):

1. Parse each document from Extended JSON once, without `doc.ValidateInsert`, which would generate an `_id` (A17).
2. Check each document: the time field is a BSON Date; the meta field, when the collection has one, is not an array; field names carry no `.` and no leading `$`; the document is at most 4,194,304 bytes (MongoDB's measurement limit, L5 M21). A failing document becomes a writeError (section 9.2) and takes no lock.
3. Return `catalog.CollLock(coll, false)` plus `Collection.LockKeys(docs)`: one `LockDoc` stripe per distinct `(coll_id, xxhash64(canonical meta))`, which serialises two connections that create the same entity (A34).

Handler, for each document in order (`ORDERED` semantics as today):

1. On a collection with `EXPIREAFTERSECONDS e`, a document whose time is below `Ctx.Now − e` counts in `n` and writes nothing. Reads clamp it away anyway (5.10), MongoDB would delete it at its next TTL pass, and its partition may already be dropped (4.8), so writing it would put head rows and later chunk keys under a dead partition.
2. Find the entity: the cache keyed by the meta bytes exactly as received (14.7 ns per row, 1.5 ns per point at 10 fields, L9 W4); on a miss, canonicalise and hash (0.7 to 1.3 µs per row) and look in the cache by hash; on a miss, `Get` the `M` record through `Ctx.Reader()`, which inside `EXEC` sees the batch's own writes; on a miss, create the entity: `version = VersionGen.Next`, put `E` and append to `M`.
3. Map each field name to its id; a new name takes the next id from the collection's atomic counter and puts an `F` record in the same batch (A35).
4. Put the head key `| coll | 'W' | window(ts) | epoch | ts | version | cmdseq | row |` with the head-row value.
5. Queue an after-commit hook that appends the row to the entity's tail, raises the collection's watermark and the entity's last time, and records the window in the window table.

The reply is today's `{n, ids, writeErrors}`; `ids` holds each document's own `_id` or null.

### 4.2 `TS.ADD`, `TS.MADD`, `TS.INCRBY`, `TS.DECRBY`

KeysFunc: `Store.Redis(db)` ensures `<db>.__ts` exists (creating it under the catalog's DDL lock, as `DOC.INSERT`'s KeysFunc already does with `Ensure`), then returns `CollLock(<db>.__ts, false)` and `LockRedis(db, key)` for each key (`TS.MADD`: arguments 1, 4, 7, ...).

Handler:

1. Resolve the key: the cache maps `(db, key)` to an entity (8.7 ns, L9 W4); on a miss, `Get` the metadata through `Ctx.Reader()` (section 4.4 says when a miss may install its result). A key of another type replies `TSDB: the key is not a TSDB key` (P4). A missing key: `TS.ADD`, `TS.INCRBY` and `TS.DECRBY` create it with the command's create options (`TS.CREATE` semantics). `TS.MADD` resolves every key before it writes anything, and a missing key fails the whole command with `TSDB: the key does not exist` (N), as the `TS.MADD` page describes; the per-slot error that RedisTimeSeries' source writes is provisional row P5.
2. Parse the timestamp (`*` is `Ctx.Now` in ms) and the value. The retention check rejects `ts < last − retention` with `TSDB: Timestamp is older than retention` (L6 F11).
3. IGNORE (L6 F10): with policy LAST, `ts >= last`, `ts − last <= ignore_ms` and `|v − last value| <= ignore_val`, the sample is dropped and the reply is the series' last timestamp.
4. Fast path, `ts > last`: put one head key. No read happens, even under `BLOCK`, because no stored sample can have this timestamp.
5. Slow path, `ts <= last`: find the stored value at `ts` from the tail copy, the transaction overlay (an earlier slot of the same command or `EXEC`), or the chunk that covers `ts`. Apply the policy: `BLOCK` replies `TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode` (L6 F9); `FIRST` keeps the stored value and writes nothing; `LAST`, `MIN`, `MAX` and `SUM` write a new head row whose higher `(cmdseq, row)` supersedes the stored one.
6. Rules (section 3.8): when `ts` reaches the end of a rule's current bucket, aggregate the source's rows of that bucket (tail and chunks, through `tsagg.State`), put one head row on the destination at the bucket start, and move `current bucket start` in the `R` record. A late source sample in a closed bucket re-aggregates that bucket and supersedes the destination's sample (L6 F31). A rule writes the destination without its key lock; a client that writes a destination directly races with the rule, which this design documents rather than locks.
7. Queue the after-commit hook (tail, last sample, counters, window table) and keep the new last sample in the transaction overlay (`TxnState.SetValue`), so a later slot of the same `TS.MADD` or `EXEC` sees it. The overlay also records the entity as written by this transaction, which inside `EXEC` sends later reads of it through the transaction's reader (5.1). `CreateKey` and `DeleteRange` record their entities the same way.

`TS.INCRBY` and `TS.DECRBY` read the last value from the cache, require `ts >= last` (`TSDB: timestamp must be equal to or higher than the maximum existing timestamp`, L6 F13), and on an empty series start from 0, so `TS.DECRBY k 5` stores −5. The `TS.DECRBY` page says the value "is set to subtrahend", so the sign is provisional row P6 and no test pins it before the baseline step.

### 4.3 Locks and the one-command-one-commit rule

Every write of every command goes into `Ctx.Txn`; the executor commits once, runs `TxnState.RunAfterCommit`, touches watchers and unlocks, in that order (`server/exec.go` `run`). It runs the hooks whenever the command did not fail: after a successful commit, and also when `Txn` stayed empty, which covers `FLUSHDB` and `FLUSHALL` (they commit through `Store.DeleteRanges`, `internal/redis/generic.go` `cmdFlushdb`, `cmdFlushall`) and every read. It skips them after a commit error, a handler panic and a discarded `EXEC`. `EXEC` shares one `TxnState` among its queued commands and runs the hooks after its single commit. Lock order follows architecture.md §4: `LockColl` (shared), then `LockDoc` (entity creation), then `LockRedis`. Nothing in this design commits from inside a handler, and pipelined commands still commit one by one (G3).

The seal fence (4.6 step 1) holds only if every writer of a `W` key holds its collection's lock until its commit. So the KeysFunc of every command that writes a `W` key returns `CollLock(C, false)` (or `true`) before any other key: `DOC.INSERT` and `DOC.DELETE` (4.1, 4.9) for collection C; `TS.ADD`, `TS.MADD`, `TS.INCRBY`, `TS.DECRBY` and `TS.DEL` return `CollLock(<db>.__ts, false)` after `Store.Redis(db)` has ensured the hidden collection, then their `LockRedis` keys. A rule's destination write rides on its source command's lock.

### 4.4 Entity cache

| Map | Key | Value |
| --- | --- | --- |
| Redis keys | `(db, key bytes)` | `*Entity`, expire_ms |
| Collection metas | raw meta bytes as received, then xxhash64 with byte-equality | `*Entity` |
| Versions | entity version | `*Entity` |

An entity holds its attributes, last sample, counters, rules (`TS.*`) and its tail (section 4.5). The budget `nildb.ts-cache-mb` (default 256) covers entities and tails. Eviction is CLOCK over entities. While an entity has unsealed head rows, eviction removes only its tail bytes and marks it "tail incomplete" (reads then scan the head, section 5.1); the entity record itself, with its last sample, stays. Only an entity whose windows are all sealed is evicted whole, because only then does a reload from `E` and `T` (one `MultiGet`) give back the true last sample. Otherwise `TS.ADD`'s fast path (`ts > last`, no read under `BLOCK`) would trust a last sample older than an unsealed head row and write a second row at an existing timestamp, which the sealer's supersession would turn into `LAST`.

Fills are guarded by generations. The cache keeps a generation counter per stripe of `(db, key)` (4,096 stripes, hashed like the lock stripes) and one per database; `InvalidateKey` bumps the key's stripe and `InvalidateDB` the database's (255: all). A miss records both generations before its store read and installs its result only if neither changed by then. An install over an entry already present never replaces a last sample with an older one, so a miss that read the store before a concurrent `TS.ADD` committed cannot undo that command's after-commit update.

Invalidation comes from the Redis key hook, `tscmd.KeyHook(ts)`, which `cmd/nildb` passes as `redis.Register(reg, redis.WithKeyHook(...))` (section 2.3). The hook runs whenever a command writes or deletes a key's metadata (`DEL`, `UNLINK`, `RENAME` of source and destination, `EXPIRE`, `PERSIST`, `SET` over the key), before the commit. It does three things:

1. calls `Store.InvalidateKey(db, key)` at once, which bumps the generation and drops the name mapping;
2. records the key in `c.State`'s overlay, so later commands of the same `EXEC` resolve it through `Ctx.Reader()` and never through the cache;
3. queues `InvalidateKey(db, key)` again with `c.State.AfterCommit`.

`TS.GET` and `TS.RANGE` take no lock (`Registry.Register` fills `Keys` only for `Write` specs, `internal/command/registry.go:97`), so a reader can miss between step 1 and the commit and read the still-live metadata. Its install is then either refused, when the after-commit bump comes first, or removed by that bump. The after-commit run happens before `DEL` unlocks, so a `TS.ADD` waiting on the key lock finds no stale mapping. `FLUSHDB` calls the hook with key nil, and `FLUSHALL` with db 255, after `Store.DeleteRanges` returns; the hook then calls `InvalidateDB` at once and again after the command, since their `Txn` stays empty and 4.3 still runs the hooks. A `DOC.DROP` clears the collection's maps (4.8).

### 4.5 Durable head keys and tails

Head keys are the time series' write-ahead record inside the store: a sample is durable and visible to every later snapshot once its batch commits, on every engine. Time order inside a window makes a 1,000-sample commit one contiguous run of keys, which made the B+ tree 6.4 times faster than series-ordered head keys (L11 M2).

A tail is a list of `tscodec.Appender` segments per entity, each closed at `MaxPartRows` rows or the engine's byte cap (A10): the entity's unsealed rows, encoded with the chunk codecs (about 1 to 2 B per sample, L11 M7), plus the epoch runs of its rows, a sorted side list for rows older than its last row, superseding rows and delete markers. TSBS at 4,000 hosts and 10 fields needs about 29 MB of tails for a full hour. The tail is a read cache of committed rows; no reader relies on it for durability, and analytical reads never use it.

### 4.6 The sealer

One goroutine per store, waking every `nildb.ts-seal-interval` (10 s). A window of collection C is sealable when C's watermark (its largest ingested timestamp) has passed the window's end plus `nildb.ts-seal-grace` (60 s of data time), when the window had no write for `nildb.ts-seal-idle` (30 s of wall time) and ended before the watermark, or when `NIL.TSADMIN SEAL` asks. A pass over C:

1. Take `LockColl(C, exclusive)`. It waits for the in-flight writers of C, which hold the shared lock until after their commit (4.3 makes that true of every command that writes a `W` key, `TS.DEL` included). Read the epoch `E`, set the epoch to `E+1`, put `S = E+1`, commit, unlock. Writers that start now use epoch `E+1`; no writer can still add a head key with epoch `<= E`.
2. For each sealable window W, read `TSHeadWindowBounds(C, W, E)` once. A window that ends at or below C's dropped-through mark `X` (4.8) is not sealed: its head rows are deleted as in step 5, because their partition is gone and a chunk key there would never be reclaimed. Keys order rows by epoch, then time, then entity, so the pass opens one iterator per epoch present in W and merges them by `(ts, entity, cmdseq, row)`; a window holds few epochs, because the epoch moves only when a pass over C runs (about once an hour with in-order ingest, more with late re-seals). Per entity the merged rows feed a `tscodec.Builder` in time order, and a part closes when `Builder.Full` reports true (3.4); streaming keeps memory at the encoded bytes, about 10 MB per TSBS window. Rows of a `TS.*` key that are dead in the version map are skipped.
3. An entity whose `(entity, W)` already has parts (late rows after an earlier seal, or a seal interrupted by a crash) is merged: decode its parts, drop head rows with epoch `<=` the parts' absorbed gen, merge the rest by time and `(cmdseq, row)`, apply delete markers and supersession (for `TS.*` keys the row with the highest `(cmdseq, row)` wins per timestamp; collections keep every row), and rewrite the parts. Parts that end up empty are deleted.
4. Write each entity's header and body parts with `absorbed gen = E` and update its `T` record, in batches of at most 4 MiB or 1,024 entities, each batch one commit. Each commit runs under `LockColl(C, shared)`, taken for that batch alone, after checking under the lock that C is not marked dropped; a dropped C ends the pass with nothing more written. A crash between batches leaves some parts written and the head intact; the repeat pass skips head rows whose epoch is `<=` the parts' absorbed gen, so no row is counted twice.
5. When every entity of W is written, delete the head rows of W with epochs `0..E`: one `DeleteRange` on RocksDB, the LSM and the B+ tree, which keeps one tombstone per window (L11 M6); on pgheap, range deletes of at most 4,096 keys each, committed separately, because one pgheap range delete holds the writer lock for 0.34 µs per row (L11 M5, about 1.6 s for a TSBS window). Every one of these commits takes `LockColl(C, shared)` and checks the dropped mark as in step 4. Then `ScheduleCompact(CFTS, ...)` over the deleted range. The pgheap committer of sub-ranges is shared with retention and `DOC.DROP` (4.8): every `ts` range delete on pgheap goes through it.
6. Drop tail rows with epoch `<= E` of W (they are in the parts now), update the window table and counters.

Readers between steps 4 and 5 see both the parts and the head rows; every read filters head rows by the parts' absorbed gen (section 5.1), so no reader sees a row twice.

The sealer, the retention job and the sweeper of one collection exclude each other with a per-collection maintenance mutex; foreground commands never take it. The mutex is taken before any collection lock, so the order is mutex, then `LockColl`. `DOC.DROP` holds `LockColl(C, exclusive)` from its KeysFunc and therefore never takes the mutex: `DropCollection` only sets C's dropped mark while it holds the exclusive lock. A maintenance batch then either commits before the drop takes that lock, and the drop's range delete removes what it wrote, or sees the mark under its own shared lock and stops. No lock-order cycle exists between the two.

Crash recovery runs in `tsstore.Open`, before the server listens. A read-only store (`--readonly`) runs only the reads of steps 3, 4 and 6, builds no tails, and writes nothing (2.3, `tsstore.Open`).

1. Delete `TSCollBounds(id)` for every `coll_id` that has `ts` keys and no catalog record, found with one skip-scan over `ts` (seek a `coll_id`, read one key, seek `coll_id + 1`). Such keys are what a crash between a pgheap drop's catalog commit and its sub-range deletes leaves (4.8), and nothing else ever reclaims them: `ts` has no compaction filter, the store's `sweepOrder` skips `ts`, and the `tsstore` sweeper visits live collections only.
2. For each time-series collection read `S`, set the epoch one higher and persist it.
3. Find the head windows with one skip-scan (seek a window, read one key, seek the next window start).
4. Rebuild each collection's watermark from the newest head rows and headers.
5. Seal every sealable window synchronously, with the pass above.
6. Scan the remaining open windows (usually one per collection) to rebuild tails, last samples and the window table.

Recovery time at TSBS scale was not measured in L11 (open question 2); `cmd/tsbench recovery` measures it (section 10.3).

### 4.7 Late and duplicate samples

A late sample goes to the head of its own window under the current epoch, like any sample (A12). If that window was sealed, the window table marks it dirty, and it is sealed again by the merge path once it has been idle for `nildb.ts-seal-idle`. Collections keep duplicate timestamps (MongoDB's rule) and order rows of equal time by `(cmdseq, row)`; `TS.*` keys apply their duplicate policy at write time (section 4.2), where a superseding row wins by the higher `(cmdseq, row)`, and the header flag `FlagDuplicates` marks parts with equal timestamps. A late document older than its collection's TTL is never written (4.1).

### 4.8 Retention

| Data | Rule | Physical removal |
| --- | --- | --- |
| Collection with `EXPIREAFTERSECONDS e` | rows older than `asOf − e` are invisible (section 5.10) | every `nildb.ts-retention-interval` (60 s, MongoDB's cadence, L5 M20): for each partition P at or above the dropped-through mark `X` whose end is `<= now − e`, oldest first, one batch holding P's `DeleteRange`, one `DeleteRange` per head window inside P, and the put `X = end(P)`; then `ScheduleCompact`. A partition with no chunk or head key only moves `X`. Each partition gets at most one range delete in its life. |
| `TS.*` key with `RETENTION r` | samples older than `max(last − r, floor)` are invisible, and `TS.ADD` refuses them | the sweeper, every `nildb.ts-sweep-interval` (10 min), visits headers of `<db>.__ts` and point-deletes every part (header and body) whose max time is below the bound, up to 256 MiB of keys per round, resuming where it stopped |
| Dead `TS.*` keys (`DEL`, expiry, `FLUSHDB`) | the version map no longer has the version | the sweeper point-deletes their parts, `T`, `E`, `L`, `R` and `r` records; the sealer drops their head rows |
| `DOC.DROP` | the collection is gone | one `DeleteRange` over `TSCollBounds(coll)` in the docstore drop batch, beside the catalog records; on pgheap, sub-ranges after that batch commits |

The mark `X` (`| coll | 'X' |`, 3.2) is what keeps the count at one range delete per partition. Without it, a pass that re-deleted every expired partition would add range tombstones each minute, and on the Rust LSM every iterator open rebuilds fragments in O(T²) (L11 M4: 4.2 ms at 1,000 tombstones, 229 ms at 10,000). A pass that skipped dropped partitions without a durable mark would leave any late chunk there forever. With the mark, nothing below `X` is ever written again: `DOC.INSERT` writes no document older than `now − e` (4.1), and the sealer deletes, without sealing, the head rows of any window that ends at or below `X` (4.6 step 2), which covers a row that passed its writer's TTL check just before the drop.

Retention takes no exclusive collection lock. Ordinary deletes respect snapshots, writers keep running, and the maintenance mutex already keeps the sealer and sweeper out (4.6). Each retention batch and each sweeper batch commits under `LockColl(C, shared)` after checking C's dropped mark, like the sealer's batches.

On pgheap every `ts` range delete goes through the sealer's committer of sub-ranges of at most 4,096 keys, each its own commit: partition drops, expired head windows, sealed head windows and `DOC.DROP`'s `TSCollBounds`. pgheap deletes a range row by row under its one writer lock at 0.34 µs per row (L11 M5), and a daily partition of `tsbs.cpu` at 4,000 hosts holds about 200,000 to 300,000 keys (24 windows of a header and one or two 1,900 B body parts per host), so one delete would stall every writer for about 70 to 100 ms. On pgheap a partition's `X` put rides in the batch of its last sub-range, so a crash part way repeats that partition's sub-ranges and never skips it.

`DOC.DROP` of a time-series collection runs `tsstore.DropCollection(coll, func() error { return ds.DropCollection(coll) })` under the command's exclusive lock (2.3). It sets the dropped mark first, which stops the sealer, the retention job and the sweeper at their next batch; then `docstore`'s batch deletes the catalog records and, through `dropRanges`, appends `{CF: store.CFTS, Lo, Hi: layout.TSCollBounds(id)}` when `drop.Coll.TimeSeries() != nil` (not on pgheap, where `DropCollection` deletes the range in sub-ranges after the batch commits, and `tsstore.Open` removes what a crash leaves, 4.6). The collection's maps are cleared once the drop has returned nil; a maintenance pass that is between batches at that moment keeps the entity pointers it holds and stops at its next batch's check.

All removal is ordinary deletes, so a held lease still sees what it saw (L12 G3, (d)); the cost is that a lease pins the deleted bytes until it ends, about 7 bytes per sample written while it is held (L12 G1). Range deletes per series are never used: on the Rust LSM 1,000 of them turned a 12 µs query into 4.2 ms, and 999 survived compaction (L11 M1).

`TS.ALTER` that raises `RETENTION` sets `floor = max(floor, last − old retention)` when the old retention was non-zero, so samples the old bound expired stay gone (§5f).

### 4.9 Deletes

`TS.DEL key from to` (closed interval) holds `CollLock(<db>.__ts, false)` and the key lock (4.3), counts the samples in range from a view (the reply), and writes one delete marker per window that holds data in range, under the current epoch. Without the collection lock, a marker written after the sealer read `TSHeadWindowBounds(C, W, E)` would carry epoch `E`, step 5's range delete over epochs `0..E` would remove it before any seal applied it, and the deleted samples would come back. `DOC.DELETE ns filter MULTI` on a time-series collection takes the collection's exclusive lock (as filter-driven multi-document deletes already do), accepts a filter whose predicates name only the meta field (and its sub-paths) and the time field, finds the matching entities and windows, counts, and writes markers. Both reply with today's shapes. The sealer applies the markers when it seals those windows again.

### 4.10 Ingest throughput and the knobs

Samples per command move ingest; connections do not (L11 M6: flat or falling from 1 to 32 connections on every engine). `TS.MADD` and `DOC.INSERT` with many rows per command are the documented fast paths. With today's auto-tuned 200 MiB/s limiter, head-key ingest stopped in every run above 500K samples/s (L12 G1); `--rate-limiter-auto-tune no` or `--rate-limiter-mode writes-only` remove that, and `--manual-wal-flush yes` raised one RocksDB writer from 224K to 1.71M commits/s at the price of losing up to a second on a process crash (L11 M6). None of them is on by default (G3).

## 5. Read path

### 5.1 Views and consistency

| Reader | What it reads | Consistency |
| --- | --- | --- |
| OLTP `TS.*` reads | entity cache, tail copies, then a command-scoped snapshot (taken by the view, uncounted) for chunks | The view copies tails and last samples first and takes the snapshot second. Rows sealed in between are in both the copy and the snapshot's parts, and the absorbed-gen filter drops the copy's duplicates; rows committed in between are in neither, so the result is the state at the copy. |
| `TS.MRANGE`, `TS.MREVRANGE` | the same, for many entities | as above |
| `NIL.AGGREGATE`, `NIL.COUNT`, `DOC.FIND`, `DOC.AGGREGATE`, `DOC.COUNT` | headers, bodies and head rows through the plan's reader (a lease, or the live store for `DOC.*`) | One snapshot. Head rows are read through it, never from tails, so a marker sample acknowledged before the command is counted (freshness 0). |
| `TS.*` reads inside `EXEC` | `NewView(Ctx.Reader())`, the transaction's read-your-writes reader (`internal/command/ctx.go` `Reader`; `Ctx.Snap` is always nil there). An entity this transaction wrote (recorded in its `TxnState` by `AddSample`, `DeleteRange` and `CreateKey`) is read from its head rows first and its parts second, through that reader, never from its tail or the cache; other entities read as OLTP reads do. | Every NilDB command reads its own writes inside `EXEC`, and so do these: `MULTI; TS.ADD k 1 5; TS.GET k; TS.RANGE k - +; EXEC` returns the sample `[1, 5]` from both reads (`TS.RANGE` as `[[1, 5]]`), as Redis does; without this both would return `[]`, because tails fill after the commit. The reader is live state, not a snapshot, so the order matters: a seal that runs between the head read and the part read leaves a row in both, and the absorbed-gen filter drops the copy. |

Every reader drops a head row of entity `e` in window `W` when a part of `(e, W)` has `absorbed gen >=` the row's epoch, so a view needs the headers of the windows that still have head rows. On a snapshot the order of the two reads does not matter; on the live `EXEC` reader the head rows are read first and the parts second, so a seal between them duplicates rows rather than losing them. An entity whose tail is incomplete (evicted, or after a restart) is read from the head through the snapshot instead of the tail.

### 5.2 Pruning a `$match`

`ts_split.go` splits the leading `$match` (after `optimize` has merged adjacent ones) at its top-level `$and`:

| Part | Predicates | Use |
| --- | --- | --- |
| time | `$eq`, `$gt`, `$gte`, `$lt`, `$lte`, `$in` on the time field with Date values | the read range `[from, to]`; partitions and windows outside it are never read; a part wholly inside it skips per-row time checks (MongoDB's tight predicate, L5 M13). A non-Date value bounds nothing and, as today, matches nothing of type Date. |
| meta | predicates whose paths are the meta field or start with `meta.` | compiled with `doc.Compile` and run once per entity on `{<metaField>: meta}`; the matching versions become the `EntitySet` |
| measurement | the rest | per-row filter after decoding; simple comparisons on top-level numeric fields also prune parts whose header min or max rules them out (MongoDB's loose predicate), unless the column is `KindBSON` |

A `$or`, `$nor` or `$not` that mixes meta and measurement paths stays whole as a measurement filter on rows that carry their meta field.

### 5.3 Header answers

A part is answered from its header, with no body read, when all of these hold (L10 implication 3, L5 M15):

- the part lies inside the time range and no measurement filter applies;
- the group key is constant over the part: `_id` is null, a constant, a meta path, or `$dateTrunc` of the time field with constant arguments whose bin contains both `min time` and `max time`;
- every accumulator decomposes from the stats: `$count` and `{$sum: 1}` from `rows`; `$sum`, `$avg`, `$min`, `$max` from the column's sums and extremes when the column is numeric and not `KindBSON`; `$first` and `$last` when `present == rows` and `NaN == 0`;
- for `$min` and `$max` of doubles, a part with `NaN > 0` answers NaN for `$min` (NilDB sorts NaN below every number, L10 F24) and the non-NaN maximum for `$max`.

`TS.RANGE ... AGGREGATION` answers a part from its header when the part lies inside one bucket and inside the range, there is no `FILTER_BY_TS` or `FILTER_BY_VALUE`, and `tsagg.State.AddHeader` accepts the stats (`NaN == 0` for `first`, `last` and `range`; `countNaN` and `countAll` always).

With hour-aligned windows, hourly aggregates decode no chunk at all (L10 M1).

### 5.4 The block executor

A time-series plan whose pipeline prefix is eligible runs as block operators; the rest of the pipeline runs on the rows they emit.

| Operator | Input | Output |
| --- | --- | --- |
| `tsScan` | `View.Headers` in the time range and entity set; morsels of 64 entities from an atomic cursor (L10 F18) | header-only references, or decoded `tscodec.Block`s of the fields the plan reads, one per part, plus head rows grouped into blocks per entity |
| `blockFilter` | a block | the same block with `Sel` set by measurement comparisons on numeric columns (`$gt`, `$gte`, `$lt`, `$lte`, `$eq`, `$ne`, `$in` against constants) |
| `blockGroup` | blocks or header references | group slots, then rows |
| `blockToRow` | blocks | BSON rows for any later stage (section 5.5) |

Eligibility of `$group`: `_id` is null, a constant, a meta path, `$dateTrunc` of the time field with constant `unit`, `binSize`, `timezone` and `startOfWeek`, or a document of those; each accumulator is `$sum`, `$avg`, `$min`, `$max`, `$count`, `$first` or `$last` of a top-level field path or (for `$sum`) a constant. `$first` and `$last` take the first and last row in scan order (partition, entity, window, time), which is the order the row path sees; with several workers each partial state carries its scan position, and the merge keeps the lowest for `$first` and the highest for `$last`.

Group keys per block: when `min time` and `max time` fall in one bin, the whole block has one key; otherwise the block is split into runs at bin boundaries (time is sorted inside a part), which is SBE's tokenised path with contiguous runs (L10 F4). Bins come from `datefn.BinCache` (0.8 ns per value). Accumulators keep flat per-slot state (DataFusion's layout, L10 F12) and reproduce `sumAcc`, `avgAcc`, `minMaxAcc`, `countAcc`, `firstAcc` and `lastAcc` result types; doubles are summed with Neumaier's method per part and across parts, so a block result can differ from the row path in the last bits, which the differential test bounds at 1e-12 relative.

Lastpoint rewrite: `[{$sort: {<time>: -1}}, {$group: {_id: <meta paths>, f: {$first: ...}, ...}}]` (or `$sort` ascending with `$last`) becomes, per entity, the newest part's `max time` and `last` stats, or a decode of that part, merged with the entity's head rows; meta-only keys then merge across entities in `blockGroup`.

`$count` and `DOC.COUNT` sum `rows` of parts inside the range and count head rows, with markers and supersession applied.

Parallelism: a plan runs on the command's own goroutine and adds up to `Options.Workers − 1` helper goroutines, each holding a slot of one store-wide pool of `nildb.ts-agg-workers` slots (default 4) that every analytic command shares. A plan takes only slots that are free when it starts and never waits for one, so two concurrent `NIL.AGGREGATE` commands run at most 6 goroutines between them (their own two plus 4 helpers), where 4 workers per command would run 8. Each worker has its own iterators on the plan's snapshot (concurrent iterators on one snapshot reader are supported, L10 F25) and its own group table; partial states merge at the end. One worker runs, and EXPLAIN gives the reason, when:

- every part is header-answered (`workers: 1 (headers)`; header-only plans got slower past 2 goroutines, L10 M2);
- the plan decodes bodies on RocksDB while `nildb.ts-scan-io-low` is yes (`workers: 1 (io-low)`), because the IO_LOW limiter binds: Q10 over stored bodies took 1,524 ms on 1 goroutine and 1,585 ms on 12 (L10 M3, implication 7);
- the command is `DOC.AGGREGATE` (OLTP).

More workers run only when `ts-scan-io-low` is no, or on the Rust engines, which have no limiter.

Limits: the row cap counts decoded rows once per block and one per header-answered part (A20) on an atomic counter that every worker checks after each block. `MAXMEM` is charged per new group slot (key bytes + 8 per accumulator + count + 48 for the map entry) and once per worker for scratch (`4096 × 8 × (columns + 2)` bytes, the largest block a part or tail segment can decode to, A10), on the now-atomic `Accountant`. The deadline is checked after each block. EXPLAIN reports `plan: "timeseries"`, `executor: "block"` or `"headers"` or `"rows"`, the workers with the reason when it is 1, and bounds lines `time: [from, to]`, `entities: k of n`, `partitions: p`.

### 5.5 Unpacking to rows

Anything the block operators cannot run (projections, `$unwind`, `$addFields`, expressions in accumulators, `$sort` on a measurement) gets BSON rows from `blockToRow`, which is path 1 of L10, with the same results:

```
{<timeField>: Date, <metaField>: <meta as stored>, <field>: <value>, ...}
```

Fields follow in field-id order; the meta field is left out when the collection has none; a `TS.*` sample reads as in section 3.7. Rows come in partition, entity, window, time order; `DOC.FIND` without `SORT` returns that order. `Row.ID` is `| version (8) | t8(ts) (8) | cmdseq (8) | row (4) |`, 28 bytes: a head row carries its key's `cmdseq` and `row`, and a chunk row has `cmdseq` 0 and `row` = its index in its window (counted across the window's parts). Sorts then break ties the same way every run, and a chunk row sorts before a head row of the same time. A `$sort` on the time field over one entity uses the scan order; over many entities it runs in memory under `MAXMEM` (MongoDB's bounded sort, L5 M16, is later).

### 5.6 `DOC.*` reads on a time-series collection

| Command | Plan |
| --- | --- |
| `DOC.FIND`, `DOC.FINDONE` | split filter, unpacked rows, then sort, skip, limit and projection as today |
| `DOC.COUNT ns [filter]` | header row counts plus head rows (A36); a measurement filter decodes |
| `DOC.DISTINCT ns field [filter]` | a meta path reads the entity list; any other field decodes the column |
| `DOC.AGGREGATE`, `NIL.AGGREGATE`, `NIL.COUNT`, `NIL.DISTINCT` | section 5.4, in the command's mode |
| `NIL.EXPLAIN`, `... EXPLAIN` | the time-series plan map |

### 5.7 `TS.RANGE` and `TS.REVRANGE`

1. Resolve the key (`TSDB: the key does not exist` when missing), make a view, compute `from' = max(from, Clamp(e))`; `-` is the earliest sample and `+` the latest.
2. `View.Series(e, from', to, reverse, [1], headerOK, fn)` merges parts and the tail in time order.
3. `FILTER_BY_TS` keeps samples at every listed timestamp, sorted and deduplicated, as the `TS.RANGE` page describes. RedisTimeSeries' source honours only the first 128 (L13 F3); that cap is provisional row P7. The TSBS fork's high-cpu query can send more than 128 timestamps over 12 hours, and TSBS does not compare results across systems. `FILTER_BY_VALUE min max` keeps `min <= v <= max`, and its bounds may not be NaN.
4. Without `AGGREGATION`, emit samples, stopping at `COUNT`.
5. With `AGGREGATION aggs bucket`: buckets start at `tsagg.Grid{bucket, align}`, where `ALIGN` is a timestamp, `start` or `-` (= `from`, which may not be `-`), `end` or `+` (= `to`); one `tsagg.State` per bucket and aggregator; `BUCKETTIMESTAMP` picks the reported stamp; `EMPTY` fills buckets between the first and last sample with `tsagg.EmptyValue`, so a range with no sample replies `[]` (L6 F16); `COUNT` counts buckets; several comma-separated aggregators give rows `[ts, v1, v2, ...]` (L6 F16, F17).
6. `LATEST` on a rule destination adds the open bucket, computed from the source.

The grid is the epoch, as Redis documents: 7-day buckets start on Thursdays, unlike `$dateTrunc` (§5e, L8 §7).

### 5.8 `TS.MRANGE` and `TS.MREVRANGE`

1. Admission (A22): a FIFO of `nildb.ts-mrange-max-concurrent` (4) slots; a command waits at most `nildb.ts-mrange-queue-wait` (1 s), then runs without a slot. It never replies `too many analytical queries` and never takes a counted lease. Inside `EXEC` it skips the queue.
2. Read options: `fill_cache` off, the Go byte bucket at `nildb.analytics-read-bps`, and IO_LOW when `nildb.ts-scan-io-low` is yes (today's analytical profile).
3. `Collection.Query(filter)` gives the keys; each series runs the `TS.RANGE` steps; `WITHLABELS` or `SELECTED_LABELS` pick labels. `SELECTED_LABELS` compares names byte-exact, as every label match does (A15), and reports nil for a missing label (L6 F23); RedisTimeSeries' source ignores ASCII case there, which is provisional row P8.
4. `GROUPBY label REDUCE r` merges series by label value per bucket timestamp with `tsagg` reducers; each group is named `label=value` with labels `__reducer__` and `__source__` (comma-joined keys). `EXCLUDEEMPTY` drops series with no sample in range and cannot be combined with `GROUPBY`.
5. Series order is the label-index order of entity versions; RedisTimeSeries gives no order either (L6 F52).

### 5.9 `TS.GET` and `TS.MGET`

Both read the last sample from the entity cache, so TSBS lastpoint is a label query plus in-memory reads. A name miss reads the key's metadata and finds the entity by version; an entity that is not in memory has all its windows sealed (eviction keeps the others, 4.4), so loading `E` and `T` gives its true last sample. The miss installs its result only under the generation rule of 4.4. Inside `EXEC`, an entity the transaction wrote is read through the transaction's reader instead: the newer of its newest head row (markers applied) and its newest part's `last` (5.1). `LATEST` on a rule destination adds the open bucket. An empty series replies an empty array.

### 5.10 Read clamp

| Data | Clamp |
| --- | --- |
| `TS.*` key | `max(from, last − retention, floor)` when retention > 0, with `last`, `retention` and `floor` from the same view (the `TS.CREATE` page, P9; L12 D2, implication 15) |
| Collection with TTL `e` | rows with time `< asOf − e` are skipped, where `asOf` is the lease's creation time for `NIL.*` and the command time otherwise |

The clamp hides what retention will delete, so a reply never depends on whether the retention job or the sweeper has run yet.

"The same view" differs by reader. An OLTP view uses the last sample and attributes it copied when it was made. An analytic view (`NIL.AGGREGATE ... AT lease` over `<db>.__ts`) never reads tails, and `Entity.Last()` is the live cache value, which moves forward with ingest; clamping with it would make the same query on the same lease return fewer rows each time and hide samples that were inside retention when the lease was taken. So `View.Clamp(e)` on an analytic view reads, through the view's own reader, `retention` and `floor` from the `E` record and `last = max(T record's last sealed ts, newest head-row ts of e)`. The newest head-row times of all entities come from one keys-only pass over the collection's head windows on the first `Clamp` call, and every value is cached for the view's life. A `TS.ALTER` that raises `RETENTION` after the lease was taken changes neither the `E` record the lease sees nor its result.

### 5.11 HTAP rules

| Command | Class | Admission | Snapshot | Block cache | IO priority | Byte bucket | Row cap | MAXMEM | In MULTI |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `TS.ADD`, `TS.MADD`, `TS.INCRBY`, `TS.DECRBY`, `TS.DEL`, `TS.CREATE`, `TS.ALTER`, `TS.CREATERULE`, `TS.DELETERULE` | write | none | none | fill | normal | no | no | no | yes |
| `TS.GET`, `TS.MGET`, `TS.RANGE`, `TS.REVRANGE`, `TS.INFO`, `TS.QUERYINDEX`, `TS.QUERYLABELS` | OLTP read | none | uncounted, taken by the view | fill | normal | no | no | no | yes |
| `TS.MRANGE`, `TS.MREVRANGE` | bulk read | 4 slots, waits ≤ 1 s, never rejects | uncounted | no fill | IO_LOW (knob) | yes | no | no | yes |
| `DOC.INSERT` on a time-series collection | write | none | none | fill | normal | no | no | no | yes |
| `DOC.FIND`, `DOC.AGGREGATE`, `DOC.COUNT` on a time-series collection | OLTP read | none | uncounted (cursor leases as today) | fill | normal | no | no | 32 MiB | as today |
| `NIL.AGGREGATE`, `NIL.COUNT`, `NIL.DISTINCT` on a time-series collection | analytic | semaphore, as today | counted lease | no fill | IO_LOW (knob) | yes | 50M, per block | 100 MiB, per group slot | no |

Freshness is 0 for every reader in the table: writes are acknowledged after `DB.Write` returns, and every reader's snapshot or tail copy is taken after the command starts (L12 implication 12). `NIL.SNAPSHOT LIST` adds `ts_bytes_since_created`, the bytes written to `ts` since the lease began, which bounds what it pins (§5f).

### 5.12 The atomic Accountant

`Accountant.used` and `peak` become `atomic.Int64`; `Grow` adds, raises `peak` with a compare-and-swap loop, and fails once `used > limit`, as today. Row-path stages keep calling it from one goroutine; block workers call it concurrently.

## 6. Date operators and time zones

### 6.1 Expressions added to `query`

All accept a Date, a Timestamp (seconds from its high 32 bits) or an ObjectId (creation seconds) where a date is expected, return null when a date or other argument is null or missing, and refuse a string date with code 16006 `can't convert from BSON type string to Date`, as `$year` does today. A `timezone` argument that is a constant string is resolved at compile time; a computed one goes through `tzdb.Load` per evaluation (a cached `sync.Map` lookup), and a bad name fails with code 40485 `unrecognized time zone identifier: "<name>"`.

| Operator | Arguments | Result and edge cases | Source |
| --- | --- | --- | --- |
| `$hour`, `$minute`, `$second`, `$millisecond` | `<date>` or `{date, timezone}` | int32; `$second` 0 to 59 (a BSON date cannot hold second 60) | [D1]; L8 §2.2 |
| `$dayOfWeek` | as above | 1 Sunday to 7 Saturday | L8 §2.2 |
| `$dayOfYear` | as above | 1 to 366 | |
| `$week` | as above | 0 to 53; weeks start on Sunday; days before the first Sunday are week 0 (= strftime `%U`) | [D6] |
| `$isoWeek`, `$isoWeekYear`, `$isoDayOfWeek` | as above | ISO 8601; `$isoDayOfWeek` 1 Monday to 7 Sunday; Jan 1-3 can be week 52/53 of the previous ISO year | L8 §2.2, §6 |
| `$dateTrunc` | `{date, unit, binSize = 1, timezone = "UTC", startOfWeek = "sunday"}` | section 6.2 | [D1], [D2] |
| `$dateAdd`, `$dateSubtract` | `{startDate, unit, amount, timezone}` | `amount` an int32 or int64, or a double that converts exactly (2.5 is refused); month, quarter and year results clamp to the month's last day (2020-10-31 + 1 month = 2020-11-30); day and larger units in a zone add calendar days (New York 2021-03-13T15:00Z + 1 day = 2021-03-14T14:00Z), hour and smaller add fixed milliseconds | [D4]; L8 §2.4 |
| `$dateDiff` | `{startDate, endDate, unit, timezone, startOfWeek}` | int64 count of unit boundaries crossed; year: local years; quarter and month: `year*12+month`; week: `floor((localDay − ref)/7)` with `ref` the first `startOfWeek` on or after 2000-01-01; day: local day numbers; hour and smaller: boundaries on the grid of section 6.2; negative when end precedes start; 2022-12-31T20:00Z to 2023-01-01T02:00Z is 1 year | [D5]; L8 §2.5 |
| `$dateToString` | `{date, format, timezone, onNull}` | MongoDB's table: `%b %B %d %G %H %j %L %m %M %S %u %U %V %w %Y %z %Z %%`, `%w` 1 to 7 with Sunday 1 as `$dateToString` documents; default `%Y-%m-%dT%H:%M:%S.%LZ`, without `Z` when a timezone is given (7.1 behaviour); `onNull` for a null or missing date | [D7]; L8 §2.6 |
| `$strftime` (NilDB) | `{format, date, modifiers = [], as = "text"}` | section 6.3 | [D13] |
| `$toDate` | `<expr>` | a Date as is; int32, int64 or double as Unix ms; an ObjectId's creation time; an ISO 8601 string; anything else fails with code 241 `Unsupported conversion from <type> to date in $convert with no onError value` (MongoDB's wording, likely) | |
| `$switch` | `{branches: [{case, then}...], default}` | first true `case` wins; no match and no `default` fails with code 40066 `$switch could not find a matching branch for an input, and no default was specified.` (MongoDB's documented behaviour; the text is likely); the SQL translator always passes `default: null` | [Q25] |
| `$$NOW` | variable | the command's time (`Options.Now`), the same in every stage. Expressions compile at parse time with no run state (`stageParser` is `func(bson.RawValue)`, `internal/query/pipeline.go:34`; `parseGroup` and `$addFields` call `compileExpr` while parsing), so the plan carries a `compileCtx{now}`: `PlanPipeline` calls `parseStages(pipeline, &compileCtx{now: o.Now})`, with `time.Now()` when `o.Now` is zero, every stage parser takes the context, and `compileVar("NOW")` returns a constant of that time. The exported `CompileExpr` keeps its signature and uses `time.Now()`. | L8 §2.7 |

### 6.2 `$dateTrunc`

- `unit` is `year`, `quarter`, `month`, `week`, `day`, `hour`, `minute` or `second`; `millisecond` is refused, as MongoDB documents. `binSize` must be a positive integer.
- Day and larger units count local calendar bins from 2000-01-01 in the zone: days since 2000-01-01, months since 2000-01, quarters, years; `week` counts from the first `startOfWeek` on or after 2000-01-01 (2000-01-02 for Sunday, 2000-01-03 for Monday). The bin start is local midnight of the bin's first day.
- Sub-day units count fixed milliseconds from 2000-01-01T00:00 local in the zone, so 2-hour bins in New York sit on even EST hours all year and do not move at DST changes. This rule was read in MongoDB source [D2]; the `$dateTrunc` page names only the reference 2000-01-01T00:00:00Z, so it is provisional row P1 until `mongo:9.0.4` confirms it.
- A missing `startOfWeek` with `unit: "week"` means Sunday; the page also says null (L1 open question), and Sunday is the stated default.
- Local midnight that does not exist (America/Santiago 2026-09-06, America/Havana 2026-03-08) resolves to the first instant of that local day, the end of `ZoneBounds()` of the previous instant, never to 23:00 of the day before, which `time.Date` returns (L8 §6).
- Boundaries are built with `time.Date` in the zone, never with `Time.Truncate`, which lands on :30 in Asia/Kolkata (L8 §6).
- UTC and fixed-offset sub-day bins are integer arithmetic on milliseconds (1.3 ns per value, L8 §6).
- Tests: the six documented week examples with `binSize: 2`, `America/Los_Angeles`, `startOfWeek: "Monday"`, and the six month examples with `binSize: 6` (L8 §2.3), plus Kolkata, Santiago and Havana cases. DST: 2-hour bins in America/New_York for every hour of 2026-03-07 to 03-09 and 2026-10-31 to 11-02 land on even EST hours; day bins span 23 h on 2026-03-08 and 25 h on 2026-11-01; `$dateDiff` in hours across both New York transitions; `BinCache.Trunc` equals `Trunc` for hour, day and week in America/New_York, Asia/Kolkata, America/Santiago (2026-09-06) and America/Havana (2026-03-08) over sorted 1 s inputs across each transition.

### 6.3 `$strftime`

A NilDB-only expression that answers exactly what SQLite's `strftime(format, value, modifiers...)` answers, ported from SQLite's public-domain `src/date.c` (A25):

- `date`: a BSON Date (Unix ms), a string in SQLite's time-value forms 1 to 10 (`YYYY-MM-DD`, with ` HH:MM`, `:SS`, `.SSS`, or `T`, optional `Z` or `±HH:MM`), or a number read as a Julian day unless the modifiers include `unixepoch` or `auto`. Anything SQLite cannot parse gives null. `date('2024-02-30')` normalises to 2024-03-01 as SQLite does.
- `modifiers`: `NNN days|hours|minutes|seconds|months|years`, `±HH:MM[:SS[.SSS]]`, `±YYYY-MM-DD[ HH:MM[:SS[.SSS]]]`, `start of month|year|day`, `end of month|year|day`, `weekday N` (and `weekday -N`), `unixepoch`, `julianday`, `auto`, `subsec`, `ceiling`, `floor`, ASCII case ignored (the source compares with `sqlite3_stricmp`, L8 §3.3). Month shifts carry by default (2026-01-31 + 1 month = 2026-03-03) and clamp under `floor`. `localtime` and `utc` fail with `datefn.ErrZoneModifier` (they follow the server process's zone, L8 §3.1). A malformed modifier gives null.
- `format`: `%d %e %f %F %H %I %j %J %k %l %m %M %p %P %R %s %S %T %u %w %W %U %V %G %g %Y %%`; `%w` 0 to 6 from Sunday; `%u` 1 to 7 from Monday; `%U` and `%W` with SQLite's formulas; `%V`, `%G`, `%g` ISO; an unknown substitution makes the result null (L8 §3.2).
- `as`: `"text"` (strftime and date functions), `"int"` (`unixepoch()`, and `CAST(strftime(...) AS INTEGER)`), `"real"` (`julianday()`).
- Years outside 0000 to 9999 give null.

The SQL translator maps `date(x, m...)` to format `%Y-%m-%d`, `time()` to `%H:%M:%S`, `datetime()` to `%Y-%m-%d %H:%M:%S` (with `subsec`, `%Y-%m-%d %H:%M:%f`), `julianday()` to `%J` with `as: "real"`, and `unixepoch()` to `%s` with `as: "int"`.

### 6.4 Zone data

`tzdb` embeds Go 1.27.1's `lib/time/zoneinfo.zip` (tzdata 2026c), reads its central directory with a stored-entry reader of its own, builds a map from `strings.ToLower(name)` to the canonical name (598 names, no case collision, L8 §6), and loads a zone with `time.LoadLocationFromTZData(canonical, bytes)`. No zone lookup touches the host's `/usr/share/zoneinfo`, so `america/new_york` behaves the same on this Mac (2026e) and on Linux, and NilDB matches timelib's case-insensitive lookup [D3]. `INFO server` reports `tzdata_version:2026c`. `make tzdb-update` copies a newer zip from `$GOROOT` and updates the SHA-256 in `version.go`, which a test checks.

### 6.5 Fixes to `timezone()`

| Today (`expr.go:792-824`) | After |
| --- | --- |
| a global mutex per call | constant zones resolved at compile time; computed zones through `tzdb.Load`'s `sync.Map` |
| `^([+-])(\d{2}):?(\d{2})?$` accepts `+05:` and `+99` (99 hours) | exactly `±hh:mm`, `±hhmm`, `±hh`, hours 00-23, minutes 00-59 |
| `time.LoadLocation` reads the host database, case-sensitively on Linux | `tzdb.Load`, case-insensitive, embedded |
| echoes the caller's spelling as the zone name | canonical spelling |

## 7. Planner work on ordinary collections

### 7.1 Index against rowscan

L1 measured, on warm RocksDB with 200,000 documents: an index source costs about 1.47 µs per matched document (A9, `$match` + `$count` over 100,822 entries in 148 ms), a rowscan about 0.405 µs per scanned document (C2, 81 ms for 200,000), and an index-only pass about 0.28 µs per entry (27.9 ms). At 50% selectivity the index plan took 201-206 ms and the rowscan 169 ms (A1, A2, A5); for one day the index won 56 times (C3, C4).

`cost.go`:

```go
const (
	costIndexFetchNS = 1470 // per matched document, index then MultiGet
	costRowscanNS    = 405  // per document scanned
	costCoveredNS    = 280  // per index entry, no fetch
)
```

`source` keeps its candidate ranking and then compares the winner against a rowscan: when `est × costIndexFetchNS > total × costRowscanNS` (selectivity above about 28%), the plan becomes a rowscan with the filter applied per row. The check is skipped when the index provides the sort a `$sort` + `$limit` or a streaming `$group` needs, when the plan is covered (7.3), when a `HINT` names the index, and when `estimate` fell back to the document count because `ApproxSizes` returned 0 (data still in memtables, A27). The constants come from one machine with a warm cache and RocksDB only (L1 open question); `cmd/tsbench` W5 re-measures them on every engine and the file records the result.

### 7.2 Streaming `$group`

`PlanPipeline` asks the source for an "interesting order" when the first stage after the leading `$match` is a `$group` whose key is monotone in an available order; unlike a `$sort`, the request does not fail when no index provides it. A `$group` streams when:

1. The source yields rows sorted by `(k1, ..., km)`: the fields of a ready, non-multikey btree index in its direction (or its exact reverse), or `_id` for a rowscan.
2. Every component of `_id` is a function of a prefix `k1..kj` of that order, non-decreasing in it: the field itself (`"$k1"`); `$dateTrunc` of it with constant arguments; a run of date parts of one field in falling significance with one constant zone (`{y: $year, m: $month}`, `{y: $isoWeekYear, w: $isoWeek}`); `$strftime` of it with a fixed-width, most-significant-first format (`%Y`, `%Y-%m`, `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%dT%H:%M`) and no modifiers. Fields fixed by equality in the `$match` may be skipped.
3. The components cover the prefix in order: `{sensor, hour(ts)}` streams over `{sensor: 1, ts: 1}` and not over `{ts: 1}`, and `$hour` or `$dayOfWeek` alone never streams (L1 §5).

`op_group_stream.go` keeps one group, emits it when the encoded key changes, and charges `MAXMEM` for one group only. Its output is in key order, so a following `$sort` on `_id` in the same direction is dropped and a following `$limit` stops the scan. EXPLAIN shows `$group (streaming)`. A streaming `$group` returns the same documents as the hash `$group`, possibly in another order; the planner test compares the two as sets.

### 7.3 Covered index-only scans

A plan is covered when:

1. The index is a ready btree index that is not multikey (or the `_id` index).
2. `Matcher.CoveredBy(index fields)` holds, so the bounds express the filter exactly.
3. Every field the rest of the query reads is an index field, or `_id`, which non-unique index keys end with and unique ones store as the value.
4. Every value read from a key is used only by a predicate, by `$count` or `{$sum: 1}`, or as a group key or output of a non-numeric type (Date, String, ObjectId, Bool, null). keyenc folds numeric types (1 and 1.0 encode alike and decode as int32, `internal/keyenc/decode.go`), so a numeric index value that reaches the output would change its BSON type; such queries keep the fetch.
5. A projection outputs an index field only when a filter predicate on that field excludes null and missing: a range, or `$eq`/`$in` with non-null values. keyenc writes a missing field and a BSON null as the same `TNull` byte (`EncodeMissing`, `internal/keyenc/encode.go`), so a covered `DOC.FIND ns {sensor: "a"} PROJECT {sensor: 1, ts: 1, _id: 0}` over `{sensor: 1, ts: 1}` would return `ts: null` for a document without `ts`, where the fetch plan leaves the field out. Without such a predicate the plan keeps the fetch. `$group` keys and `$min`/`$max` stay covered, because both paths treat a missing value as null there or skip it.

`scan_covered.go` iterates index keys, decodes the needed fields with `keyenc.Decode`/`DecodeDesc`, and builds rows of those fields only. Consumers in this round: `$count`, `DOC.COUNT ns filter`, `NIL.COUNT`, `$group` keyed by index fields with `$count`/`$sum: 1`/`$min`/`$max` of non-numeric index fields, and `DOC.FIND` whose projection names only index fields. Measured gain: 5 to 7 times on counts and simple time-bucket groups (L1 §5). EXPLAIN shows `plan: "index"`, `executor: "covered"`.

## 8. SQL front end

### 8.1 Pipeline

```
SQL text --Parse--> AST --Bind(nlq.Schema)--> bound tree --Translate--> Translation --Command(route)--> RESP args
                                                                                 --Row(doc)--> SQLite-shaped rows
```

`sqlfront` is pure Go with no server dependency. nildb-ui will call `Compile`, send `Explain(route)` as the dry run, pick the route from the plan (doc 10 §4), and send `Command(route)`.

### 8.2 Accepted grammar

```
stmt        = select [ ";" ] EOF
select      = "SELECT" [ "DISTINCT" | "ALL" ] result { "," result }
              "FROM" source
              [ "WHERE" expr ]
              [ "GROUP" "BY" expr { "," expr } ]
              [ "HAVING" expr ]
              [ "ORDER" "BY" order { "," order } ]
              [ "LIMIT" expr [ ( "OFFSET" | "," ) expr ] ]
result      = "*" | name "." "*" | expr [ [ "AS" ] alias ]
source      = table [ [ "AS" ] alias ] { join }
join        = [ "INNER" | "LEFT" [ "OUTER" ] ] "JOIN" table [ [ "AS" ] alias ] "ON" expr
order       = expr [ "COLLATE" name ] [ "ASC" | "DESC" ] [ "NULLS" ( "FIRST" | "LAST" ) ]
expr        = or
or          = and { "OR" and }
and         = not { "AND" not }
not         = [ "NOT" ] cmp
cmp         = add [ cmpop add
                  | [ "NOT" ] "IN" "(" expr { "," expr } ")"
                  | [ "NOT" ] "BETWEEN" add "AND" add
                  | [ "NOT" ] ( "LIKE" | "GLOB" ) add [ "ESCAPE" add ]
                  | "IS" [ "NOT" ] ( "NULL" | add )
                  | ( "ISNULL" | "NOTNULL" | "NOT" "NULL" ) ]
cmpop       = "=" | "==" | "<>" | "!=" | "<" | "<=" | ">" | ">="
add         = mul { ( "+" | "-" | "||" ) mul }
mul         = unary { ( "*" | "/" | "%" ) unary }
unary       = [ "-" | "+" ] primary
primary     = literal | column | call | case | cast | "(" expr ")"
column      = [ name "." ] name
call        = fname "(" [ "DISTINCT" ] [ "*" | expr { "," expr } ] ")"
case        = "CASE" [ expr ] ( "WHEN" expr "THEN" expr )+ [ "ELSE" expr ] "END"
cast        = "CAST" "(" expr "AS" type ")"
literal     = integer | real | string | "NULL" | "TRUE" | "FALSE" | "CURRENT_DATE" | "CURRENT_TIME" | "CURRENT_TIMESTAMP"
name        = identifier | "\"" ... "\"" | "[" ... "]" | "`" ... "`" | non-reserved keyword
alias       = name | string
```

Functions: `COUNT`, `SUM`, `TOTAL`, `AVG`, `MIN`, `MAX` (aggregates; one-argument `MIN`/`MAX`), `COALESCE`, `IFNULL`, `NULLIF`, `IIF`, `IF`, `LOWER`, `UPPER`, `strftime`, `date`, `time`, `datetime`, `julianday`, `unixepoch`. The parser accepts any function name and the translator refuses the rest with the text of section 8.14, so a refusal names the function the model wrote.

Refused at parse time with exact texts (section 8.14): `WITH`, a second statement, subqueries (in `FROM`, `IN`, `EXISTS` or as a value), `UNION`, `INTERSECT`, `EXCEPT`, window functions (`OVER`), `NATURAL`, `USING`, `RIGHT` and `FULL` joins, comma joins.

### 8.3 Lexing and quoting

- Identifiers: `[A-Za-z_][A-Za-z0-9_$]*`, `"..."` (doubled `""` escapes), `[...]`, `` `...` `` (doubled escapes), all four kept as written with a `quoted` flag (SQLite accepts all four, L3 F3.2).
- Strings: `'...'` with `''`. A single-quoted string where an alias is expected is the alias (`AS 'my alias'`, L3 F1.10).
- Keywords are matched ignoring ASCII case. Non-reserved keywords (`year`, `month`, `count`, `date`, `time`, `key`, `value`, `first`, `last`, `left`, `replace`, ...) parse as names where a name fits; `SELECT a year, COUNT(*) count` parses as SQLite does (L3 F1.8).
- Numbers: integers to int64 (overflow becomes real), reals, `0x` hex integers.

### 8.4 Name resolution

Scopes: the `FROM` tables (with aliases) form the input scope; the result columns form the output scope. Every comparison of names folds ASCII case, quoted or not (SQLite's `sqlite3StrICmp`, L3 F3.1), through `nlq.Schema.FindTable` and `Table.FindColumn`, which work because the DDL is unique under case folding (section 8.15). A table alias hides the table's name for the rest of the statement (`SELECT t.a FROM t AS o` fails, L3 F2.1, F2.2).

| Clause | Order, first match wins | Notes |
| --- | --- | --- |
| result list | input column | an output alias defined earlier in the list is not visible (`SELECT a+1 AS z, z*2` fails with `no such column: z`, L3 F1.4) |
| `WHERE` | input column; else an output alias is refused | SQLite would substitute the alias (L3 F1.3); §4a refuses it in v1 because `$match` has no computed form and no eval output used one; an aggregate alias reports `misuse of aggregate` |
| `GROUP BY` | integer K (the K-th result expression); input column; output alias (its expression is substituted); expression | the input column wins over an alias of the same name (`SELECT strftime('%Y', created) AS created ... GROUP BY created` groups by the raw column, L8 implication 14) |
| `HAVING` | input column (grouped, or inside an aggregate); output alias, substituted (an aggregate alias becomes a reference to that `$group` output) | |
| `ORDER BY` | integer K; a bare name equal to an output alias (the alias wins); an expression equal to a result expression; input column or expression, in which an input column wins over an alias | L3 F1.1, F1.4; an out-of-range K gives SQLite's error text |
| `LIMIT`, `OFFSET` | constant integer expressions | |

Qualified names `t.c` resolve `t` among the `FROM` aliases (or table names without an alias), then `c` in that table. An unqualified name present in two `FROM` tables is `ambiguous column name: c`. `SELECT *` expands to the table's columns in DDL order; `t.*` to one table's.

### 8.5 The double-quote fallback

A double-quoted token that names no column in scope (case ignored) becomes a string literal and adds warning `dq-literal`: `"2025"` in `strftime('%Y', signup) = "2025"` compares with `'2025'`, which is what SQLite's library default does (L3 F3.3, F3.4) and what recovers XiYan-7B's 3 lost answers (L3 F3.10). A double-quoted token that names a column stays an identifier, so `status = "status"` compares the column with itself, as SQLite does; the warning text says so. `Options.DoubleQuoteFallback = false` turns the fallback off (`no such column` instead).

### 8.6 Expressions, filters and NULL

Every column binds to its document path (`Column.Path`). Literals convert by the column's sampled kind: integers and reals stay numbers, a text literal compared with a date column follows section 8.10, `1`/`0` and `TRUE`/`FALSE` compared with a bool column become booleans, and a 24-hex string compared with an ObjectId column becomes an ObjectId.

`WHERE` becomes a `$match` on source paths before any `$project`, `$unwind` (except child-table filters) or `$group`, so indexes and time pruning apply (L1 §3). The rows below are for columns that are not date-kind; a comparison of a date column with a text literal follows section 8.10, and no translation ever compares a date column with a string literal:

| SQL | Filter | NULL rule |
| --- | --- | --- |
| `c = v` | `{c: v}` | NULL never equals; `{c: null}` is never emitted for `= NULL` (always false in SQL) |
| `c <> v`, `c != v` | `{c: {$nin: [v, null]}}` | `$ne` would match null and missing; SQL `NULL <> v` is not true |
| `c < v`, `c <= v` | `{c: {$lt: v}}` | type bracketing already excludes null for a non-null `v` |
| `c > v`, `c >= v` | `{c: {$gt: v}}` | |
| `c IN (a, b)`, `NOT IN` | `$in`; `$nin` plus null | `NOT IN` with a NULL in the list matches nothing, as in SQL |
| `c BETWEEN a AND b` | `{$gte: a, $lte: b}` | |
| `c IS NULL`, `c IS NOT NULL` | `{c: null}`, `{c: {$ne: null}}` | missing renders NULL in the SQLite copy, and `{c: null}` matches missing |
| `c LIKE 'abc%'` | `{c: {$regex: "^abc.*$", $options: "is"}}` | SQLite's `LIKE` ignores ASCII case, so the regex carries `i` and gets no index bounds (warning `like-no-index`); `_` is `.`, `%` is `.*`, everything else is quoted; `ESCAPE` honoured |
| `c GLOB 'abc*'` | `{c: {$regex: "^abc"}}` | case-sensitive; index bounds apply |
| `NOT p` | pushed down by De Morgan; comparisons flip with the NULL guard (`NOT c > 5` becomes `c <= 5` with `c` present and not null) | |
| any other predicate (column against column, arithmetic, functions) | `$addFields {__w1: <expr>}`, `$match {__w1: true}`, `$unset __w1` | the expression uses the guards below; v1 has no `$expr` in `$match` (doc 10 §1); such queries go to the aggregate route |

Expression translation (result list, `CASE`, computed predicates) uses `$add`, `$subtract`, `$multiply`, `$divide`, `$mod`, `$concat` (`||`), `$toLower`, `$toUpper`, `$ifNull` (`IFNULL`, `COALESCE` folded right), `$cond`, comparisons, `$and`, `$or`, `$not`, with these rules:

- Division and remainder are guarded. SQLite returns NULL for `x / 0` and `x % 0`; NilDB's `$divide` and `$mod` fail the whole command with codes 16608 and 16610 (`internal/query/expr.go` `evalDivide`, `evalMod`). So `a / b` becomes `{$cond: [{$or: [{$eq: [b, 0]}, {$lte: [b, null]}]}, null, <division>]}`, and `a % b` the same with `$mod`; `$cond` evaluates only the branch it takes, and repeating `b` is safe because expressions have no side effects. The integer-division form below sits inside the same guard, and so does a division whose `CAST(... AS REAL)` was dropped. Ratios are common in BIRD-style SQL (`CAST AS REAL/FLOAT` in 18.6% of mini-dev queries, L3 F4.5), so one zero divisor would otherwise turn a SQLite answer into `nildb_error`.

- `x <> v`, `x < v` and `x <= v` add `{$gt: [x, null]}` for each column operand, because `$ne` is true for null and missing and BSON order puts missing and null below every number (L3 F4.10); `x = v`, `x > v` and `x >= v` need no guard.
- Integer division: when both operands are known integers (integer columns, integer literals, `COUNT`, `SUM` of integers), `a / b` becomes `(a − a % b) / b`, which truncates toward zero because NilDB's `$mod` takes the dividend's sign (warning `int-division`, L3 F4.7).
- `CAST(x AS REAL)` or `AS FLOAT` that feeds only a division is dropped; `CAST(n AS REAL)` elsewhere is `$multiply [n, 1.0]`; `CAST(n AS INTEGER)` of a number is `$subtract [n, {$mod: [n, 1]}]`; `CAST(<date function> AS INTEGER)` sets `as: "int"` on the `$strftime`; any other `CAST` is refused.
- `NULLIF(a, b)` is `$cond [$eq [a, b], null, a]`.

### 8.7 CASE and IIF

- Searched `CASE WHEN c1 THEN v1 WHEN c2 THEN v2 [ELSE e] END` becomes `{$cond: [c1', v1, {$cond: [c2', v2, e or null]}]}`, with `else: null` when no `ELSE` is given (SQL-92 and SQLite, §4b, L3 F4.1, F4.2). A NULL condition is not true, which the guarded comparisons give.
- Simple `CASE b WHEN w1 THEN v1 ...` becomes `$eq: [b, w1]` tests against the repeated base; v1 expressions have no side effects, so repeating `b` is safe (L3 implication 8).
- `IIF(c, a, b)` and `IF(c, a, b)` are `$cond`; the two-argument `IIF(c, a)` (SQLite 3.48+) has `else: null`; more than three arguments nest like a searched CASE.
- No `$switch` is emitted; if one ever is, it carries `default: null` (§4b).

### 8.8 Aggregates

| SQL | `$group` accumulator | Final value |
| --- | --- | --- |
| `COUNT(*)` | `{$sum: 1}` | |
| `COUNT(x)` | `{$sum: {$cond: [{$gt: [x, null]}, 1, 0]}}` | |
| `COUNT(DISTINCT x)` | `{$addToSet: {$cond: [{$gt: [x, null]}, x, "$$REMOVE"]}}` | `{$size: ...}` in the final `$project` |
| `SUM(x)` | `{$sum: x}` plus the non-null count | null when the count is 0 (SQL `SUM` of no values is NULL, `$sum` gives 0, L3 F4.11) |
| `TOTAL(x)` | `{$sum: x}` | `$sum` result, as a double |
| `AVG(x)` | `{$avg: x}` | |
| `MIN(x)`, `MAX(x)` | `{$min: x}`, `{$max: x}` | null and missing ignored in both systems |

An aggregate query without `GROUP BY` returns one row over empty input in SQLite (`COUNT` 0, `TOTAL` 0.0, the rest NULL), and `$group` returns nothing (L3 F4.11, [Q26], [Q27]). The translation records that row in `EmptyRow`, and `cmd/nlq-eval` (later nildb-ui) emits it when the reply is empty. `EmptyRow` stays nil when `LIMIT 0`, or an `OFFSET` of 1 or more, makes SQLite return no row either. `HAVING` without `GROUP BY` is refused, because the synthetic row would have to pass it. `SELECT COUNT(*) FROM t [WHERE ...]` alone becomes `DOC.COUNT` (or `NIL.COUNT`), which answers 0 itself.

`DISTINCT` results become a `$group` on the result expressions (null groups included, as SQL `DISTINCT` keeps NULL).

### 8.9 Child-table joins

`nlq.Infer` renders an array of documents as a child table `<table>_<path>` whose `<table>_id` column holds the parent `_id` (L3 F2.7). The binder accepts:

- `FROM orders o JOIN orders_items oi ON o._id = oi.orders_id` (either operand order, any aliases, `INNER JOIN` or `JOIN`): pipeline `$match` on parent predicates plus `{items: {$type: "array"}}`, then `$unwind: "$items"`, then `$match` on child predicates, which bind to `items.<field>`; the `$type` test is needed because `$unwind` passes a non-array through as one element (§4a, L3).
- `LEFT JOIN`: the same with `preserveNullAndEmptyArrays: true`, and child columns of a parent without elements read NULL.
- A child table alone, `FROM orders_items WHERE sku = ...`: the same unwind from the parent collection, with `orders_id` bound to the parent `_id`.

Any other join is refused. The mapping is untested against real models (§4a "likely"); the eval's 6 join questions are its first test.

### 8.10 Dates

A text literal compared with a date column is converted so the comparison means what SQLite computes on the text copy, where dates render as `nlq.DateText` (`YYYY-MM-DDTHH:MM:SSZ`). `DateText` is fixed-width and orders like time, so for a literal `L` the binder finds by binary search the smallest instant `t0` with `DateText(t0) >= L` and the smallest `t1` with `DateText(t1) > L`, and translates `c >= L` to `c >= t0`, `c > L` to `c >= t1`, `c < L` to `c < t0`, `c <= L` to `c < t1`. The other comparisons on the raw column use the same two instants:

- `c = L` becomes `{c: {$gte: t0, $lt: t1}}`. `DateText` drops milliseconds, so `created = '2026-03-01T10:00:00Z'` is true in SQLite for every instant of that second, and the range is that second. When `t0 = t1` the range is empty and the predicate false, as SQLite gives for a date-only literal such as `'2026-03-01'`, which no stored text equals.
- `c <> L` and `c != L` become `{$or: [{c: {$lt: t0}}, {c: {$gte: t1}}]}`; a null or missing `c` matches neither branch, as SQL's `NULL <> L` is not true.
- `c IN (L1, L2)` becomes an `$or` of the `=` ranges; `c NOT IN (...)` becomes `$nor` of those ranges together with `{c: {$ne: null}}`.
- `c BETWEEN a AND b` becomes `{c: {$gte: t0(a), $lt: t1(b)}}`; `NOT BETWEEN` becomes `{$or: [{c: {$lt: t0(a)}}, {c: {$gte: t1(b)}}]}`.
- `c LIKE p` on a date column translates only when `p` is a canonical prefix (row below); any other pattern is refused (8.14), because v1 has no regex expression to run on the date's text.

No translation emits a string literal against a date-kind column; a `{c: "<text>"}` filter on a Date matches 0 rows (L1, doc 11 §2). This reproduces SQLite exactly, including the traps:

| SQL | NilDB | Edge case |
| --- | --- | --- |
| `strftime('%Y', c) = '2025'` | `{c: {$gte: 2025-01-01, $lt: 2026-01-01}}` | only for literals matching `^\d{4}$`; `= 2025` (integer) and `= '25'` are false in SQLite and translate to false (L8 §3.4) |
| `strftime('%Y-%m', c) = '2026-03'`, `c LIKE '2026-03%'`, `substr(c, 1, 7) = '2026-03'` | `[2026-03-01, 2026-04-01)` | LIKE and substr forms only for date columns and canonical literals |
| `strftime('%m', c) = '03'` | computed `$strftime` comparison | `'3'` and `3` are false |
| `date(c) BETWEEN 'a' AND 'b'` | `[a, b + 1 day)` | includes all of day b |
| `c <= '2026-03-31'` | `c < 2026-03-31T00:00:00Z` | SQLite excludes all of 31 March (the stored text extends the literal); warning `date-text-compare` |
| `c >= '2026-03-01 12:00:00'` | `c >= 2026-03-01T00:00:00Z` | a space sorts before `T`, so SQLite compares by day; warning `date-text-compare` |
| `date('now', '-7 days')` | a Date literal folded at bind time from `Options.Now` | keeps the predicate a range |
| `date(c, '+1 month')` | `$strftime` with the modifier | carries: 2026-01-31 gives 2026-03-03 |
| `julianday(a) − julianday(b)` | `{$divide: [{$subtract: [a, b]}, 86400000]}` | |
| `CAST(strftime('%H', c) AS INTEGER)` | `$strftime` with `as: "int"` | |
| `strftime('%w', c)` | `$strftime` | 0 is Sunday; never `$dateToString` `%w` (1-7) |
| `GROUP BY strftime('%Y-%m', c)` | `_id: {$dateTrunc: {date: c, unit: "month"}}`, then `$strftime` in the final `$project` | the key is monotone, so the planner can stream it (7.2) and headers can answer it (5.3); output text equals SQLite's |
| `created = '2026-03-01T10:00:00Z'` | `{created: {$gte: 10:00:00.000, $lt: 10:00:01.000}}` | true for every instant of that second |
| `created = '2026-03-01'` | false | no `DateText` equals a date-only literal |
| `created IN ('2026-03-01T10:00:00Z', '2026-03-02T10:00:00Z')` | `$or` of the two one-second ranges | |
| `'localtime'`, `'utc'` | refused | server-zone dependent |

### 8.11 Output names and commands

- Every `$group` output and computed result is named `_1`, `_2`, ... in result order (`_id` holds the group key fields `k1`, `k2`, ...). A final `$project {_id: 0, _1: ..., _2: ...}` puts the columns in order. SQLite labels (`AVG(o.total)`, `count(*)`) contain dots and repeat across joins, and `$group` refuses a dotted name with code 40235 (L3 F1.22, MongoSQL's `_<n>`, L3 F1.20); the labels live in `Translation.Columns`.
- Labels follow SQLite: the alias when given; a column reference's own name without its qualifier (`o.tier` gives `tier`); otherwise the expression text as written.
- Command choice: `KindCount` for a bare `COUNT(*)`; `KindFind` when every result is a column (or `*`), with no `DISTINCT`, aggregate, computed predicate or join, and `ORDER BY` names only columns (`DOC.FIND ns filter PROJECT p SORT s SKIP n LIMIT n`; a projection that names only columns is an inclusion projection with `_id: 0` unless `_id` is selected); `KindAggregate` otherwise. `Command(RouteAnalytic)` gives `NIL.AGGREGATE ns pipeline` or `NIL.COUNT`; `Command(RouteOLTP)` gives `DOC.AGGREGATE` or `DOC.COUNT`. `Options.DefaultLimit` adds a `$limit` (or `LIMIT`) when the SQL has none.

### 8.12 Result conversion

`Translation.Row(doc)` returns values in `Columns` order: Date as `nlq.DateText`, bool as 1 or 0, ObjectId as 24 hex characters, int32/int64 as int64, double as float64, string as string, arrays and documents as the JSON text `nlq.Cell` stores in the SQLite copy (exported in this round), null and missing as nil. These are the forms `cmd/nlq-eval`'s `canon` compares, so a NilDB row and a SQLite row of the same answer compare equal.

### 8.13 Order of work in `Translate`

1. Choose the collection and unwind for the `FROM` clause (8.9).
2. Sargable date rewrites (8.10), then `WHERE` to `$match` (8.6), split into pre-unwind and post-unwind parts.
3. `GROUP BY` and aggregates to `$group` (8.8), `HAVING` to a `$match` on `_n` outputs.
4. Result expressions to the final `$project`.
5. `ORDER BY` to `$sort` on output fields (or on source paths before `$group` when there is no grouping), adjacent to `LIMIT`/`OFFSET` (`$limit`/`$skip`), so the planner gets top-k.
6. `EmptyRow`, `Columns`, `Warnings`.

### 8.14 Refusal texts

Every refusal is a `*sqlfront.Error` whose `Msg` is exactly one of these (SQLite's own text where SQLite has one):

| Case | Text |
| --- | --- |
| syntax | `syntax error near "<token>"` |
| more input after one statement | `only one SELECT statement is supported` |
| not a SELECT | `only SELECT statements are supported` |
| `WITH` | `WITH clauses are not supported` |
| subquery | `subqueries are not supported` |
| compound select | `UNION, INTERSECT and EXCEPT are not supported` |
| window function | `window functions are not supported` |
| unknown table | `no such table: <name>` |
| unknown column | `no such column: <name>` |
| ambiguous column | `ambiguous column name: <name>` |
| other join | `only a join between a table and its child table on <parent>._id = <child>.<parent>_id is supported` |
| alias in WHERE | `aliases in WHERE are not supported: <alias>` |
| aggregate in WHERE or nested | `misuse of aggregate: <NAME>()` |
| ORDER BY ordinal | `<n><st|nd|rd|th> ORDER BY term out of range - should be between 1 and <m>` |
| GROUP BY ordinal | `<n><st|nd|rd|th> GROUP BY term out of range - should be between 1 and <m>` |
| function | `function <NAME> is not supported` |
| CAST | `CAST to <TYPE> is supported only around numbers and date functions` |
| HAVING alone | `HAVING without GROUP BY is not supported` |
| zone modifiers | `the localtime and utc modifiers are not supported` |
| bad modifier in a folded date | `date modifier not understood: '<mod>'` |
| LIMIT | `LIMIT and OFFSET must be non-negative integer constants` |
| `*` with GROUP BY | `SELECT * cannot be combined with GROUP BY` |
| LIKE on a date column | `LIKE on date column <name> needs a pattern that is a prefix of YYYY-MM-DDTHH:MM:SSZ` |

### 8.15 Case-unique DDL (`internal/nlq`)

`Table.finish` deduplicates column names on `strings.ToLower(name)`: in path order, the first spelling keeps its name and the next becomes `<name>_2`, `<name>_3`, ... after checking that the new name is free under folding too. `Infer` does the same for table names across the schema, child tables included. Today `Name` and `name` render two columns that SQLite rejects as `duplicate column name: name` (L1 §2, L3 F3.14). The DDL stays byte-stable between runs (doc 10 §3).

### 8.16 `cmd/nlq-eval`

| Mode | What it does | Outcomes |
| --- | --- | --- |
| `translate` | for each question: gold SQL through `sqlfront.Compile`, run on NilDB (`NIL.AGGREGATE`, `DOC.FIND`, `DOC.COUNT` or `NIL.COUNT` over go-redis), convert with `Row` (plus `EmptyRow`), compare with the gold SQL's SQLite rows by `sameResult` | `correct`, `wrong_result`, `refused`, `nildb_error`, `gold_error` |
| `run -exec sqlite` (today) | the model's SQL on SQLite | unchanged |
| `run -exec nildb` | the model's SQL through `sqlfront` and NilDB, compared with the gold on SQLite | adds `refused`, `nildb_error`; the result row gains `translation` (command line), `warnings`, `nildb_ms` |

`-sqlite-bin` picks the `sqlite3` binary; the default is `/opt/homebrew/opt/sqlite/bin/sqlite3` when present, else `sqlite3` on `PATH`. A binary older than 3.46.0 is refused for questions tagged `week` (L8 implication 13). A translator mismatch on a gold query is a translator bug and never counts against a model (doc 10 §8).

## 9. Command surface

### 9.1 `DOC.CREATE`

```
DOC.CREATE ns [TIMESERIES TIMEFIELD <field> [METAFIELD <field>]
              [GRANULARITY seconds|minutes|hours | BUCKETSPAN <seconds>]
              [EXPIREAFTERSECONDS <seconds>]]
```

Arity becomes -2. Keywords ignore ASCII case and may come in any order after `TIMESERIES`.

| Option | Rule | Default |
| --- | --- | --- |
| `TIMEFIELD` | required; a top-level name, no `.` or leading `$` | |
| `METAFIELD` | optional; not `_id`, not the time field, a top-level name | none |
| `GRANULARITY` | `seconds`: span 3,600 s; `minutes`: 86,400 s; `hours`: 2,592,000 s (MongoDB's `bucketMaxSpanSeconds`, L5 M4) | `seconds` |
| `BUCKETSPAN` | 60 to 2,592,000 s, dividing 86,400 or a multiple of it; excludes `GRANULARITY` | |
| `EXPIREAFTERSECONDS` | a positive integer | none |

Errors (code 72, InvalidOptions, `ERR <text>`): `TIMEFIELD is required for a time-series collection`; `METAFIELD cannot be _id`; `METAFIELD cannot be the same as TIMEFIELD`; `time-series field names cannot contain '.' or start with '$'`; `GRANULARITY must be seconds, minutes or hours`; `GRANULARITY and BUCKETSPAN cannot both be given`; `BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it`; `EXPIREAFTERSECONDS must be a positive integer`. An option without `TIMESERIES` is `ERR syntax error`; an existing namespace is code 48 `Collection already exists. NS: <ns>` as today. A name ending in `.__ts` is refused with `ERR namespaces ending in .__ts are reserved for TS.* keys`.

### 9.2 `DOC.*` on a time-series collection

| Command | Behaviour |
| --- | --- |
| `DOC.INSERT` | section 4.1; per-document writeErrors with code 2: `'<timeField>' must be present and contain a valid BSON UTC datetime value`, `'<metaField>' cannot be an array`, `measurement is <n> bytes, more than 4194304`; field-name errors as today |
| `DOC.FIND`, `DOC.FINDONE`, `DOC.COUNT`, `DOC.DISTINCT`, `DOC.AGGREGATE` | section 5.6 |
| `DOC.GET` | `ERR DOC.GET is not supported on time-series collection <ns>: measurements have no _id index` |
| `DOC.UPDATE`, `DOC.REPLACE` | `ERR DOC.UPDATE is not supported on time-series collection <ns>` (`DOC.REPLACE` likewise) |
| `DOC.DELETE` | section 4.9; any other filter, or no `MULTI`: `ERR DOC.DELETE on time-series collection <ns> needs MULTI and a filter on <metaField> and <timeField> only` |
| `DOC.CREATEINDEX`, `DOC.DROPINDEX` | `ERR indexes are not supported on time-series collection <ns> in v1` |
| `DOC.INDEXES` | an empty list |
| `DOC.STATS` | `count` (A36), sizes from `ApproxSizes(CFTS, TSCollBounds)`, plus `timeseries: {timeField, metaField, granularity, bucketSpanSeconds, partitionSeconds, expireAfterSeconds, entities, parts, headRows, watermark}`; the last four come from `Collection.Stats` (`Entities`, `Parts`, `HeadRows`, `Watermark` in ms), and `nlq.Sample` reads `watermark` and `bucketSpanSeconds` to sample recent rows (2.3) |
| `DOC.DROP` | section 4.8 |
| `DOC.COLLECTIONS` | leaves out `<db>.__ts` unless the database argument is given and matches |
| anything that writes `<db>.__ts` | `ERR <ns> holds the TS.* keys of database <db>; use TS.* commands, DEL or FLUSHDB` |

### 9.3 `TS.*` commands

Common rules:

- Arguments are parsed by keyword, in any order after the fixed ones, as RedisTimeSeries does; a bare `compressed` or `uncompressed` token anywhere sets the encoding, which the 2022 TSBS loader sends (L13 D2, F1). Keywords and aggregator names ignore ASCII case.
- Errors are `ERR TSDB: <text>`: every error constant in `tscmd/errors.go` is the full string `ERR TSDB: key already exists`, which `internal/resp/writer.go` sends verbatim as `-ERR TSDB: key already exists\r\n`, and `INFO errorstats` counts it under `ERR`. "Starts with `TSDB: `" in L6 F35 describes the message after the `ERR` code. The prefix is likely, not verified (P3): RedisTimeSeries prefixes its texts with the `RTS_ERR` code (L13 F4), and the 2022 fork expects `ERR TSDB: key already exists` (L13 D4). It is on the baseline-step diff list with the RESP2 number text. `WRONGTYPE ...` and `ERR MOVE is not supported for time series keys` keep their own codes. The texts below are the part after `ERR `. The texts L6 F35 verified are used verbatim; texts marked (N) are NilDB wording, to be compared with Redis 8.10.2 in the baseline step.
- RESP2 values are simple strings in the form of decision A31; RESP3 values are doubles; timestamps are integers in both (L6 F18, F34).
- Labels in RESP2 are `[[name, value], ...]`; in RESP3 a map.
- Command flags: writes `write`, reads `readonly`; `TS.MADD`'s key spec is first 1, last −1, step 3; filter commands name no key (L6 F36). RedisTimeSeries also marks its writes `deny-oom`, which `command.Flags` has no bit for (`internal/command/spec.go`, `command_table.go`); NilDB answers `CONFIG GET maxmemory` with 0 and never refuses a write for memory, and its existing writes such as `SET` do not report the flag either, so `TS.*` leaves it out. COMMAND DOCS group `timeseries`, since `1.1.0`.

| Command | Syntax | RESP2 reply | RESP3 reply |
| --- | --- | --- | --- |
| `TS.CREATE` | `key [RETENTION ms] [ENCODING COMPRESSED\|UNCOMPRESSED] [CHUNK_SIZE bytes] [DUPLICATE_POLICY p] [IGNORE maxTimeDiff maxValDiff] [LABELS l v ...]` | `+OK` | `+OK` |
| `TS.ALTER` | `key [RETENTION ms] [CHUNK_SIZE bytes] [DUPLICATE_POLICY p] [IGNORE a b] [LABELS [l v ...]]` | `+OK` | `+OK` |
| `TS.ADD` | `key ts\|* value [RETENTION] [ENCODING] [CHUNK_SIZE] [DUPLICATE_POLICY p] [ON_DUPLICATE p] [IGNORE a b] [LABELS ...]` | `:ts` | `:ts` |
| `TS.MADD` | `key ts value [key ts value ...]` | `*n` of `:ts` or per-slot errors | same |
| `TS.INCRBY`, `TS.DECRBY` | `key value [TIMESTAMP ts\|*] [RETENTION] [ENCODING] [CHUNK_SIZE] [DUPLICATE_POLICY] [IGNORE a b] [LABELS ...]` | `:ts` | `:ts` |
| `TS.DEL` | `key from to` | `:deleted` | same |
| `TS.GET` | `key [LATEST]` | `[:ts, +value]` or `[]` | `[:ts, ,value]` or `[]` |
| `TS.MGET` | `[LATEST] [WITHLABELS \| SELECTED_LABELS l ...] FILTER expr ...` | `[[key, labels, [ts, value]] ...]` | `%n` key → `[labels-map, [ts, value]]` |
| `TS.RANGE`, `TS.REVRANGE` | `key from to [LATEST] [FILTER_BY_TS ts ...] [FILTER_BY_VALUE min max] [COUNT n] [[ALIGN a] AGGREGATION agg[,agg...] bucket [BUCKETTIMESTAMP -\|+\|~] [EMPTY]]` | `[[ts, value] ...]` (`[ts, v1, v2 ...]` with several aggregators) | same with doubles |
| `TS.MRANGE`, `TS.MREVRANGE` | `from to [LATEST] [FILTER_BY_TS ...] [FILTER_BY_VALUE min max] [WITHLABELS \| SELECTED_LABELS l ...] [COUNT n] [[ALIGN a] AGGREGATION ...] FILTER expr ... [GROUPBY label REDUCE r] [EXCLUDEEMPTY]` | `[[key, labels, samples] ...]` | `%n` key → `[labels-map, {aggregators: [...]}, samples]`; with `GROUPBY` `[labels-map, {reducers: [r]}, {sources: [keys]}, samples]` (L6 F23) |
| `TS.INFO` | `key [DEBUG]` | flat name/value array | map |
| `TS.QUERYINDEX` | `expr ...` | array of keys | set |
| `TS.QUERYLABELS` | `LABELS \| VALUES label [FILTER expr ...]` | array | set |
| `TS.CREATERULE` | `src dst AGGREGATION agg bucket [align]` | `+OK` | `+OK` |
| `TS.DELETERULE` | `src dst` | `+OK` | `+OK` |

`TS.INFO` fields in order (L6 F20; the counts come from `Entity.Info()`, 2.3): `totalSamples`, `memoryUsage` (sealed header and body bytes plus the tail's bytes), `firstTimestamp`, `lastTimestamp`, `retentionTime`, `chunkCount` (sealed parts, at least 1 once the series has a sample), `chunkSize` (the attribute), `chunkType` (`compressed` or `uncompressed`, the attribute), `duplicatePolicy` (lowercase name), `labels`, `sourceKey` (nil when none), `rules` (RESP2 `[[dst, bucket, AGG, align] ...]`, RESP3 map `dst → [bucket, AGG, align]`), `ignoreMaxTimeDiff`, `ignoreMaxValDiff`. `DEBUG` adds `keySelfName` and `Chunks`, one entry per part: `startTimestamp`, `endTimestamp`, `samples`, `size`, `bytesPerSample`.

Filter grammar (L6 F21, L13 F6): `l=v`, `l!=v`, `l=` (label absent), `l!=` (label present), `l=(v1,v2)`, `l!=(v1,v2)`, ANDed; at least one `l=v` or `l=(...)` is required; values may be double-quoted to hold spaces.

Errors:

| Case | Text |
| --- | --- |
| `TS.CREATE` on an existing key | `TSDB: key already exists` |
| missing key in `TS.MADD` | `TSDB: the key does not exist` (N), the whole command, nothing written (P5) |
| a `TS.*` command on a key of another type | `TSDB: the key is not a TSDB key` (P4) |
| a Redis command (`GET`, `HGET`, ...) on a time-series key | `WRONGTYPE Operation against a key holding the wrong kind of value`, from `internal/redis` as for any type |
| read of a missing key (`TS.GET`, `TS.RANGE`, `TS.INFO`, `TS.DEL`, `TS.ALTER`, `TS.CREATERULE`) | `TSDB: the key does not exist` (likely) |
| bad timestamp | `TSDB: invalid timestamp` |
| bad value, or an infinity | `TSDB: invalid value` |
| too old for retention | `TSDB: Timestamp is older than retention` |
| duplicate under BLOCK | `TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode` |
| `TS.INCRBY` below the last timestamp | `TSDB: timestamp must be equal to or higher than the maximum existing timestamp` |
| unknown aggregator, including `twa` | `TSDB: Unknown aggregation type` |
| no positive matcher | `TSDB: please provide at least one matcher` |
| `TS.QUERYLABELS` subtype | `TSDB: unknown subtype, must be one of LABELS\|VALUES` |
| rule onto itself | `TSDB: the source key and destination key should be different` |
| destination already fed | `TSDB: the destination key already has a src rule` |
| `TS.DELETERULE` of no rule | `TSDB: compaction rule does not exist` |
| `IGNORE` parse | `TSDB: Couldn't parse IGNORE`, `TSDB: IGNORE arguments cannot be negative` |
| retention value | `TSDB: invalid retention value` (N) |
| chunk size outside 48..1048576 or not a multiple of 8 | `TSDB: invalid chunk size` (N) |
| unknown duplicate policy | `TSDB: Unknown duplicate policy` (N) |
| `ENCODING` in `TS.ALTER` | `TSDB: ENCODING cannot be altered` (N) |
| `FILTER_BY_VALUE` with NaN | `TSDB: FILTER_BY_VALUE bounds cannot be NaN` (N) |
| bad filter expression | `TSDB: failed parsing labels` (N) |
| `EXCLUDEEMPTY` with `GROUPBY` | `TSDB: EXCLUDEEMPTY cannot be used with GROUPBY` (N) |
| a source that is already a destination, or a destination that is a source | `TSDB: the source key already has a src rule` (N), `TSDB: the destination key already has a dst rule` (N) |
| `MOVE` of a time-series key (`internal/redis`) | `ERR MOVE is not supported for time series keys` |

### 9.4 `NIL.TSADMIN`

`Admin | NoMulti`. `NIL.TSADMIN SEAL ns|*` seals every window with head rows, the open ones included, and replies `{windows, entities, chunks, parts, rows, ms}`; `RETAIN ns|*` runs the retention job now (`{partitions, windows, rows, ms}`); `SWEEP ns|*` runs a sweeper round (`{chunks, labels, entities, ms}`); `STATS ns` replies `{epoch, entities, windowsOpen, sealableWindows, headRows, tailBytes, parts, headerBytes, bodyBytes, partitions, watermark}`, one field per member of `tsstore.CollStats` (2.3). `cmd/tsbench` calls `SEAL` after a load, `RETAIN` in W3, and `STATS` in the recovery run, which waits for `sealableWindows` 0.

### 9.5 Configuration knobs

Startup flags are `--name value`; runtime knobs also answer `CONFIG GET/SET nildb.<name>`.

| Name | Default | Runtime | Effect | Engines |
| --- | --- | --- | --- | --- |
| `rate-limiter-mode` | `all-io` (today) | no | `all-io`, `writes-only` or `reads-only`, passed to `NewGenericRateLimiter` | RocksDB |
| `rate-limiter-auto-tune` | `yes` (today) | no | `no` keeps the limiter at `bg-io-mb-per-sec` instead of tuning between 1/20 and the full rate (L12 B7) | RocksDB |
| `manual-wal-flush` | `no` (today) | no | `yes` sets `manual_wal_flush`; the WAL ticker then calls `FlushWAL` every second under `everysec` (sync) and `no` (no sync). A process crash can lose about 1 s of acknowledged writes of every kind. Refused with `--fsync always` and on the Rust engines. | RocksDB |
| `ts-scan-io-low` | `yes` (today's analytical profile) | yes | analytical reads of `ts` at IO_LOW, and body-decoding plans then run on one worker (5.4); `no` reads at normal priority and lets them use the worker pool (L10 M3: 710 ms became 84 ms, 1.55 s at IO_LOW) | RocksDB (no limiter elsewhere) |
| `ts-cache-mb` | 256 | yes | entity cache and tails | all |
| `ts-seal-interval` | 10s | yes | sealer wake-up | all |
| `ts-seal-grace` | 60s | yes | data time past a window's end before it seals | all |
| `ts-seal-idle` | 30s | yes | wall time without writes after which a window seals | all |
| `ts-agg-workers` | 4 | yes | slots of the one store-wide block-executor worker pool that every analytic command shares (5.4) | all |
| `ts-mrange-max-concurrent` | 4 | yes | `TS.MRANGE` slots | all |
| `ts-mrange-queue-wait` | 1s | yes | longest wait for a slot before running anyway | all |
| `ts-retention-interval` | 60s | yes | collection TTL job | all |
| `ts-sweep-interval` | 10m | yes | sweeper round interval | all |
| `ts-duplicate-policy` | `block` | yes | default `DUPLICATE_POLICY` of new `TS.*` keys (Redis `ts-duplicate-policy`) | all |
| `ts-retention-policy` | 0 | yes | default `RETENTION` of new keys | all |
| `ts-chunk-size-bytes` | 4096 | yes | default `CHUNK_SIZE` reported by `TS.INFO` | all |
| `ts-encoding` | `compressed` | yes | default `ENCODING` reported by `TS.INFO` | all |
| `ts-ignore-max-time-diff`, `ts-ignore-max-val-diff` | 0 | yes | default `IGNORE` | all |

The `ts` CF options of decision A29 are fixed, not knobs.

### 9.6 INFO additions

- `INFO timeseries` (new): `ts_collections`, `ts_entities`, `ts_cache_bytes`, `ts_cache_hits`, `ts_cache_misses`, `ts_tail_bytes`, `ts_tail_evictions`, `ts_windows_open`, `ts_head_rows`, `ts_watermark_lag_ms`, `ts_seal_passes`, `ts_seal_rows`, `ts_seal_parts`, `ts_seal_last_ms`, `ts_late_rows`, `ts_retention_partitions`, `ts_sweeper_parts_deleted`, `ts_mrange_waits`, `ts_mrange_unslotted`.
- `INFO analytics` adds `analytics_blocks`, `analytics_chunks_decoded`, `analytics_chunks_from_headers`, `analytics_head_rows`, `analytics_last_mem_peak`.
- `INFO rocksdb` adds `rocksdb_rate_limiter_mode`, `rocksdb_rate_limiter_auto_tune`, `rocksdb_manual_wal_flush`, and per CF the L0 file count from the string property `rocksdb.num-files-at-level0` (its integer form reads 0 through grocksdb, L12 B5), `rocksdb.cf-write-stall-stats` and `rocksdb.is-write-stopped`.
- `INFO server` adds `tzdata_version`.

## 10. Tests and the benchmark

### 10.1 Unit tests per package

| Package | Tests |
| --- | --- |
| `tzdb` | 598 names load; the lowercase map has no collision; `america/new_york` equals `America/New_York`; offsets and refusals (`+05:`, `+99`, `+24:00`); SHA-256 of the embedded zip matches `version.go`; no `os.Open` of a zoneinfo path (a test with `ZONEINFO` pointing at an empty directory still loads zones) |
| `datefn` | the six `$dateTrunc` week and month examples (L8 §2.3); `$dateAdd` clamps and the New York DST example; the `$dateDiff` week table for January to March 2021 and the year example (L8 §2.5); the four-date `%W %U %V %G` table (L8 §3.2); modifier examples (`+1 month` carry, `floor`, `weekday`, `start of`); Kolkata, Santiago, Havana; the DST cases of 6.2 (New York 2-hour bins on even EST hours across 2026-03-08 and 2026-11-01, 23 h and 25 h day bins, `$dateDiff` in hours across both, `BinCache` against `Trunc` in four zones across their transitions); a sweep that compares `Strftime` and `ApplyModifiers` with the local `sqlite3` 3.53.4 over 10,000 random dates and formats when the binary exists |
| `tscodec` | round trips for every codec on random, TSBS-shaped and jittered data; golden bytes for a 3-row part; `Decode` of a field subset; `Appender` against `Builder` on the same rows; header parse of a truncated buffer fails with `ErrCorrupt`; fuzz targets `FuzzDecodeTimes`, `FuzzDecodeInts`, `FuzzDecodeFloats`, `FuzzParseHeader`, `FuzzDecode`, `FuzzParseHeadRow`; `Builder` never emits a part of more than 4,096 rows; benchmarks reporting B/pt and ns/pt on L11 M7's data (1,000 series × 1,440 TSBS samples), narrow (1 field) and wide (10 fields), gated at the first measured result plus 10% (section 10.3) |
| `tsagg` | every aggregator against a brute-force reference, NaN rules, compensated sums (`1e16, 1, 1, −1e16` gives 2, L6 F52), `AddHeader` equals `Add` over the rows, grid starts for negative timestamps and alignments, `EMPTY` values |
| `layout`, `keyenc` | hex goldens for every `ts` key (32-byte chunk keys, 45-byte head keys) and for `AppendTime` and `AppendEscaped`; order of `t8` across the epoch; label key escaping keeps `a\x00` and `a` apart |
| `store` | nine CFs on all four engines; an eight-CF directory opens read-write and gains `ts`, and opens read-only without gaining it, serving `CFTS` as empty; both markers accepted; `ts` CF options read back with `grocksdb.LoadLatestOptions`; `rate-limiter-*` options reach RocksDB; `manual-wal-flush` refused with `always` and on Rust engines |
| `config`, `cmd/nildb` | `Parse` installs an `OffsetClock` under `--enable-debug-commands`; `NIL.DEBUG CLOCK-ADVANCE 1000` replies `+OK` on a server started through `run()` |
| `command`, `server` | hooks run after commit and before unlock, in order, once; also when the command wrote nothing; not after a failed commit, a panic or a discarded `EXEC`; one `TxnState` per `EXEC` |
| `redis` | the key hook fires for `DEL`, `UNLINK`, `RENAME` (both names), `EXPIRE`, `PERSIST`, `SET` over a key, `FLUSHDB` (after `DeleteRanges`), `FLUSHALL`; two registries in one binary keep separate hooks; `TYPE` of a type-6 key; `MOVE` refusal |
| `analytics` | `NIL.KEYSTATS` over a raw type-6 metadata entry counts it under `TSDB-TYPE` |
| `catalog` | option validation; record round trip; marker written in the same batch as the first time-series collection; `EnsureTimeSeries` concurrent |
| `tsstore` | write then read through a view, tail and head paths equal (property test, with the `OffsetClock` advanced by at least 3 s between operations so `cmdseq` values cross the 2^21 µs boundary that a packed sequence would wrap at); seal idempotency: kill a child process between part batches and before the head range delete, reopen, check every acknowledged sample once (the pattern of `TestCrashKeepsAcknowledgedWrites`); late samples re-seal; duplicate policies; IGNORE; markers; retention with a held snapshot still sees deleted parts; TTL partition drop; sweeper of dead keys; RENAME keeps labels and data; `DEL` then re-create gives an empty series; recovery rebuilds tails; read-only open writes nothing and reads the head; a 1 ms constant series seals into at least 879 parts; a late row older than the TTL is not written and `TSPartitionBounds` of its dropped partition stays empty after a seal; 200 retention passes on the LSM leave iterator-open time within 2× of the first; a drop issued between sealer steps 2 and 4 leaves `TSCollBounds` empty; with `ts-cache-mb 1` and 10,000 keys, `AddSample` at an existing unsealed time under `BLOCK` still fails and `Last` is the true last sample; `Clamp` on an analytic view gives the same count twice on one lease while ingest continues; header and key bytes per sample on TSBS-shaped data; pgheap deletes every `ts` range in sub-ranges; all under `make test-engines` |
| `query` | date operators against `datefn`; `$switch`; `$$NOW` equals `Options.Now` in `$group` and `$addFields`; constant zones resolved once; block against row path on random pipelines and data (results equal, doubles within 1e-12); header answers equal decoding; lastpoint rewrite; row cap stops within one part per worker; `MAXMEM` per slot; streaming against hash `$group` as sets; covered against fetch, including documents that lack the projected field; empty input (no part, no head row, or every row hidden by the TTL clamp) gives zero documents for `$group {_id: null}` and `$count` on the block, header and row plans, and `DOC.COUNT` 0; hourly `$dateTrunc` in Asia/Kolkata decodes bodies (`chunksFromHeaders` 0) and equals the row path; EXPLAIN's workers under both `ts-scan-io-low` values; the cost check picks rowscan at 50% and index at 1% on a flushed collection, and keeps the index when sizes are 0 |
| `tscmd` | every command's argument parser (keyword order, bare `compressed`); reply byte goldens in RESP2 and RESP3; every error text of 9.3; the port of go-redis v9.22.0 `timeseries_commands_test.go` (BSD-2) to plain `testing` tables, so `bsm/ginkgo` and `bsm/gomega` never enter `go.mod`, under protocols 2 and 3 against an in-process server; the port of Kvrocks `tests/gocase/unit/type/timeseries/timeseries_test.go` (Apache-2.0); the TSBS fork's command lines of L13 E1 replayed with radix-style parsing of the replies; `FILTER_BY_TS` with 200 timestamps filters on all of them (P7); `TS.DEL` racing `NIL.TSADMIN SEAL *` never brings a deleted sample back; `TS.GET` racing `DEL` never leaves a cached mapping after `DEL` replies; read-your-writes in `MULTI`; `EMPTY` over an empty range and `GROUPBY` with no matching series reply empty |
| `cmddoc` | `DOC.CREATE` options and errors; insert writeErrors; refusals of 9.2; `DOC.DROP` removes the `ts` range |
| `nlq` | case-unique columns and tables; the DDL loads in `sqlite3` when present; sampling a time-series collection sends no `SORT` and keeps rows without `_id` |
| `sqlfront` | parser table over the 60 gold queries, the shapes L3 F6.3 counts, and every refusal; binder tables of L3 F1.4 checked against `sqlite3` (alias in ORDER BY, column in GROUP BY, ordinals, case folding, quoting forms); translation goldens; every date comparison of 8.10, including `=`, `<>`, `IN`, `NOT IN` and `BETWEEN`, against `sqlite3` on the eval data; division and remainder by zero give NULL as in `sqlite3`; no `EmptyRow` with `LIMIT 0` or `OFFSET 1`; the MongoSQL spec cases on aliases, ORDER BY and NULL handling adapted (Apache-2.0, with attribution); the double-quote fallback |
| `cmd/nlq-eval` | `translate` over the 60 questions against an in-process NilDB and `sqlite3`: every gold either matches or sits on a refusal list in `testdata/` with its reason; target at least 58 of 60 |

### 10.2 Integration

`cmd/nildb/ts_integration_test.go` starts the full registry (`redis`, `admin`, `cmddoc`, `analytics`, `tscmd`) with `tsstore` attached and runs, on every engine: a TSBS-shaped load through `TS.MADD` and `DOC.INSERT`, `NIL.TSADMIN SEAL`, the six TSBS queries through `TS.MRANGE`, `NIL.AGGREGATE` and translated SQL, all three compared with a brute-force evaluation over the generated data; a freshness check (a marker sample written right before each query is counted); a restart that replays the head; `nlq.Sample` over the loaded `tsbs.cpu`, whose inferred table has `time`, the ten `tags_*` columns and the ten fields, and over a small collection whose fields are spread across rows.

### 10.3 `cmd/tsbench`

```
tsbench gen       -scale N -start 2016-01-01T00:00:00Z -duration 48h -interval 10s -seed 1 [-out file]
tsbench load      -addr host:port -path ts|doc -scale N -duration D -per-cmd 1|100|1000 -conns 1|10|32 -late 0|0.01|0.10
tsbench query     -addr ... -path ts|doc|sql -q <name>|all -n 100
tsbench retention -addr ... -partitions 8
tsbench htap      -addr ... -rate 100000|500000|1000000 -phase A|B|C|D -seconds 300
tsbench alias     [-questions cmd/nlq-eval/questions.jsonl]
tsbench recovery  -server-bin bin/nildb -server-args "..." -scale N
tsbench all       -addr ... -label <engine> -out bench/results/<date>-<label>.md
```

Data: TSBS cpu-only (MIT, copied from `pkg/data/usecases/devops/cpu.go` and `host.go` with attribution, [B2]): per host the ten tags `hostname`, `region`, `datacenter`, `rack`, `os`, `arch`, `team`, `service`, `service_version`, `service_environment` and ten fields `usage_user` ... `usage_guest_nice`, each a random walk with N(0,1) steps clamped to [0, 100] and written as int64, every 10 s, from a fixed seed (L9 F18). Path `ts` sends what the 2022 fork's loader sends: `TS.CREATE {host_n}_cpu_<field> compressed LABELS <12 pairs>` once per series, then `TS.MADD` lines of ten samples (L13 D1, D2), grouped `per-cmd / 10` lines per command. Path `doc` creates `tsbs.cpu` with `TIMESERIES TIMEFIELD time METAFIELD tags` and sends PR #173's document shape (`{measurement, time, usage_user ..., tags: {...}}`, L13 H4) with `DOC.INSERT`. Lateness holds a fraction back 1 to 60 ticks (L11 method).

| Workload | What runs | Metrics |
| --- | --- | --- |
| W1 ingest | load at scale 100 for 3 days (about 2.6M rows, L13 I8) and scale 4,000 for 2 days (69.1M rows) by path, samples per command, connections and lateness; the run records the server's `fsync`, engine and knobs from `CONFIG GET` | samples/s; client p50/p99/p999 per command; server commit p99 from `INFO commandstats`; write stops and stall micros; max L0 files; bytes per sample in SST (`ROCKS.PROPERTY rocksdb.total-sst-files-size CF ts` / samples) and WAL and compaction bytes (`ROCKS.STATS` with `--rocks-stats`); seal lag |
| W2 queries | single-groupby-1-1-1, cpu-max-all-1, double-groupby-all (12 h, as the generator does, [B3]), high-cpu-1, lastpoint, groupby-orderby-limit, through the fork's `TS.MRANGE`/`TS.MGET` shapes (L13 E1), through `NIL.AGGREGATE` pipelines, and through SQL compiled by `sqlfront` against `tsbs.cpu`; results cross-checked between the three paths where they compute the same thing (L13 E5 lists where the fork differs) | latency p50/p95/p99 over 100 random parameter draws; chunks decoded and chunks answered from headers (`INFO analytics` deltas); `MAXMEM` peak |
| W3 retention | 8 daily partitions under `EXPIREAFTERSECONDS`; advance the clock with `NIL.DEBUG CLOCK-ADVANCE` (`--enable-debug-commands`, which makes `Parse` install an `OffsetClock`); `NIL.TSADMIN RETAIN` while a `TS.MADD` and `DOC.INSERT` load runs on another collection and on the same one | drop time per partition; iterator-open and query time before and after; concurrent `TS.MADD` and `DOC.INSERT` p99 during the drop against before it |
| W4 HTAP Phase T | 40,000 series at 100K, 500K and 1M samples/s for 300 s each: T-A ingest plus the OLTP mix (`GET`, `SET`, `HSET`, `ZADD`, `DOC.GET` by `_id` on an ordinary collection); T-B adds back-to-back `TS.MRANGE`, lastpoint `TS.MGET` and `NIL.AGGREGATE` buckets; T-C adds one `NIL.SNAPSHOT CREATE TTL 600` held for the phase; T-D is T-B with `nildb.analytics-read-bps 0` and `nildb.ts-scan-io-low no` (L12 implication 20) | ingest drop and TS.MADD p99 against T-A; stops; L0; freshness (a marker `TS.ADD` before each query must be counted); admission refusals; pinned bytes (`ts_bytes_since_created`) and SST bytes 10 minutes after the lease ends |
| W5 aliasing | `sqlfront` bind cost per identifier over the 60 gold queries; the `translate` outcome counts; the planner cost constants re-measured on the running engine | ns per identifier; translations; constants |
| recovery | kill -9 the spawned server mid-load at scale 4,000, restart, time to the first `PING` and to `NIL.TSADMIN STATS` showing `sealableWindows` 0 | seconds |

Targets on the M3 Max (§7):

| Target | Value | Basis |
| --- | --- | --- |
| Durable ingest, 1,000 samples per command | RocksDB and LSM 2M samples/s, B+ tree 0.9M, pgheap 0.35M | head-key runs (L11 M2) |
| Wide-row ingest (stretch) | 320K TSBS rows/s | InfluxDB 3 Core, a competitor's run [B5] |
| Stored size | ≤ 1 B per sample on TSBS cpu, counting body, header and key bytes | bodies 0.54 to 0.77 B/pt measured (L9 W1, L11 M7); an hourly single-field header is about 97 B (35 fixed bytes plus a 62-byte double column header), about 0.27 B per sample at 360 samples, so the narrow `TS.*` case is checked against the real layout in W3.1, not assumed |
| single-groupby-1-1-1 | 0.5 ms | QuestDB 0.41 ms, vendor [B4] |
| double-groupby-all | 100 ms of engine work | headers 27 to 77 ms projected (L10 M5) |
| lastpoint | 5 ms | QuestDB 1.70 ms [B4] |
| Retention drop | RocksDB, LSM, B+ tree: 2 ms per partition, iterator opens unchanged. pgheap: about rows × 0.34 µs, spread over sub-range batches, with concurrent `TS.MADD` and `DOC.INSERT` p99 at most 2× during the drop | 0.05 to 1.7 ms for a 3,000-row partition (L11 M1); pgheap deletes row by row under its writer lock (L11 M5), and a daily `tsbs.cpu` partition at 4,000 hosts holds about 200,000 to 300,000 keys |
| Under T-B | ingest drop ≤ 20%, p99 ≤ 2×, no stops, freshness 0 | architecture.md htapbench rule (L12) |

The ingest targets assume a limiter that does not stall; on today's defaults the run records the stalls and repeats with `--rate-limiter-auto-tune no` (A32). The run asserts freshness 0, no `too many analytical queries` or `too many open snapshots` reply to any `TS.*` command, and that every generated sample is counted after the load; those three fail the run. Results go to `bench/results/<date>-<engine>.md` with the machine load average, because other agents loaded the machine during the research runs (doc 11 header).

## 11. Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| Tails and the head disagree, so an OLTP read differs from a snapshot read. | The tail is filled only after commit; a property test compares `View.Series` through tails with a forced head scan on the same snapshot after every random operation. |
| The seal is not idempotent and a crash double-counts rows. | Absorbed gens in every part, the epoch bump under the exclusive collection lock, and a crash test that kills a child at each step of the pass. |
| The exclusive collection lock of a seal pass stalls writers. | It is held for one small commit per pass per collection; the server's latency histogram reports `TS.MADD` p99, and W4 asserts p99 ≤ 2×. |
| Range tombstones pile up on the Rust LSM (O(T²) fragment rebuild per iterator open). | One tombstone per sealed window per collection and exactly one per expired partition, enforced by the dropped-through mark `X`; per-series range deletes are never used; `ScheduleCompact` after each; a W3.1 test runs 200 retention passes. The LSM fixes of L11 implication 5 stay in the engine backlog. |
| pgheap's range delete holds its writer lock for 0.34 µs per row. | Every `ts` range delete on pgheap (sealed windows, partitions, expired head windows, `DOC.DROP`) runs as sub-ranges of at most 4,096 keys, committed one by one; retention holds no exclusive collection lock; tsbench W3 reports writer p99 during a drop. |
| The entity cache serves a stale last sample, and `TS.ADD`'s fast path writes a second row at an existing time under `BLOCK`. | The key hook invalidates before and after the commit; fills install only under unchanged generations and never move a last sample backwards; an entity with unsealed head rows loses only its tail on eviction (4.4); race and eviction tests in W3.1 and W4.2. |
| Rows written seconds apart order at random. | Sequences compare as the pair `(cmdseq, row)`, never packed into one uint64 (3.5); the property test advances the clock by at least 3 s between operations. |
| The auto-tuned limiter stalls ingest above 500K samples/s on defaults. | Documented; knobs added (G3); tsbench reports both settings for Arka's decision. |
| A held lease pins about 7 B per ingested sample. | `ts_bytes_since_created` in `NIL.SNAPSHOT LIST`; TS commands never take counted leases; W4 T-C measures recovery after release. |
| Header sums differ from row sums in the last bits. | Neumaier summation per part and across parts; differential test at 1e-12; documented. |
| keyenc loses numeric types, so a covered plan could change an output's type. | Covered plans refuse numeric outputs (7.3). |
| The cost constants come from one warm RocksDB run. | The check is skipped without size estimates; W5 re-measures per engine and the constants move to the measured values. |
| RedisTimeSeries texts and RESP2 number text drift from Redis 8.10.2. | Verified texts are used verbatim; NilDB wording is marked (N); the `ERR TSDB: ` prefix and the number text are provisional rows of section 1.3; the approved baseline step diffs replies against Redis 8.10.2 [B17]. |
| The TSBS loader dies on one per-slot error. | Loads start from an empty store; the ingest path returns no per-slot error on valid input (A30); a test replays fork lines. |
| An older binary opens a directory with time-series data. | `nildb-layout-2` (A23); RocksDB also refuses to open without listing the `ts` CF. |
| The first read-write open by the new binary creates `ts`, after which an older RocksDB binary cannot open the directory at all, even at `nildb-layout-1`. | Stated in A23 and in HANDOVER (build plan W2.2); a downgrade needs a checkpoint taken before the upgrade. `--readonly` creates nothing, so checkpoints stay readable by both binaries. |
| `--readonly` fails on pre-upgrade checkpoints or on a directory with time-series data. | Read-only opens list the families that exist and serve a missing `ts` as empty; `tsstore.Open` writes nothing and starts nothing on a read-only store (2.3); tests on all four engines. |
| Entity cardinality outgrows `ts-cache-mb`. | CLOCK eviction of tails, then of entities whose windows are all sealed (4.4); `ts_cache_misses` and `ts_tail_evictions` in INFO; cardinality limits (VictoriaMetrics' hourly and daily caps, L9 F5) are a later knob. |
| The child-join mapping to `$unwind` is untested on real models. | The eval's join questions run in `translate` and `run -exec nildb`; refusals are counted, never guessed. |
| SQLite's `LIKE` folding loses prefix index bounds. | Warning `like-no-index`; `GLOB` keeps bounds; the choice is listed for Arka in doc 10's open questions. |
| The embedded zone database ages (Go ships 2026c, macOS 2026e). | `tzdata_version` in INFO; `make tzdb-update`. |
| Licence contamination from behaviour-only sources. | Only §8's permissive sources are copied, each with its licence file, and NOTICE file for Apache-2.0 sources, in the package that copies it, and a "modified by NilDB" header on each copied file; Arka approved the zone zip on 2026-10-21 (G6); RedisTimeSeries and MongoDB sources are read for behaviour only and never quoted in code; every behaviour first read there is a row of section 1.3, provisional until black-box calls settle it. |
| MongoDB parity gaps confuse users (no indexes, no updates on time-series collections). | Every refusal names the collection and the rule (9.2); `docs/compat/commands.md` lists them. |
