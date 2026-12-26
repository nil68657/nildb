# Column and case aliasing, and fast time-series data in NilDB: what to build, in what order, and the evidence

Written 2026-10-20 by Claude Code for Arka's request "I want column/case aliasing and seamless performance for time series data. Do deep research before implementing." It condenses fourteen raw-findings files in `tmp/research-11/` (L1 to L14), whose authors read the code at commit 760405d and the web sources on 2026-10-20 and measured on the dev M3 Max (36 GB, RocksDB 11.8.1, Go 1.27.1); commands and logs are in those files. Labels: verified (read in the primary source or measured today), likely (secondary or derived), unverified (not checked); an unlabelled citation is verified. Other agents loaded the machine during several runs, so trust ratios over absolute numbers.

## 1. Recommendation

"Column/case aliasing" has two readings. In reading A, nildb-ui's SQL front end accepts `AS` names, table aliases, `CASE ... END AS x` and identifiers in any letter case. In reading B, the server also keeps friendly names for stored fields. Build A now, and B only if Arka names a client other than nildb-ui that would send them. On NilDB's 60-question eval, cryptic field names cost Arctic-Text2SQL-R1-7B at most one question, and friendly names in comments won nothing back (55, 54 and 55 of 60; McNemar p = 1.0) [L14]. A 2026 study measured 0.1 to 2.6 points from descriptive renaming [F20]. The model sees names only in the prompt nildb-ui renders, so B gives it nothing A cannot.

Aliasing, in order, all in `internal/nlq` and nildb-ui:

1. Dedup the rendered DDL under ASCII case folding in `internal/nlq/schema.go` `Table.finish`; today fields `Name` and `name` render a table SQLite rejects [L1].
2. Bind names as SQLite does (4a); 52.0% of Spider dev gold queries spell a name in a case the schema does not use [Q21].
3. Translate CASE and IIF to nested `$cond` with `else: null` and null guards (4b).
4. Translate a join with a collection's own child table to `$unwind`.
5. Under reading B only, `DOC.ALIAS`, resolved at compile time (4c). No case folding in the server.

Time series, in order:

1. Date operators: `$dateTrunc`, `$hour` and the other date parts, `$dateAdd`, `$dateDiff`, `$switch`, a SQLite-compatible `$strftime`, embedded zone data (section 6). The SQL translator and every bucket plan need them.
2. On ordinary collections: streaming `$group` over index order, covered index-only scans (a raw key iterator ran 5.3x faster than the fetch path), and an index-against-rowscan cost check (at 50% selectivity the index plan took 206 ms, a rowscan 169 ms) [L1].
3. Fix the auto-tuned rate limiter, which caused write stops in every ingest run above 500K samples/s, and row CFs that stay uncompressed while small [L12, L9]. Both change OLTP behaviour, so Arka decides.
4. One bucket store in a new `ts` CF behind MongoDB-style time-series collections (`DOC.CREATE ns TIMESERIES ...`): keys `| partition | entity | window |`, durable head keys sealed into hour-aligned columnar chunks with separate statistics headers (5b, 5c). Retention becomes one range delete on every engine, and headers are projected to answer TSBS double-groupby-all in 27 to 77 ms of work, against about 50 s on today's rowscan (likely) [L10, L11].
5. A block executor for `NIL.AGGREGATE`, 24 to 48x faster in memory than unpacking chunks to BSON rows [L10].
6. `TS.*` as narrow views on the same store, with Redis 8.10 reply shapes, enough to run the RedisTimeSeries TSBS fork unchanged (5d). go-redis v9.22.0, already pinned, has typed TS methods [T37].
7. Later: rollup rules, gap filling, opt-in buffered ingest.

Arka decides (section 9): reading A or B, the rate limiter, IO_LOW for time-series scans, whether a crash may lose a second of acknowledged samples, and baseline installs.

## 2. Design implications

- Resolve names at compile time. The per-document walkers stay byte-exact; runtime folding costs 17 to 20% per lookup [L1, L4].
- Index records hold real paths, because `docstore/entries.go:80` and the planner match exact strings [L1].
- Turn SQL date literals into BSON Dates. A string literal on a Date field matched 0 rows [L1].
- Name `$group` outputs `_1`, `_2` and map them to SQL labels at the end. `AVG(o.total)` contains a dot, which `$group` rejects with error 40235 [L3, Q9].
- Give time-series keys their own CF; `col`'s `idFilter` deleted a prototype's chunks at compaction [L10].
- Keep compaction filters off `ts`. A retention filter removed 500 of 1,000 chunks from under a held snapshot [L12, R12]. Expire with ordinary deletes plus a read clamp.
- No per-series range deletes on the Rust LSM while `rangedel.rs` `Fragments::build` rebuilds fragments in O(T²) per iterator open: 4.2 ms at 1,000 tombstones, 229 ms at 10,000, and 999 of 1,000 survived compaction [L11].
- pgheap deletes ranges row by row under its writer lock (0.34 µs per row), so batch them [L11].
- Never rewrite a growing chunk on each append. Kvrocks writes about 8.2 KB per 16-byte sample that way [T32].
- Cap chunk bytes per engine: the B+ tree overflows values past about 1 KiB and pgheap TOASTs tuples past 2,032 B [L2].
- Scale ingest with samples per command. One to 32 connections gave flat or falling throughput on every engine [L11].
- Acknowledge a sample only after `DB.Write` returns [L12].
- Run `TS.GET`, `TS.RANGE`, `TS.MGET` and `TS.INFO` as OLTP reads. Queue `TS.MRANGE` for at most about 1 s and never reply "too many analytical queries"; go-redis retries timed-out reads 3 times [L12, T38].
- Charge the row cap per block and MAXMEM per group slot; make the `Accountant` atomic before workers share it [L10].
- Keep TS labels and keys byte-exact, as RedisTimeSeries does [T29].
- Drop merge-append: no faster, RocksDB-only, and it turns off parallel memtable inserts [L11, R8].

## 3. NilDB today

Name resolution [L1, L3]:

- `internal/doc/bsonutil.go` `lookupField` compares names byte for byte (line 141), as does its copy in `internal/query/bsonw.go`.
- Names become paths once, in `doc.Compile`, `ParseSort` (whose `SortKey` allocates a map per document), `CompileProjection`, `compileExpr`, the `$project` tree and `distinct.go`. The planner matches index keys by string equality (`planner.go:523`).
- The catalog record holds only `coll_id` and `created_ms`; `DOC.CREATE` takes no options and refuses `EXPIREAFTERSECONDS` (`cmddoc/ddl.go`).
- `DOC.FIND` cannot rename, a pipeline rename blocks `$match` pushdown (`pipeline.go:168-176`), and CASE maps only to `$cond`.
- `internal/nlq/schema.go` keeps letter case and dedups names case-sensitively (lines 282-288).

Dates and aggregation [L1, L8]:

- Only `$year`, `$month` and `$dayOfMonth` exist (`expr.go:197`). `timezone()` locks a global mutex per call, and its offset regex turns `+99` into 99 hours.
- The planner takes any bounding index without costing it, wants order only when `$sort` follows `$match` (`pipeline.go:91-93`), and fetches every document; no covered plan exists.
- `$group` blocks until its input ends and never spills; past MAXMEM (100 MiB for `NIL.AGGREGATE`) it fails. The cap is 50M rows per command.

Storage [L2, L9, L12]:

- No time-series storage exists; ZADD writes three keys per point (`zset.go` `zaddApply`).
- Eight fixed CFs; `col` has ZSTD but no data. Merge exists only as `nildb.i64add`; each command commits once under stripe locks (`server/exec.go:95-127`). The Rust engines allow one writer at a time, and the LSM has no compression.
- `store/options.go`: an auto-tuned 200 MiB/s all-IO rate limiter that also charges analytical reads at IO_LOW, two memtables per CF, `manual_wal_flush` off, and per-level compression that leaves a base level of L6 uncompressed [R16].

| Measurement | Result | Source |
| --- | --- | --- |
| Half-year `$match` + `$group` by month | rowscan 169 ms; `ts` index 201-206 ms | L1 |
| 1 day + hourly `$group` | index 1.3 ms, rowscan 74 ms | L1 |
| Count of 100,822 index entries | fetch path 148 ms; raw key iterator 27.9 ms | L1 |
| `$group` memory | 218 B charged, 225 B real per group; 100 MiB holds about 481k groups | L1 |
| One point per ZADD, pipelined | RocksDB 66k pts/s, LSM 81k, B+ tree 6.9k, pgheap 40k | L2 |
| 1,000 points per ZADD, RocksDB | 904k pts/s | L2 |
| `DOC.INSERT` of TSBS rows | 52k rows/s (0.52M pts/s), 48.95 B/pt | L9 |
| `NIL.AGGREGATE` rowscan, TSBS docs | 2,915 ns/row | L10 |

## 4. Aliasing

### 4a. SQL aliases and identifiers

| Rule | SQLite 3.45-3.54 | PostgreSQL 18.6 | MySQL 8.4 | DuckDB 1.5.6 | Standard |
| --- | --- | --- | --- | --- | --- |
| Alias in WHERE | if no input column has the name [Q2] | no [Q3] | no [Q4] | yes [Q5] | no |
| Alias in GROUP BY | input column wins | input column wins | FROM wins | column wins | SQL-92: columns only [Q8] |
| Alias in HAVING | column wins | no | FROM wins | yes | no |
| Alias in ORDER BY | alias wins; column wins inside an expression | alias wins, alone only | alias wins | alias wins | SQL-92: name or ordinal |
| Lateral alias `v AS x, x+1` | no | no | not read | yes | no |
| Unquoted case | ASCII-insensitive | folds to lower [Q16] | insensitive for columns and aliases [Q11] | insensitive [Q17] | folds to upper |
| Quoted case | insensitive [Q13] | exact | not read | insensitive | exact |
| Identifier quotes | `"x"`, `[x]`, `` `x` `` [Q14] | `"x"` | `` `x` ``; `"x"` is a string [Q18] | `"x"` | `"x"` |

SQLite also accepts ordinals [Q1], and its table aliases hide the table name, as PostgreSQL's do [Q10]. Its library default reads an unmatched double-quoted token as a string [Q15]. In 660 eval outputs the models always copied the schema's case; XiYan-7B's three double-quoted literals cost it 3 of 60 [L3]. BIRD mini-dev gold SQL uses table aliases in 83.0% of queries and backticks in 8.6% [Q20]; 20.6% of Spider dev queries double-quote a string [Q19].

The NilDB binder should:

- Fold ASCII case for every identifier, quoted or not, through a lowercased `Column.Name` to `Column.Path` map (32 ns per identifier [L4]).
- Accept SQLite's quote forms, aliases without `AS` (`orders o`), single-quoted aliases and keyword aliases such as `year` and `count`.
- Resolve ORDER BY as ordinal, output alias, select expression, then input column; GROUP BY as ordinal, input column, then alias; HAVING as input column, then alias. Substitute the alias's expression, as SQLite and DuckDB do [Q2, Q5].
- Refuse lateral aliases, and in v1 aliases in WHERE, which `$match` cannot express; no eval output used one.
- Read a double-quoted token as an identifier when it matches a rendered column, otherwise as a string, and log it in the EXPLAIN dry run. That recovers XiYan's three answers and changes no other model's.
- Bind `orders o JOIN orders_items oi ON o._id = oi.orders_id` to `$unwind` after a `$match` that the path is an array, because `$unwind` passes a non-array through as one element [L3]. This mapping is untested (likely).

`10-text-to-query.md` lines 14 and 123 still describe quoted dotted columns such as `"address.city"`; the code renders `address_city` [L1].

### 4b. CASE and its translation

In SQL-92 and SQLite a CASE without ELSE returns NULL, and a NULL condition counts as not true [Q22]. SQLite's two-argument `iif()` arrived in 3.48.0 [Q23]. MongoDB's `$switch` errors when no branch matches and `default` is missing [Q25]. BIRD mini-dev gold SQL has CASE in 12.4% of queries and `CAST AS REAL/FLOAT` in 18.6%; Spider dev has neither [Q20]. Rules [L3]:

- CASE and IIF become nested `$cond` with `else: null`; simple CASE becomes `$eq` against a repeated base. A future `$switch` always gets `default: null`.
- `$ne` is true for null and missing, while SQL's `NULL <> 'a'` is unknown, so add a present-and-not-null test. `COUNT(expr)` becomes `$sum` of a `$cond` that tests for null.
- Over zero rows SQLite returns one row (`SUM` NULL, `COUNT(*)` 0) [Q27], and `$group` returns nothing [Q26]. The translator adds the row.
- SQLite divides integers as integers. Emulate it with `(a - a % b) / b`, and drop `CAST(x AS REAL)` that feeds only a division.

### 4c. Field aliases and case-insensitive names in the database

| Precedent | Aliases live in | Resolved | Writes via alias | Field-name case | Licence |
| --- | --- | --- | --- | --- | --- |
| RediSearch `FT.CREATE ... AS` | index spec [F1] | at index build | n/a | sensitive | RSALv2/SSPLv1/AGPLv3 |
| Elasticsearch `alias` type | mapping; one concrete target, no chains [F4] | mapping build, one hash lookup [F5] | rejected | exact; folding declined [F6] | AGPLv3/SSPLv1/ELv2 |
| MongoDB | none; `$project` renames in views | `$match` pushed through simple renames [F8] | views read-only | byte compare [F7] | SSPL |
| Spark, Pinot, DuckDB | SQL binder | bind time | n/a | fold; Spark errors on ambiguity [F14], Pinot overwrites [F15], DuckDB picks at random [Q17] | Apache-2.0, MIT |
| Couchbase `` `name`i `` | query syntax | exact, then lowercase scan [F11] | n/a | opt-in, ties nondeterministic | includes BSL 1.1 |

A compile-time alias lookup costs 6.3 to 6.8 ns per path per query and nothing per document. Runtime folding costs 1.2x per lookup in one pass and 2.2x in Couchbase's two passes, and is ambiguous when a document holds both `Name` and `name` [L4].

Design if Arka picks reading B [L1, L4, L14]:

- `DOC.ALIAS ADD|DROP|LIST ns ...` under the catalog DDL lock, stored as an `aliases` sub-document in the collection record and held in `catalog.Collection` behind an `atomic.Pointer`.
- An alias has no dot or leading `$`, is not `_id` or another alias, and targets one concrete path. ADD refuses if any stored field has the alias's name, and writes with such a top-level key fail, so aliases never shadow fields.
- One resolver runs before `splitPath` in `doc.Compile`, `ParseSort`, `CompileProjection`, `compileExpr`, `parseGroup`, `Count` and `Distinct`. `DOC.CREATEINDEX` stores the real path. Update paths refuse aliases in v1, as Elasticsearch does.
- Cursors finish on the definition they compiled; EXPLAIN adds an `aliases` map. A catalog feature marker, checked at open like Redis metadata's `LayoutVersion`, keeps an older binary from answering alias queries with no rows.
- Aliases may name `timeField` or `metaField` paths in reads; time-series options store real paths.

Do not fold field-name case in the server; MongoDB, Couchbase, PostgreSQL `jsonb` and SQLite JSON all keep it [L4]. If the model ever gets friendly names, render them as the column name with `stored as <path>` in the comment, which scored the 55/60 baseline; the reverse scored 54 [L14].

## 5. Time series

### 5a. Precedents

| System | Model | Layout | Compression | Bytes per point | Retention | Licence |
| --- | --- | --- | --- | --- | --- | --- |
| MongoDB 9.0 | wide docs, `timeField` and `metaField` | buckets per meta value; up to 1,000 docs or 125 KiB [T4] | BSONColumn per field: delta-of-delta, Simple-8b, run-length [T6]; zstd | 4x below a plain collection, one dataset (likely) [T13] | whole buckets, checked every 60 s [T12] | SSPL |
| Elasticsearch 9.5 TSDS | dimensions plus metrics | sorted by `_tsid`, time; time-bound indices [T14] | delta-of-delta, GCD, XOR; ALP gauges [T17] | 0.9 at 20 metrics per doc, 20 at 1 (likely) [T16] | time-bound indices, downsampling [T18] | AGPLv3/SSPLv1/ELv2 |
| RedisTimeSeries, Redis 8.10.2 | narrow key plus labels | in-memory 4,096-byte chunks [T21] | Gorilla variant | 1.37 in the Gorilla paper [T39] | relative to newest sample; reads clamped [T24] | RSALv2/SSPLv1/AGPLv3 |
| Kvrocks 2.16 | RedisTimeSeries commands | chunk sub-keys by first timestamp on RocksDB [T31] | none [T32] | 16 plus 8 per chunk | compaction filter [T33] | Apache-2.0 |
| Prometheus 3.14 | narrow, name plus labels | 120-sample head chunks; 2 h blocks [T40] | XOR; XOR2 experimental [T42] | 1-2 [T41] | whole blocks, 15 d | Apache-2.0 |
| VictoriaMetrics | narrow | monthly partitions, blocks up to 8K rows | decimal mantissa, nearest-delta, zstd [T51] | 0.4-1.75, operator-reported [T53] | whole partitions [T52] | Apache-2.0 |
| TimescaleDB 2.30.2 | wide rows | 7-day chunks, 1,000-row batches [T50] | delta-delta, Simple-8b, Gorilla [T49] | not read | `drop_chunks` | `tsl/` Timescale License |
| InfluxDB 3 Core 3.12 | wide: table, tags, fields [T55] | 1 s WAL flush; Parquet every 10 min [T54] | Parquet | not read | not read | not read |
| IoTDB 2.0 | narrow tree and wide table [T59] | TsFile pages with statistics [T57] | TS_2DIFF, Gorilla, RLE, LZ4 | not read | per time partition (likely) [T58] | Apache-2.0 |

MongoDB and Elasticsearch rows come from L5. Every system that serves both SQL and narrow series keeps wide rows canonical and derives a series as (table, tags, field): GreptimeDB [T63], IoTDB, InfluxDB 3 and TDengine [L9].

### 5b. Layout options and measured trade-offs

One key per point costs about 22 to 24 B per sample in a RocksDB block before compression [R7, L7]. Measured with 1,000 series of 1,000 points [L2, L11]:

| Engine | Key per point: ingest, scan, B/pt | Gorilla chunks, in-memory builder: ingest, scan, B/pt | Durable time-ordered head keys: in order, 10% late |
| --- | --- | --- | --- |
| RocksDB | 1.24M, 3.71M, 4.50 | 29.9M, 24.6M, 3.40 | 2.31M, 1.49M |
| Rust LSM | 1.96M, 2.85M, 23.8 | 31.0M, 30.7M, 6.64 | 2.03M, 1.45M |
| B+ tree | 0.07M, 3.47M, 136 | 15.4M, 31.5M, not read | 0.98M, 0.50M |
| pgheap | 0.34M, 1.22M, 120 | 22.0M, 28.1M, 24.4 | 0.40M, 0.35M |

Key order [L11]:

- Partition-major `| partition | series | window |` drops an expired hour with one range delete (0.05 to 1.7 ms) on every engine. Series-major needs one per series, which on the LSM raised a one-series query from 12 µs to 4.2 ms.
- One-series reads differ by at most 1.4x across orders; partition-major wins cross-series windows on RocksDB and pgheap. MongoDB-style keys won lastpoint by 1.5x, which a last-sample cache matches.

Write paths [L11, L12]:

- Read-modify-write appends ran at 0.35M samples/s and left 128 versions per key in the LSM's L0 until compaction.
- Head keys ordered by time, `| head | window | ts | series |`, sealed by one store-wide sealer with one range delete per window, were the fastest durable path everywhere. Series-ordered head keys capped the B+ tree at 0.16M; a range delete per chunk left 11,000 LSM tombstones per 1.44M samples.
- A buffered head in Go memory reached 7.7 to 8.7M samples/s, but acknowledges samples no reader can see yet. WAL-off added only 8 to 11%.

Wide against narrow [L9]: a 10-field TSBS row as one wide bucket used 0.67 B/pt against 0.77 for ten narrow chunks on RocksDB. One-series reads from wide buckets ran 0.68 to 0.89x as fast; full scans were equal or faster.

Recommended layout:

- Chunk key `| partition | entity version | window start |`, times big-endian with the sign flipped. Retention should span 20 to 30 partitions, as Cassandra's TWCS advises [T60].
- Entity = (collection id, canonical meta bytes with object fields sorted, as MongoDB does [T3]), stored once in an entity record with version, attributes and last sample.
- Windows cut at the hour by default: 5.9% more chunks, and hourly aggregates decoded none of them, where unaligned chunks needed 1,100 of 3,400 decoded [L10].
- Columnar values with per-column offsets; a header (count, time range, per-field min, max, sum, first, last, NaN count, encoding byte) stored apart from the bodies.
- An entity cache in front of `TS.ADD` and time-series `DOC.INSERT`: 8.7 to 14.7 ns per hit, while a miss costs a hash plus a 0.76 µs Get [L9].
- Three or four smaller `ts` memtables; sealing and WAL-off runs stopped on the two-memtable limit [L12].

### 5c. Compression

Gorilla averaged 1.37 B/pt on Facebook data [T39]. Over ALP's 30 datasets, bits per value were Gorilla 42.2, Chimp128 28.7, ALP 21.7 and Zstd 20.6, and ALP decoded about 55x faster than Gorilla [T46]; Elf reports 12.4% over Chimp128 [T45]. Gorilla's figure becomes about 5.3 B/value on ALP's data (likely) [L7], so quote only NilDB measurements.

Measured [L2, L11]: on TSBS cpu values, which are integers [B2], delta-zigzag-simple8b took 0.544 B/pt and decoded in 6.9 ns, against Gorilla's 0.964 B/pt and 15.5 ns. With timestamp jitter, Gorilla's delta-of-delta timestamps won. A 0.01-rounded float walk took 6.42 B/pt, 3.40 after ZSTD. Gorilla decode was about 80% of block-path CPU [L10].

Pick per column with an encoding byte: delta-of-delta timestamps, simple8b (jwilder/encoding, MIT [T47]) for integral columns, Prometheus XOR [T36] otherwise, ALP (MIT [T71]) if float decode becomes the limit. Encode in Go so all four engines store the same bytes.

### 5d. Command surface

`TS.*` alone serves Redis clients but not SQL. Time-series collections alone serve document users, who change only the create call, but not Redis clients. Build both over one store. A TS key becomes an entity in a hidden `<db>.__ts` collection, identified by its key name, with labels as mutable attributes, since `TS.ALTER LABELS` changes them and nothing makes label sets unique [T22, L9].

Phase 1: Kvrocks' 16 commands [T30] plus `TS.DELETERULE` and `TS.QUERYLABELS`, all aggregators except `twa`, `ALIGN`, `BUCKETTIMESTAMP`, `EMPTY`, `IGNORE` and comma-separated aggregators [L6]. Phase 2: `TS.NRANGE`, `TS.READ BLOCK`, `twa`. Details that real clients depend on [L6, L13]:

- Parse arguments by keyword, as RedisTimeSeries does, and accept the bare `compressed` token the 2022 TSBS loader sends [B9, B13].
- `TS.GET` replies a flat `[ts, value]`; RESP2 values are simple strings; RESP3 uses maps, and Sets for QUERYINDEX and QUERYLABELS [T26].
- `TS.MADD` replies one slot per triple with per-slot errors and no auto-create [T23]. One error element aborts the TSBS loader [B10], so loads start from an empty store.
- Cap `FILTER_BY_TS` at 128 timestamps as Redis does [B23]. Errors start with `TSDB: `. Retention is relative to the series' newest sample [T21].

### 5e. Query side

- Pruning: MongoDB turns event predicates into loose predicates on bucket min and max, plus tight time predicates that skip per-row filtering [T8], and opens a new bucket when a field changes BSON type (SERVER-60565) [T9].
- Header answers: MongoDB answers `$min`, `$max` and `$count` by meta, or by `$dateTrunc` on fixed buckets, from control fields when no measurement filter exists [T5]. Headers with sums also answer `$sum` and `$avg`; hour-aligned headers ran Q10 (hourly `$avg` of 10 fields) over 17.28M rows in 17.8 ms on one goroutine [L10].
- Blocks: MongoDB 8.0 runs eligible pipeline prefixes in SBE block stages [T65], DuckDB in 2,048-value vectors [T66], and DataFusion updates all groups of a batch per call [T67]. NilDB's prototype ran Q10 at 78.7 ns/row on Gorilla blocks against 1,934 ns/row unpacked to BSON. Over stored chunks with IO_LOW it took about 1.55 s at 1 to 12 goroutines; without IO_LOW, 710 ms fell to 84 ms [L10].
- Streaming `$group` needs a key monotone in scan order, so reject `$hour` alone or `{sensor, hour}` over a time-only index [L1].
- Downsampling keeps min, max, sum and count per interval in Elasticsearch [T18], and RedisTimeSeries rules re-aggregate a touched bucket on late writes [T28]; NilDB headers already are window rollups. Gap filling follows `TS.RANGE ... EMPTY` [T25] and MongoDB's `$densify` (at most 500,000 generated documents) and `$fill` [D9].
- Grids differ: TS.RANGE aligns to the Unix epoch, so 7-day buckets start on Thursdays, while `$dateTrunc` counts from Saturday 2000-01-01 [T25, D1, L8]. Keep each command on its documented grid.

### 5f. Retention and late samples

RedisTimeSeries rejects writes older than `max_ts - retention` and clamps reads [T24]. MongoDB keeps a bucket until all of it expires [T12]. Prometheus accepts late samples only inside `out_of_order_time_window` (default 0), in separate 32-sample chunks [T43]. Rewriting sealed chunks inline cost NilDB 40 to 67% of ingest at 10% late; sending late samples to their window's head range kept RocksDB at 1.49M samples/s [L11].

- Clamp reads to `max(from, last_ts - retention)` with `last_ts` from the same snapshot.
- Delete physically with ordinary writes: one range delete per expired partition for collection TTL, chunk point deletes from a sweeper for per-series `RETENTION`. Both respect snapshots on all engines [L12].
- A `TS.ALTER` that raises retention keeps a floor, so expired samples stay gone.
- `TS.*` gets RedisTimeSeries' `DUPLICATE_POLICY` (default BLOCK); collections keep duplicates, as MongoDB does.
- A held lease pins about 7 B per sample written (lower bound) [L12]. Report pinned bytes in `NIL.SNAPSHOT LIST`.

## 6. Time functions a text-to-SQL model writes

| SQLite | NilDB | Edge cases |
| --- | --- | --- |
| `strftime('%Y', c) = '2025'` | range `[2025-01-01, 2026-01-01)` | `= 2025` is false in SQLite; `strftime('%m', c) = '3'` is false [L8] |
| `strftime('%Y-%m', c)` grouped | `$dateTrunc` month | `AS created ... GROUP BY created` groups by the raw column [L8] |
| `%H` | `$hour` | SQLite `%H` can print 24 [D11] |
| `%w` | `$dayOfWeek` minus 1 | SQLite 0-6 from Sunday; MongoDB 1-7 [D6] |
| `%u`, `%j` | `$isoDayOfWeek`, `$dayOfYear` | |
| `%W`, `%U` | `$strftime` | `$week` equals `%U` [D6] |
| `%V`, `%G` | `$isoWeek`, `$isoWeekYear` | NULL before SQLite 3.46.0; the eval runs 3.45.3 [D12] |
| `date(c) BETWEEN 'a' AND 'b'` | `[a, b + 1 day)` | includes all of day b |
| `c <= '2026-03-31'` on ISO text | choose and lint | SQLite excludes all of 31 March [L8] |
| `date('now', '-7 days')` | fold to a Date at bind time | `localtime` follows the server's zone |
| `date(c, '+1 month')` | Go `AddDate`, which carries | 2026-01-31 gives 2026-03-03; `$dateAdd` clamps to 02-28 [D4] |
| `julianday(a) - julianday(b)` | ms difference / 86,400,000 | `$dateDiff` counts boundaries crossed [D5] |

- `$dateTrunc`: units year to second. Day and larger count local calendar bins from 2000-01-01 (week from the first `startOfWeek`, default Sunday). Sub-day units count fixed milliseconds from 2000-01-01 local midnight, so New York 2-hour bins sit on even EST hours all year (verified in MongoDB source, read for behaviour only) [D2]. The six documented examples become tests [D1].
- `$strftime` copies SQLite's public-domain `date.c` table [D13]; `$dateToString` keeps MongoDB's.
- Go: `Truncate(time.Hour)` in Asia/Kolkata lands on :30, so build boundaries with `time.Date` [D17], and handle skipped midnights (Santiago 2026-09-06, Havana 2026-03-08) with `ZoneBounds()`. Embed one zone database with a lowercase name map (598 zones in tzdata 2026c, no collisions) [D18], which matches names case-insensitively like MongoDB's timelib [D3] on every host. Accept only `±hh:mm`, `±hhmm` and `±hh` offsets. A UTC bucket costs 1.3 ns, a New York day start about 40 ns [L8].
- Pin `cmd/nlq-eval` to SQLite 3.46 or later before adding week questions.

## 7. Benchmark plan

- **W1 ingest.** TSBS cpu-only (10 integer fields, 10 tags) [B2], at scale 100 (about 1.4 GB of data, likely) and 4,000 hosts over 2 days (69.1M rows) [L13], loaded through the RedisTimeSeries fork pinned at `redistimeseries-v1.4` 69be47c9 [B7, B8], through TSBS PR #173 documents for `DOC.INSERT` and MongoDB [B15], and directly into the store. Vary samples per command (1, 100, 1,000), connections (1, 10, 32), fsync, lateness (0, 1, 10%) and engine.
- **W2 queries.** single-groupby-1-1-1, cpu-max-all-1, double-groupby-all (12 h in the generator, though the README says 24 h [B3]), high-cpu-1, lastpoint and groupby-orderby-limit, via `TS.MRANGE`, `NIL.AGGREGATE` and SQL. Some fork queries compute something other than TSBS (likely), so compare those only with Redis [L13].
- **W3 retention.** Drop 1 of 8 partitions, then time iterator opens.
- **W4 HTAP Phase T** [L12]. 40,000 series at 100K, 500K and 1M samples/s for 300 s: T-A with the OLTP mix, T-B adding back-to-back `TS.MRANGE`, lastpoint and `NIL.AGGREGATE`, T-C a 600 s snapshot, T-D without throttling.
- **W5 aliasing.** Binder cost per identifier; the nlq eval after the DDL dedup.

Record throughput, commit p99, write stops, L0 files, bytes per sample (SST, WAL, compaction), query latency, chunks decoded against chunks answered from headers, MAXMEM peak, pinned bytes, and freshness through a marker `TS.ADD` every query must count.

| Target on the M3 Max | Value | Basis |
| --- | --- | --- |
| Durable ingest, 1,000 samples per command | RocksDB and LSM 2M samples/s, B+ tree 0.9M, pgheap 0.35M | head-key runs measured [L11] |
| Wide-row ingest (stretch) | 320K TSBS rows/s | InfluxDB 3 Core 319K on 32 cores, a competitor's run [B5]; unmeasured here |
| Stored size | 1 B/sample or less on TSBS cpu | 0.54 to 0.77 measured [L9, L11] |
| single-groupby-1-1-1 | 0.5 ms | QuestDB 0.41 ms, vendor [B4] |
| double-groupby-all | 100 ms of engine work | headers 27-77 ms projected; the byte bucket adds 100-150 ms [L10] |
| lastpoint | 5 ms | QuestDB 1.70 ms [B4]; 4,000 MultiGets is about 2.8 ms (likely) |
| Retention drop | 2 ms, opens unchanged | 0.05 to 1.7 ms measured [L11] |
| Under T-B | ingest drop 20% at most, p99 2x at most, no stops, freshness 0 | htapbench rule in `architecture.md` [L12] |

Run baselines on fresh servers on spare ports, never on the existing Docker containers, because the TSBS Mongo loader drops database `benchmark` [B24]. Use Homebrew Redis 8.10.2 with `redistimeseries.so` [B17], which shares NilDB's native network path, and a throwaway `mongo:9.0.4`. Repeat headline ratios on an idle machine and on Linux; why throughput fell with more connections is unprofiled (unverified) [L11].

## 8. Licensing

Copy with attribution: Prometheus `chunkenc` and `head.go` (Apache-2.0; XOR derives from BSD-2 go-tsz) [T36]; VictoriaMetrics `lib/encoding` [T51]; Kvrocks' TS layout and Go tests [T31, T34]; jwilder/encoding and keisku/gorilla (MIT); ALP, DuckDB and timelib (MIT) [T71, F16, D3]; SQLite `date.c` (public domain); PostgreSQL `date_bin`; TimescaleDB `src/time_bucket.c` (Apache-2.0); valkey-search (BSD-3) and valkey-timeseries (Apache-2.0) [T35]; MongoSQL spec tests [Q9]; go-redis tests (BSD-2) [B19]; TSBS and its fork (MIT) [B1].

Behaviour only: RedisTimeSeries, RediSearch and the other Redis 8 modules (RSALv2/SSPLv1/AGPLv3) [T19]; the MongoDB server (SSPL) [T1]; Elasticsearch; TimescaleDB `tsl/`, including gapfill; TDengine and CnosDB (AGPL-3.0); couchbase/query; ScyllaDB [F17]; Elf (no licence) [T45]. Reading such source for behaviour copies nothing, but keep it out of commits. InfluxDB 3's licence was not checked.

## 9. Open questions

For Arka:

1. Reading A (the natural-language query feature accepts AS names, table aliases, CASE and any letter case, all in nildb-ui) or B (the server also keeps friendly field names)? If B, which client sends them?
2. Which rate-limiter change: a fixed rate, a higher rate, or writes-only mode? Limiter-on runs ranged from 0.63M to 2.25M samples/s for one load [L12].
3. Keep IO_LOW for time-series scans? With it, scanning TSBS chunk bodies takes about 6 s [L10].
4. May a crash lose a second of acknowledged samples? `manual_wal_flush` raised one writer from 224-367K to 1.71M commits/s [L11].
5. May pipelined single-sample commands share one commit?
6. Approve `brew install redis`, a `mongo:9.0.4` container, the TSBS clones and 1.4 to 36 GB of data [L13].
7. How should row CFs get compression at small sizes, and what happens to existing directories?

Engineering: partition width and chunk boundary; per-engine byte caps or a sub-key per column; whether time-series rows keep `_id`; aliases in WHERE and HAVING; the double-quote fallback default; SUM over zero rows; live checks of `$dateTrunc` week defaults, Redis number text and `TS.MADD` errors; and the unmeasured head recovery time and growth under a long lease.

## 10. Sources

### 10.1 Corrections, conflicts and unverified claims

Corrected by fact-checks: Spider double-quotes literals in 20.6% of 1,034 dev queries, not 21.1% of a partial 1,009 [Q19]; BIRD double-quotes one literal (revised dev q359) and some identifiers, so "never" was wrong [L3]; one identifier spelt two ways occurs in 18 of 1,034 Spider queries, not 28, while 52.0% differ from the schema's case [Q21]; MongoDB's `$group` returns no documents on empty input, not 0 [Q26]; `$dateTrunc` bins are local only for day and larger units [D2]; Elasticsearch trims stored `_id` values rather than dropping `_id` [T16]; Kvrocks' 16 KB per sample is the in-order ceiling and 8.2 KB the average [T32]; batched sealing is NilDB's mitigation, not RocksDB advice [R4]; 22-24 B per point holds for 16-byte keys, and the WAL adds about 27 B [R7]; InfluxDB 3's 319K rows/s comes from a competitor's run [B5].

Conflicts: chunk size (about 1 KiB in L2, 9.1 KB bodies in L10); `query/bucket.go`'s comment (one bucket for all analytical commands) against `analytics.begin` (one per command) [L1]; L2's retention filter, superseded by L12's snapshot test; Gorilla's case-insensitive series map [T39], rejected for byte-exact labels; the TSBS fork's docs against its serializer [L13]; `TS.MADD` docs against source [T23]; MongoDB pages on update limits, partial TTL and `%w` [T10, T3, D7].

Not verified: SNAILS' 20% gain (ACM returned 403) [F22]; a ClickHouse ALIAS column using the primary key [F26]; why throughput fell with more connections; the fork's default branch failing to build [B22]; mgo failing on MongoDB 5.1+ [B16]; Redis number text; IoTDB's separate out-of-order files [T58]; MongoDB 8.0's "more than 200%" (search snippet); the Docker container versions.

### 10.2 Local raw findings

In `tmp/research-11/`: L1 `code-query-aliasing.md`, L2 `code-storage-timeseries.md`, L3 `sql-aliasing.md`, L4 `field-aliases-docdb.md`, L5 `timeseries-mongodb-elastic.md`, L6 `timeseries-redis.md`, L7 `timeseries-lsm-storage.md`, L8 `time-functions.md`, L9 `gap-1.md`, L10 `gap-2.md`, L11 `gap-3.md`, L12 `gap-4.md`, L13 `gap-5.md`, L14 `gap-6.md`.

### 10.3 Web sources

- Q1 https://www.sqlite.org/lang_select.html
- Q2 https://raw.githubusercontent.com/sqlite/sqlite/master/src/resolve.c
- Q3 https://www.postgresql.org/docs/current/sql-select.html
- Q4 https://dev.mysql.com/doc/refman/8.4/en/problems-with-alias.html
- Q5 https://duckdb.org/docs/current/sql/dialect/friendly_sql.html
- Q8 https://www.contrib.andrew.cmu.edu/~shadow/sql/sql1992.txt
- Q9 https://github.com/mongodb/mongosql
- Q10 https://www.postgresql.org/docs/current/queries-table-expressions.html
- Q11 https://dev.mysql.com/doc/refman/8.4/en/identifier-case-sensitivity.html
- Q13 https://raw.githubusercontent.com/sqlite/sqlite/master/src/global.c
- Q14 https://www.sqlite.org/lang_keywords.html
- Q15 https://www.sqlite.org/quirks.html
- Q16 https://www.postgresql.org/docs/current/sql-syntax-lexical.html
- Q17 https://duckdb.org/docs/current/sql/dialect/keywords_and_identifiers.html
- Q18 https://dev.mysql.com/doc/refman/8.4/en/string-literals.html
- Q19 https://huggingface.co/datasets/xlangai/spider
- Q20 https://huggingface.co/datasets/birdsql/bird_mini_dev
- Q21 https://raw.githubusercontent.com/taoyds/spider/master/evaluation_examples/examples/tables.json
- Q22 https://www.sqlite.org/lang_expr.html
- Q23 https://www.sqlite.org/lang_corefunc.html
- Q25 https://www.mongodb.com/docs/manual/reference/operator/aggregation/switch/
- Q26 https://www.mongodb.com/docs/manual/reference/operator/aggregation/first/
- Q27 https://sqlite.org/lang_aggfunc.html
- F1 https://raw.githubusercontent.com/RediSearch/RediSearch/master/src/spec.c
- F4 https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/field-alias
- F5 https://raw.githubusercontent.com/elastic/elasticsearch/main/server/src/main/java/org/elasticsearch/index/mapper/FieldTypeLookup.java
- F6 https://github.com/elastic/elasticsearch/issues/68561
- F7 https://www.mongodb.com/docs/manual/core/index-case-insensitive/
- F8 https://raw.githubusercontent.com/mongodb/mongo/master/src/mongo/db/pipeline/document_source_match.cpp
- F11 https://raw.githubusercontent.com/couchbase/query/master/expression/nav_field.go
- F14 https://raw.githubusercontent.com/apache/spark/master/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/complexTypeExtractors.scala
- F15 https://raw.githubusercontent.com/apache/pinot/master/pinot-common/src/main/java/org/apache/pinot/common/config/provider/ZkTableCache.java
- F16 https://raw.githubusercontent.com/duckdb/duckdb/main/LICENSE
- F17 https://raw.githubusercontent.com/scylladb/scylladb/master/LICENSE-ScyllaDB-Source-Available.md
- F20 https://arxiv.org/html/2606.03145v1
- F22 https://datascience.ucsd.edu/?p=40333
- F26 https://github.com/ClickHouse/ClickHouse/issues/33056
- T1 https://raw.githubusercontent.com/mongodb/mongo/master/LICENSE-Community.txt
- T3 https://github.com/mongodb/mongo/blob/master/src/mongo/db/timeseries/README.md
- T4 https://www.mongodb.com/docs/manual/core/timeseries/timeseries-bucketing/
- T5 https://github.com/mongodb/mongo/blob/master/src/mongo/db/query/timeseries/README.md
- T6 https://github.com/mongodb/mongo/blob/master/src/mongo/bson/column/README.md
- T8 https://raw.githubusercontent.com/mongodb/mongo/master/src/mongo/db/query/timeseries/bucket_level_comparison_predicate_generator.cpp
- T9 https://jira.mongodb.org/browse/SERVER-60565
- T10 https://www.mongodb.com/docs/manual/core/timeseries/timeseries-limitations/
- T12 https://www.mongodb.com/docs/manual/core/timeseries/timeseries-automatic-removal.md
- T13 https://www.percona.com/?p=25041
- T14 https://www.elastic.co/docs/manage-data/data-store/data-streams/time-series-data-stream-tsds
- T16 https://www.elastic.co/search-labs/blog/time-series-data-elasticsearch-storage-wins
- T17 https://www.elastic.co/search-labs/blog/time-series-database-compression-elasticsearch
- T18 https://www.elastic.co/docs/manage-data/data-store/data-streams/downsampling-concepts
- T19 https://github.com/RedisTimeSeries/RedisTimeSeries
- T21 https://redis.io/docs/latest/commands/ts.create/
- T22 https://redis.io/docs/latest/commands/ts.add/
- T23 https://raw.githubusercontent.com/RedisTimeSeries/RedisTimeSeries/master/src/module.c
- T24 https://raw.githubusercontent.com/RedisTimeSeries/RedisTimeSeries/master/src/tsdb.c
- T25 https://redis.io/docs/latest/commands/ts.range/
- T26 https://raw.githubusercontent.com/RedisTimeSeries/RedisTimeSeries/master/src/reply.c
- T28 https://redis.io/docs/latest/commands/ts.createrule/
- T29 https://raw.githubusercontent.com/RedisTimeSeries/RedisTimeSeries/master/src/indexer.c
- T30 https://kvrocks.apache.org/docs/supported-commands
- T31 https://kvrocks.apache.org/community/data-structure-on-rocksdb
- T32 https://github.com/apache/kvrocks/blob/44072d63306940b7d438bf0dd90b6a1c8febec78/src/types/timeseries.cc
- T33 https://raw.githubusercontent.com/apache/kvrocks/unstable/src/storage/compact_filter.cc
- T34 https://raw.githubusercontent.com/apache/kvrocks/unstable/tests/gocase/unit/type/timeseries/timeseries_test.go
- T35 https://github.com/ccollie/valkey-timeseries
- T36 https://raw.githubusercontent.com/prometheus/prometheus/main/tsdb/chunkenc/xor.go
- T37 https://raw.githubusercontent.com/redis/go-redis/master/timeseries_commands.go
- T38 https://github.com/redis/go-redis/blob/master/error.go
- T39 https://www.vldb.org/pvldb/vol8/p1816-teller.pdf
- T40 https://github.com/prometheus/prometheus/blob/main/tsdb/head.go
- T41 https://prometheus.io/docs/prometheus/latest/storage/
- T42 https://github.com/prometheus/prometheus/blob/main/tsdb/chunkenc/xor2.go
- T43 https://raw.githubusercontent.com/prometheus/prometheus/main/tsdb/ooo_head.go
- T45 https://www.vldb.org/pvldb/vol16/p1763-li.pdf
- T46 https://ir.cwi.nl/pub/33334/33334.pdf
- T47 https://github.com/jwilder/encoding/blob/master/simple8b/encoding.go
- T49 https://github.com/timescale/timescaledb/blob/main/tsl/src/compression/compression.c
- T50 https://github.com/timescale/timescaledb/blob/main/src/guc.h
- T51 https://github.com/VictoriaMetrics/VictoriaMetrics/blob/master/lib/encoding/encoding.go
- T52 https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/
- T53 https://docs.victoriametrics.com/victoriametrics/casestudies/
- T54 https://docs.influxdata.com/influxdb3/core/reference/internals/durability/
- T55 https://docs.influxdata.com/influxdb3/core/reference/glossary/
- T57 https://cwiki.apache.org/confluence/display/IOTDB/TsFile+Format
- T58 https://iotdb.apache.org/UserGuide/V1.0.x/QuickStart/Files.html
- T59 https://iotdb.apache.org/UserGuide/latest-Table/User-Manual/Tree-to-Table_apache.html
- T60 https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/twcs.html
- T63 https://docs.greptime.com/user-guide/query-data/promql/
- T65 https://raw.githubusercontent.com/mongodb/mongo/master/src/mongo/db/exec/sbe/stages/block_hashagg.h
- T66 https://duckdb.org/docs/current/internals/vector.html
- T67 https://docs.rs/datafusion-expr-common/latest/datafusion_expr_common/groups_accumulator/trait.GroupsAccumulator.html
- T71 https://github.com/cwida/ALP
- R4 https://github.com/facebook/rocksdb/blob/v11.8.1/include/rocksdb/options.h
- R7 https://github.com/facebook/rocksdb/blob/v11.8.1/db/dbformat.h
- R8 https://raw.githubusercontent.com/facebook/rocksdb/main/db/db_impl/db_impl_write.cc
- R12 https://github.com/facebook/rocksdb/blob/v11.8.1/include/rocksdb/compaction_filter.h
- R16 https://raw.githubusercontent.com/facebook/rocksdb/main/include/rocksdb/advanced_options.h
- D1 https://www.mongodb.com/docs/manual/reference/operator/aggregation/dateTrunc/
- D2 https://raw.githubusercontent.com/mongodb/mongo/master/src/mongo/db/query/datetime/date_time_support.cpp
- D3 https://raw.githubusercontent.com/derickr/timelib/master/parse_tz.c
- D4 https://www.mongodb.com/docs/manual/reference/operator/aggregation/dateAdd/
- D5 https://www.mongodb.com/docs/manual/reference/operator/aggregation/dateDiff/
- D6 https://www.mongodb.com/docs/manual/reference/operator/aggregation/week/
- D7 https://www.mongodb.com/docs/manual/reference/operator/aggregation/dateToString/
- D9 https://www.mongodb.com/docs/manual/reference/operator/aggregation/densify/
- D11 https://sqlite.org/lang_datefunc.html
- D12 https://sqlite.org/changes.html
- D13 https://raw.githubusercontent.com/sqlite/sqlite/master/src/date.c
- D17 https://pkg.go.dev/time
- D18 https://pkg.go.dev/time/tzdata
- B1 https://github.com/timescale/tsbs
- B2 https://raw.githubusercontent.com/timescale/tsbs/master/pkg/data/usecases/devops/cpu.go
- B3 https://raw.githubusercontent.com/timescale/tsbs/master/cmd/tsbs_generate_queries/uses/devops/common.go
- B4 https://questdb.com/blog/timescaledb-vs-questdb-comparison/
- B5 https://questdb.com/blog/influxdb3-core-benchmarks/
- B7 https://api.github.com/repos/RedisTimeSeries/tsbs/branches
- B8 https://raw.githubusercontent.com/RedisTimeSeries/tsbs/69be47c90e38d16a0f216e8ff7435e7438de5348/pkg/targets/redistimeseries/serializer.go
- B9 https://raw.githubusercontent.com/RedisTimeSeries/tsbs/69be47c90e38d16a0f216e8ff7435e7438de5348/cmd/tsbs_load_redistimeseries/scan.go
- B10 https://raw.githubusercontent.com/mediocregopher/radix/v3.7.0/resp/resp2/resp.go
- B13 https://raw.githubusercontent.com/RedisTimeSeries/RedisTimeSeries/6deb53c2acd5b9bdff7ade01baae01f2ad2df7ba/src/query_language.c
- B15 https://github.com/timescale/tsbs/pull/173
- B16 https://www.mongodb.com/docs/manual/legacy-opcodes/
- B17 https://raw.githubusercontent.com/Homebrew/homebrew-core/main/Formula/r/redis.rb
- B19 https://raw.githubusercontent.com/redis/go-redis/v9.22.0/timeseries_commands_test.go
- B22 https://github.com/RedisTimeSeries/tsbs/commit/76952badaf586d7d4b3cdcc531a9cdeb6a5476a9
- B23 https://raw.githubusercontent.com/RedisTimeSeries/RedisTimeSeries/6deb53c2acd5b9bdff7ade01baae01f2ad2df7ba/src/query_language.h
- B24 https://raw.githubusercontent.com/timescale/tsbs/8323e59c74027b108f4ad5ec5d3e498b0101a02e/load/loader.go
