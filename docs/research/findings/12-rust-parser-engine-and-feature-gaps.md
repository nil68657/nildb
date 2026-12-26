# A Rust parser, a Rust engine and the missing features: what exists, what could move, what it costs, and the evidence

Written 2026-12-25 by Claude Code for Arka's request "Research, revise and adapt and improve any missing feature. The parser and engine should be Rust based". It condenses 23 raw-findings files in `tmp/rust-pivot/research/` (tags in section 11), whose authors read the working tree at commit 760405d plus its uncommitted changes, opened web sources on 2026-12-24 and 2026-12-25, and measured on the dev Mac (Apple M3 Max, 14 cores, 36 GiB, macOS 27.2, Go 1.27.1, RocksDB 11.8.1).

The document records facts and options. It does not choose a design; a design panel reads it next.

Labels: verified (read in the primary source, or measured), likely (follows from verified facts), unverified (recalled or not opened), guess (an estimate with no measurement behind it). An unlabelled citation is verified. Other agents loaded the machine during most measurements, with load averages from 3 to 62, so trust ratios within one table over absolute numbers, and do not compare numbers across tables. Paths without a prefix are relative to the repository; `logs/` means `tmp/rust-pivot/logs/`. Independent verifiers rechecked selected claims in 13 of the 14 main reports; section 9 lists what they and the eight follow-up measurements corrected. The tree-state report [S], the critic's notes and the follow-ups had no second check.

## 1. The request, and what "parser" and "engine" can mean

### 1.1 Readings of "parser"

NilDB has 20 parsers in Go [PA 3]. They fall into four groups.

| Reading | What it is today | Go lines (non-test) | Rust code today | What would move |
| --- | --- | ---: | --- | --- |
| P1. SQL | `internal/sqlfront`: lexer and parser 1,060, AST 696, binder 1,025, translator 3,638. Clients call it; no server command accepts SQL | 6,419 | none | SQL text and a schema in, BSON filter or pipeline out. Leans on `internal/nlq` (1,505) for the schema and `internal/datefn` (2,071) for dates |
| P2. Document query language | Extended JSON to BSON 66 (over `encoding/json` and mongo-driver), filter compiler 1,470, update 1,167, projection and sort 490, alias rewrite 593, pipeline and expressions 2,206, planner 1,327 | 7,319 | none | JSON or BSON in, a compiled plan out. The compiled form holds Go closures (`internal/query/pipeline.go:31-32`, `plan.go:170`) |
| P3. Redis protocol and commands | RESP framing 879 of 1,650 in `internal/resp`, command table 1,069, Redis argument grammars inside `internal/redis` (6,035), `TS.*` arguments 547 of 3,975, `DOC.*` and `NIL.*` arguments 2,951 | about 12,250, counting all of `internal/resp` | none | Socket bytes in, typed commands out |
| P4. All of the above | P1 to P3 | about 26,000 | none | |

The P2, P3 and P4 totals are sums of the rows in [PA 3], and P4 leaves out dates, zones and `nlq`.

### 1.2 Readings of "engine"

| Reading | What it is today | Size | Rust code today | What would move |
| --- | --- | ---: | --- | --- |
| E1. Storage engine | What `--engine` selects. RocksDB (C++ through grocksdb) is the default (`internal/config/config.go:123`); `lsm`, `btree` and `pgheap` are Rust | Rust workspace 21,601 lines: api 1,604, lsm 5,374, btree 3,552, pgheap 7,368, capi 1,163, conformance 2,028, bench 512 [ST 3, DG 7] | three engines behind 39 C functions | The default, and optionally the RocksDB dependency |
| E2. Query execution engine | `internal/query`: a row executor and a time-series block executor | 13,484 Go; 29,906 with the packages its read path needs [Q 4] | none | Planner, operators, expressions, BSON matching, codecs |
| E3. Both, with the write path | Planner, executor, document store, time-series store, catalog, locks and transactions | 47,273 Go for libraries; 60,948 with every command handler [Q 4] | the engines only | About 62% to 80% of `internal/` |

Under E1 most of the engine already exists in Rust and the open work is a default switch plus a gap list (section 4). Under E2 and E3 no Rust code exists.

### 1.3 Facts that hold under every reading

- Everything above the storage engines is Go: 77,208 non-test lines in `internal/` and `cmd/nildb`, 58,624 test lines [FF 1].
- Moving the existing parsers to Rust ships none of the 30 most-wanted missing features by itself [FS]. New parsers (MongoDB commands in BSON, line protocol, a search syntax) do not exist yet in any language, so their language is an open choice.
- `nildb-ui` is pure Go and imports `internal/resp` today. The highest-scored UI proposal, C, calls `nlq.Sample` and `sqlfront.Compile` inside it (`tmp/ui-design/proposal-C.md:736`, `:776`). A SQL front end that exists only in Rust breaks that plan unless the Go packages stay or the server compiles SQL [CR 3].

## 2. State of the tree on 2026-12-24

### 2.1 Build and tests

Runs of 2026-12-24 20:03 to 23:26 and 2026-12-25 04:52 to 05:12, load 7 to 20 [S].

| Command | Result |
| --- | --- |
| `make build`, `go vet` (with and without `-tags nilengine`), `gofmt` | pass |
| `make rust-test` | 245 passed, 0 failed, 6 ignored (the soak tests), 646 s |
| `make test-engines`, scoped to `./cmd/... ./internal/...` | 31 packages pass on each engine; `internal/datefn` fails on each |
| `make test-race`, `make rust-soak` | not run; the soak last ran 2026-09-28 (`docs/design/rust-engines.md:296`) |

| Engine | Passed | Failed | Skipped | Log |
| --- | ---: | ---: | ---: | --- |
| rocksdb | 2,313 | 1 | 24 | `logs/state-test-engines-rocksdb-scoped.log` |
| lsm | 2,307 | 1 | 30 | `logs/state-test-engines-lsm-scoped.log` |
| btree | 2,306 | 1 | 31 | `logs/state-test-engines-btree-scoped.log` |
| pgheap | 2,306 | 1 | 31 | `logs/state-test-engines-pgheap-scoped.log` |

- The one failure is `TestAgainstSQLite` in `internal/datefn`: 5 of 10,000 random calls differ from the `sqlite3` binary in the last digit of `%J`. Homebrew moved SQLite to 3.55.0 on 2026-12-18; the system's 3.54.0 agrees with NilDB. The upgrade is the likely cause [S]. A date port in any language needs a pinned SQLite as its reference.
- The Rust engines skip tests for options, export, ingest and statistics (`admin_test.go:140`), the rate limiter, IO priority, manual WAL flush, compaction filters, and keys above 981 bytes (btree) or 2,000 bytes (pgheap) [S].
- `make test-engines` without a scope now stops with "updates to go.mod needed", because `./...` follows the `tmp` symlink into third-party sources saved by research agents. Pass `PKG` and `ENGINE_PKGS`; do not run `go mod tidy` [S].

### 2.2 Uncommitted work

`git status --porcelain` lists 151 entries: 75 modified files and 76 untracked entries that hold 434 files. The tracked diff is +3,903/-669 lines, and nothing is staged [S]. Ten Go packages exist only as untracked files: `cmd/nlq-eval`, `cmd/tsbench`, and `internal/{datefn,nlq,sqlfront,tsagg,tscmd,tscodec,tsstore,tzdb}`. That includes the whole SQL front end and the whole time-series store. On the Rust side seven files changed and `rust/api/src/grow.rs` is untracked. A disk fault today would lose all of it.

### 2.3 Phase 2 tasks

Totals from [P2 3]: 13 done and gated, 2 built with the gate outstanding, 1 partly built, 6 not started. No gate has run on the whole tree since T7 changed 17 files after 14:19 on 2026-10-30.

| Task | State | What is left |
| --- | --- | --- |
| AL1 to AL4, T1 to T6, T8, T9, T11 | done and gated | T4 missed one bar: a range read without tails takes 1.71 to 2.42 ms against 1 ms. T9 measured the prefix bloom at 3.0% against a 15% bar and deleted it |
| AL5 insert alias checks | built | gate rerun |
| T10 in-memory label postings | built | gate rerun; one `-race` subset passed on 2026-12-25 |
| T7 string summaries in chunk headers (B3) | partly built | notes, full gate, and Arka's reading of the keep rule (2.4) |
| AL6 `DOC.ALIAS` | not started | the catalog and read path support aliases, and no command can create one |
| AL7, AL8 alias integration tests, compatibility page | not started | follow AL6 |
| T12 graceful shutdown | not started | `--shutdown-timeout` is parsed and never read; `Serve` waits without a limit (`internal/server/server.go:190`); `CancelReads` (`internal/store/store.go:509`) has no caller outside tests |
| T13 documents | not started | stale claims in HANDOVER, build plan, scope and README |
| T14 baselines | not started | needs `brew install redis`, a MongoDB container and TSBS clones. No Redis or MongoDB baseline exists |

PR #7 (UI polish) is in neither HEAD nor the local `origin/main`; nobody read its GitHub state in this round [P2 6, OP 4.1].

### 2.4 T7 against its keep rule

Measured 2026-12-25 on 1,728,000 rows [F8]. The rule is at `docs/design/ts-performance-phase2.md:184` and names no engine.

| Clause | RocksDB | LSM | B+ tree | pgheap |
| --- | --- | --- | --- | --- |
| double-groupby-all, at least 50% fewer bodies | pass | pass | pass | pass |
| double-groupby-all, off/on at least 1.25 | 4.5x | 4.0x to 4.1x; 1.15x to 1.20x during compaction | 2.8x to 3.0x | 1.8x to 1.9x |
| lastpoint at least 2x faster | 2.7x to 3.1x once flushed; 1.82x to 1.88x right after the seal | 2.2x to 2.5x | miss, 1.60x to 1.66x | miss, 1.07x to 1.10x |
| headers at most +0.01 B per sample | pass | pass | pass | pass |
| seal time within 3% | pass | pass | wall time too noisy; CPU passes | median passes, interval does not settle it |

Read as "every engine must pass", the rule says delete B3. Read as "RocksDB, on flushed data", it says keep B3. T7's named tests pass on all four engines, with and without `-race`. The tree already writes these parts and raises the store to `nildb-layout-3` at seal (`internal/tsstore/sealer.go:342-345`), and no committed build has written the format. Field aliases raise the same marker, so deleting B3 does not remove layout 3.

## 3. Parsers

### 3.1 What parsing costs today

Two runs of one benchmark, load 28 and load 11 [PA 5 and its verification]. Allocation counts were identical; nanoseconds were not, so rank by allocations.

| Path | Allocations | ns/op, run 1 | ns/op, run 2 |
| --- | ---: | ---: | ---: |
| RESP framing, `SET key value`, 16 pipelined | 4.1 | 845 | 239 |
| RESP framing, nine-argument `DOC.FIND` | 10.1 | 1,249 | 427 |
| Command table lookup | 0 | 27 | 12 |
| Extended JSON to BSON, 84-byte filter | 81 | 3,886 | 2,727 |
| Extended JSON to BSON, four-stage pipeline | 237 | 18,236 | 9,020 |
| `DOC.FIND` parse path before any read | 224 | 13,506 | 7,668 |
| `sqlfront.Parse`, 60 gold queries | 23.7 | 2,769 | not listed |
| SQL text to command arguments | 178 | 13,652 | not listed |
| Empty cgo call, for scale | 0 | 84 | 18 |

- RESP parsing takes under 1% of server CPU in four profiles (0.1% to 0.6%). On a pipelined GET 75% of samples are socket syscalls; on SET 88% to 94% are in the engine [FF 4].
- Extended JSON is the largest parse cost on the document path. The SQL path pays it twice: the client renders BSON to JSON text and the server parses the text back (`internal/sqlfront/command.go:86-107`, `internal/cmddoc/find.go:28`) [PA 2].
- No plan or statement cache exists [PA 2].

### 3.2 Cut lines

| Cut | In and out | Crossings from Go | Size | Notes |
| --- | --- | --- | ---: | --- |
| A. RESP framing | bytes to argument offsets | 1 per socket read | 879 | Costs 10 to 24 times a crossing in Go, yet under 1% of server CPU. The reader keeps partial frames across deadlines and changes limits after AUTH (`internal/resp/reader.go:73-77`, `:113-115`) |
| B. Command table and arguments | argv to a typed struct | 1 per command | 1,069 + grammars | The lookup costs less than a crossing. The grammars were not timed. `KeysFunc` and `Handler` are Go functions in every `Spec` |
| C. Extended JSON to BSON | bytes to bytes, or an error text | 1 per JSON argument | 66 plus libraries | No state. Field order and repeated names must survive (`internal/doc/ejson.go:10-13`) |
| D. Filter, update, projection compile | BSON to a tree, or to a handle | 1 per compile, plus 1 per document if only the matcher moves | 3,127 | Geo predicates are Go closures; regexes are Go `regexp` values |
| E. Pipeline and planner | BSON plus catalog, counts, clock to a plan handle | 1 to plan, 1 per batch | 3,533 | The planner reads the store and catalog (`internal/query/planner.go:375-392`) |
| F. SQL front end | text, schema, options to BSON | 1 per statement, 1 per schema | 6,419 plus parts of `nlq`, `datefn` | Returns plain data. Not on a server path today |

D and E with handles amount to one decision, a query executor in Rust (section 5) [PA 6.2].

### 3.3 What makes a port hard

- **Error texts are contracts.** Pinned literals: 67 in `resp`, 195 in `redis`, 108 + 15 + 41 + 10 + 7 SQL cases with byte offsets, 101 in `internal/doc` files, 84 in `query` tests, 47 `TSDB:` texts [PA 6.3]. Two texts embed Go library messages, `encoding/json` and `regexp`.
- **Parsing reads state.** Write commands create collections while they parse (`internal/cmddoc/write.go:59`, `:70`). The SQL binder needs a schema sampled from a server.
- **Library behaviour is the specification.** Go RE2 syntax, mongo-driver's canonical Extended JSON output, `strconv` number formatting, embedded tzdata 2026c.
- **Recursion.** The Go SQL parser allows depth 1,000 on a growable stack. Rust called from Go runs on a thread stack: 8.37 to 8.52 MB measured on macOS, 128 KiB in a static musl build [FF 2.3]. A Rust stack overflow aborts the process, and `catch_unwind` does not stop it [RP verification 9].

### 3.4 Rust options

**SQL**, measured on 126 statements from NilDB's own corpus [RP 2]:

| Option | Evidence for | Evidence against |
| --- | --- | --- |
| Hand-written port of the Go lexer and recursive descent parser | Turso, SurrealDB and sqlparser-rs are hand-written. No new crate. Error texts and offsets port as constants | 1,060 lines to write, plus the binder and translator |
| sqlparser-rs 0.64.0 (2026-11-09, Apache-2.0) | 104.7 million downloads; `SQLiteDialect`; eight fuzz targets | Rejects 2 of 90 accepted statements, accepts 26 of 36 refusals, matches 0 of 10 shared refusal texts, stores line and column with no byte offset, and ran 2.4 to 3.9 times slower than the Go parser at load 20 to 28. Adds about 5.8 MB in the default release profile and 2.3 MB with fat LTO |
| `turso_parser` 0.8.4 stable, 0.9.0-pre.10 (MIT) | SQLite dialect with byte offsets | Accepts all of SQLite, so each NilDB refusal becomes a second pass. Pulls more crates than the report first said (section 9). Not tried |
| LALRPOP 0.23.2, as MongoDB's `mongosql` uses (0.20.2) | Typed errors with locations | 12 s debug build and 1.5 MB in the parse-rosetta-rs table; soft keywords need a custom lexer |
| winnow 1.0.5, chumsky 0.14.2, nom 8.0.0, pest 2.9.7 | Maintained, except that nom has had no release since 2025-01-26 | The library decides which token an error blames |
| DataFusion 56.0.0 `SqlToRel` (2026-11-24, Apache-2.0) | Brings joins, subqueries, CTEs and windows that NilDB refuses | Arrow-typed plan, 283 packages, sqlparser one release behind. Resolves `chrono` 0.4.46, which RUSTSEC-2026-0543 marks unmaintained |

[RE 10] calls DataFusion the best of its candidates for SQL, and [RP 3.2] rejects its planner. They answer different questions: the first wants joins and windows, the second wants today's dialect and refusals [CR 2].

**A working precedent.** MongoDB's `mongosql` (Apache-2.0) compiles SQL to aggregation pipelines in Rust and links into Go through cgo (`go/mongosql/mongosql_darwin.go:6`). Its C crate exports four functions, and `translate` returns base64 BSON for a whole query [RP 4, PR 2]. The parser is under 5% of that compiler's source.

**BSON and Extended JSON.** `bson` 3.1.0 (2025-11-20, MIT) reads raw documents without copying and has seven fuzz targets. It resolves 44 crates with `serde`. Its Extended JSON path sorts fields and collapses repeated names, which `ParseEJSON` keeps; `serde_json`'s `preserve_order` restores the order and still loses repeats (tested) [RP 5, verification 7]. An Extended JSON reader that writes BSON directly has to be written with either choice.

**RESP.** `redis-protocol` 6.0.0 (2024-11-15, MIT) has no inline commands and no Redis error texts. SableDB and mini-redis parse RESP by hand [RP 6].

**MongoDB wire commands.** See 7.3. This parser would be new, and MIT-licensed Rust code for it exists.

## 4. Storage engine

### 4.1 Capability table

From [ST 1], with file references there. "Go" means NilDB emulates the feature above the engine.

| Capability | rocksdb | lsm | btree | pgheap |
| --- | --- | --- | --- | --- |
| Nine column families, atomic batches, snapshots, both iterator directions, checkpoints | native | native | native | native |
| Merge operator (`i64add`) | Go callback, lazy | native, at commit | native | native |
| Expiry and dead-version removal | three compaction filters on seven families | Go sweeper, 256 MiB every 10 min (`internal/store/sweeper.go:16-18`) | same sweeper | same sweeper, then VACUUM |
| Read-your-writes transaction | `WriteBatchWithIndex` | Go overlay (`txn_overlay.go`, 524 lines) | Go overlay | Go overlay |
| Range delete | native | native; each iterator open rebuilds fragments: 4.2 ms at 1,000 tombstones, 229 ms at 10,000 | native | O(keys), one batch under the writer lock |
| Read-only open | native | missing; can write recovery state | missing | missing |
| Compression | LZ4 and ZSTD | missing | missing | missing |
| Rate limiter, low-priority reads | 200 MiB/s, auto-tune off by default (`config.go:146`) | missing | missing | missing |
| Group commit | yes | missing; one sync per commit under the writer lock (`rust/lsm/src/db.rs:678-717`) | not checked | not checked |
| Manual WAL flush | 224K to 1.71M commits/s for one writer (`docs/HANDOVER.md:97`) | refused | refused | refused |
| Ingest, set-option, family export, statistics tickers | native | missing | missing | missing |
| Key size limit | none in practice | 16 MiB | 981 bytes | 2,000 bytes |
| cgo crossings per scanned row | 4 | 7 | 7 | 7 |

The btree and pgheap key caps would be a feature loss for Redis keys. In the September server benchmark btree reached 10% to 39% of RocksDB on 32-client writes and pgheap 53% to 86% [ST 2.2]. The LSM is the closest candidate for a default.

### 4.2 Performance on record

**Durable writes and tail latency, LSM against RocksDB as NilDB configures it** [F1]. SET of new 1 KiB values, 2026-12-25, median of three runs.

| Mode | Clients | RocksDB SET/s | LSM SET/s | RocksDB p99 | LSM p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `--fsync always` | 1 | 201 | 212 | 9.9 ms | 9.4 ms |
| `--fsync always` | 8 | 752 | 212 | 20 ms | 59 ms |
| `--fsync always` | 32 | 1,934 | 210 | 36 ms | 759 ms |
| `--fsync everysec` (default) | 8 | 50,170 | 66,866 | 0.34 ms | 0.28 ms |
| `--fsync everysec` | 32 | 60,751 | 75,667 | 1.56 ms | 1.37 ms |

- Under `always` both engines sync about 210 to 220 times a second. RocksDB puts 8.5 to 11.8 commits in each sync at 32 clients and the LSM puts one. With 64 KiB values RocksDB's lead falls to 2.0 times.
- Under `everysec` RocksDB stopped writers in every SET-only run at 8 and 32 clients, 0.9 to 3.3 s per run. The LSM recorded no stall, including over two 8.45 GB runs. Its memtable budget is larger (up to 768 MiB against 256 MiB), but a run capped at 192 MiB also had no stall.
- The LSM neither compresses nor rate-limits. Adding either changes these figures.
- The LSM reserves WAL space with `F_PREALLOCATE`, which avoids a macOS penalty on file-extending writes. On Linux that function is empty (`rust/api/src/grow.rs:76-77`), so the `everysec` lead may not carry over [ST 2.4].

**Earlier server benchmark**, 2026-09-28, 18 cells, `--fsync everysec`, against NilDB's own RocksDB options [ST 2.2]: the LSM gains at most 11.7% (GET, 1 client) and loses at most 8.4% (ZADD, 32 clients: 66,883 against 73,052).

**Engine micro-benchmarks**, September, 2,000,000 keys, simple equal settings, ns/op [ST 2.1]:

| | LSM | B+ tree | RocksDB |
| --- | ---: | ---: | ---: |
| FillRandom | 3,548 | 27,545 | 4,114 |
| ReadRandom | 3,866 | 2,648 | 4,317 |
| SeekNext10 | 5,564 | 4,159 | 6,560 |
| Mixed, 14 goroutines | 2,179 | 15,616 | 1,397 |

A rerun gave 2,440 against 1,450 on the mixed row [RS verification 6]. That benchmark never syncs, so it shows contention on the writer lock. The same suite inside the command sandbox on 2026-12-24 put RocksDB's FillRandom at 20,037 to 238,273 ns; nobody explained it, and it should not be used [ST 2.4].

**tsbench**, 2026-10-20, ran each engine at a different scale (4,000, 1,000, 100 and 100 hosts), so its columns do not compare engines [ST 2.3]. No server-level rerun exists since phase 2.

### 4.3 Size on disk

After flush and compaction, LSM bytes over RocksDB bytes [F2]:

| Shape | Random values | Compressible, 80 to 140 MB | Compressible, 0.66 to 1.1 GB |
| --- | ---: | ---: | ---: |
| Strings | 1.01 | 1.01 | 2.32 |
| Hashes | 1.01 | 1.01 | 2.05 |
| Documents, one index | 1.01 | 1.01 | 2.21 |
| Sealed time-series window (LSM 2.5 MB and 30 MB) | 1.01 | 1.63 | not run |

- The often-quoted ten-times gap (6.0 against 0.607 bytes per sample) counts head rows that compaction had not dropped yet. It does not appear in any state measured.
- RocksDB as shipped is a weak yardstick. `options.go:126-131` sets compression per level, dynamic level sizes shift that table, and a family under 256 MiB stays uncompressed. ZSTD would start near 2.5 TiB per family (arithmetic from RocksDB source). Forcing ZSTD on the bottom level shrank the compressible shapes to about a quarter of the LSM's size.
- A second `ROCKS.COMPACT` regrew one compressed `doc` family from 268 MB to 621 MB for the same reason. This is a live defect in the default configuration.
- Projected LSM sizes with ZSTD on 16 KiB blocks are 27% to 31% of today's for the three row shapes. No engine wrote such files.

### 4.4 Expiry without compaction filters

[F3], 45-minute runs at shipped constants and compressed-time runs for the limits:

- The Go sweeper keeps up while dead data arrives below about 0.36 to 0.45 MB/s, which is 942 `SET PX`/s plus 235 ten-field hashes/s in the test mix. At 1,177 plus 293 it falls behind.
- The limit is the schedule. A round takes 1.5 to 3.5 s and then waits for the 10-minute tick. Rounds run six times as often held twice the load at a flat 93 MB of dead data.
- RocksDB's filters did not hold fewer dead bytes at small rates: 396 MB after 45 minutes against 67 to 128 MB on the LSM.
- Hash-field expiry changes this. The sweeper skips a live hash after one entry (`sweeper.go:267-273`), so expired fields inside live hashes need a time-ordered index or an in-engine filter.
- TTL indexes on documents do not depend on compaction. `docs/design/architecture.md:543` specifies a sweeper over index entries.

### 4.5 Gap list for a Rust default

Sizes are guesses by the report's author [ST 5]. Evidence and order are revised with the follow-ups.

| Gap | What the evidence says now | Size guess |
| --- | --- | --- |
| Group commit, and syncs outside the writer lock | Blocks parity for `--fsync always` with concurrent clients: 3.5 and 9.2 times slower at 8 and 32 clients | 300 to 500 lines, 1 week |
| Compression | 2.05 to 2.32 times the space on compressible data at about 1 GB; none on random data. Needs new crates: `lz4_flex` 0.14.2 (MIT, pure Rust); `zstd` 0.14.6 binds the C library | 400 to 700 lines, 1 to 2 weeks |
| Sweeper schedule, a budget per family | A Go change. Covers every tested load except hash-field expiry | not sized |
| Read-only open | `--readonly` can write recovery state (`kv_nil.go:61-71`) | 200 to 300 lines, 3 to 5 days |
| Range tombstones: reuse and retire fragments | 229 ms per iterator open at 10,000 tombstones | 300 to 500 lines, 1 week |
| Batched iterator and pinned read | Seven crossings a row; two copies per value (section 5.2) | 150 to 250 Rust, 150 Go, 3 to 5 days |
| Background IO throttle | None today. No LSM stall was seen in [F1] | 150 to 250 lines, 3 to 5 days |
| Bounded metadata memory, open files, parallel compaction | Every table file stays open with its index and filter in memory | 400 to 600 lines, 1 to 2 weeks |
| Per-family options | One memtable and cache budget for nine families | 300 to 500 lines, 1 week |
| Statistics, buffered WAL, ingest, set-option, export | Admin commands and tsbench counters | 750 to 900 lines |
| In-compaction expiry | Not needed for the tested loads; may return with hash-field expiry | 800 to 1,200 lines, 2 to 3 weeks |
| Assurance: decoder fuzzing, soak, Linux, model checking of the `unsafe` skip list | No Rust fuzz, property, Miri or sanitizer run exists. All 34 `unsafe` uses in `rust/lsm` are in `memtable.rs` | 1 to 2 weeks |
| Migration from a RocksDB directory | The `ENGINE` marker refuses a mismatch; no converter exists | 300 to 500 lines Go, 1 week |

The report sums its table to 3,500 to 5,500 lines of Rust. Nobody can check that figure.

### 4.6 What a default switch touches

[ST 4]: the defaults in `config.go:123` and `store.go:163-165`, `:559-564`; the build, since `make build` and `make test` do not pass `-tags nilengine` today; the marker rule, because an unmarked directory with files means RocksDB (`engine_marker.go:38-43`); RocksDB-only options; engine branches in `tsstore`, `docstore`, `admin`, `server` and `cmd/nildb`. grocksdb stays linked in every build unless its files gain a build tag. Without the Rust archive the default engine would not exist in the binary, so a Rust toolchain becomes mandatory.

**Precedent.** SurrealDB 4.0 (2026-11-03) removed RocksDB and left its own Rust LSM, SurrealKV, as the only on-disk engine. It converts a RocksDB directory in place on first open. The conversion resumes after an interruption and cannot be undone [PR 2].

### 4.7 Build or adopt

| Option | Has | Lacks for NilDB |
| --- | --- | --- |
| `rust/lsm`, 5,374 lines with tests | Range tombstones, merge, checkpoints, seekable cursors, conformance and crash suites | Section 4.5. One maintainer, no production use |
| fjall 3.1.13 (2026-10-25, MIT OR Apache-2.0) | Keyspaces, LZ4, compaction filters, value separation, stable disk format | Range tombstones, merge, checkpoints, zstd. Its author wrote in January 2026 that feature work would "mostly wind down" |
| SurrealKV 1.4.0 (2026-11-11, Apache-2.0) | `delete_range`, checkpoints, value log, simulation in CI | Column families, merge, compaction filters. Commits are async |
| redb 5.0.1 (2026-12-02, MIT OR Apache-2.0) | Stable format, largest user base surveyed | Compression, O(1) range delete, concurrent writers. A B+ tree, so it would compare with `rust/btree` |
| `rocksdb` 0.25.0 or `rust-rocksdb` 0.55.0 (Apache-2.0) | Every RocksDB feature; only the second has `WriteBatchWithIndex` | It compiles C++ RocksDB, so it is not a Rust engine |

SlateDB and Tonbo write to object storage, sled is mid-rewrite, AgateDB has had no code change since 2023-02-28, and CanopyDB's README says not to trust it with production data [RS 3]. Every published benchmark against RocksDB in that survey comes from the engine's own author.

## 5. Query execution

### 5.1 As built

- `internal/query` has 44 files and 13,484 lines and imports twelve internal packages [Q 3, verification 4].
- The row executor pulls one BSON document per `Next()` (`internal/query/op.go:36-58`). The block executor runs time-series `$group` and `$count` over column blocks of up to 4,096 rows, can answer from chunk headers, and spreads work over goroutines [RE 1].
- `TS.*` reads do not use it. They read `tsstore` directly, in about 1,350 lines [Q 4].
- Twelve pipeline stages, nine accumulators, 41 expression operators plus `$strftime` [DG 1.4].

### 5.2 Where the time goes

Three shapes of the same query, ns per scanned document, minimum of 11 rounds, 200,000 documents, one goroutine [F5]. "Go + fill" copies up to 64 KiB of rows per engine call. "One-pass" walks each document once instead of once per field.

| Engine, document size | Query | Go today | Go + fill | Go one-pass + fill | Rust, same algorithm | Rust one-pass |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| LSM, 50 B | count, 50% range | 354 | 169 | - | 97 | - |
| LSM, 50 B | filter + `$group` | 467 | 272 | 99 | 134 | 84 |
| LSM, 336 B | count, 50% range | 876 | 671 | - | 386 | - |
| LSM, 336 B | filter + `$group` | 1,209 | 978 | 427 | 520 | 346 |
| RocksDB, 50 B | filter + `$group` | 406 | 307 | 133 | 169 | 117 |
| RocksDB, 336 B | filter + `$group` | 1,036 | 935 | 388 | 480 | 302 |

- A general Rust executor runs these queries 3.5 to 3.9 times faster than today's Go on the LSM with small documents and 2.2 to 2.4 times faster with 336-byte documents. On RocksDB the figures are 2.2 to 2.6 and 2.0 to 2.2.
- The fill buffer alone captures 55% to 79% of that gain on the LSM with small documents, and 26% to 49% with larger ones.
- Most of the rest is algorithm. `lookupField` restarts at the first field for every path (`internal/doc/bsonutil.go:141`). A one-pass loop in Go matched or beat the general Rust executor in every `$group` case (at worst 1.4% slower). That loop handles one hard-coded query shape; nobody has built a general one in either language.
- The Rust loop also drove RocksDB through its C API with an iterator Go had opened, so a Rust read path works on the default engine too.

A CPU split on the LSM agrees [F4]: crossings cost more than the engine's own work in every scan of 64-byte documents (33% to 45% of CPU in a count, `$group` and `$project`), and the executor is the largest cost on 586-byte documents (37% to 46%). Dropping only the repeated `Valid` calls in `internal/store/kv_nil.go:240-264` takes a bare LSM scan from 282 to 211 ns per document. It needs no Rust.

Time-series decode costs 1.1 to 4.8 ns per point in Go in the quieter runs [Q 2.3]. A C loop summed 4,096 integers 3.4 to 3.9 times faster than Go, crossing included [RE 6]. Nobody compared a Rust block executor with the Go one.

### 5.3 Cut lines

| Cut | Go lines that move | Crossings | Where Go stays |
| --- | ---: | --- | --- |
| (a) Kernels: codec decode, block filter and group, matcher | at most 8,060 | 1 per chunk part; 1 per document for the matcher unless batched | everything else; `tscodec` exists twice |
| (b) Read path, plan to reply bytes | 29,906; about 33,500 with a catalog mirror and the find commands | 1 to plan, 1 per batch of 101 documents | writes, locks, leases. `doc`, `keyenc`, `layout`, `geo`, `catalog` and `tscodec` exist twice |
| (c) Plan, execute and storage logic | 47,273; 54,199 with `DOC.*`, `NIL.*` and `TS.*` handlers; 60,948 with Redis commands and `geohash` | 1 per command if locks and hooks move too; several if Go keeps the command framework | network, dispatch |

### 5.4 What must cross for transactions and geo

[F6], tested by swapping the reader in a scratch build on the LSM:

- Plans read a transaction only inside `EXEC`. A multi-document `DOC.UPDATE` or `DOC.DELETE` outside `EXEC` plans on the live store before it opens its batch.
- A snapshot plus one sorted buffer of pending writes per column family gave identical replies in all 1,748 random reads and writes inside `EXEC`; dropping the buffer changed 599. One engine, one seed.
- Time-series plans inside `EXEC` need more. A series created earlier in the same `EXEC` lives in a Go slice (`internal/tsstore/view.go:244-270`) and went missing.
- Geo: the code reaches 4,231 (executed by tests) to 5,394 (reachable) lines of `golang/geo`. The Rust `s2` 0.2.0 crate (2026-08-19, Apache-2.0) has no loop, polygon, polyline, shape index or edge query, so about 2,200 to 2,700 lines would have to be ported.
- S2 cell ids are index keys. A write recomputes the old document's cells to delete them, so a Rust coverer that picks different cells leaves orphan entries. Reads tolerate a different covering; writes do not.

Plans that could move first, from that report: reads outside `EXEC` on collections without geo or time-series data, then the same plans inside `EXEC` with a buffer, then point-only `$near`, then polygon geometry, then time-series plans in `EXEC`. Both executors have to coexist until the last two land, or those queries have to be refused.

### 5.5 Rust options

| Option | Evidence for | Evidence against |
| --- | --- | --- |
| Purpose-built executor over raw BSON and column blocks | SurrealDB and PoloDB (document stores) and Databend and RisingWave (vectorized) each built their own | Every MongoDB semantic needs proof against the Go tests. Geo needs the port above |
| DataFusion 56.0.0 with Arrow 60.2.0 | Joins, windows, ASOF joins, spilling | 283 packages (235 without default features). InfluxDB 3, GreptimeDB and ParadeDB each build from their own fork. A new major every 10 to 13 weeks. Requires Tokio. Arrow Variant has no ObjectId, MinKey or MaxKey, so BSON does not round-trip |
| Polars 0.55.2 | In-memory analytics | 336 packages with `lazy`; no type for schemaless values found in its docs |
| Cranelift 0.139.1 JIT | Maintained | DataFusion deleted its Cranelift JIT on 2023-04-30. No Rust database found that uses it for query expressions in production |

Crates for parts: `fastlanes` 0.8.3 and `alp` 0.0.6 (Apache-2.0) for codecs, though no crate reads NilDB's chunk format, so existing data needs a port of `internal/tscodec` (3,839 lines). `jiff` 1.1.1 (Unlicense OR MIT) can bundle its zone data. `chrono-tz` is archived and `chrono` is deprecated [RE 6, 8, verification 4 and 5].

## 6. Boundary and architecture options

### 6.1 What the boundary costs

| Item | Cost | Source |
| --- | --- | --- |
| Empty cgo call | 15 to 22 ns | [FF 2.2]; 17 to 18 in [RE 9] |
| Call that reaches an engine | about 30 ns on the LSM, 37 to 50 on pgheap | [ST 6], load 20 to 31 |
| Callback from Rust or C into Go | 30.6 ns | [FF 2.2] |
| Iterated row: 4 calls against 16 rows per call | 80 to 99 against 3.2 ns | [FF 2.2] |
| Stand-in for "parse, execute, reply" in one Rust call | 28 ns per command; 3.8 ns at a pipeline of 16 | [FF 8] |
| Unix-socket round trip to another process | 6.0 to 7.6 µs; 328 ns per command at 16 per trip | [FF 7] |

Crossings per command on a running server [FF 1, ST 6]:

| | GET | SET new | HSET new | ZADD new | MGET 10 | LRANGE 100 | HGETALL 40 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| RocksDB | 3 | 6 | 12 | 13 | 47 | 313 | 173 |
| LSM | 2 | 5 | 18 | 19 | 24 | 507 | 287 |

Pipelining does not reduce them. A GET spends about 60 ns crossing out of a 28 µs round trip. Range reads and scans are where crossings add up.

Rules that bind every option with cgo: no retained Go slices, no async across the boundary, one OS thread per blocked call (1,000 blocked calls made 1,004 threads), profilers stop at the boundary, and sanitizer runs across it need Linux and nightly Rust [FF 2.3, 5.6]. One Rust static library per binary is the advised practice. Two linked and ran in a macOS test with one compiler version, so it is not a hard limit there [RP verification 10].

### 6.2 The options

Ordered by how much Go they replace. They nest: each of options 1 to 4 can be a step toward the next.

**Option 0. Today.** Go server and parsers, RocksDB default, Rust engines on request.

**Option 1. Coarser engine calls.** Batched iterator, read into a Go buffer, encoded write batch.

- Crossings: GET 1, SET 2, LRANGE(100) 2 to 3 [FF 8].
- Replaces: about 300 to 400 lines change (guess, [ST 5]).
- Oracle: the existing four-engine test matrix.
- Risks: read-ahead a `LIMIT 1` never uses. Sixteen rows per call gets nearly all the gain, so a small first batch limits it [F5].
- Does not meet the request alone. Every cgo option below can use it.
- Phase 2: untouched; every task finishes in Go.

**Option 2. A Rust parser crate and a Rust default storage engine under the Go server.**

- Crossings: option 1, plus 1 per SQL statement, plus 1 per JSON argument (cut C) or 1 per socket read (cut A) if those move.
- Replaces: 6,419 lines for SQL; 66 plus library calls for Extended JSON; 879 for RESP framing. The LSM gains the work in 4.5.
- Oracle: for SQL, 95 parse files, 226 translation cases and 60 gold questions, with Go and Rust compared on the same input (section 8). For storage, the conformance suite and test matrix.
- Risks: the pure-Go tools and `nildb-ui` lose `sqlfront`, or two SQL front ends stay in step. SQL is not on a server path, so moving it changes no server latency unless the server also accepts SQL. `--fsync always` slows for concurrent clients until group commit lands. Existing RocksDB directories need a converter or the old flag.
- Phase 2: AL6 to AL8, T7 and T12 finish in Go. T13 and T14 have to describe and measure the new default.

**Option 3. Option 2 plus the read path in Rust (cut b).** Go plans no reads; it keeps writes, locks, leases and the network.

- Crossings: 1 to plan and 1 per batch. Measured gain on row scans 2.0 to 3.9 times with a like-for-like executor and 2.9 to 5.6 times with a one-pass design [F5].
- Replaces: 29,906 to about 33,500 lines, while six packages stay in Go for the write path.
- Oracle: both executors on one snapshot, reply bytes compared. The strongest oracle of any option, because the Go executor stays in the process.
- Risks: a byte difference in `keyenc` or an S2 covering makes an index scan miss rows with no error. Geo needs a 2,200 to 2,700 line port or a Go fallback. Two executors for a long time.
- Phase 2: the string-summary format (T7), label postings (T10) and alias resolution (AL4) must be readable from Rust, so T7's verdict comes first. AL6 can still finish in Go. T12's cancel flag has to cross.

**Option 4. One Rust core library with parser, planner, executor and storage; Go keeps network and dispatch (cut c).**

- Crossings: 1 per command, or 1 per socket read if parsing moves too. If Go keeps today's framework (keys, lock, run, commit, hooks, `internal/server/exec.go:97-137`), several per command.
- Replaces: 47,273 to 60,948 lines, 62% to 80% of `internal/`.
- Oracle: two server processes on two data directories, replies compared. One process cannot hold two owners of one directory.
- Risks: lock manager, leases, overlay transaction, `WATCH`, sweeper, sealer and entity cache are rewritten. Commands that block hold a thread, so blocking pops need a "would block" return. RocksDB needs its filters, merge operator and indexed batch rebuilt in Rust or C, or it is dropped.
- Phase 2: AL6 to AL8 and T7 finished in Go become the specification for a port, or move into it. Parts of T12 that cancel reads are rebuilt.

**Option 5. A Rust data-plane process, with Go for control, UI and tools.**

- Crossings: 0 on the data path; 6 to 8 µs per control call.
- Replaces: option 4 plus `resp`, `command` and `server`, about 66,200 lines (sum of the figures in this document).
- Oracle: socket-level comparison only.
- Risks: two binaries. The volume of option 4 plus a network layer. No mixed-runtime rules. TiDB and TiKV run this split over gRPC.
- Phase 2: T12 is redone in the new server loop. T14's baselines, taken first, become the comparison target.

**Option 6. The server in Rust as well.**

- Crossings: 0. A different I/O model becomes possible; socket syscalls and goroutine wake-ups take about 85% of GET samples [FF 4, 8].
- Replaces: 77,208 lines and 58,624 test lines. A rough grep found that 7 of 237 Go test files open a socket directly, so most tests would not carry over [FF 9].
- Risks: length. tokio 1.55.0 is current; monoio and glommio have had no release since 2024. compio, also thread-per-core, released 0.19.2 on 2026-08-18.
- Phase 2: T12 is discarded; the rest as in option 5.

**Two side options.** The engine in a sidecar process adds 6.0 to 7.6 µs per unbatched engine call and gives crash isolation only. purego 0.11.3 replaces cgo with `dlopen`; it is beta and gains nothing while grocksdb is linked [FF 7].

### 6.3 What others report

| Project | What it did | What it reports |
| --- | --- | --- |
| Turborepo | About 70,000 lines of Go to Rust in 15 months, staged, comparing outputs | Asynchronous, multi-threaded code did not work across the language boundary; musl linking failed (Vercel, 2024-02-12) |
| InfluxDB 3 | New Rust core, announced November 2020, generally available April 2025 | First open-source edition shipped without a compactor |
| TiDB and TiKV | Go SQL layer, Rust storage, separate processes | Rejected Go for storage over cgo cost and GC jitter (2017-09-26) |
| CockroachDB | The reverse: RocksDB to Pebble in Go | Crossing cost, and profilers that could not see into C++ (2020-09-15) |
| FerretDB 2 | Dropped its own query code for PostgreSQL with DocumentDB | Claims a speedup of more than 20 times (2025-01-23) |

URLs are in section 11. [FF 6.3] and [PR 2] hold the details. No precedent matches NilDB exactly. The closest for the engine is SurrealDB 4.0 and the closest for the parser is `mongosql`.

## 7. Missing features

### 7.1 How the list is merged

Three reports ranked features separately: [RG 6] for Redis, [DG 6] for documents, SQL and time series, [FS 6] across products. The "Ranks" column shows where each put the item (R, D, F), and "-" means it was not ranked there. This order is a merge by judgement:

1. features without which an existing client cannot connect or work;
2. features with public votes or failing gold questions behind them;
3. half-built work that already changes stored bytes or misleads a user;
4. the rest by breadth.

An item drops when it depends on another row. Size: S under a week, M one to three weeks, L three to eight weeks, XL longer, for one engineer with tests on four engines. All sizes are guesses. Layers: P parser, X executor and planner, S storage or key layout, N network and server, B build and process.

### 7.2 Ranked table

| # | Feature | User value | Size | Layer | Ranks |
| ---: | --- | --- | --- | --- | --- |
| 1 | MongoDB wire listener: `OP_MSG`, `hello`, cursors, core commands | Very high. No MongoDB driver connects today | L | N, P | D1, F1 |
| 2 | Lua scripting: `EVAL`, `EVALSHA`, `SCRIPT` | Very high. All six job and lock libraries read send Lua | L | N, X | R1, F2 |
| 3 | Blocking pops and Pub/Sub, on connections another client can write to | Very high. Four of six libraries need a blocking pop, by the verifier's count | L | N | R2, R3, F3 |
| 4 | Joins: `$lookup`, SQL `JOIN` between collections, subqueries | High. All 7 refused gold questions of 60 need one | L | X, P | D2, F7 |
| 5 | Expressions and accumulators: `$expr`, string, math, array, conversion, percentiles | High. 127 of 168 MongoDB operators absent; SQL functions wait on them | L in all, S per group | X, P | D3, D4, D13, F8 |
| 6 | TTL indexes on ordinary collections | High. Sessions, tokens, logs. Refused at `internal/cmddoc/ddl.go:17`. Needs no engine work [F3] | M | S, X | D5, F6 |
| 7 | Atomic document updates: `findAndModify`, positional operators, `arrayFilters`, pipeline updates | High. Counters and queues in ordinary application code | M | X, P | D6, F9 |
| 8 | Graceful shutdown (T12) | High for operators. A busy server can ignore SIGTERM: two load runs did not exit in 60 s (`docs/HANDOVER.md:115`) | M | N, S | - |
| 9 | Hash-field expiry: `HEXPIRE` family, `HGETEX`, `HSETEX` | High. 133 votes on Redis, 95 on Valkey. Needs a time-ordered index or an in-engine filter | M, more on the Rust engines | S, X | R8, F4 |
| 10 | `DOC.ALIAS` and its tests and page (AL6 to AL8) | Medium. Built except for the command; the UI plan waits on it | S to M | N, X | - |
| 11 | TLS, ACL users, SCRAM | High outside loopback. One password, TCP only | M for TLS, L in all | N | R11, F10 |
| 12 | Conditional and batched string writes: `SET IFEQ`, `DELEX`, `MSETEX`, `INCREX` | Medium. Compare-and-set and safe unlock without Lua | S | X | R9, F5 |
| 13 | Window functions and gap filling | High for dashboards. 178, 115 and 101 votes on InfluxDB and TimescaleDB issues | L | X, P | D9, F11 |
| 14 | SQL as a server command | Medium to high. Today SQL runs only in client tools. Also decides whether a Rust SQL parser touches the server | M for today's subset | P, N | D21, F14 |
| 15 | CI, a Linux build and a release artefact | High for every option. No CI, no Dockerfile, no version stamp; the server has never been built on Linux | M each | B | - |
| 16 | Rust default blockers: group commit, compression, read-only open, tombstones, converter | High if the default switches (4.5) | L in all | S | - |
| 17 | HTTP ingest: InfluxDB line protocol, Prometheus remote write 1.0 | Medium. Telegraf and Prometheus could send without new code | M | N, P | F12 |
| 18 | Rollups for time-series collections, `$merge`, `$out` | Medium to high. Only `TS.*` keys have rules | L | X, S | D10, F13 |
| 19 | Vector index with quantization and filters | Medium to high. Every competitor surveyed lists it, though votes are low | L to XL | S, X | R13, F15 |
| 20 | Streams with consumer groups | Medium. 96 cases in resp-compatibility, the largest absent group | L | S, N | R4, F16 |
| 21 | Slow log, latency histograms, metrics endpoint, build id, honest memory fields | Medium. Six or more UI requests depend on them | M | N | R5 in part |
| 22 | Memory cap and disk-full handling | Medium. `used_memory` is the Go heap only | M | S, N | - |
| 23 | Bitmaps and HyperLogLog | Medium. 66 resp-compatibility cases | M | X | R6, R7, F23 |
| 24 | Small generic commands: `COPY`, `LCS`, `OBJECT ENCODING`, `MEMORY USAGE`, `FUNCTION FLUSH`, `CONFIG SET` for Redis names | Medium. The TCL suite stops without the last two | S each | N, X | R5 |
| 25 | String summaries verdict and gate (T7), gates for AL5 and T10 | Medium. The tree already writes the format | S | X, S | - |
| 26 | Interactive transactions | High for MongoDB users, FerretDB's oldest top request. DocumentDB has them; FerretDB does not | XL | S, X, N | D7, F21 |
| 27 | Change streams with resume tokens | Medium to high. Waits on row 1 | L to XL | S, N | D8, F22 |
| 28 | Background index builds | Medium. A build blocks writes to the collection throughout; 105 votes on TimescaleDB | L | S, X | D12, F25 |
| 29 | Baselines against Redis and MongoDB (T14), corrected documents (T13) | Medium. No comparison exists | M, S | B | - |
| 30 | Full-text index with BM25, then hybrid ranking | Medium. `tantivy` 0.27.0 (MIT) exists in Rust | L, then S | S, X, P | D23, F17, F18 |
| 31 | Columnar projection of ordinary collections; `cmd/htapbench` | The HTAP claim for data that is not time series | XL; M | S, X | D11, D26, F19 |
| 32 | Client-side caching, keyspace notifications | Medium. Waits on row 3 | M | N | R10, F24 |
| 33 | Time-series reads: `TS.READ`, `TS.NRANGE`, `TS.NREVRANGE`, `twa` | Low to medium. Redis 8.10 parity | S to M | X, N | D15, F28 |
| 34 | Stages `$facet`, `$bucket`, `$unionWith`, `$replaceRoot`, `$sample`; views; bulk writes | Medium. ORMs and BI tools emit them | S each | X, P | D14, D18, D20 |
| 35 | Partial, hidden and wildcard indexes; secondary indexes on time-series collections | Medium | S to M each | S, X | D17, D19 |
| 36 | `$jsonSchema` validation | Medium | M | X | D16 |
| 37 | ASOF join | Medium for time series; 85 votes. Reuses row 4 | M | X, P | F20 |
| 38 | Geo: compound 2dsphere, geo on time-series collections, `NIL.GEOGROUP` | Low to medium | M | S, X | D25, F26 |
| 39 | `JSON.*` over the document store | Low to medium | M to L | P, X | R12, F27 |
| 40 | Probabilistic types, t-digest first | Low to medium | S to M each | S, X | R13, F29 |
| 41 | Collation and case-insensitive indexes | Low to medium; 11 votes | L | S, X | D22, F30 |
| 42 | UI: verdict on the redesign, `EXPLAIN` with run statistics, O(1) key counts, prefix-seeking `SCAN MATCH` | Medium. 17 server requests are open | L for the UI, M server side | N, X | - |
| 43 | Text to SQL: model choice, grammar-constrained decoding | Medium. Phases 3 to 5 not built | M | P | - |
| 44 | Replication, failover, cluster | High for production, and it changes what NilDB is | XL | S, N | R15 |

Not in the table: `$where`, `$graphLookup`, hashed and 2d indexes, `DUMP` and `RESTORE`, and Redis-only 8.8 to 8.12 additions. [DG 6], [RG 6] and [FS 7] give reasons.

Of the first 14 rows, 2, 3, 6, 8, 9, 10, 11 and 12 need little or no parser work, so a parser move neither helps nor blocks them. Rows 4, 5, 7 and 13 land mostly in the executor: written in Go before options 3 or 4, they would be written twice.

### 7.3 The MongoDB listener in detail

[F7] ran five driver builds (Go 2.11.0 and 2.9.1, Node 8.0.0 and 7.1.1, PyMongo 4.20.3) against a logging mock:

- A plaintext standalone listener needs `OP_QUERY` for the first handshake and `OP_MSG` for the rest. Four of the five drivers open with a legacy hello in `OP_QUERY`.
- It needs six `hello` fields plus `ok`, and nine commands to pass insert, find, `getMore`, early cursor close, update, delete and both counts. SCRAM adds two.
- The newest three drivers accept wire versions 9 to 29. The report suggests advertising 0 to 21, by judgement.
- DocumentDB's Rust gateway (MIT) splits. Framing and command parsing, about 6,500 lines, compiled without any PostgreSQL crate, passed 238 of its unit tests, and served all five drivers in a scratch program. SCRAM checking, cursors and replies depend on PostgreSQL and would be written new.
- The Go planner already takes BSON pipelines (`internal/query/pipeline.go:76`), so commands need no JSON step.

Not tested: `mongosh`, Compass, TLS, compression, transactions, wrong passwords, Java.

### 7.4 Coverage today

- 209 top-level commands: 151 Redis and server, 18 `TS.*`, 40 of NilDB's own. Valkey 9.2.2 (2026-12-09, BSD-3) has 275 commands, 124 of them missing here. Redis 8.12.2 (2026-12-08) has 307, with 156 missing. Set, geo and transaction groups are complete against Valkey [RG 2, 3].
- By command name alone, NilDB can pass at most about 775 of the 1,111 Redis 7.2 cases in resp-compatibility (69.8%). Kvrocks scores 85.6%, Garnet 79.75%, Dragonfly 94.42% [PR 4.2]. The suite was not run against NilDB.
- 23 of 30 query predicates, 14 update operators, 12 of 29 core pipeline stages, 9 of 25 accumulators against MongoDB 9.0 [DG 2.1].
- The SQL front end answers 53 of 60 gold questions and refuses 7 [DG 1.7].

### 7.5 Defects found on the way

| Defect | Where | Found by |
| --- | --- | --- |
| A finished reply waits while the read buffer holds a partial next command | `internal/server/conn.go:118-122` | [RG], confirmed |
| Row families under 256 MiB are never compressed, and a second compaction can undo compression | `internal/store/options.go:64`, `:126-131` | [F2] |
| The sweeper can stay in `sub` for many rounds while expired strings pile up in `meta` | `internal/store/sweeper.go:98-111` | [F3] |
| `HELLO` returns an empty module list, so clients that check for the time-series module find none | - | [RG] |
| Without `requirepass`, any `AUTH` password is accepted | - | [OP 3.6] |
| `maxclients` and `timeout` are printed and never enforced | - | [OP 3.11] |
| `INFO keyspace` and `DBSIZE` scan every key, about 150 ms at 1,000,000 | - | [OP 4.2] |
| A one-host query on pgheap spends about 20 ms finding headers that take 0.3 ms on the other engines | not traced | [F8] |

## 8. Testing and compatibility assets

### 8.1 Go corpora that can judge a port

| Asset | Size | Ready for Rust? |
| --- | --- | --- |
| `internal/sqlfront/testdata/parse` | 95 files | Yes, once the tree dumper, now Go test code (`parser_test.go:24-206`), has a Rust twin |
| `internal/sqlfront/testdata/translate` | 226 cases in 10 files | Needs its schemas exported from Go helpers (`translate_test.go:38-77`) |
| `cmd/nlq-eval/questions.jsonl` | 60 gold queries | Yes |
| SQL refusals, error texts, precedence, binder refusals | 108 + 15 + 54 + 41 rows | Go tables; must become data |
| `internal/doc/testdata` | 349 cases: 163 matcher, 154 update, 32 projection, 101 of them errors | Yes |
| `internal/query` tests | 92 tests, about 414 rows, 7,124 lines | Go only, and they need a store. The cost of turning them into data was not sized |
| `internal/resp` tests | about 220 one-line rows, with every split point | Go tables |
| `internal/keyenc/keyenctest` | 667 lines, seeded BSON generator and comparison oracle | Drives Rust through cgo |
| `internal/tscodec` | 74 tests, 6 fuzz targets | A Rust decoder can be fuzzed on Go-encoded bodies |
| `internal/query/block_diff_test.go`, plan rewrite flags | block plan against row plan, to 1e-12 | Pattern for old against new executor |
| `NILDB_TEST_ENGINE` | runs every package per engine | Yes |
| `rust/conformance` | 29 cases, two configurations per engine, crash simulation | Already Rust |
| `cmd/tsbench compat` | raw replies against Redis, RESP2 and RESP3 | Needs a Redis server |

A Go fuzz target can drive the Go and Rust parsers on the same input on stable toolchains. `cargo-fuzz`, Miri and the Rust sanitizers need nightly, and only stable is installed [RP 7]. Go has 7 fuzz functions and none for RESP [OP 3.15].

### 8.2 Outside suites

| Suite | Licence | Can it run on NilDB today? |
| --- | --- | --- |
| resp-compatibility | MIT | Yes by its documented needs; wants two Python packages |
| Valkey TCL suite; Redis 7.2.4 suite | BSD-3 | No. Setup calls `FUNCTION FLUSH`, which NilDB lacks, then `CONFIG SET` |
| Redis 8 tests | RSALv2, SSPLv1 or AGPLv3 | Not to be copied unless NilDB accepts one of the three |
| Kvrocks Go tests | Apache-2.0 | Portable; they start a Kvrocks binary |
| `mongosql` YAML files | Apache-2.0 | Six files already in the tree |
| FerretDB `compat`, DocumentDB functional tests | Apache-2.0; MIT | No, until a MongoDB listener exists |
| MongoDB driver specification tests | CC BY-NC-SA 3.0 US | Read for ideas; not for a commercial product |
| Dragonfly pytest | DSAL, source-available | Do not copy |
| Elle; Porcupine | EPL-2.0; MIT | With glue code for recording histories |

Running a suite as an outside process differs from copying it [PR 5]. This is an engineering reading of the licences. NilDB has no licence file of its own, so nobody can yet say which borrowed code fits.

### 8.3 Method others use

Turborepo and Readyset ran old and new side by side and compared outputs. FerretDB sends one query to itself and to MongoDB. Turso, FoundationDB, TigerBeetle, SurrealKV and SlateDB use deterministic simulation. NilDB's engines name the file system directly (31 mentions in `rust/lsm`, 9 in `btree`, 44 in `pgheap`) and have no file, clock or thread trait, so simulation needs that seam first [PR 4.4, 4.5].

## 9. Corrections, conflicts and unverified claims

### 9.1 Corrected by verifiers or follow-ups

| Report claim | Correction |
| --- | --- |
| [PA], [Q], [RE], [FF]: a scanned row costs four crossings on the Rust engines | Seven. `nilIter.Key`, `Value` and `Next` each call `Valid` (`internal/store/kv_nil.go:240-264`). Four is RocksDB's count |
| [PA]: RESP framing costs less than a crossing | It costs 10 to 24 times one. The argument against moving it is its share of server CPU |
| [PA]: read the nanoseconds as ratios | Ratios moved up to 2.5 times between runs. Use allocations |
| [ST], [P2]: the LSM stores ten times more per sample | Uncompacted head rows. Compacted ratio 1.0 to 2.3 [F2] |
| [ST]: in-compaction expiry is a blocking gap | A more frequent sweeper held every tested load [F3] |
| [ST]: `TS.MRANGE` at 29.1 s on a read-only LSM checkpoint | Explained by a tail-less read-only store plus range tombstones rebuilt at each open; not rerun since phase 2 |
| [ST]: the LSM is within 10% both ways in September | It loses at most 8.4% and gains up to 11.7% |
| [ST]: no Rust test run on record since October | 245 passed on 2026-12-24. The soak is still unrun |
| [Q]: the matcher is 5% to 12% of a RocksDB scan and the executor a minority | Go's CPU profile on macOS overstates cgo time. By wall clock the matcher is about 29% of that scan [F5] |
| [Q]: eleven internal imports | Twelve |
| [RS]: no run compares the LSM with tuned RocksDB | The September server benchmark did, and [F1] now adds `always` and p99 |
| [RS]: the production rate limiter is auto-tuned | Off by default (`config.go:146`) |
| [RS]: every Redis-on-LSM system tails the RocksDB WAL; Tendis licence unknown; SurrealKV codec not stated | Only Kvrocks was shown to. Tendis is GPL-3.0, tags to 2.8.6. SurrealKV compression is off by default, Snappy available per level |
| [RP]: sqlparser-rs adds 5.8 MB | 2,685,200 bytes total with fat LTO, about 2.3 MB over an empty program |
| [RP]: `turso_parser` has one dependency | Its sibling crates pull `bitflags`, `miette`, `strum`, `thiserror` and others |
| [RP]: 512 KB stacks on macOS; two Rust static libraries cannot link | About 8.4 MB. Two linked and ran with one compiler version |
| [RE]: `chrono` listed without a caveat | Deprecated; RUSTSEC-2026-0543, 2026-11-17 |
| [FF]: thread-per-core runtimes have had no release since 2024 | True of monoio and glommio. compio is thread-per-core and released in 2026 |
| [RG]: five of six libraries need blocking pops | Four; Laravel's `blockFor` defaults to null |
| [RG]: every missing Redis group has a RocksDB precedent | Kvrocks 2.17.0 disables hash-field expiry and lacks CMS, TOPK, vector and array types |
| [DG]: drivers send the legacy hello over `OP_MSG` | Four of five sent it in `OP_QUERY` [F7] |
| [FS]: transactions credited to MongoDB only | DocumentDB implements them (`transaction.rs:65-110`) |
| [OP]: 225 unsafe sites; T9 interrupted; crate 0.25.0 bundles RocksDB 11.13.2 | About 146 outside tests and attributes; T9 finished and its feature was deleted; the published crate pairs with 11.8.1 |
| [PR]: SurrealDB v4.0.2 converts on 2030-01-01; no released permissive Rust Redis on disk | 2030-11-03. MoSunDay/rdb (MIT, RocksDB, 18 stars) exists; none is widely used |
| [CR]: multi-document writes plan over a transaction | The batch exists and no plan reads it [F6] |
| `docs/research/findings/01-prior-art-redis-on-rocksdb.md`: Tidis idle since 2024-01-05 | Committed again, most recently 2026-11-16 [PR 1] |

### 9.2 Conflicts left open

- **LSM against RocksDB on writes.** SET at 32 clients: 70,906 against 72,366 (September), 47,751 against 39,462 (2026-12-24, [FF]), 75,667 against 60,751 (2026-12-25, 1 KiB values, [F1]). Loads, value sizes and the file-growth change differ.
- **Cost of a cgo call.** 15 to 22 ns [FF], 17 to 18 [RE], 21.6 [Q], about 30 when an engine is reached [ST], 84 and then 18 [PA]. The low figures come from quieter runs or empty calls.
- **DataFusion for SQL.** [RE] and [RP] disagree because they ask different questions (3.4).
- **Feature order.** Hash-field expiry is 8th in [RG] and 4th in [FS]; streams are 4th and 16th; conditional writes 9th and 5th. [RG] calls its lower ranks judgement; [FS] uses votes.
- **Compiler.** rustc 1.98.1 (rustup) and 1.99.1 (Homebrew) are both installed. Only the rustup one can target Linux here [OP 3.13].
- **September cgo micro-benchmarks** used simple RocksDB settings; the server benchmark used NilDB's. Quote them separately.

### 9.3 Nobody could check, or nobody measured

- Line and week estimates: 3,500 to 5,500 lines for the LSM gaps, every size in section 7, and any Go-to-Rust line ratio.
- Linux: no server build, test, fsync cost or CPU split. The Rust workspace type-checks for Linux x86_64 with the rustup compiler only.
- Real power loss. Crash tests simulate it inside the engine or kill the process.
- A general one-pass executor in either language; a Rust block executor for time series; concurrency in [F4] and [F5].
- Whether the Rust `s2` crate's coverings equal Go's.
- The RocksDB `WriteBatchWithIndex` path in [F6]; btree and pgheap in [F1], [F2] and [F3].
- Databend's Elastic 2.0 paths: [PR] lists them, and a verifier opened only the root licence.
- That the repository is public [OP]; vector sets still in beta in Redis 8.12; the UI scores (C 126, A 121.5, B 118), which no file records.
- SurrealDB's reason for dropping RocksDB.
- One [F1] round is void. [F3]'s first load client wrote to [F1]'s server by mistake; both reports name the run, and no number here uses it.

### 9.4 Left on disk

Test data and caches under `tmp/rust-pivot` that their authors say can be deleted: `data/followup-3` (17 GB), `data/followup-2` (8.7 GB), `src7` (2.4 GB), `f7` (1.0 GB), `scratch/rust-parsers` (577 MB), and `data/followup-8`. Six test servers from 2026-10-26 still listen on 6482, 6484, 6485, 8282, 8284 and 8285.

## 10. Questions only Arka can answer

Scope of the pivot:

1. Which parser: SQL (P1), the document query language (P2), Redis protocol and commands (P3), or all?
2. Which engine: the storage default (E1), the query executor (E2), or both with the write path (E3)?
3. Does the Go server stay? Options 1 to 4 keep it; 5 and 6 do not.
4. Does RocksDB stay as a supported engine, and must existing RocksDB directories convert or may a new default start empty?
5. Is `--fsync always` with concurrent clients a supported use at the switch, which makes group commit a precondition?
6. May the Rust workspace, with two external crates today, take new dependencies such as `lz4_flex`, `bson` or a C-backed `zstd`?

Order of work:

7. Do AL6 to AL8, T7, T12, T13 and T14 finish in Go first, or fold into the pivot?
8. For T7, does the keep rule mean every engine, or RocksDB on flushed data?
9. May the 151 uncommitted entries be committed before any restructuring?

Product:

10. Is the MongoDB wire protocol in scope, with SCRAM? If so, are interactive transactions required?
11. Should the server accept SQL, and do `nildb-ui` and the tools stay pure Go?
12. Which Redis target: 7.2 (reported today), Valkey 9.2, or Redis 8.12? Is Lua wanted?
13. Is single-node permanent, or should replication shape the engine and log now?
14. Is Linux the deployment target, and may someone use a container or machine to test it?
15. Which error texts are contracts? The two that embed Go library messages will change in Rust.
16. Which licence will NilDB carry? It decides which outside tests and code may be copied.

Permissions and open verdicts:

17. May the T14 installs go ahead (`brew install redis`, a MongoDB container, TSBS), plus nightly Rust and the Python packages for resp-compatibility?
18. Which UI proposal won, and what should happen to PR #7?
19. Which model and configuration should text to SQL use?
20. May the six leftover servers and about 30 GB of test data go?

## 11. Sources

### 11.1 Local raw findings

In `tmp/rust-pivot/research/`. A number after a tag is a section of that file.

| Tag | File | Tag | File |
| --- | --- | --- | --- |
| [S] | `state.md` | [RP] | `rust-parsers.md` |
| [P2] | `phase2.md` | [RE] | `rust-exec.md` |
| [PA] | `parsers.md` | [RS] | `rust-storage.md` |
| [ST] | `storage.md` | [PR] | `prior-art.md` |
| [Q] | `query.md` | [CR] | `critic.md` |
| [RG] | `redis-gap.md` | [F1] | `followup-1.md`, durable writes and tail latency |
| [DG] | `doc-gap.md` | [F2] | `followup-2.md`, stored size |
| [FS] | `feature-sota.md` | [F3] | `followup-3.md`, sweeper against expiry |
| [FF] | `ffi-arch.md` | [F4] | `followup-4.md`, query CPU on the LSM |
| [OP] | `ops.md` | [F5] | `followup-5.md`, Go against Rust loops |
| [F7] | `followup-7.md`, MongoDB listener | [F6] | `followup-6.md`, transactions and geo |
| [F8] | `followup-8.md`, string summaries | | |

Commands and logs are named in each file; logs are in `tmp/rust-pivot/logs/`.

### 11.2 Repository documents

`docs/HANDOVER.md`, `docs/design/rust-engines.md`, `docs/design/architecture.md`, `docs/design/scope-v1.md`, `docs/design/aliasing-and-timeseries.md`, `docs/design/ts-performance-phase2.md`, `docs/design/phase2-decisions-2026-10-21.md`, `bench/results/2026-10-20-*.md`.

### 11.3 Web sources behind the claims above

Opened 2026-12-24 or 2026-12-25 by the reports named; this document did not reopen them. Page dates in parentheses where the page has one. Each report lists more.

Versions, dates and licences of crates: `https://crates.io/api/v1/crates/<name>`.

Parsers [RP], [RE]:

- https://github.com/apache/datafusion-sqlparser-rs (0.64.0, 2026-11-09)
- https://github.com/mongodb/mongosql (last push 2026-12-22)
- https://github.com/mongodb/bson-rust (3.1.0, 2025-11-20)
- https://github.com/tursodatabase/turso (0.8.4, 2026-11-20)
- https://github.com/rosetta-rs/parse-rosetta-rs
- https://datafusion.apache.org/blog/2026/11/29/datafusion-56.0.0 (2026-11-29)
- https://github.com/apache/datafusion/pull/6164 (2023-04-30, Cranelift JIT removed)
- https://rustsec.org/advisories/RUSTSEC-2026-0543.html (2026-11-17)
- https://parquet.apache.org/docs/file-format/types/variantencoding/

Storage [RS], [ST], [F2]:

- https://github.com/fjall-rs/fjall and https://fjall-rs.github.io/post/fjall-3/ (2026-01-02)
- https://github.com/surrealdb/surrealkv (1.4.0, 2026-11-11)
- https://github.com/cberner/redb (5.0.1, 2026-12-02)
- https://github.com/facebook/rocksdb/blob/v11.8.1/db/compaction/compaction_picker.cc#L153 (tag v11.8.1, 2026-08-04)
- https://raw.githubusercontent.com/facebook/rocksdb/v11.8.1/env/io_posix.cc
- https://raw.githubusercontent.com/rust-lang/rust/1.98.1/library/std/src/sys/fs/unix.rs (2026-09-01)

Migrations and prior art [FF], [PR]:

- https://surrealdb.com/docs/running/file-backed.md and https://surrealdb.com/docs/operate/self-hosted/deployment-models.md
- https://vercel.com/blog/finishing-turborepos-migration-from-go-to-rust (2024-02-12)
- https://www.influxdata.com/blog/the-plan-for-influxdb-3-0-open-source/ (updated 2025-05-29)
- https://www.pingcap.com/blog/why-choose-rust-to-develop-tikv/ (2017-09-26)
- https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/ (2020-09-15)
- https://github.com/FerretDB/FerretDB/blob/main/website/blog/2025-01-23-ferretdb-releases-v2-faster-more-compatible-mongodb-alternative.md (2025-01-23)
- https://github.com/ebitengine/purego (0.11.3, 2026-11-03)
- https://github.com/MoSunDay/rdb (0.3.0, September 2026)

Compatibility [PR], [RG], [DG], [F6], [F7]:

- https://github.com/tair-opensource/resp-compatibility and https://tair-opensource.github.io/resp-compatibility/data.json (generated 2026-12-24)
- https://github.com/valkey-io/valkey (9.2.2, 2026-12-09)
- https://github.com/redis/redis (8.12.2, 2026-12-08)
- https://github.com/apache/kvrocks (2.17.0, 2026-09-19)
- https://github.com/documentdb/documentdb (v1.3-0, 2026-12-21; [F7] read HEAD 27aedcc)
- https://github.com/mongodb/specifications (handshake change log to 2026-10-14)
- https://static.crates.io/crates/s2/s2-0.2.0.crate (2026-08-19)
