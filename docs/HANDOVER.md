# NilDB status

Updated 2026-10-21. Read this first. For the column aliasing and time-series work, read `docs/research/findings/11-aliasing-and-time-series.md` (doc 11, the research), `docs/design/aliasing-and-timeseries.md` (the design), `docs/design/aliasing-and-timeseries-build-plan.md` (the build order, ground rules and lead decisions) and `docs/compat/timeseries.md` (what the time-series commands accept and reply). For the natural-language query work, read `docs/research/findings/10-text-to-query.md`. For the server and engines, read `docs/design/scope-v1.md`, `docs/design/build-plan.md`, `docs/design/architecture.md` and `docs/design/rust-engines.md`.

## Done

Merged into `main`, now at 760405d:

| PR | Merged | What it added |
| --- | --- | --- |
| [#1](https://github.com/nil68657/nildb/pull/1) | 2026-09-28 02:06 | Research, design docs, foundation packages, the query engine, `DOC.*` and `NIL.*` |
| [#2](https://github.com/nil68657/nildb/pull/2) | 2026-09-28 03:05 | The Rust LSM-tree and B+-tree engines, their C interface and the Go binding `internal/nilengine` |
| [#3](https://github.com/nil68657/nildb/pull/3) | 2026-09-28 11:35 | The Redis data commands, `ROCKS.*` admin and the `cmd/nildb` server binary |
| [#4](https://github.com/nil68657/nildb/pull/4) | 2026-09-28 16:03 | pgheap, the PostgreSQL-style heap engine |
| [#5](https://github.com/nil68657/nildb/pull/5) | 2026-09-29 | `--engine rocksdb\|lsm\|btree\|pgheap`, the engine interface inside `internal/store`, per-engine tests and benchmarks |
| [#6](https://github.com/nil68657/nildb/pull/6) | 2026-09-29 | `cmd/nildb-ui`, a localhost web console that talks RESP3 to a running server |

## Open

As of 2026-10-07, [PR #7](https://github.com/nil68657/nildb/pull/7) was mergeable and waiting for Arka; this session did not recheck it.
- **Branch:** `nc_nildb_feature_20261001_b1`, commits fe95b80 and a1c94e9.
- **Polish:** clipped table cells with tooltips, pluralised counts, a two-column analytics layout, ops/sec computed from INFO deltas, and closer geo zoom.
- **Fixes:** the Documents view now stacks below 900 px, and the console quotes an argument that ends in a backslash correctly.
- **Checks:** gofmt, go vet, go test, go build and `node --check` pass, and a quoting round-trip test passes 15 of 15. No browser check was run.

## In progress: column aliasing and time series

Arka asked on 2026-10-20: "I want column/case aliasing and seamless performance for time series data." He asked for deep research before any code.

Everything this session wrote is uncommitted on `nc_nildb_feature_20261005_b1`, on top of the natural-language query work below. No commit, push or pull request was made.

### What the session did

1. **Research.** Doc 11 condenses fourteen raw-findings files (`tmp/research-11/`, gitignored) whose authors read the code at 760405d and measured on the M3 Max. It recommends reading A of "aliasing" (the SQL front end accepts aliases, `CASE` and any letter case; the server keeps no field aliases) and a time-series plan in six steps.
2. **Design and build plan.** The design turns doc 11 into contracts: seven new packages, a ninth column family `ts`, byte layouts, the write and read paths, the command surface and the benchmark. The build plan orders the work in six waves of parallel tasks, each ending at an exit gate. Each task's engineer left notes, contract deviations and open items in `tmp/build-notes/w1w2.md` and `tmp/build-notes/w3w4.md` (gitignored); where they differ from the design, the notes describe the code.
3. **Waves 1 and 2**, leaves and foundations: `internal/tscodec` (column codecs), `internal/tzdb` (embedded zone data), `internal/datefn` and the new date operators, `$switch`, `$strftime` and `$$NOW` in `internal/query`; the `internal/sqlfront` lexer, parser, binder and translator, with `cmd/nlq-eval translate`; case-unique DDL and `nlq.Cell`; after-commit hooks and the Redis key-hook option; the `ts` column family, read-only opens of eight-family directories, the time-series knobs and the debug clock; the planner's cost check, streaming `$group`, covered index scans and atomic `Accountant` on ordinary collections; `internal/tsagg`; and time-series options in the catalog. The combined gate passed on all four engines.
4. **Waves 3 and 4**, store and commands: `internal/tsstore`, `cmd/tsbench`, time-series plans and the block executor in `internal/query`, the 18 `TS.*` commands and `NIL.TSADMIN` in `internal/tscmd`, and `DOC.*` and `NIL.*` on time-series collections. The combined gate passed twice on all four engines.
5. **Wave 5**, wiring: `cmd/nildb` opens `tsstore` after the catalog, registers the Redis key hook and the `TS.*` commands, and hands the store to `query`, `cmddoc` and `analytics`. Integration tests load TSBS-shaped data through the built binary. The wave 5 gate passed twice: `make test` (34 packages), `make test-race` over the whole tree, `make test-engines` (35 packages on each engine), `make ui`, and the translator at 53 matches plus 7 pinned refusals.
6. **Wave 6.** W6.1 ran the benchmark on all four engines (below) and put the planner constants it measured on RocksDB into `internal/query/cost.go`. W6.2 wrote `docs/compat/timeseries.md` and its test `internal/tscmd/compat_doc_test.go`, added a paragraph and two package rows to `docs/design/architecture.md`, and updated this file. The wave 6 exit gate passed `FMT`, `make vet` and `make test`. Its second line, the benchmark's correctness assertions, failed on freshness, so the gate removed the cause in `internal/tsstore` and ran W4 again on all four engines with no freshness miss.

### Benchmark

W6.1 ran `cmd/tsbench` on the four engines from 2026-10-20 20:42 to 2026-10-21 05:26. The reports are `bench/results/2026-10-20-rocksdb.md`, `2026-10-20-lsm.md`, `2026-10-20-btree.md` and `2026-10-20-pgheap.md`. Each starts with the scale, the runs and the cause of every missed target, written by hand above the unedited `tsbench all` output, and ends with the wave 6 exit gate's W4 runs. Other agents loaded the machine (load averages 2 to 11), so compare ratios.

| Engine | W1 and W2 data | `TS.MADD` load, samples/s (target) | `DOC.INSERT` load, samples/s | single-groupby-1-1-1 | double-groupby-all | lastpoint | Retention drop per partition |
| --- | --- | --- | --- | --- | --- | --- | --- |
| RocksDB | 4,000 hosts, 2 days | 615,048 (2M) | 1,948,090 | 110 ms | 8,791 ms | 137 ms | 8 to 13 ms |
| LSM | 1,000 hosts, 2 days | 1,131,694 (2M) | 2,962,103 | 14.2 ms | 396 ms | 31.6 ms | 2 to 7 ms |
| B+ tree | 100 hosts, 1 day | 508,337 (0.9M) | 1,369,928 | 1.1 ms | 25.3 ms | 3.0 ms | 12 to 85 ms |
| pgheap | 100 hosts, 1 day | 285,958 (0.35M) | 2,165,948 | 1.7 ms | 45.9 ms | 3.4 ms | 213 to 433 ms, one 2,751 ms |

Ingest is the full load at 1,000 samples per command; each report's targets row prints the best 10-minute sweep run instead, which is why pgheap's row reads "met". Query times are p50 on the `TS.*` path, against targets of 0.5, 100 and 5 ms. The retention target is 2 ms per partition, and on pgheap about 294 ms with the writers' p99 at most 2 times.

- **Ingest.** Every engine missed its target. RocksDB stopped writes 15 times (220 s) under the auto-tuned rate limiter; with `--rate-limiter-auto-tune=no` the stops went away and ingest rose to 747,698 samples/s, and `--manual-wal-flush=yes` gave 610,677.
- **Bytes per sample.** tsbench reports SST growth, which counts head keys not yet compacted away, so it does not measure stored size: 0.607 on RocksDB, 6.0 on the LSM, and nothing on the B+ tree and pgheap. W3.1's figures stand: 0.520 B per sample for the TSBS cpu shape (0.625 on the B+ tree) and 1.044 for single-field `TS.*` series. The B+ tree's data file reached 75.9 GB for about 216 million samples, and the data directory reached 74 and 81 GB in the gate's 30-minute W4 runs; neither W6.1 nor the gate looked into why freed pages are not reused.
- **Queries.** At 40,000 series every `TS.MRANGE` and `TS.MGET` scans all `measurement=cpu` label entries, because `tsstore.Collection.Query` picks the matcher with the fewest listed values rather than the shortest posting list. On the doc and SQL paths, `NIL.AGGREGATE` reads at IO_LOW and `View.Headers` reads every header of a partition. At 1,000 series the B+ tree and pgheap met double-groupby-all and lastpoint on the `TS.*` path. SQL is slowest on every engine: the translator's `{$ifNull: ["$tags.hostname", null]}` group key keeps double-groupby-all off the block executor (32 s on RocksDB) and lastpoint off the lastpoint rewrite, so SQL lastpoint failed `MAXMEM` on every draw. Every cross-check between the three paths agreed.
- **Retention.** `dropPartition` parses every header of the partition before its range delete. On pgheap the writers' p99 rose 54 to 59 times during a drop.
- **HTAP (W4, 40,000 series).** Every engine ran 100K samples/s; RocksDB also ran 500K and part of 1M. `tsstore.sealWindow` holds every head row of a window in memory, so sealing a window of the 500K phases took the server to 20.8 GB RSS. W4 at 500K and above needs a design decision before it runs again, and the design's W4 rates also exceed its own tail budget (about 2 B per sample per hour of tails against `ts-cache-mb` 256). In the gate's two RocksDB W4 runs, once a window of `<db>.__ts` was sealed, `TS.MRANGE` over every series and the `NIL.AGGREGATE` buckets query slowed from seconds to the 60 s client timeout for several minutes: stack samples show their reads waiting in RocksDB's rate limiter (`rate-limiter-mode all-io`, auto-tuned), which bears on the rate-limiter decision under Arka decides.
- **Recovery** (RocksDB, SIGKILL after 30 s of load at 4,000 hosts): the first `PING` came 20.55 s after the restart, and all 24,947,000 acknowledged samples were counted.
- **W5.** `internal/query/cost.go` now holds the constants W5 measured on RocksDB on 2026-10-21: 1090 ns per fetched match, 256 per scanned document and 283 per covered entry (were 1470, 405 and 280), so the planner switches from the index to a rowscan at about 23% selectivity instead of 28%. W5 now times all three on the OLTP read path; through `NIL.AGGREGATE` the rowscan read 11,781 ns, because IO_LOW reads go through the rate limiter. Binding costs 91 to 115 ns per identifier, and 53 gold queries translate and 7 are refused on every engine.
- **Correctness.** Every generated sample was counted and no `TS.*` command was refused admission on any engine. Freshness failed in every W6.1 run that included W4. A probe on RocksDB found every miss was a `NIL.AGGREGATE` error (`snapshot lease expired`, or a full analytics queue), never a stale read: a `NIL.*` view of `<db>.__ts` read the whole head twice, once in `View.readerState` for the clamp and once in `View.Head`. The wave 6 exit gate removed both passes (`internal/tsstore/view.go`, `headscan.go`, `window.go`, `write.go`, `recovery.go`, `collection.go`, with `headseek_test.go`): the clamp reads the last sample only for a key with `RETENTION`, and `Head` seeks to its time range inside each epoch of a window, skipping older rows only in windows where no delete marker was written. W4 at 100K then ran with no miss on every engine, twice on RocksDB and the B+ tree: 123 and 99 marker checks on RocksDB, 522 on the LSM, 516 and 534 on the B+ tree and 405 on pgheap. Away from the post-seal slowdown on RocksDB, the `NIL.AGGREGATE` buckets queries fell from 20 to 60 s at p50 to 2.4 to 8.7 s. A RocksDB run at 500K with 120 s phases, inside one hour window so that no seal ran, had no miss in 42 checks; nothing has run at 1M since the fix.

### Measured during the build

Other agents loaded the machine during several runs, so compare ratios rather than absolute numbers.

- Stored size after a seal, TSBS cpu shape (40 hosts, 10 fields, 6 hours at 10 s): 0.520 B per sample counting body, header and key bytes on RocksDB, the LSM and pgheap, and 0.625 on the B+ tree, whose parts are capped at 980 bytes. 400 single-field `TS.*` series take 1.044 B per sample on every engine. The design's target is 1 B per sample for the wide shape.
- Through `bin/nildb`, `TS.MADD` loaded 864,000 samples in 0.93 s on RocksDB, 0.95 s on the LSM, 1.34 s on the B+ tree and 2.17 s on pgheap; the same data as 86,400 `DOC.INSERT` rows took 1.4 to 1.8 s.
- The six TSBS queries matched a brute-force evaluation on all four engines through `TS.MRANGE`, `TS.MGET` and `TS.MREVRANGE`, `NIL.AGGREGATE`, `DOC.AGGREGATE` and SQL from `sqlfront`, with unsealed rows present, after a restart and on `--readonly`.
- The go-redis v9.22.0 time-series specs pass under RESP2 and RESP3 (34 specs; the 8 for commands not built are skipped), and the port of Kvrocks' time-series tests passes on all four engines.
- `cmd/nlq-eval translate`: 53 of 60 gold queries match SQLite. q35, q45, q59 and q60 need a subquery and q42, q43 and q44 a join from orders to customers; v1 refuses both, with the texts `cmd/nlq-eval/testdata/refusals.json` pins.

### Lead decisions

The lead settled the engineers' questions after waves 2 and 4. The build plan's two "Lead decisions" sections hold the full text.

1. **Translator target.** Every gold query outside `cmd/nlq-eval/testdata/refusals.json` matches SQLite, and the 7 listed ones are refused with their listed texts. This replaced "at least 58 of 60".
2. **Label keys.** A label name with a NUL byte is refused with `TSDB: label names may not contain NUL bytes`: such a name, with a value starting with 0xFF, could share a label-index key with another pair.
3. **Jitter size gate.** The codec gate for jittered timestamps is the value recorded in `internal/tscodec/testdata/sizes.json` plus 10%. Independent 0 to 999 ms jitter costs about 1.25 B per sample in the time column alone, so the planned 1.3 B per sample could not hold.
4. **`SCAN ... TYPE`** compares type names ignoring case, so `SCAN 0 TYPE TSDB-TYPE` finds time-series keys.
5. **Stale comments** that said "eight" column families now say nine.
6. **Zone data.** Go's `zoneinfo.zip` (IANA tz data 2026c, public domain, packaged by Go under BSD-3-Clause) is embedded in `internal/tzdb` on the lead's approval. Arka has not confirmed it.
7. **Lease time.** `NIL.*` reads plan with the lease's creation time, so the TTL bound, `TS.*` key liveness and `$$NOW` are read as of the lease.
8. **Entities created inside `EXEC`.** A view on a transaction lists the series that earlier commands of the same `EXEC` created, so `DOC.*` reads and `DOC.DELETE` see them.

### Rust engine file growth

The wave 4 gate changed the three Rust engines. On APFS, a write that extends a file waits for every `F_FULLFSYNC` in flight on the volume, from any process, so commits that grew a file stalled whenever other processes synced; that failed `TestInterference` on the B+ tree and the LSM in the wave 4 `make test-engines` run. The engines now reserve file space ahead of their writes through `rust/api/src/grow.rs`, in steps of an eighth of the file between 1 MiB and 64 MiB, with `F_PREALLOCATE` on macOS and then `set_len`. The B+ tree pager reserves past the highest page it writes, the LSM creates each WAL with a reservation that it trims on close, and pgheap's WAL segment reserves ahead of its records. `docs/design/rust-engines.md` describes it with the measurements. Off macOS the `F_PREALLOCATE` step does nothing, and that path was not tested on Linux.

### Arka decides

Nothing below changes a default until Arka says so.

1. **Reading B, server-side field aliases** (`DOC.ALIAS`). Not built. Doc 11 section 1 says to build it only if Arka names a client other than nildb-ui that would send friendly names; section 4c has the design for that case.
2. **The rate limiter.** Today's auto-tuned 200 MiB/s limiter stopped head-key ingest in every run above 500K samples/s (doc 11, L12 G1). The knobs exist and default to today's behaviour: `--rate-limiter-auto-tune=no` holds a fixed rate and `--rate-limiter-mode writes-only` stops charging reads. Arka picks a fixed rate, a higher `bg-io-mb-per-sec` or writes-only mode as the new default, or none.
3. **IO_LOW for time-series scans.** `nildb.ts-scan-io-low` defaults to `yes`, which keeps today's analytical profile and runs body-decoding plans on one worker. Doc 11 puts a scan of TSBS chunk bodies at IO_LOW at about 6 s, and design section 9.5 cites L10 M3 for `no`: 710 ms became 84 ms, against 1.55 s at IO_LOW.
4. **The `manual_wal_flush` opt-in.** `--manual-wal-flush=yes` raised one RocksDB writer from 224K to 1.71M commits/s (L11 M6), and a process crash can then lose about 1 s of acknowledged writes of every kind. It is off by default and refused with `--fsync always` and on the Rust engines.
5. **Pipelined commit sharing.** Not built: every pipelined command still commits on its own (design G3). Arka decides whether pipelined single-sample commands may share one commit (doc 11 section 9, question 5).
6. **The baseline installs.** `brew install redis` for Redis 8.10.2, a `mongo:9.0.4` container, the TSBS clones and 1.4 to 36 GB of data (L13). The Redis runs settle provisional rows P2 to P9 of design section 1.3, every error text marked (N) and the RESP2 number text; the MongoDB runs settle P1 and P10; the TSBS clones check that `cmd/tsbench` generates what TSBS generates. `docs/compat/timeseries.md` section 6 lists the full diff. Docker Desktop's Redis on 6379 and MongoDB on 27017 are not these baselines; never point a test at them.
7. **Compression of small row column families.** Row column families stay uncompressed while they are small, because of how per-level compression is set (doc 11 sections 1 and 3). Doc 11 section 9, question 7, asks how they should get compression at small sizes and what happens to existing directories. Nothing is built.
8. **The `zoneinfo.zip` embedding.** Confirm or reverse lead decision 6. Reversing it takes a code change in `internal/tzdb`, which embeds the file with `go:embed`: deleting `zoneinfo.zip` alone breaks the build. The build plan's line that removing the file falls back to the host's zone database does not describe the code as built.

Arka also still picks the natural-language model and configuration (Next steps, item 3).

### Open items from the build

- **Slow `TS.MRANGE` on a read-only LSM checkpoint.** On `--readonly` of an LSM checkpoint, `TS.MRANGE` over 400 series took 29.1 s, against 0.4 to 0.8 s read-write and 0.4 to 0.6 s on the other engines read-only. A read-only `tsstore` builds no tails, so each series read opens its own iterator over the head, and the likely cause is the range tombstones of the seal passes, which every LSM iterator open pays for. The two fixes on the table are scanning the head once per view for tail-less reads, or engine backlog items 1 and 2 below.
- **RocksDB write stall.** With a 32 MiB write buffer, one commit of 100,000 `TS.*` samples (about 6 MB) hung in `DB.Write` for 4 minutes with no CPU (the write buffer manager allows stalls and no flush was scheduled). `tsstore` tests use 160 MiB and the production default is 256 MiB. The settings are in `internal/store/options.go`.
- **The plan's wave 5 gate** still says "translate: at least 58 of 60", and lead decision 1 puts `refusals.json` in `internal/sqlfront/testdata`; the test reads `cmd/nlq-eval/testdata/refusals.json`.
- **Entity cache.** Only tails are evicted, never whole entities, so at very high series counts the entity records alone can pass `nildb.ts-cache-mb`.
- **Small reclaim gaps in `tsstore`.** A series created by an `EXEC` that never commits leaves the pending map only after an hour, when the sweeper prunes it. A row that passed its TTL check and committed after its partition was dropped stays hidden and is removed at the next start.
- **Test harness.** `testutil.Spawn` runs no once-a-second `FlushWAL`, unlike `cmd/nildb`. Under outside `F_FULLFSYNC` load, `TestInterference` on RocksDB failed its p99 check in a synthetic probe (89.6 ms) but passed in every gate run. `go test ./...` also runs the checksummed backup copies under `tmp/nlq-backup-20261005` and `tmp/redis-7.2/cmp`.
- **`tsbench recovery`** (`cmd/tsbench/spawn.go`) has no automated test. W6.1 ran it once on RocksDB (above).
- **Head scans that still read whole windows.** `Collection.scanEntityHead`, which `View.Series` uses for an entity without a complete tail and for every view through a reader, reads every row of each window it covers and filters by entity. In W6.1's run A, a `TS.MADD` sample at or before a series' last timestamp, with the tail evicted, held its key locks through such a scan of 288.9 million rows. `View.Head` still reads the older rows of a window that has held a delete marker. Design section 5.10 says the clamp's head pass runs on a view's first `Clamp` call; since the wave 6 gate it runs on the first call for a key with `RETENTION`.
- **The server's SIGTERM** did not stop it within 60 s after two of the RocksDB W4 runs (W6.1's run B and the gate's run 1), and the run scripts killed it. Neither W6.1 nor the gate looked at what shutdown waits for.

### How to run `tsbench`

`cmd/tsbench` generates TSBS cpu-only data and runs workloads W1 to W5 of design section 10.3 against a running server over RESP2.

1. Build with `make build` (RocksDB) or `make build-engines` (all four engines), then `make tsbench`.
2. Start a server on a fresh data directory: `bin/nildb --dir <empty dir> --engine <e> --rocks-stats --enable-debug-commands`. It listens on 127.0.0.1:6380; check the port is free first. `--enable-debug-commands` lets W3 move the clock with `NIL.DEBUG CLOCK-ADVANCE`.
3. For W5, fill the shop database with `make nlq-eval-load NLQ_SQLITE=<scratch file>` (the default writes `tmp/nlq/shop.db`), or pass `-skip w5`.
4. Run `bin/tsbench all -addr 127.0.0.1:6380 -label <rocksdb|lsm|btree|pgheap> -scale 4000 -duration 48h` (the B+ tree and pgheap at `-scale 100 -duration 24h`), or `make tsbench-run TSBENCH_FLAGS='all -label rocksdb ...'`. The report goes to `bench/results/<date>-<label>.md` unless `-out` says otherwise. `-skip w1,w2,...` skips workloads and `-sweep 0` skips the W1 sweep. W4 takes about 30 minutes per rate. Above 100K samples/s at 40,000 series it can take the server past 20 GB RSS when a window is sealed (`tsstore.sealWindow`), so pass `-rate 100000` on this machine or watch the memory. The server's boolean flags take only the `=` form, as in `--rate-limiter-auto-tune=no`.
5. `all` exits non-zero only when a correctness assertion fails: freshness 0, no admission refusal on a `TS.*` command, and every generated sample counted. It writes the report either way.

`all` runs `FLUSHDB` on Redis databases 0 to 3 and drops `tsbs.cpu`, `tsbs_sweep.cpu`, `tsbs.cpu_ttl`, `tsbs.cpu_live`, `tsbench.oltp` and `tsbench.cost`, so never point it at a server whose data you want. `bin/tsbench recovery -server-bin bin/nildb -server-args "..." -scale N` kills a spawned server mid-load and times the restart. `bin/tsbench <command> -h` lists every flag.

## In progress: natural-language queries (text to SQL)

Arka decided on 2026-10-03: "The tool should be free, use a lightweight Text 2 sql model which performs best."

- **Model:** Arctic-Text2SQL-R1-7B. It is Apache-2.0 and scores 68.5% on BIRD test, 68.9% on BIRD dev and 88.8% on Spider test. llama.cpp's `llama-server` serves it on 127.0.0.1. No paid API is involved.
- **Design:**
  - The model writes one SQLite `SELECT`.
  - Go code in nildb-ui parses it, binds column names to document paths, and translates it to `DOC.FIND`, `DOC.COUNT`, `DOC.DISTINCT` or `NIL.AGGREGATE`.
  - nildb-ui runs EXPLAIN as a dry run, then executes the query read-only.
  - The NilDB server does not change.
  - The full design, sources and phases are in `docs/research/findings/10-text-to-query.md`.
- **Latency risk:** Arctic writes its reasoning before the SQL, so a new question is expected to take 4 to 10 s on the M3 Max. This is an estimate, not a measurement. The report lists the levers:
  - capping or skipping the reasoning
  - speculative decoding with a Qwen2.5-Coder-0.5B or 1.5B draft model
  - caching
  - XiYanSQL-QwenCoder-7B-2504 as the fast alternative (Apache-2.0, 62.13% BIRD dev, short direct-SQL output)

### Local state

Everything below is on branch `nc_nildb_feature_20261005_b1`, cut from origin/main, and uncommitted:
- **`internal/nlq/`** (5 files, 1,258 lines): document sampling, schema rendering, an OmniSQL-style prompt, the llama-server client and tests.
- **`cmd/nlq-eval/`** (3 files, 869 lines):
  - `load` fills a running NilDB and an SQLite copy with a generated shop dataset: 2,000 customers, 10,000 orders and 24,994 order items, from a fixed seed.
  - `run` asks the 60 questions in `questions.jsonl` with the variant `think` or `nothink`, and writes `tmp/nlq/results-<variant>.jsonl`.
- **`Makefile`:**
  - `nlq-model` downloads the Q4_K_M GGUF from huggingface.co/mradermacher and checks its SHA-256.
  - `nlq-serve` runs llama-server on port 8081.
  - `nlq-eval-load` and `nlq-eval` wrap the two `cmd/nlq-eval` modes.
- **`.gitignore`:** adds `models/`.
- **`docs/research/findings/10-text-to-query.md`.**

The file and line counts above are from 2026-10-07; the aliasing and time-series work has since changed `internal/nlq`, `cmd/nlq-eval` and the `Makefile` on the same branch.

On 2026-10-07, `go vet`, `go build ./...` and the tests in `internal/nlq`, `cmd/nlq-eval` and `cmd/nildb-ui` passed. The tests use an in-process NilDB and a fake llama-server.

The first real eval ran on 2026-10-07; the numbers are in section 8 of the report under "Results, phase 1 run". In short:
- Full reasoning: 57 of 60 correct, p50 7.6 s.
- Without reasoning and with generation stopped at the closing SQL fence: 55 of 60 correct, p50 1.26 s and p95 2.79 s.
- The choice of variant goes to Arka under section 8's rule.

Changes made for that run, also uncommitted:
- `nlq.Client.CountTokens` and the reasoning-token columns in `nlq-eval`.
- `nlq.FenceStop` and `nlq-eval -stop-at-fence`. Arctic keeps explaining its query after the SQL block, and stopping at the closing fence removes that text without changing any SQL.

On 2026-10-08 four more files were compared on the same 60 questions; the results are in section 8 under "Model comparison, 2026-10-08":
- Arctic f16, the 14 GB file, scored 55 with and without reasoning, no better than 4-bit, and was slower.
- XiYanSQL-QwenCoder-7B-2504 scored 51 at 1.96 s p50 and 2.34 s p95, or 54 if the parser accepts double-quoted string literals.
- XiYanSQL-QwenCoder-14B-2504 scored 50.
- Kwai-AutoSQL-14B scored 56 without reasoning, at 2.48 s p50 and 3.90 s p95.

Harness changes for that run, also uncommitted:
- the Makefile model table: `NLQ_MODEL` is `arctic-q4`, `arctic-f16`, `xiyan7b-q4`, `xiyan14b-q4` or `kwai14b-q4`, and `NLQ_EVAL_FLAGS` passes extra flags
- `nlq-eval` flags `-prompt-file`, `-system` (with `none`), `-prefill` and `-model-tag`
- XiYanSQL's two templates in `cmd/nlq-eval/prompts/`
- `nlq.ExtractSQL` accepting a bare `SELECT` or `WITH` reply
- `nlq.ChatML` leaving the system turn out when it is empty

All five model files are in `models/` (gitignored, 42.6 GB in total, checksums verified). Delete the ones the decision does not keep.

Everything that was moved from the old `nildb-nlq` worktree is backed up in `tmp/nlq-backup-20261005/`, which is gitignored. This branch starts from `main`, so its console is the pre-PR #7 version until PR #7 merges.

## Next steps

1. Done on 2026-10-07: llama.cpp 0.5.0 is installed from Homebrew.
2. Done on 2026-10-07: the first eval ran, and its results are in section 8 of the report. To repeat it:
   1. Start NilDB with `make run`.
   2. Run `make nlq-serve` and `make nlq-eval-load`.
   3. Run `make nlq-eval NLQ_VARIANT=think` or `NLQ_VARIANT=nothink`.
   4. For the stop-at-fence configurations, run `go run ./cmd/nlq-eval run -variant <v> -stop-at-fence -out tmp/nlq/results-<v>-stop.jsonl`.
3. Arka picks the model and configuration from section 8. The two comparisons give these candidates:
   - Arctic-7B Q4_K_M without reasoning and with the stop: 55 of 60, p95 2.79 s.
   - XiYanSQL-7B: 51 to 54 of 60, p95 2.34 s.
   - Kwai-AutoSQL-14B: 56 of 60, p95 3.90 s.
   - Full-reasoning Arctic: 57 of 60, p95 9.19 s.

   Phase 2 of the report then needs:
   - the schema-to-DDL renderer, now case-unique in `internal/nlq` (built 2026-10-20)
   - the SQL subset parser, binder and translator, with tests, now `internal/sqlfront` (built 2026-10-20; `cmd/nlq-eval run -exec nildb` runs the model's SQL on NilDB)
   - the LLGuidance grammar, not built. Homebrew's llama.cpp 0.5.0 is built without LLGuidance (checked 2026-10-07), so the grammar needs llama.cpp built from source with `-DLLAMA_LLGUIDANCE=ON`.
4. Arka takes the decisions listed under "Arka decides" above.
5. Open a PR for `nc_nildb_feature_20261005_b1` when Arka asks.

### Engine backlog

Unchanged since PR #5, except for the range-tombstone fixes under item 2, which design section 11 keeps here.

1. A true read-only open for the Rust engines: a shared `flock`, no recovery writes and no background threads. Until then, `--readonly` on a Rust engine can write recovery state into the directory.
2. LSM:
   - Run the expiry and dropped-id filters inside the compaction loop.
   - Throttle flush and compaction writes with a token bucket that charges low-priority reads.
   - Range tombstones, in the order `tmp/research-11/gap-3.md` (L11, implication 5) gives: let iterators reuse the version's fragments and merge in only memtable tombstones, filtered by the iterator's bounds; retire a tombstone once a compaction covering every file it overlaps has written to the bottom level; make `Fragments::build` a sort and sweep, O(T log T). Today every iterator open rebuilds fragments in O(T²): 4.2 ms at 1,000 tombstones, 229 ms at 10,000 (doc 11 section 2). The slow read-only `TS.MRANGE` above likely comes from it.
3. pgheap: split large delete-ranges into janitor batches of a few thousand keys. Today a drop sets xmax on every row in one batch under the writer lock. (The `ts` column family already deletes in sub-ranges of at most 4,096 keys from `tsstore`.)
4. Compression in the Rust engines.
5. A pinned-read C call, so values stop being copied twice across cgo.
6. `ROCKS.STATS` on pgheap repeats the engine-wide lines once per column family; fix that.
7. Run pgheap on the phase-1 benchmark workloads: fill, read, seek and mixed at 2,000,000 keys.
8. Run `redis-benchmark` and the Redis TCL compatibility tests. Both need `brew install redis`; ask Arka first.
9. Write `cmd/htapbench`, planned in `docs/design/architecture.md`, and run it per engine.
10. A test for a successful `ROCKS.INGEST`; only its error paths are tested.
11. A real README for the public repo.

## How to build and test

- **Build:**
  - `make build` builds `bin/nildb` for RocksDB only.
  - `make build-engines` builds it with all four engines (`-tags nilengine`).
  - `make ui` builds `bin/nildb-ui`, and `make tsbench` builds `bin/tsbench`.
- **Test:** `make test` runs the default Go suite, `make test-race` runs it under the race detector, `make test-engines` runs it once per engine, and `make rust-test` runs the Rust tests. `PKG` narrows `make test`, `make vet` and `make test-race`; `ENGINE_PKGS` narrows `make test-engines`. The time-series integration tests (`cmd/nildb`) skip only under `-short`.
- **Zone data:** `make tzdb-update` copies `zoneinfo.zip` and its licence from the Go toolchain on `PATH` into `internal/tzdb` and rewrites `version.go`; `INFO server` reports the release as `tzdata_version`.
- **Toolchains:**
  - The Rust toolchain is in `/opt/homebrew/opt/rustup/bin`, and the Makefile finds `cargo` there.
  - Run go commands through the Makefile, which exports the cgo flags for Homebrew RocksDB 11.8.1. Outside it, set `CGO_CFLAGS=-I/opt/homebrew/include CGO_LDFLAGS=-L/opt/homebrew/lib`.
  - The sandbox blocks the Go build cache; run builds and tests outside it, or set `GOCACHE=$TMPDIR/gocache`.

## Environment

- **iCloud copies:** `~/Documents` is synced by iCloud. When files are replaced or deleted, for example by a branch switch, iCloud can leave copies named `name 2.ext`. On 2026-10-06, 26 of them appeared here and broke `go build ./cmd/nildb-ui` with duplicate declarations. They matched known copies and were deleted. On 2026-10-20 three older copies of Cargo build outputs under `rust/target/release` were moved, not deleted, to `tmp/icloud-copies-2026-10-20/`. Every build-plan gate starts with `test -z "$(find . -name '* 2.*' -not -path './models/*' -not -path './tmp/*')"`. Moving the repo out of `~/Documents` would stop this.
- **Ports:** the NilDB dev server is 127.0.0.1:6380, nildb-ui is 127.0.0.1:8090 and llama-server is 127.0.0.1:8081. Docker Desktop runs Redis on 127.0.0.1:6379 and MongoDB on 127.0.0.1:27017; those are not NilDB.
- **Redis tools:** `redis-cli` and `redis-benchmark` are not installed. Ask Arka before running `brew install redis`.
- **The `ts` column family:** the first read-write open by a binary with the ninth family (`ts`) creates it, and from then on an older RocksDB binary cannot open the directory, even at `nildb-layout-1` ("Column families not opened: ts"). Keep a `ROCKS.CHECKPOINT` from before the upgrade to go back; `--readonly` opens such an eight-family checkpoint without changing it.
- **Layout marker:** the batch that creates the first time-series collection, or the first `TS.*` key, writes `nildb-layout-2`; the new binary accepts both markers and an older one refuses `-2`.
- **Stale branches:** local branches from merged PRs are stale and harmless. The local `nc_nildb_feature_20260928_b5` is the pre-rebase copy of PR #6's branch; never push it.

## Rules

- Changes go in through a feature branch named `nc_nildb_feature_YYYYMMDD_bN` and a pull request.
- Never push to `main` and never merge; Arka merges.
- Follow `../AGENTS.md`. Prose follows the no-ai-slop skill.
