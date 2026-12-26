# Arka's decisions after the time-series build, 2026-10-21

On 2026-10-21 Arka answered the open questions from the aliasing and time-series build with: "Implement all. 1. server-side 2. Yes 3. Yes 4. Reduce it further, maybe bloom filter based scans have helped 5. Yes 6. Yes, perform baseline testing". The numbered items answer the list in the build's final report, in that order. This file records how each answer is read; phase 2 implements all of it.

1. **Server-side field aliases (reading B).** Build database-level aliases as findings doc 11 section 4c describes: `DOC.ALIAS ADD|DROP|LIST`, stored in the catalog behind a feature marker, and resolved when a filter, projection, sort, pipeline or index spec is compiled, never per document. Alias lookup ignores letter case at compile time, so `City`, `CITY` and `city` all reach the alias `city`. Stored field names stay byte-exact, because folding at runtime costs 17 to 20% per lookup (doc 11 section 2). The nlq schema renderer shows aliases, and the SQL binder resolves them.
2. **Zone data.** Keep Go's embedded `zoneinfo.zip`. Arka confirmed the lead's approval recorded in design section 1, G6.
3. **Rate limiter.** Turn the auto-tuned rate limiter off by default. In the 2026-10-20 run this raised RocksDB `TS.MADD` ingest from 615,048 to 747,698 samples/s and took write stops from 15 to 0.
4. **Time-series scan latency.** Reduce it further:
   - time-series scans stop using IO_LOW by default;
   - add bloom-filter pruning where it skips work, for example prefix blooms on the `ts` column family for per-series seeks and per-chunk or per-label filters, kept only where a measurement shows a gain;
   - fix every slow path the benchmark recorded: label filters that start from the matcher with the fewest values instead of the smallest posting list, the SQL translator's `$ifNull` group key that blocks header answers, SQL lastpoint failing on every draw, `sealWindow` loading a whole window into memory, per-series head scans on tail-less reads (29 s `TS.MRANGE` on a read-only LSM checkpoint), queries over every series slowing after a seal, and the server not stopping within 60 s of SIGTERM.
5. **Fast-write opt-in.** Offer `manual_wal_flush` as an opt-in mode that can lose about one second of acknowledged writes on a crash. The default stays durable.
6. **Baselines.** Install Redis 8 with its time-series module (Homebrew), run a throwaway MongoDB 9 container on a spare port (never the existing Docker containers on 6379 and 27017), and clone the TSBS tools. Run the same workloads on Redis, MongoDB and NilDB on this Mac, and settle the provisional rows of design section 1.3 against Redis's real replies.

Engineering defaults, unchanged: no commits or pushes without Arka's go-ahead, no merges, prose by the no-ai-slop skill.
