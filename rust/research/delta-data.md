# Delta Lake and Rust candle-cache research

## Recommendation

Use the `deltalake` Rust crate as the preferred cache implementation, subject to a Windows integration gate in the project itself. The crate is a native Rust Delta Lake implementation; Rust examples use local `file://` URLs, and the local filesystem backend exists on docs.rs. This is enough to justify a real Windows build/replay experiment, but documentation alone does not prove the app's exact Windows filesystem atomic-commit behavior or the desired throughput. If the app cannot pass those build, correctness, or measured workload gates, keep the cache in ordinary Parquet files with durable coverage metadata.

Do not introduce DuckDB as a dependency or compare it as a candidate. The user's selected decision is Delta first, plain Parquet fallback.

## API and Windows findings

- The current published `deltalake` crate documentation describes local filesystem access through `open_table` and a URL built with `Url::from_directory_path`. [Loading tables](https://delta-io.github.io/delta-rs/latest/usage/loading-table/)
- `LocalFileSystem` is a native `object_store` implementation. Paths follow file URI semantics; Windows reserved filenames, trailing dots, forbidden characters, case-insensitive paths, and path length restrictions can matter. Its documentation also says atomic-write temporary names ending in `#<digits>` are reserved/ignored by listing. Do not construct cache/table paths directly from untrusted instrument labels. [LocalFileSystem docs](https://docs.rs/deltalake/latest/deltalake/logstore/object_store/local/struct.LocalFileSystem.html)
- The `delta-rs` repository's current workspace manifest identifies the project as a native Rust Delta Lake implementation, with Rust 2024 edition and `rust-version = 1.95.0`. The local toolchain observed for this project is newer, but resolve and pin a published crate version and build that exact dependency graph on Windows. The workspace manifest also contains a temporary `cc` pin related to Windows CI/sccache and mimalloc; that does not by itself establish that a normal `deltalake` dependency needs a locally installed C++ compiler. [delta-rs Cargo.toml](https://github.com/delta-io/delta-rs/blob/main/Cargo.toml)
- The release history shows a Rust 1.0.0 release and platform-related fixes, but a repository CI/release badge is not a substitute for testing the target local-storage path. [delta-rs releases](https://github.com/delta-io/delta-rs/releases)

## Transaction, retry, and concurrency semantics

- Delta data files are Parquet; transaction state is a JSON log. A successful transaction becomes visible through its log commit, while data files written by an aborted optimistic transaction may remain as orphan files. Do not treat an orphan Parquet file as cached coverage. [Delta ACID transactions](https://delta-io.github.io/delta-rs/latest/how-delta-lake-works/delta-lake-acid-transactions/)
- Delta uses optimistic concurrency control, not a general single-writer database lock. Its documented transaction guarantees depend on the storage system providing atomic create-if-absent for log commit files. Verify this for the exact local Windows backend, including two processes racing to commit. [Delta ACID transactions](https://delta-io.github.io/delta-rs/latest/how-delta-lake-works/delta-lake-acid-transactions/)
- For safe retries, the Rust docs describe app transaction identifiers recorded in commit properties; if a concurrent write uses the same application ID after the snapshot was loaded, the write is rejected as a `ConcurrentTransaction`. On conflict, refresh the snapshot, check whether the requested batch was already committed, and retry only if it was not. A check-then-write against a newly reopened table URI can reintroduce a race; keep the snapshot used for the transaction. [Idempotent writes](https://delta-io.github.io/delta-rs/latest/usage/writing/idempotent-writes/)
- Avoid assuming transactions span separate Delta tables. If candle data and valid-empty/coverage metadata must commit atomically, place both logical row kinds in one Delta table/transaction (for example, a `record_kind` discriminator and nullable candle fields), or define a recoverable commit protocol and do not claim cross-table atomicity. The mixed-row schema has query complexity; benchmark it. Plain Parquet fallback must independently define how its data file and coverage index become atomically visible.
- Delta-rs write tuning exposes separate bounds for writer concurrency, queued record batches, and per-file upload concurrency. Lowering one does not bound the others. Use the crate's streaming `RecordBatch` writer path and explicitly cap all stages for memory-bounded fetch/replay. [Write tuning variables](https://delta-io.github.io/delta-rs/latest/usage/environment-variables/), [Rust writing guide](https://delta-io.github.io/delta-rs/latest/usage/writing/)

## Table layout and streaming guidance

- A `DeltaTable` load gives a snapshot and file metadata, not candle payloads; reads should prune partitions/files and project only needed columns. The Rust table API has local table reads and the Rust writer consumes Arrow `RecordBatch` values. [Loading tables](https://delta-io.github.io/delta-rs/latest/usage/loading-table/), [Writing Delta Tables](https://delta-io.github.io/delta-rs/latest/usage/writing/)
- Partition pruning is useful only when predicates contain partition columns. File pruning and projected columns can reduce scans. Very fine partitions plus one write per symbol/day risk many tiny Parquet files and expensive log/file metadata; one whole-market file risks poor selectivity. [Working with partitions](https://delta-io.github.io/delta-rs/latest/usage/working-with-partitions/), [Querying Delta tables](https://delta-io.github.io/delta-rs/latest/usage/querying-delta-tables/)
- Benchmark a bounded multi-date write batch and a day/date-range read with the intended five-year mix before fixing partition granularity. Candidate layout: partition by exchange-local `trading_date` (possibly year/month if measured file counts justify it), keep provider, instrument, interval, and record-kind as columns, and write multiple instruments together where API response batches make that practical. Compare selective instrument/date loads, table-open/log replay time, file count, write amplification on refresh, and RSS. This is an implementation hypothesis, not a result proved by the docs.
- For streaming, write cache batches as soon as each provider batch has been fully schema/range/catalogue validated. Then enqueue immutable date chunks into a bounded chronological replay queue; do not wait for the full five-year table or accumulate the whole response in memory. Delta transaction logging is separate from the Rust engine's memory budget; benchmark both together.

## Plain-Parquet fallback

If Delta cannot build or pass concurrent-reader/writer and transactional coverage checks on the supported Windows installation, use Parquet files with explicit coverage records. Keep a stable daily logical key `(provider, instrument, interval, IST date)`, validate before write, write to a temporary path and atomically publish, and use a cross-process writer lock or equivalent protocol for metadata plus file replacement. A zero-row day must have a durable coverage marker; a missing/corrupt file must be treated as uncached. Measure file count and cold/warm selection costs because small-file overhead can dominate.

## Required verification before selecting Delta

1. Pin the actual released crate/API version, `cargo check` and test on the supported Windows target, including a clean user path with spaces and non-ASCII directory names.
2. Create/open a local table, append candle and valid-empty coverage rows, restart the process, and confirm both are visible only after a committed log version.
3. Run concurrent readers while one writer appends and refreshes; force conflicting commits from two independent processes, then check conflict refresh/idempotent retry and absence of duplicate daily keys.
4. Inject failure between Parquet data-file creation and Delta log commit; restart and confirm orphan files do not count as coverage.
5. Benchmark five-year equivalent synthetic one-minute data with cold/warm date and instrument lookups, batched writes, refresh, streaming replay, file count, wall time, and peak RSS. Compare results with the specified plain-Parquet fallback; choose Delta only if it meets correctness and the observed warm-load/write/memory targets.
6. Do not infer network backfill speed from cache benchmark: INDstocks is documented at five data calls per second, so first cold network fetch is still API-rate limited.

## Semantic traps

- Delta transactions guarantee atomic visibility only when the backing object store provides the required atomic log-create primitive; verify local Windows semantics instead of assuming them.
- A failed optimistic commit can leave unreferenced Parquet files. Readers must follow the transaction log, never glob the directory.
- A valid empty API response has no candle rows. Without an explicit committed coverage marker it is indistinguishable from a never-fetched day.
- An idempotent transaction ID is useful only when it identifies a stable logical batch and the write checks/commits against the expected snapshot.
- Separate tables have separate logs and are not a single atomic transaction.
- Date partitioning should use the canonical IST trading date, while timestamps retain their instant/UTC-normalized representation; don't partition by machine-local Windows date.
- More partitions and writer concurrency can increase memory, metadata, file count, and write amplification instead of improving selective reads.

## Primary sources

- [delta-rs repository manifest](https://github.com/delta-io/delta-rs/blob/main/Cargo.toml)
- [delta-rs crate on docs.rs](https://docs.rs/deltalake/latest/deltalake/)
- [LocalFileSystem docs](https://docs.rs/deltalake/latest/deltalake/logstore/object_store/local/struct.LocalFileSystem.html)
- [Loading tables](https://delta-io.github.io/delta-rs/latest/usage/loading-table/)
- [Rust writing guide](https://delta-io.github.io/delta-rs/latest/usage/writing/)
- [Partitions guide](https://delta-io.github.io/delta-rs/latest/usage/working-with-partitions/)
- [Querying tables](https://delta-io.github.io/delta-rs/latest/usage/querying-delta-tables/)
- [Transaction guarantees](https://delta-io.github.io/delta-rs/latest/how-delta-lake-works/delta-lake-acid-transactions/)
- [Idempotent writes](https://delta-io.github.io/delta-rs/latest/usage/writing/idempotent-writes/)
- [Bounded writer settings](https://delta-io.github.io/delta-rs/latest/usage/environment-variables/)
- [delta-rs release history](https://github.com/delta-io/delta-rs/releases)
