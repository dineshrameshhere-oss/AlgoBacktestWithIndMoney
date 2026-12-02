# Decisions

## ADR-001: Replace the complete app with Rust
Status: accepted (2026-12-02)

Context: The user requested a fully Rust app and explicitly authorized deleting old source that is not needed after the replacement is verified.

Decision: Ship the CLI, API/server, dashboard, market-data/cache layer, backtest engine and custom-strategy runtime from Rust. Remove Python and TypeScript source only after the new app is proven; preserve required data, assets, licenses, user caches and archival results.

Consequences: Maintain the old source as a behavior reference during migration. The current working-tree edits are user inputs and must be accounted for before cutover.

## ADR-002: Optimize five-year one-minute replay
Status: accepted (2026-12-02)

Context: The primary workload is large historical backtests, approximately five years of one-minute bars.

Decision: Use native typed Rust replay and portfolio/metrics code. Measure cold fetch, warm cache, engine and end-to-end performance separately; make no unmeasured speed claims.

Consequences: Avoid per-bar network access, cache scans and JSON serialization. Bound memory and fetch/replay queues.

## ADR-003: User-authored Rust/WASM strategies
Status: accepted (2026-12-02)

Context: The user selected Rust/WASM custom strategies to preserve custom stateful behavior in the Rust-only app.

Decision: Compile Rust strategies to Wasm components hosted by Wasmtime behind a versioned typed ABI; keep strategy state for each run and isolate filesystem/network access.

Consequences: Benchmark plugin callback overhead and set limits from measured behavior.

## ADR-004: Delta Lake first, plain Parquet fallback
Status: accepted (2026-12-02)

Context: The user prefers Parquet files with a Delta transaction log if feasible and plain Parquet otherwise.

Decision: Try native `deltalake` on the supported Windows setup. Use a committed coverage representation in the same Delta transaction as candle rows, including valid empty windows. Verify local atomic commits, retries, conflicts, reader visibility and five-year cache performance. Fall back to plain Parquet with durable coverage metadata and atomic publication if Delta fails its gates. Do not use DuckDB.

Consequences: Use the Delta log, never directory globbing, as the authority for committed cache data. Do not claim atomicity across separate Delta tables. Keep result artifacts Parquet/JSON regardless of cache backend.

## ADR-005: Stream data fetch and replay together
Status: accepted (2026-12-02)

Context: The user requested starting backtests while later date batches are still being fetched.

Decision: Validate and commit bounded date batches as they arrive, then feed immutable chunks to a persistent chronological replay through a bounded queue with backpressure. Keep outputs provisional until full coverage/replay checks pass; show fetch and replay progress. Preserve cache commits when a run fails or is cancelled.

Consequences: Reorder out-of-order fetch completion before replay. Pause at deterministic bar boundaries to resolve/fetch strategy-dependent contracts outside Wasm callbacks, then resume the pending action without advancing strategy state twice. Strict coverage fails by default; an explicit partial-data choice is required for partial results.

## ADR-006: INDstocks date and request semantics
Status: accepted (2026-12-02)

Context: The app uses INDstocks historical and expired-contract data with documented date windows, identifier batch caps and a shared endpoint rate limit.

Decision: User dates are inclusive IST dates; API windows are half-open with the next IST midnight as end. Split calls to the documented per-interval maximum, cap each live/expired identifier batch, and share a five-requests-per-second limiter across endpoints and retries. Validate response identifiers, schema and time bounds before cache commit.

Consequences: A five-year initial fetch remains API-rate-limited. Cache reuse and native replay provide warm-run speed; a provider failure cannot create coverage metadata.

## ADR-007: Complete and reproducible signal calendars
Status: accepted (2026-12-02)

Context: Correct five-year signal completeness depends on NSE/BSE holidays and exceptional sessions.

Decision: Package versioned exchange session calendars and freeze the selected exchange/calendar version in run metadata. Fail strict runs on missing signal sessions/bars by default; offer an explicit partial mode that lists exact gaps and marks every output partial.

Consequences: Never substitute weekdays for an unavailable exchange calendar. A correction applies to new runs; completed runs keep their original calendar version.

## ADR-008: Retain observable workflows and artifacts
Status: accepted (2026-12-02)

Context: The app has CLI, dashboard, provider selection, run status/results and durable output workflows.

Decision: Preserve command/API/result behavior where practical, convert existing examples and generation flows to Rust strategies, and keep completed results and supported market data readable across cutover.

Consequences: The Rust UI/server and output compatibility are part of the migration, not omitted scope.
