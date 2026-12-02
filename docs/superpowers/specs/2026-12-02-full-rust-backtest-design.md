# Full Rust Rewrite for Fast Five-Year Backtests

Status: Draft for approval  
Date: 2026-12-02

## Intent

Turn Bhav into a Rust-only application, with a faster native backtesting engine as the priority. The app should still provide its CLI and browser dashboard, support custom stateful strategies, and run five-year one-minute backtests against INDstocks data. The old Python and TypeScript implementation is kept as a behavior reference until the Rust app has been characterized and verified; it is removed only after the Rust cutover is complete.

## Goals

- Ship the application logic and UI from one Rust workspace: native Rust server/CLI, Axum HTTP service, and a Leptos browser UI compiled to WebAssembly. Generated JS/Wasm glue is build output, not a separate source application.
- Let users author custom strategies in Rust. Compile strategies to WebAssembly components and run them inside a Wasmtime host with a versioned, narrow ABI, per-run state, no inherited environment or filesystem/network access, and configured resource limits.
- Preserve the current strategy lifecycle and trading behavior: start/day/bar/end hooks; spot or futures signals; spot/futures ATM reference; warmup; option resolution; long/short multi-leg positions; tranche closes; daily square-off; costs; metrics; Monte Carlo summary.
- Keep INDstocks as the primary data source, Upstox as an alternate, and the bundled XLSX dataset for offline work. Keep Parquet/JSON backtest outputs. Store cached candles in a local Delta Lake table (Parquet data files plus transaction log) when the Rust implementation works reliably on the supported Windows setup; otherwise use plain Parquet files with explicit coverage metadata.
- Make date-window coverage explicit. Use IST dates, inclusive user start/end dates, UTC-offset-safe epoch-millisecond request bounds, and an exclusive API end timestamp at midnight after each requested window.
- For INDstocks, split requests to the documented per-interval maximum; group at most five live scrip codes or fifty expired trading symbols; share a five-requests-per-second limiter across data endpoints; retry transient failures without exceeding the limit; validate response keys and bounds; sort and deduplicate candles; and never present a truncated range as a complete backtest.
- Stream the fetch and replay as an ordered pipeline: validate and commit bounded date batches to cache as they arrive, then feed chronological candle chunks into a persistent simulation without waiting for the full five-year range. Keep backpressure and a bounded lookahead so memory stays predictable; keep network calls out of per-bar strategy callbacks.
- Keep results deterministic: stable bar ordering, seeded Monte Carlo, stable identifiers/manifest, and documented numeric rules.
- Translate the existing example strategies and Claude-assisted generation into Rust strategy source/component output. The strategy compiler/validator must reject invalid or incompatible artifacts before a run.
- Preserve current run-management flow: configure and queue a run, show status/progress, browse runs, inspect metrics/equity/drawdown/trades, and download output artifacts.

## Non-goals

- No Python runtime or Python strategy compatibility in the shipped application.
- No TypeScript/React source application after cutover.
- No promise that INDstocks has every candle for every instrument/date. If the broker has no data or the token lacks access, show the uncovered symbols/windows and fail or ask the user to continue with an explicit partial-data choice; never silently claim a complete five-year backtest.
- No trading, order placement, margin/SPAN model, or multi-underlying portfolio expansion as part of this migration.
- No unsupported speedup percentage. Establish and publish measured cold-fetch, warm-cache, engine, and end-to-end timings after the Rust path is working.

## Approaches

1. **One Rust workspace (recommended and selected by the user's Rust-only scope):** native engine and server, Leptos/Wasm UI, and Wasmtime strategy components. This keeps the product shape while moving implementation and custom strategies to Rust. It requires a clear plugin ABI and separate native/browser verification.
2. **Rust backend with the existing dashboard:** lower migration risk, but leaves JavaScript/TypeScript in the delivered app and does not satisfy the selected Rust-only scope.
3. **CLI-only Rust rewrite:** simplest deployment, but discards the current dashboard and run workflow.

## Proposed application shape

- `bhav` Rust crate/workspace with modules for domain types/calendar, provider clients, chunk planning and rate limiting, local cache, instrument/expiry resolution, engine/portfolio/costs, strategy host, metrics, artifacts, API/run store, CLI, and UI.
- Axum serves the REST API and the compiled Leptos application. Backtests run as background jobs with cancellation, progress and durable status/result files under the user's Bhav data directory.
- Leptos covers run creation, strategy selection/upload, run list and result detail. The UI submits Rust/Wasm artifacts and configuration; the server never executes uploaded native binaries.
- Strategy components receive compact typed bar/context values and return typed actions. The ABI must avoid JSON serialization for every bar. Component compilation/loading is versioned and cached. Engine reads stay native Rust and are not exposed to the plugin as network or filesystem operations.
- Candle data is normalized into typed OHLCV records with source timestamps converted once to IST-aware instants. Batched fetch and disk caching are separate from the deterministic replay loop.
- A per-run data coordinator merges cache hits with missing-window fetches, validates each complete date batch, commits its candles and coverage, then publishes immutable chunks to the simulation in strict timestamp order. Fetch workers may finish out of order; the coordinator buffers only up to a configured bound and applies backpressure when replay falls behind. Simulation and strategy state persist across chunks. Keep run artifacts provisional in a temporary run directory while streaming; publish final results only after all requested signal coverage and replay checks succeed, or mark them explicitly `partial` when the user opted into partial data. On cancellation or failure, retain committed cache batches and mark the run interrupted/failed without exposing provisional results as complete.
- Strategy-dependent option/futures requirements may become known only during replay. At a deterministic bar boundary, the Wasm strategy emits typed requirements through the host ABI; the native coordinator pauses advancement, resolves and coalesces contracts, fetches and validates the required bounded date window outside the callback, then resumes the pending action without re-invoking or advancing the strategy hook. Keep strategy state, exactly-once callback semantics, fill ordering and stale-mark rules stable. Coalesce requests by provider limits and apply the same validation, coverage and bounded-buffer rules.
- Use the native Rust `deltalake` implementation for a local Delta Lake table: Parquet data files with a transaction log. Validate that current crate versions build on Windows and that local commits, concurrent readers, conflict handling, and retries behave correctly. Benchmark actual five-year app access patterns: batched writes, cold cache load, warm repeated range load, selective symbol/date lookup, storage size, peak memory, and concurrent readers. If the Rust Delta implementation cannot meet Windows build, correctness, or measured performance requirements, fall back to plain Parquet files with explicit coverage metadata. Keep final run artifacts in Parquet/JSON either way.
- Both storage modes expose the same daily logical cache key: provider, instrument, interval and IST date. API calls may cover up to the provider's full allowed window, then split the successful response into per-day cache entries; this lets overlapping backtest ranges reuse already-fetched dates. Refresh is scoped to selected provider/instrument/interval/date range and replaces only those days.
- Assign each candle to an IST date by converting its instant to `Asia/Kolkata`; an instant exactly at 00:00 belongs to the new date. Store/sort timestamps as instants and make provider request windows half-open `[start, end)`. If a refresh succeeds and validates, replace the affected days completely; never merge old candles into a refreshed response.
- Delta Lake commits candle rows and explicit coverage rows—including valid zero-row days—in one transaction so data and coverage become visible together. Use stable transaction/application metadata for retries; on a concurrent commit conflict, refresh the table snapshot and retry only after checking whether the intended daily keys were already committed. If plain Parquet fallback is required, write one file per daily key through a temporary path and atomic rename, plus durable coverage metadata; missing/corrupt files are uncached and fetched again.
- Before caching, require a successful HTTP response and valid response schema, reject candles outside the requested half-open range and unexpected response keys, and validate identifiers from the provider's instruments/contracts catalogue. For a catalogue-validated identifier, a missing key in a successful response is a valid empty window; an HTTP/API failure or invalid response commits no coverage for any symbol in that request batch.
- The server batches cache writes through an application-owned writer queue; independent runs read committed table snapshots concurrently. Verify local Delta transaction-log atomicity and conflict behavior across processes on Windows. Plain Parquet fallback uses a cross-process cache-root writer lock and immutable committed daily files. Surface lock/commit conflicts clearly and never expose partially refreshed data.
- On startup, validate committed daily entries; ignore incomplete temporary files and mark corrupt entries uncached. Never delete old cache files during cutover.

## INDstocks request and completeness rules

The official docs state that start is inclusive and end is exclusive, request epochs are milliseconds, and candle `ts` is epoch seconds. For 1–30 minute candles the maximum request span is seven days; 60–240 minute candles fifteen days; daily, weekly and monthly up to one year. Live requests accept at most five scrip codes; expired requests accept at most fifty trading symbols. Data API limit is five calls/second. The client will generate contiguous half-open request windows from the user's date range, with no gap or overlap, and track every window/symbol until it succeeds or surfaces a clear error. Five years is a user date range, not a guarantee that every contract exists for every day; the UI/report will show requested span, covered span, absent contracts and provider errors.

## Trading calendar and candle completeness

- Package versioned NSE and BSE cash/derivatives trading-session calendars built from each exchange's annual trading-holiday notices. Include regular session open/close times and explicit exceptional sessions/closures. Record the selected exchange and calendar version in every run manifest. Calendar dates are interpreted in IST.
- Resolve calendar authority from the selected underlying's exchange in the instrument catalogue. If signal futures are used, their exchange must match; reject a fixed or rolled signal contract on another exchange. A run uses one exchange calendar for all signal series.
- INDstocks `ts` labels the candle open; intraday candles represent `[ts, ts + interval)` and are anchored to the 09:15 IST session open. A regular 1-minute session from 09:15 through 15:30 therefore expects open timestamps 09:15 through 15:29. Exceptional/short sessions use the calendar artifact's explicit session bounds and the same open-time rule. Each provider adapter must normalize to candle-open instants before coverage checking.
- The initial calendar data must cover the five-year lookback supported by the release and the current calendar year. If a user selects a date outside the bundled calendar's coverage, stop with a clear calendar-update error; never silently substitute weekdays for a verified exchange calendar. Update bundled calendar data from the exchanges' published notices and retain prior versions for reproducibility.
- Every run freezes the latest bundled calendar version used when it starts; completed runs always retain that version and their coverage classification. A new run uses the latest bundled version. Updating an exchange calendar affects new runs only; to use a correction, the user reruns the backtest rather than mutating an existing result.
- Validate each signal date batch against its scheduled session before sending it to replay. Missing signal sessions or intraday gaps stop a default strict run; an explicit `allow_partial_data` choice permits replay of available candles, sets the run status to `partial`, lists exact missing dates/times, and shows the warning beside every result. Since streaming can discover gaps after replay has begun, keep outputs provisional until the whole range has passed coverage checks; never publish a partial run as complete.
- A known, catalogue-validated option contract with no candles in a successful response is a valid empty option window: an attempted entry cannot fill, and an open position uses the existing stale-mark fallback. Report the absent option window and stale mark. Do not treat missing signal candles as equivalent to illiquid-option emptiness.
- A failed HTTP/API response, invalid schema, unvalidated identifier, unexpected response key, or out-of-window candle commits no cache coverage for that request batch. For a valid successful response, an absent key for a catalogue-validated option is an empty window; an absent signal key is missing signal coverage and follows the strict/explicit-partial rule above.

## Performance and measurement

- Main expected gain: compile the bar loop and portfolio/metrics work to native Rust; replace repeated DataFrame row construction and filtering with typed, indexed candle chunks.
- Streaming cache-first flow: begin replay as soon as the first validated chronological chunk and its needed option data are ready; fetch subsequent missing windows concurrently within provider limits. No HTTP request or cache file/table scan should occur for every bar. Bound in-flight chunks and option lookahead so five-year ranges do not require the full dataset in memory.
- Use bounded async fetching that respects 5 data calls/second and endpoint symbol caps. Parallelize CPU-only tasks and independent run jobs; preserve each run's bar ordering and output determinism. Stream user-visible progress for fetched/validated dates and replayed dates/bars, clearly labelled provisional until final completeness checks pass.
- Keep Wasm strategy state resident for the run and call through a compact scalar/buffer ABI. Benchmark callback cost against a native built-in strategy and require the plugin overhead to fit the measured backtest budget before claiming the interface is suitable for ~one million one-minute callbacks.
- Record a Python baseline on the bundled sample and representative synthetic five-year data where broker data is unavailable. Report data-fetch (cold), cache load, simulation, output and total wall time separately. Live INDstocks checks require a user token; fixture-based request/response tests are the default verification path.

## Compatibility and cutover

- Preserve date interpretation, fill/mark rules, costs, warmup, square-off, metrics schema and run result files unless a documented decision explicitly changes them.
- Preserve the existing CLI command names, ordinary flags, REST route names, result response fields, and run artifact formats where practical. Add a versioned strategy artifact path for Rust/Wasm; do not preserve the Python strategy upload contract.
- Existing strategy files change from Python source to Rust source/Wasm component. Convert every bundled example, including the INDstocks futures example, and update CLI, UI, README, strategy guide and AI prompt. Existing completed run artifacts remain readable; Python strategy files retained with historical runs are archival and are never executed.
- Keep the current eight supported underlyings and the current resolver behavior. Request/cache only the signal candles and option/futures contracts the configured run and strategy resolve; do not download the entire market or every strike to claim coverage.
- Runs and caches remain local and durable across restarts. Mark an interrupted in-progress run as interrupted on next startup; keep completed results. Cache historical windows indefinitely by provider/symbol/interval/window, support an explicit refresh, and never delete the old cache during migration. Write new partitions atomically and keep separate coverage metadata so a valid empty window differs from a window never fetched.
- Keep original files and any already-present working-tree edits intact as migration evidence until recorded behavior and Rust verification pass. Remove old source trees and packaging only at final cutover, retaining sample market data, licenses, required static assets, and user data/cache formats.
- Do not commit or print tokens. Accept credentials from environment or the UI, redact them from logs/manifests, and do not persist them in run artifacts.

## Verification

- Characterize the current app's documented CLI/API behavior and examples before deleting original code.
- Add date planner cases for exact 7-day/15-day/1-year boundaries, leap days, inclusive user dates, exclusive end timestamp, ranges longer than the maximum, zero-length/reversed ranges, and no gaps or duplicates across adjacent windows.
- Verify streaming with out-of-order batch completion, bounded queue/backpressure, cache hit/miss mixtures, strict chronological replay across chunk boundaries, persistent strategy state, stateful option requirements discovered mid-chunk, coordinator pause/resume with exactly-once callbacks, fetch/replay progress, cancellation, retry, and a late-discovered signal gap. Confirm committed cache batches survive failure while provisional run artifacts are never presented as complete.
- Verify official NSE/BSE session fixtures, including holidays, weekends, exceptional sessions, timezone midnight boundaries, unsupported calendar years, and a five-year warmup/session list. Include calendar version and expected signal timestamps in run metadata.
- Exercise mocked INDstocks live/expired responses, 5/50-symbol limits, rate limiting, transient retry, absent response keys, unsorted/duplicate candles, empty windows, token expiry errors, and coverage reporting.
- Translate current engine edge cases and example strategies; compare trade sequence, equity, costs and metrics against recorded Python results on the same local fixtures. Do not edit a recorded case to make a mismatch pass.
- Run deterministic synthetic five-year replay and benchmark cold fetch, cache replay, native engine, and Wasm strategy callbacks. Build/test native Windows target and browser WASM target separately; run Rust formatting, clippy with warnings denied, unit/integration tests and end-to-end API/UI checks.
- Benchmark Delta Lake on Windows using the same five-year cache fixture, including cold/warm loads, batched writes, concurrent readers, and retry/conflict behavior. If it fails build, correctness, or performance requirements, verify the plain-Parquet fallback and publish measured results and the chosen writer policy.
- Preserve user modifications seen in the working tree while migrating them; inspect and account for each before cutover.

## Builder calls pending evidence

- Exact Leptos rendering mode and server/UI crate layout, based on current Windows WASM toolchain and deployment constraints.
- Rust/Wasm component ABI and maximum plugin resource budget, based on a callback benchmark.
- Whether the current `deltalake` crate supports all required local Windows operations and meets cache performance goals; otherwise use plain Parquet with coverage metadata.

The user selected Delta Lake (Parquet plus transaction log) as the preferred cache and plain Parquet as the fallback if Delta is not viable. The builder review's cache and data-quality questions are resolved with a daily cache key, atomic committed coverage, explicit per-range refresh, Windows transaction/conflict validation, strict signal coverage by default, an explicit partial-data mode, and versioned exchange calendars. Wasm callback overhead remains a measured engineering choice.

## Primary references

- INDstocks [Historical Data API](https://api-docs.indstocks.com/historicalData/): timestamp inclusivity, interval windows, and live/expired identifier batch caps.
- INDstocks [API Conventions](https://api-docs.indstocks.com/conventions/): shared data endpoint limit of five requests per second.
- NSE [2025 capital-market trading holiday circular](https://nsearchives.nseindia.com/content/circulars/CMTR65587.pdf) and [2026 capital-market trading holiday circular](https://nsearchives.nseindia.com/content/circulars/CMTR71775.pdf): primary-source examples for packaged, versioned session calendars.
- Native Rust [delta-rs project](https://github.com/delta-io/delta-rs) and [crate documentation](https://docs.rs/deltalake/latest/deltalake/): local Delta tables, Rust API and supported storage backends. Windows local commit/conflict semantics remain an implementation verification requirement.
- Delta Lake [transaction guarantees](https://delta-io.github.io/delta-rs/latest/how-delta-lake-works/delta-lake-acid-transactions/) and [Rust writing guide](https://delta-io.github.io/delta-rs/latest/usage/writing/): transaction log commits and Parquet writes.
- Leptos [SSR guidance](https://book.leptos.dev/ssr/index.html) and [server functions](https://book.leptos.dev/server/25_server_functions.html).
- Wasmtime [WASI context](https://docs.rs/wasmtime-wasi/latest/wasmtime_wasi/struct.WasiCtxBuilder.html), [store limits](https://docs.rs/wasmtime/latest/wasmtime/struct.Store.html), and [platform support](https://docs.wasmtime.dev/stability-tiers.html).
- Rust [Polars Parquet scanning](https://docs.rs/polars/latest/polars/docs/lazy/) and [Calamine XLSX support](https://docs.rs/calamine/latest/calamine/).
