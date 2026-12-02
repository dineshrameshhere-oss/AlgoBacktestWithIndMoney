# Rust-only Bhav Application Implementation Plan

> **For agentic workers:** Execute this plan task-by-task with `superpowers:executing-plans`. Each Rust behavior change follows TDD and stays behind the original app until the evidence and user-only decisions permit cutover.

**Goal:** Replace the Python/TypeScript Bhav app with a Rust application that accepts an INDstocks token, caches date-batched data, streams five-year backtests, translates supported strategies to Rust/WASM, and preserves the user workflows and results.

**Architecture:** One Rust workspace with focused crates for data, engine/portfolio, strategies, outputs, API/CLI and the Leptos UI. Axum runs bounded background jobs; typed candle batches are validated and cached transactionally before chronological strategy replay. Delta Lake is the preferred cache while Windows correctness and measured performance pass; plain Parquet is the fallback.

**Tech Stack:** Rust 2024, Tokio, reqwest, chrono/chrono-tz, native delta-rs, Arrow/Parquet, Axum, Clap, Leptos, Wasmtime component model, serde.

**Spec:** `docs/superpowers/specs/2026-12-02-full-rust-backtest-design.md` (accepted)

## Global Constraints

- Dates from users are inclusive IST dates; provider windows are half-open and use epoch milliseconds.
- INDstocks limits remain exact: live batches at most 5 IDs, expired batches at most 50, rate limit no more than 5 data calls per second including retries.
- Fetching and replay use bounded memory and backpressure; replay order is deterministic across chunks and strategy state persists.
- Candle rows and their coverage markers commit atomically; absent signal data cannot be represented as valid empty data.
- Run output stays provisional until requested signal coverage is verified; partial output requires an explicit setting and is labelled partial.
- Never store or print credentials. API credentials are accepted through environment and the Rust UI and redacted from logs and artifacts.
- Keep original files and all user changes until behavior, correctness, performance and obligation gates pass. Never decide obligations on the user's behalf.
- No DuckDB. Delta Lake is preferred only while Windows correctness and five-year cache benchmarks pass; otherwise use plain Parquet with durable coverage metadata.

## Review Focus

- A token expiry, unauthorized response, retry, or rate-limit response must not leak the credential or create cache coverage.
- A missing signal key, valid empty option window, and invalid/unvalidated identifier must remain distinct.
- Windows crossing weekends, exchange holidays, IST midnight, leap day and provider-window limits must have no date gaps or false signal completeness.
- Fetch chunks completing out of order must never reorder or re-invoke stateful strategy callbacks; a strategy failure keeps the run provisional.
- A cache refresh or concurrent writer failure must not expose mixed old/new rows or mark an incomplete request as covered.

## Milestones

### Task 1: Portfolio accounting and transaction costs

**Files:** Create `rust/bhav-engine`; tests model averages, directional fills, costs, partial closes, stale marks and exposure. Port all behavior from `bhav/engine/portfolio.py` and `costs.py` with stable serde output types.

**Produces:** `Portfolio::{open,close,mark,total_costs}`, `Position`, `Trade`, `IndianCostModel`, and `CostBreakdown`.

### Task 2: Readable, refreshable cache with strict coverage

Extend `bhav-data` with cache read/filter APIs, daily-key replacement and stable transaction IDs; add a plain-Parquet fallback behind the same interface. Test repeated writes, partial failures, corruption, refresh isolation, empty coverage and concurrent readers/writers on Windows.

**Produces:** `CandleStore` methods to load/commit/refresh daily chunks and inspect coverage.

### Task 3: Instruments, workbooks, futures, providers and exchange calendar

Translate the current option/futures resolver, Excel data source, provider differences, supported underlyings/lot sizes and versioned NSE/BSE sessions. Preserve error and expiry behavior from existing tests and examples.

**Produces:** typed instrument catalogue, date-scoped resolver, `TradingCalendar`, and provider adapter traits.

### Task 4: Stateful backtest engine and native strategy API

Port `BarEngine`, `Context`, warmup, square-off, marks, cash/affordability, partial close, signal source, futures ATM and roll handling. Consume chronological async candle chunks and emit bounded progress. Compare trades/equity against existing Python fixture cases.

**Produces:** `BacktestConfig`, `Strategy`, `StrategyContext`, `run_streaming` integrated with reader, resolver, portfolio and cancellation/progress.

### Task 5: Rust/WASM strategy workflow and bundled strategy translation

Define and version a compact stateful ABI; host modules under Wasmtime with fuel/memory limits and no ambient network/filesystem. Translate every bundled example and the user's `dd_nifty_pivot_bb_supertrend_rsi` example with indicator parity cases. Implement strategy validation/generation prompts in Rust.

**Produces:** strategy picker metadata, upload/compile/validate workflow and safe Wasm runtime.

### Task 6: Metrics and durable artifacts

Port report metrics and deterministic Monte Carlo, then write/read Parquet/JSON result artifacts and manifests including calendar, coverage and strategy versions. Verify existing trade/equity/result field compatibility.

**Produces:** Rust result schema and artifact reader/writer.

### Task 7: CLI and API run manager

Preserve command names/flags and HTTP route/body behavior. Support safe token configuration, create/list/get/cancel runs, streamed status/progress and result/artifact endpoints. Keep credentials out of returned errors.

**Produces:** `rust/app` Axum server, CLI and persistent run manager.

### Task 8: Rust UI and end-to-end run creation/results workflows

Replace React pages with Leptos UI: token entry/configuration, provider/instrument/strategy/date selection, run list/progress, results charts/trades and artifact download. Verify API/UI workflows against the built app.

### Task 9: Five-year correctness and performance gates

Run fixture-backed full behavioral replay, live INDstocks check when usable credentials remain valid, synthetic five-year one-minute benchmarks for fetch/cache/engine/output/total, Windows Delta conflict/read tests, Wasm overhead and native/browser builds. Publish measured timings and all mismatches.

### Task 10: Obligations review and safe cutover

Run full Rust-anything app replay, every unit gate, obligations check, full review and lift checklist. Present unresolved obligations to the user for individual decisions. Generate `rust/cutover.sh`; remove old app implementation only after every gate and user decision permits it. Preserve sample data, licenses, user data and historical result files.

## Execution State

The approved design and ADRs are the user's accepted architecture. The initial Rust data foundation exists; Task 1 is the next implementation milestone. Existing application source and current working-tree edits are protected inputs, not cleanup targets.
