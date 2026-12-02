# Rust migration map

Goal: replace Bhav's Python service/CLI and TypeScript dashboard with a standalone Rust application, streaming five-year one-minute backtests from INDstocks with Rust/WASM custom strategies.

Approved architecture: native Rust CLI and Axum server, Leptos/Wasm UI, Wasmtime Rust/Wasm strategy components, streaming ordered fetch/replay, Delta Lake cache (Parquet plus transaction log) when its Windows gate passes, otherwise plain Parquet. See [design](../docs/superpowers/specs/2026-12-02-full-rust-backtest-design.md), [decisions](DECISIONS.md), [glossary](GLOSSARY.md), and [dependency research](research/).

## Units

| Wave | Unit | State | Notes |
|---|---|---|---|
| 0 | `bhav/data/` | in progress | Rust has INDstocks date/id batching, response validation, paced retries, streamed batches, index-master lookup, front-month futures discovery and live/expired option catalogue resolution. A local Delta writer supports reads, coverage markers, daily refresh and process-local writer locking. Live auth was accepted, but historical NIFTY index bars were omitted for two tested sessions; use of futures for signal bars needs full run-level integration. Still open: plain-Parquet fallback, Upstox/XLSX/calendar parity, cross-process conflict tests, and performance gates. End state: replace. |
| 0 | `bhav/ai/` | open | Rust strategy generation prompt and validation. |
| 1 | `bhav/engine/` | in progress | Rust `bhav-engine` contains portfolio/cost accounting, bounded batch-by-batch replay with progress and provisional completion, local-time square-off, report metrics, plus the bundled strategy's indicators and signal rules. Same-timestamp equity marks replace provisional rows. Still open: daily data/calendar lookup, async strategy requirements and option fills/marks, warmup parity and Python fixture comparison. |
| 1 | `scripts/` | open | Port or replace sample-data builder if still needed. |
| 2 | `bhav/metrics/` | in progress | Rust report metrics and seeded Monte Carlo are implemented and covered by tests. |
| 3 | `bhav/output/` | in progress | `bhav-output` reads/writes trade and equity Parquet, metrics, optional Monte Carlo and a redacted checksummed manifest, then publishes completed runs by directory rename. |
| 4 | `bhav/` | in progress | `rust/app` starts the local server with `bhav serve`; a CLI backtest command and old command parity remain open. |
| 5 | `bhav/api/` | in progress | Axum accepts/removes an in-memory INDstocks token, starts/cancels bounded date-range runs, exposes status/results/artifacts, persists status snapshots, and updates progress as fetch batches replay. The run path uses Delta coverage to replay cached date windows and fetch missing windows. Only the sample futures strategy is connected so far. |
| UI | `frontend/` | in progress | Rust Axum serves credential entry, sample run form, run progress and results links. Leptos/Wasm dashboard and full existing UI parity remain open. |
| Strategy | examples and docs | in progress | The bundled `dd_nifty_pivot_bb_supertrend_rsi` indicators and signal rules are ported to Rust, but option fills, run-manager integration and hosted Wasmtime/WASM execution remain open; other examples remain open. |

## Open blockers

- Rust-anything recorded the Python CLI help cases after installing the project into `.venv`; this is only a front-door baseline, not full behavior parity. The automated bridge refuses to convert the legacy INDstocks client because its context-manager and exception behavior needs manual Rust design.
- Windows Delta local table creation, cache reads and a batch commit pass integration tests. Concurrent conflict handling, cache refresh idempotence and measured five-year performance remain gates; plain Parquet remains the approved fallback if the Delta path fails those gates.
- The run manager checks date coverage and replays fully cached futures windows; on an incomplete window, it fetches and commits the whole provider window before replay.
- Leptos deployment mode and Wasm component ABI/resource limits need implementation evidence.
- The existing NIFTY options strategy's day-level VIX/pivot inputs and option-contract execution lifecycle remain disconnected from the run manager.
- No successful live NIFTY historical-candle backtest has been verified; the earlier live index route omitted the requested signal series on both tested dates.

## Checkpoints

1. Data/cache foundation: date batching, bounded provider fetch, cache transaction/coverage semantics, streamed ordered chunks, with first-fetch cache commits (partially complete).
2. Native streaming engine and stateful Rust/Wasm plugin host (engine and signals started; options, resolver integration and WASM remain open).
3. Metrics, outputs, API, CLI and Rust UI (metrics/output implemented; app workflows started, legacy parity remains open).
4. Full behavior/performance verification and source cutover. Old source removal is authorized after the replacement is verified.
