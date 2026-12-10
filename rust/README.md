# Bhav Rust application

This workspace is the in-progress Rust replacement for Bhav. The current app starts a local Axum server and serves a Rust-generated HTML form.

## Run the app

From `rust/`:

```powershell
cargo run -p bhav-app -- serve
```

Open `http://127.0.0.1:8080`. Enter an INDstocks token in the password field; it is held in memory for this process and is not written to run metadata. `INDSTOCKS_TOKEN` can also provide it at startup. The server rejects non-loopback listeners and cross-origin requests.

The run form and API expose `sample_long_futures`, `dd_nifty_pivot_bb_supertrend_rsi`, and `dd_nifty_bb_futures_v1` (the Tradetron "DD Nifty BB Futures Signal V1" translation with optional `params` overrides). The options strategies stream rolled NIFTY futures for signals and prior-session pivots, load India VIX daily closes for their volatility filter, and resolve/fetch NIFTY 50 CE/PE option candles at each signal boundary through the async Rust host. Option candle days are cached and fills use only the latest candle no later than the signal timestamp. All strategies save results beneath `runs/<run-id>/`; provider batches are committed to `cache/indstocks`, and covered windows are reused on later runs. Progress/status snapshots are stored in `runs/.status/`.

A parameter sweep over real data runs from the CLI:

```powershell
cargo run -p bhav-app -- backtest --start 2025-04-01 --end 2026-10-29 --token $env:INDSTOCKS_TOKEN
```

It runs the 20 built-in `dd_nifty_bb_futures_v1` variants sequentially, reuses the Delta cache, writes each run under `runs/`, and ranks them in `runs/bb-futures-sweep-summary.json`.

## API

- `GET /api/health`
- `GET /api/settings/credentials`
- `POST /api/settings/credentials/indstocks` with `{"token":"..."}`
- `DELETE /api/settings/credentials/indstocks`
- `POST /api/runs` with `strategy`, `start_date`, `end_date`, `underlying`, and `starting_capital`
- `GET /api/runs` and `GET /api/runs/{id}`
- `DELETE /api/runs/{id}` to cancel an active job
- `GET /api/runs/{id}/results`
- `GET /api/runs/{id}/artifacts/{manifest.json|metrics.json|montecarlo.json|trades.parquet|equity_curve.parquet}`

## Current limits

Historical index candles use INDstocks' NSE index segment code (`NIDX_<security_id>`) or BSE index segment code (`BIDX_<security_id>`), resolved from `source=index`. `NSE_<id>`/`BSE_<id>` returned successful empty responses for index history. INDstocks' historical retention is shorter than five years: expired NIFTY futures/options begin around April 2025 and index 1-minute candles around May 2024, so five-year real-data backtests are not currently possible. A live one-year run of `dd_nifty_pivot_bb_supertrend_rsi` completed for 2025-12-03 through 2026-12-02: 54 streamed futures batches, 93,405 processed candles, and 36 NIFTY 50 option trades. Results are in `runs/da5c84fd-e068-4d0a-8a2e-af8746b5a2da/`; the fetched Delta cache is in `cache/indstocks/`. Remaining migration work includes the Wasmtime Rust/Wasm custom-strategy workflow, translating the other bundled examples, Upstox/XLSX parity, full Leptos UI, exchange-calendar/session completeness, Delta conflict/performance gates, plain-Parquet fallback qualification, and final source-tree cutover after migration gates pass.

## Verify

```powershell
cargo fmt --all -- --check
cargo test --workspace -j 1
cargo clippy --workspace --all-targets -- -D warnings
```

## Run a strategy by name

```powershell
cargo run --release -p bhav-app -- run --list
cargo run --release -p bhav-app -- run bb_h15_sl65_tp180 v21_penetration_guard_recycle
cargo run --release -p bhav-app -- run exit_80_140 --token <fresh-token>
```

Fixed config: capital 10,000, Nifty 50, corrected costs, window 2025-04-01..2026-10-29 (the INDstocks option history; `--start/--end` only narrow it, out-of-window dates are clamped). The token is `--token` or `INDSTOCKS_TOKEN`; on HTTP 401/403 the run stops with an expired-token message. Re-run with a fresh `--token`: cached data is kept. Missing futures data is prefetched in provider-sized windows before the backtest. Use `--release` (debug builds overflow the main-thread stack). Library entry: `bhav_app::run::run_strategy`.

## Performance

- **Cache reads**: `DeltaCandleCache` keeps an in-memory index of the Delta table (built once per process, rebuilt after each `append_batch`). Before, every read re-opened the table and replayed ~4,000 log commits. A full-window single-preset backtest on cached data went from 67 s to ~2 s. Commits made by *another* process while a run is alive are not seen until the next run.
- **Sweeps**: BB-futures variants run on separate tokio tasks, `min(cores, 8)` at once; override with `BHAV_JOBS=n` (`BHAV_JOBS=1` is sequential). Results are returned in input order, so rankings and output files are identical for any job count. `bhav run a b c` prefetches once, then runs the BB-futures presets as one parallel sweep.
- **Builds**: `[profile.release] incremental = true` (one-line edit rebuild ~130 s -> ~55 s). Tried and dropped (no measured gain): `rust-lld` linker, `debug = "line-tables-only"`. Cold builds are dominated by `aws-lc-sys` and the arrow crates pulled in by `deltalake`; no cheap way to drop them.
- **Prefetch** stays sequential: IndMoney pacing (`INDSTOCKS_MIN_REQUEST_SPACING`, 500 ms) already exceeds typical request latency, so concurrent windows would only queue on the limiter.
- Monte Carlo (1,000 sims) and metrics are milliseconds of a ~1.5 s warm run, so they stay single-threaded and the seeded RNG stream is unchanged.
