# Bhav Rust application

This workspace is the in-progress Rust replacement for Bhav. The current app starts a local Axum server and serves a Rust-generated HTML form.

## Run the app

From `rust/`:

```powershell
cargo run -p bhav-app -- serve
```

Open `http://127.0.0.1:8080`. Enter an INDstocks token in the password field; it is held in memory for this process and is not written to run metadata. `INDSTOCKS_TOKEN` can also provide it at startup. The server rejects non-loopback listeners and cross-origin requests.

The run form and API expose `sample_long_futures` and `dd_nifty_pivot_bb_supertrend_rsi`. The latter streams rolled NIFTY futures for signals and prior-session pivots, loads India VIX daily closes for its volatility filter, and resolves/fetches NIFTY 50 CE/PE option candles at each signal boundary through the async Rust host. Option candle days are cached and fills use only the latest candle no later than the signal timestamp. Both strategies save results beneath `runs/<run-id>/`; provider batches are committed to `cache/indstocks`, and covered windows are reused on later runs. Progress/status snapshots are stored in `runs/.status/`.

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

Historical index candles use INDstocks' NSE index segment code (`NIDX_<security_id>`) or BSE index segment code (`BIDX_<security_id>`), resolved from `source=index`. `NSE_<id>`/`BSE_<id>` returned successful empty responses for index history. A live one-year run of `dd_nifty_pivot_bb_supertrend_rsi` completed for 2025-12-03 through 2026-12-02: 54 streamed futures batches, 93,405 processed candles, and 36 NIFTY 50 option trades. Results are in `runs/da5c84fd-e068-4d0a-8a2e-af8746b5a2da/`; the fetched Delta cache is in `cache/indstocks/`. Remaining migration work includes the Wasmtime Rust/Wasm custom-strategy workflow, translating the other bundled examples, CLI backtest command, Upstox/XLSX parity, full Leptos UI, exchange-calendar/session completeness, Delta conflict/performance gates, plain-Parquet fallback qualification, five-year benchmarks, and final source-tree cutover after migration gates pass.

## Verify

```powershell
cargo fmt --all -- --check
cargo test --workspace -j 1
cargo clippy --workspace --all-targets -- -D warnings
```
