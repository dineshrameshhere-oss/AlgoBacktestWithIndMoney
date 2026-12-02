# Glossary

| Existing term | Meaning | Rust name / module |
|---|---|---|
| Underlying | Supported index/instrument key traded as the backtest signal/reference | `Underlying`, `bhav_data::instruments` |
| Candle / bar | OHLCV data point timestamped at candle open | `Candle`, `bhav_data::market_data` |
| IST date | Trading/cache day determined by converting the candle instant to Asia/Kolkata | `TradingDate`, `bhav_data::time` |
| Request window | Half-open provider interval `[start, end)` in epoch milliseconds | `RequestWindow`, `bhav_data::planner` |
| Live scrip code | Provider identifier for an active contract/instrument | `InstrumentId`, `bhav_data::provider` |
| Expired trading symbol | Provider identifier for a historical expired contract | `InstrumentId`, `bhav_data::provider` |
| Coverage | Durable statement that a provider/instrument/interval/IST date was successfully fetched, including valid empty responses | `CoverageRecord`, `bhav_data::cache` |
| Delta table | Parquet files indexed by a transaction log; only committed log entries are readable | `DeltaCache`, `bhav_data::cache::delta` |
| Streaming chunk | Validated, immutable, chronological set of bars for a bounded replay segment | `ReplayChunk`, `bhav_engine::stream` |
| Partial run | Explicitly allowed replay with listed missing signal dates/timestamps | `RunCompleteness::Partial`, `bhav_engine::run` |
| ATM reference | Price series used to select an option strike (spot or futures) | `AtmReference`, `bhav_engine::options` |
| Tranche close | Partial close of an aggregated strategy position | `CloseLots`, `bhav_engine::portfolio` |
| Warmup | Historical bars before the requested start used to initialize strategy indicators | `WarmupRange`, `bhav_engine::stream` |
- **Position**: one aggregated signed-quantity holding per provider instrument key; Rust type `bhav_engine::portfolio::Position`.
- **Trade**: one fully or partially closed quantity tranche; Rust type `bhav_engine::portfolio::Trade`.
- **Mark-to-market**: update equity using current available option marks and entry-price fallback for stale/missing marks; `Portfolio::mark`.
- **Coverage marker**: committed metadata distinguishing a fetched empty day from an unrequested/missing day; Rust Delta row `record_kind=coverage`.
