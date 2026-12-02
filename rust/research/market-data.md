# Market data, time and XLSX dependencies

## Recommendation

- Use one reusable asynchronous `reqwest::Client` on Tokio for provider calls. Configure an explicit total request timeout, retain connection pooling, and keep the broker token in request headers only.
- Put one shared application-level limiter in front of every INDstocks data request. The published API cap is five calls per second, so limit actual HTTP attempts (including retries), not just first attempts. Use monotonic time and a paced/token-bucket implementation. Do not rely on Tokio `interval` with defaults: its first tick completes immediately and its default missed-tick policy is `Burst`, which can release accumulated calls together after a stalled task.
- Use `chrono` plus `chrono-tz` for `Asia/Kolkata` conversion and date boundaries. Represent provider candles as UTC instants internally; derive the IST session/cache date after conversion. Build epoch-millisecond bounds from typed date/time values, avoiding floating-point seconds-to-milliseconds arithmetic.
- Use Calamine for the bundled XLSX reader. It is a pure Rust spreadsheet reader and supports XLSX. Read just the required worksheet/range for the offline sample; Calamine also exposes an XLSX cell reader when streaming worksheet cells is useful.

## Application constraints and semantic traps

1. Each API retry consumes rate budget. Apply the limiter immediately before every send, including retry sends. Retry only transient transport errors, 429 and documented retryable server failures; preserve authentication and schema errors. Use bounded exponential backoff and a request-wide timeout. The rate limit is shared across all INDstocks data endpoint paths, not a separate allowance per endpoint.
2. Reuse one `reqwest::Client`: it owns a connection pool. A new client per request loses connection reuse. Keep request batching bounded by INDstocks endpoint limits, and use bounded concurrent fetch workers plus a bounded ordered channel to replay. Completion order may differ from request order; the data coordinator must reorder validated batches and apply backpressure.
3. For user-entered inclusive IST date ranges, convert the start date's IST midnight to epoch milliseconds and convert the day after the inclusive end to the exclusive upper bound. Prefer `checked_add_days`/checked date constructors and return a range error on overflow. INDstocks candle `ts` values are epoch seconds; parse them as UTC instants and convert to IST once. Do not interpret epoch values in the machine's local timezone or assign dates before the IST conversion.
4. `chrono_tz::Asia::Kolkata` gives a named-zone conversion; the API boundary should be constructed from an IST `NaiveDate` plus midnight and then converted to UTC. `DateTime::timestamp_millis` is an integer conversion and its corresponding constructors return a checked result for out-of-range values. Keep source epoch units explicit (seconds for candle `ts`, milliseconds for request parameters).
5. Tokio's interval defaults are not a strict rate limiter after stalls: the first tick fires immediately and `MissedTickBehavior::Burst` catches up with immediate ticks. Prefer a shared serialized next-allowed-instant/token-bucket limiter (or a tested governor crate) with monotonic clock and retry integration. If using an interval, explicitly select a policy and still prove the aggregate cap with concurrent tasks.
6. Calamine's `XlsxCellReader` is a single forward-only XML stream. All `next_*` methods share and advance that stream, so do not mix reader methods on the same worksheet reader. The library is pure Rust but real bundled workbooks still need compatibility checks for sheet names, headers, date serials and blank/typed cells.

## Primary sources

- Reqwest async client, connection pooling and reuse: <https://docs.rs/reqwest/latest/reqwest/struct.Client.html>
- Reqwest client builder timeouts (total, per-read and connect): <https://docs.rs/reqwest/latest/reqwest/struct.ClientBuilder.html>
- Reqwest TLS feature options and platform behavior: <https://docs.rs/reqwest/latest/reqwest/>
- Tokio interval defaults and missed-tick choices: <https://docs.rs/tokio/latest/tokio/time/fn.interval.html>, <https://docs.rs/tokio/latest/tokio/time/enum.MissedTickBehavior.html>
- Chrono `DateTime` integer epoch conversions and timezone conversion: <https://docs.rs/chrono/latest/chrono/struct.DateTime.html>
- `chrono-tz` named timezone enum including `Asia__Kolkata`: <https://docs.rs/chrono-tz/latest/chrono_tz/enum.Tz.html>
- Calamine crate metadata (pure Rust reader and MSRV): <https://github.com/tafia/calamine/blob/master/Cargo.toml>
- Calamine XLSX reader API: <https://docs.rs/calamine/latest/calamine/struct.Xlsx.html>
- Calamine streaming cell reader semantics: <https://docs.rs/calamine/latest/calamine/struct.XlsxCellReader.html>
- Calamine streaming XLSX example: <https://docs.rs/crate/calamine/latest/source/examples/xlsx_style_stream.rs>
- INDstocks historical-data limits and timestamp conventions: <https://api-docs.indstocks.com/historicalData/>
- INDstocks shared data endpoint rate limit: <https://api-docs.indstocks.com/conventions/>
