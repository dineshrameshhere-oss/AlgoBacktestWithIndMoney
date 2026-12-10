# Loss-cluster rules: what to ship (2026-12-10)

Source: loss-cluster analysis of `v21`, `v4`, `v5` (1,077 trades, corrected costs, 10k capital, 2025-04-01..2026-10-29), then full engine backtests of 12 preset variants. Presets live in `rust/app/src/enhanced_variants.rs::loss_rule_variants()`; run them with `bhav run <name>` from `rust/`.

## Decision

| Ship | Preset | Net vs base | PF | Closed-trade DD |
|---|---|---|---|---|
| Rule 2 on v21 | `v21_penetration_guard_recycle_p2` | 55,186 -> 57,204 | 1.83 -> 1.91 | 4,792 -> 4,792 |
| Rule 2 on v4 | `v4_vwap_bands_mean_reversion_p2` | 23,157 -> 29,405 | 1.17 -> 1.23 | 11,363 -> 9,618 |
| Rule 2 on v5 | `v5_triple_channel_confluence_p2` | 8,971 -> 13,689 | 1.09 -> 1.14 | 11,953 -> 9,667 |
| Rules 1+2+3 on v5 | `v5_triple_channel_confluence_p123` | 8,971 -> 22,463 | 1.09 -> 1.28 | 11,953 -> 7,754 |

Not shipped: rule 1 on v4 (net 23,157 -> -1,371), rule 1 alone on v21 (net -3.6k), rule 3 alone (weak, wrong sign in one half on v21 and v5). Gains are in-sample: the rules were found on the same data they are tested on.

`v5_triple_channel_confluence` is Keltner-only in the engine. Its name says triple channel, but only the Keltner channel is evaluated (`donchian_period` just lengthens warm-up). Deploy it as Keltner.

## Rule definitions (engine -> Tradetron)

Engine params in `TradetronBbFuturesParams` (`rust/bhav-engine/src/strategy.rs`). All three are off by default.

**Rule 2: no entries from 14:45.** Engine: `entry_end_minute: 884` (an entry is skipped when minute-of-day > 884, i.e. from 14:45).
Tradetron: add `Time('NSE') < Number(1445)` to the Entry condition group. Keyword `Time` returns HHMM.

**Rule 1: volume/range agreement gate.** Engine: `vol_range_agree: 1.0`, `vol_range_volume_mult: 2.0`, `vol_range_atr_mult: 1.5`. On the completed 5m signal bar, skip when exactly one of these holds:
- spike: volume / SMA(volume, 20) > 2.0 (SMA includes the signal bar)
- wide: (high - low) / ATR(14) > 1.5

Tradetron, on the futures 5m series at `Position(..., -1)`:
- spike = `Position(Volume series(Symbol(<future>,'5m','All')), -1)` > `Number(2)` * `Position(Simple Moving Average(Volume series(...), 20), -1)`
- wide = `Math Operation(Position(HIGH(Symbol(<future>,'5m','All')), -1), Position(LOW(...), -1), '-')` > `Number(1.5)` * `Position(ATR(...,14), -1)`
- Entry requires (spike AND wide) OR (NOT spike AND NOT wide).
Volume keywords have no data on index spot, so read them on the future chart.

**Rule 3: stall exit.** Engine: `stall_minutes: 5`, `stall_floor: 0.90`. One-shot check at the first bar 5 minutes after entry; exit if the option premium is below 90% of entry. Fired 60 times across 3 runs; exit price matched the cache close of the minute-5 candle on 3 sampled trades.
Tradetron: Exit condition `Time Difference (T2-T1)(EntryTime(<underlying>), Time('NSE')) == Number(5)` AND `LTP(Traded Instrument Name(...)) < Traded Instrument(...,'price',...) * Number(0.90)`.

## Verified vs not verified

Verified (keyword catalog, `tt_find_keyword`): `Time`, `Time Difference (T2-T1)`, `EntryTime`, `Volume series`, `Simple Moving Average`, `HIGH`/`LOW` with `Position`, `Math Operation`, `Traded Instrument` price, `LTP`.

Not verified:
- Full strategy markdown was not built or run through `tt_validate_markdown`, and `tt_check_backtestability` was not run.
- Engine ATR is a 14-bar simple average of true range. Tradetron's `ATR` keyword smoothing was not checked; thresholds may shift slightly.
- Rule 3 parity: the engine checks once. In Tradetron `== 5` relies on the condition evaluating inside that minute; `>= 5` would instead act as a continuous -10% stop after minute 5, which was not backtested.
- Option premium in the engine is the 1-minute candle close; Tradetron uses `LTP`.
- Nothing was deployed or paper-traded.
