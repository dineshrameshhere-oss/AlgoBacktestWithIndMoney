# Pro-scalper research: constraint sheet (written before any signal statistic)

Date: 2026-12-10. Binding for this research. Changes after screening start are invalid.

## 1. Tradetron deployability
Proven keywords only: time window; Highest High Value(HIGH(Symbol(Futures('NIFTY 50'),'5m','All')),20) at -2; India VIX daily close and SMA ratio; Volume series(Futures(...)); OBV(ohlcv(Futures(...),'5m','All')); seeded Get Runtime Number via Init Var; Traded Instrument 'time' exit; ATM SPOT strike; CE legs.
Broken, never use: Positions Detail==0; EntryTime re-entry group; OBV(Symbol(...)).
Unproven (flag per candidate): LTP premium stop/target exits; any PE-side set; Lowest Low Value; Leg TSL; Open positions==0.
No Python block assumed. Each survivor gets a keyword list handed to the main session. I have no Tradetron tools.

## 2. Capital and instruments
Rs 10,000, 1 lot (65), long options only, no selling. ATM premium x 65 must fit: premium <= ~150 (premium * 65 <= 9,750). Debit spreads excluded (margin unverified).

## 3. Data audit (engine cache `rust/cache/indstocks`, Delta log authoritative)
- Index 1m (NIDX_40000001, NIFTY 50): 2025-04-01 to 2026-10-29, volume = 0 everywhere. Only OHLC.
- India VIX (NIDX_40000107): daily only, range 9.15-27.89, real.
- Futures: 1m OHLC+volume per contract, last ~1 month of each contract only (e.g. NIFTY25APR24FUT 2025-04-01..04-24). Stitching earliest-unexpired contract gives 267/267 in-sample days complete (100,075 bars). Rolls create a basis jump; use futures only intraday, same contract.
- Open interest, PCR, option-chain OI, bid/ask, ticks: NOT in cache. Schema is record_kind, timestamp_utc_ms, OHLC, volume, coverage_state. OI/PCR signals would need a new fetch (token) and a source that serves OI; excluded from screening.
- Option premiums: 1,812 CE/PE instruments, 1-3 days each, ~10 strikes per weekly expiry, only on days earlier strategies traded. Selection-biased and sparse: usable only to estimate delta/theta/premium level, NOT to screen signals. Every full option backtest of a new signal will hit uncached strikes: token runs.
- Weekly expiry moved Thursday to Tuesday (25AUG28 Thursday, 25SEP02 Tuesday). DTE always taken from instrument names.
- Timestamps UTC ms, IST = +5:30. Loader dedupes on timestamp, keeps record_kind=='candle'.

## 4. Windows (sealed)
- In-sample: 2025-04-01 to 2026-04-30 (267 sessions).
- Holdout: 2026-05-01 to 2026-10-29 (~6 months). The screening loader refuses partitions >= 2026-05-01. Holdout touched once, at the end, by the main session's token runs.

## 5. Cost hurdle (corrected IndianCostModel::default(): 1 tick = Rs 0.05 slippage each side, brokerage min(20, 0.03% turnover), exchange 0.03503%, STT 0.1% sell, stamp 0.003% buy, GST 18% on brokerage+exchange+SEBI)
Observed on the live baseline: costs 0.18% of entry turnover (mean Rs 11.8) plus 2 ticks slippage (Rs 6.5): about Rs 17-18 per trade at premium ~100.
Spread assumption (no quote data): extra Rs 0.20 per round trip on premium, labelled assumption.
Delta/theta measured from cached near-ATM bars (|K-S|<=60, 5-minute changes, 09:30+; selection-biased, rough):

| DTE | median ATM premium | delta | theta (Rs premium/min) |
|---|---|---|---|
| 0 | 42 | 0.51 | 0.177 |
| 1 | 83 | 0.49 | 0.073 |
| 2-3 | 126 | 0.50 | 0.068 |
| 4+ | 137 | 0.49 | 0.048 |

Break-even index points = (0.0018*P + 0.10 slip + 0.20 spread + theta*h) / delta, long single leg, signed move in the trade direction:

| DTE | h=1 | 3 | 5 | 10 | 15 |
|---|---|---|---|---|---|
| 0 | 1.1 | 1.8 | 2.5 | 4.3 | 6.0 |
| 1 | 1.1 | 1.3 | 1.6 | 2.4 | 3.1 |
| 2-3 | 1.2 | 1.5 | 1.7 | 2.4 | 3.1 |
| 4+ | 1.2 | 1.4 | 1.6 | 2.0 | 2.5 |

Hurdle used in screening: DTE-specific row above at the signal's horizon. A signal whose mean signed forward index move does not clear it is dead regardless of hold time. (Convexity of option exits is ignored on purpose; it is only credited in the option backtest.)

## 6. Screening protocol (pre-registered)
Signals from index spot 1m/5m OHLC, daily VIX, futures volume and basis, calendar. One forward-return measurement per signal-horizon cell at 1, 3, 5, 10, 15 minutes, signed by signal direction.
Cells counted up front: ~150. Pass rule: day-clustered t-statistic >= 3.5 (about Bonferroni at 150 cells) AND mean signed move >= DTE-weighted hurdle AND >= 60 signal days in-sample AND sign-consistent in both halves of the in-sample window. Exits fixed: time exit at horizon. No exit grid before an entry shows edge.

## 7. Pre-registered success bar (option backtest, survivors only)
Baseline: live exit_80_140 re-run `rust/runs/bbv1-exit-80-140-1796878379-0` (corrected costs, 271 trades, qty fixed 65, so P&L is additive and window splits are valid). Split at 2026-05-01:

| Window | Trades | Net P&L (closed, trades.parquet) | PF | MTM max DD (equity_curve.parquet, Rs, rebased per window) |
|---|---|---|---|---|
| In-sample 2025-04..2026-04 | 172 | +33,344 | 1.70 | 9,123 |
| Holdout 2026-05..2026-10 | 99 | +3,181 | 1.10 | 9,079 |

Note: metrics.json `max_drawdown_amount` (4,488) disagrees with the equity curve peak-to-trough (9,123 Rs; 27.17%). This sheet uses the equity-curve figure everywhere. Never mix with the trades.parquet closed-trade drawdown.

A candidate PASSES only if in BOTH windows it beats baseline on net P&L, profit factor and MTM max DD, with at least 60 trades in-sample and at least 25 trades in holdout. The in-sample bar is a hard one (baseline was tuned there); holdout is the decisive window. If no candidate passes, the verdict is "nothing beats it".

## 8. Budget gate
No Tradetron run planned. Free tools (tt_check_edge, tt_straddle_decay, tt_backtest_idea) to be billing-checked by the main session before any use.
