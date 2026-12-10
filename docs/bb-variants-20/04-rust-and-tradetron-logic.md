# (d) Rust implementation and Tradetron condition logic

## Rust (new files, minimal registration)
- `rust/bhav-engine/src/research_indicators.rs`: HMA, KAMA, ZLEMA, Choppiness, Williams %R, TA-Lib-style StochRSI (14,5,3), MFI, CMF, Keltner (EMA +/- mult x ATR), BB width series. 9 unit tests.
- `rust/bhav-engine/src/streak_guard.rs`: `GuardParams`/`StreakGuard` (GD1-GD5) and `streak_metrics` (max consecutive loss trades, loss weekdays, worst 5-trade cluster, adjacent same-slot losses). 8 unit tests.
- `rust/bhav-engine/src/bb_research.rs`: `ResearchParams::entry_ok` (channel / trend / momentum swaps and chop, width, stretch, volume confirmations). Defaults reproduce the baseline. 8 unit tests.
- `rust/bhav-engine/src/enhanced_bb_pivot_st.rs`: one new field `research`, guard check at entry, `sync_closed_trades`.
- `rust/app/src/bb_research_variants.rs`: the 20 presets (`bhav-app run bbv01_g_dayloss1 ...`), chained in `run.rs::all_presets`.
- `rust/app/src/lib.rs`: two `sync_closed_trades` calls in the pivot-ST wrapper; `streak_metrics.json` written per run plus a streak line on stdout.

Fidelity notes: Keltner middle is EMA of close (Tradetron's middle-line definition not verified); BB width is absolute (u - l); session VWAP resets per session in Rust, Tradetron `VWAP Series` reset behavior unverified; sessions are counted as traded sessions, Tradetron skip-day would count calendar days.

## Tradetron condition logic (validated syntax only, CE side; PE mirrors thresholds 80->20, 60->40, -20->-80, +0.05->-0.05)
F = `Futures('NIFTY 50')`, C = `CLOSE(Symbol(F,'5m','All'))`, all with `Position(..., '-1')`.

| Need | Expression |
|------|-----------|
| GD1 exit write | on every exit set: `last_pnl` = `Traded Instrument('Entry','pnl','NIFTY 50',1,1,1)`, plus existing `stage`, `exit_t` |
| GD1 entry (T2, T3) | `Get Runtime Number('last_pnl') >= Number(0)` (explicit compare; bare 0 reads FALSE). PE sets must write `last_pnl` from their own set. |
| GD4 | exit writes `loss_k = loss_k + Min(1, Max(0, 0 - pnl))`, init `loss_k=1`; entry `Time Difference (T2-T1)(Get Runtime Number('exit_t'), Time('NSE')) >= 10 * 3^(loss_k - 1)` |
| V6 | `C > Keltner Channels(Symbol(F,'5m','All'),'20','10','2','upper')` replacing Upper Bolinger |
| V7 | `C > Donchain Ch Upper(Symbol(F,'5m','All'),'20')` (built-in 1-bar shift) |
| V8 | `Bolinger Band width(C,'20','2')[-1] > [-2]` and `[-1] < 2 x SMA(Bolinger Band width(C,'20','2'),'20')[-1]` |
| V9 | `(C - Upper Bolinger(C,'20','2')) / ATR(Symbol(F,'5m','All'),'14') <= 0.5` |
| V10 | `Hull MA(C,'21')[-1] > Hull MA(C,'21')[-2]` replacing close > ST SMA |
| V11 | `Kaufman Adaptive MA(C,'10','2','30','9')[-1] > [-2]` |
| V12 | `Choppiness Index(Symbol(F,'5m','All'),'14')[-1] < 50` |
| V13 | `C > Zero Lag EMA(C,'21')[-1]` plus the ST condition |
| V14 | `StochRsiK(C,'14','5','3')[-1] > 80` and `> StochRsiD(C,'14','5','3')[-1]` replacing RSI |
| V15 | `WILLR(Symbol(F,'5m','All'),'14')[-1] > -20` |
| V16 | RSI `> 70`, `< 82`, `RSI[-1] > RSI[-2]` |
| V17 | `MFI(ohlcv(F,'5m','All'),'14')[-1] > 60` |
| V18 | `Chaikin Money Flow(ohlcv(F,'5m','All'),'20')[-1] > 0.05` |
| V19 | `C > VWAP Series(F,'5m')[-1]` |
| V20 | V12 + V17 + V9 conditions ANDed |

## Cross-day guards (GD2, GD3): not natively proven
Runtime variables are scoped to `run_counter`; a Universal Exit or reactivation starts a new counter and re-seeds them. The deployed template ends the counter daily (Universal Exit 1515 + 360-minute reactivate), so no loss counter or blacklist survives to the next day. No Tradetron keyword exists for consecutive-loss counts or max trades per day. Closest substitute, UNVERIFIED live and in backtest: drop the daily Universal Exit, square off with Set Exits at 1510, keep `skip_days` / `last_day = Today('NSE')` runtime vars on one long-lived counter, and rebuild the PNL stop (PNL() then accumulates across days). Until proven in Live Offline, V2, V3 and the skip part of V5 are research-only and must be reported that way.
Intraday strictness: only a stop-after-first-loss rule (GD1) guarantees at most one intraday loss; V4 and V5 allow two by design.

## Offline path (added at step 4)
`rust/app/src/offline.rs` + two one-line hooks in `run.rs` and `cached_index_range` (lib.rs). `BHAV_OFFLINE=1` skips the live futures-roll warm-up, verifies the cache covers every futures window (error names the first gap), resolves the VIX index id from the single cached `NIDX_*` dir with 1day candles, and uses a non-secret sentinel token so any other live call fails loudly. Parity: baseline offline gives 267 trades and 54.3% win rate, identical to the Legacy run (return differs only by cost scale).

## Top performers: exact Tradetron changes (CE side; mirror for PE)
Both keep the deployed entry (VIX gate, Bolinger breakout, ST, R1 pivot, expiry-day filter) and add:
- bbv16_rsi_band: RSI(14) > 70 stays; add `Position(RSI(Symbol(F,'5m','All'),'14'),'-1') < Number(82)` and `RSI[-1] > RSI[-2]`. PE: RSI < 30, RSI > 18, RSI[-1] < RSI[-2].
- bbv19_vwap: add `Position(C,'-1') > Position(VWAP Series(F,'5m'),'-1')`; PE `<`. Session reset of VWAP Series is UNVERIFIED (Rust resets per session).
- Guard carried by both is the V3 control (GD1+GD2+GD3). Deployable intraday part: GD1 via `last_pnl` runtime var. GD2/GD3 need cross-day state: NOT proven; without them the deployable guard is GD1 only (bbv01 level), which was not separately run with these signals.
- Unverified: PE-side validate_markdown, tt_check_backtestability for all keywords, FastBT behaviour of `Traded Instrument 'pnl'` and nested Min/Max.
