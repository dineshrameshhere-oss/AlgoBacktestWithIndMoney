# (a) Deployed Tradetron spec and baseline metrics

Source: read-only export of template 999606474 / deployment 1000121102 ("DD Nifty BB Futures Signal V1 - exit 80/140", LIVE AUTO, capital 10000). Raw export: shared notes `tradetron-bb-extract.md`.

## Deployed rules
- Signals: NIFTY 50 current futures 5m; daily futures pivots (standard R1/S1); India VIX daily.
- 6 sets (T1/T2/T3 x CE/PE) plus Universal Exit. Each buys 1 lot current-week option, strike `Find Strike('NIFTY 50', Select Expiry('week','0'), 'ltp', 100, CE|PE, 'lesser')`, MIS.
- CE entry (AND, candle -1): Time 930..1500; runtime `stage` == 1/3/5; T2/T3 also `Time Difference(exit_t, now) >= 10`; VIX close < 1.05 x SMA(VIX,15); close > ST SMA(10,3); RSI(14) > 70; close > Pivot r1; close > Upper Bolinger(20,2); days to monthly expiry not 2 or 3. PE mirrors (RSI < 30, close < s1, close < Lower Bolinger).
- Exit per set: ST flip, option LTP <= 0.80 x entry, >= 1.40 x entry, leg TSL 8%, in-trade >= 20 min. Exit writes `stage` (+1) and `exit_t = Time(NSE)`.
- Universal Exit: Time >= 1515 or PNL <= -2000 x Multiplier. Reactivate every 360 min. Init vars: stage = 1, exit_t = 915.

## Baseline in Rust: `bb_h15_sl65_tp180`
Run `runs/bb_h15_sl65_tp180-1796426380` (LEGACY costs): ending equity 61,975 (+519.75%), MaxDD 24.77%, PF 1.792, WR 54.31% (145W/122L), 267 trades, Sharpe 2.215. Exits: time 184, sl 79, tp 2, st_flip 1, eod 1. Streak (ad hoc): max consecutive losses 6. H1 2025 +390.6% / DD 24.8% / PF 2.83; H2 2026 +134.9% / DD 53.8% / PF 1.47 (regime decay).
A Corrected-cost baseline run is still required (done after the gate) so every comparison is on one cost basis.

## Discrepancies found (resolved from code)
| Item | Finding |
|------|---------|
| Exit geometry | Deployed: SL x0.80, TP x1.40, hold 20m. Rust baseline: SL x0.65, TP x1.80, hold 15m. Variants use the Rust baseline; Tradetron deployment would need the 65/180 edit. |
| RSI direction | Engine: long needs RSI > 70, short RSI < 30 (`enhanced_bb_pivot_st.rs`), same as deployed. `BBPIVOT_PENETRATION_GUARD_TRADETRON.md` text saying "<70 for CE" is a doc error. |
| Square-off | Deployed Universal Exit 1515; engine force-exits at minute 930 (15:30); docs say 1520. Entries stop 15:00 so impact is small; unresolved cosmetic gap. |
| Daily trade cap | Deployed stage machine allows max 3 trades per run; Rust baseline has no cap (`max_entries_per_day = 0`). Guards below replace the cap with loss-based stops. |
| Strike | Deployed LTP <= 100 strike; Rust scans OTM for an 80-100 premium band (commit 4931b13). Fidelity gap not quantified. |
| Lot / product | Rust uses underlying lot size from the instrument table (65 in the baseline run); Tradetron legs are MIS. |
