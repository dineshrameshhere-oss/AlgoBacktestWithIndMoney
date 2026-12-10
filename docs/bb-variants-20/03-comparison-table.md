# (c) 20-variant comparison table

Real results, window 2025-04-01..2026-10-29, capital 10,000, Nifty 50, Corrected costs, run offline from the Delta cache (`BHAV_OFFLINE=1`). Net PnL is in INR. The baseline row is the Corrected re-run (Legacy headline was +519.75% / DD 24.77% / PF 1.79; same 267 trades, same 54.3% win rate).

Streak columns come from `streak_metrics.json` written into every run dir (max consecutive loss trades / loss weekdays / worst 5-trade cluster pattern / adjacent same-30m-slot losses). Hard gate: max loss trades < baseline (6) AND max loss days <= baseline (4) AND worst 5-trade cluster losses <= baseline (5).

| # | Variant | Architectural change | Net PnL | MaxDD | PF | WR | Trades | MaxLossTr | MaxLossDays | Worst cluster | Keywords (Tradetron validate) | Deployable natively |
|---|---------|----------------------|---------|-------|----|----|--------|-----------|-------------|---------------|-------------------------------|---------------------|
| B | bb_h15_sl65_tp180 | none (Corrected re-run) | 49954 (499.5%) | 25.23% | 1.76 | 54.3% | 267 | 6 | 4 | 5/5 LLLLL [reference] | deployed | yes |
| 1 | bbv01_g_dayloss1 | GD1 cap 1 loss/day | 37287 (372.9%) | 33.89% | 1.71 | 56.1% | 214 | 5 | 4 | 5/5 LLLLL [gate PASS] | Get Runtime Number, Traded Instrument 'pnl': validate PASS | yes (syntax; runtime FastBT unverified) |
| 2 | bbv02_g_skipday | + GD2 skip next session | 33819 (338.2%) | 33.89% | 1.86 | 56.4% | 165 | 4 | 1 | 4/5 LWLLL [gate PASS] | needs cross-day state: UNVERIFIED | NO (research only unless no-Universal-Exit design is proven) |
| 3 | bbv03_g_slot | + GD3 5-session slot/side blacklist (control) | 36160 (361.6%) | 36.06% | 2.03 | 57.8% | 154 | 5 | 1 | 5/5 LLLLL [gate PASS] | needs cross-day state: UNVERIFIED | NO (research only) |
| 4 | bbv04_g_escalate | GD4 cooldown 10 x 3^losses, cap 2 | 45070 (450.7%) | 33.89% | 1.73 | 54.0% | 252 | 6 | 4 | 5/5 LLLLL [gate FAIL] | Time Difference, Math Operation '^': validate PASS | yes (syntax) |
| 5 | bbv05_g_sidelock | cap 2 + side lock + skip day | 32467 (324.7%) | 33.89% | 1.80 | 56.0% | 166 | 4 | 1 | 4/5 LWLLL [gate PASS] | skip-day part UNVERIFIED | partial |
| 6 | bbv06_keltner | BB -> Keltner(20,10,2.0) | NOT RUN | - | - | - | - | - | - | needs live option candles not in cache (offline run rejected) | Keltner Channels: PASS | yes + guard caveat |
| 7 | bbv07_donchian | BB -> Donchain Ch Upper/Lower(20) | 15225 (152.3%) | 33.48% | 1.35 | 54.2% | 179 | 5 | 1 | 5/5 LLLLL [gate PASS] | Donchain Ch Upper: PASS | yes + guard caveat |
| 8 | bbv08_bbw_expand | + BB width rising, < 2x SMA20 | 38239 (382.4%) | 27.68% | 2.47 | 57.6% | 125 | 5 | 1 | 5/5 LLLLL [gate PASS] | Bolinger Band width: PASS | yes + guard caveat |
| 9 | bbv09_atr_stretch | + (close - band)/ATR14 <= 0.5 | 20624 (206.2%) | 19.60% | 1.65 | 52.3% | 132 | 6 | 1 | 5/5 LLLLL [gate FAIL] | ATR: PASS | yes + guard caveat |
| 10 | bbv10_hma_gate | ST gate -> HMA(21) slope | 36160 (361.6%) | 36.06% | 2.03 | 57.8% | 154 | 5 | 1 | 5/5 LLLLL [gate PASS] | Hull MA: PASS | yes + guard caveat |
| 11 | bbv11_kama_gate | ST gate -> KAMA(10,2,30) slope | 36160 (361.6%) | 36.06% | 2.03 | 57.8% | 154 | 5 | 1 | 5/5 LLLLL [gate PASS] | Kaufman Adaptive MA: PASS (param mapping UNVERIFIED) | yes + guard caveat |
| 12 | bbv12_chop_gate | + Choppiness(14) < 50 | 36236 (362.4%) | 50.78% | 2.10 | 57.5% | 146 | 5 | 1 | 5/5 LLLLL [gate PASS] | Choppiness Index: PASS | yes + guard caveat |
| 13 | bbv13_zlema_st | + ZLEMA(21) side agrees | 35673 (356.7%) | 36.06% | 2.02 | 57.8% | 154 | 4 | 1 | 4/5 LWLLL [gate PASS] | Zero Lag EMA: PASS | yes + guard caveat |
| 14 | bbv14_stochrsi | RSI -> StochRSI K>80, K>D | 25921 (259.2%) | 36.87% | 1.70 | 50.0% | 160 | 6 | 1 | 5/5 LLLLL [gate FAIL] | StochRsiK/D (14,5,3): PASS | yes + guard caveat |
| 15 | bbv15_willr | RSI -> WILLR(14) > -20 / < -80 | 29789 (297.9%) | 26.77% | 1.62 | 52.6% | 194 | 7 | 1 | 5/5 LLLLL [gate FAIL] | WILLR: PASS | yes + guard caveat |
| 16 | bbv16_rsi_band | RSI 70..82 and rising | 44777 (447.8%) | 17.69% | 2.52 | 59.7% | 144 | 5 | 1 | 5/5 LLLLL [gate PASS] | RSI, Position -1/-2: PASS | yes + guard caveat |
| 17 | bbv17_mfi | + MFI(14) 60/40 | 33808 (338.1%) | 27.94% | 2.08 | 55.9% | 145 | 5 | 1 | 5/5 LLLLL [gate PASS] | MFI(ohlcv(F,'5m')): PASS | yes + guard caveat |
| 18 | bbv18_cmf | + CMF(20) +-0.05 | 36762 (367.6%) | 43.00% | 2.24 | 58.0% | 138 | 3 | 1 | 4/5 LWLLL [gate PASS] | Chaikin Money Flow(ohlcv): PASS | yes + guard caveat |
| 19 | bbv19_vwap | + close vs session VWAP | 40621 (406.2%) | 24.53% | 2.22 | 58.4% | 154 | 5 | 1 | 5/5 LLLLL [gate PASS] | VWAP Series: PASS (session reset UNVERIFIED) | yes + guard caveat |
| 20 | bbv20_composite | V12 + V17 + V09 | 18894 (188.9%) | 18.08% | 1.64 | 50.4% | 117 | 6 | 1 | 5/5 LLLLL [gate FAIL] | all three PASS | yes + guard caveat |

"guard caveat": V3's GD2/GD3 portion cannot be proven native (see 04). PE-side expressions were not validated, only mirrored.

## Ranking vs baseline (4 criteria: Net PnL up, MaxDD down, PF up, Trades up) with the streak gate

No variant beats the baseline on Net PnL or Trade Count. Every guard cuts exposure, and most cut trades by 25-55%. Variants passing the gate and beating the baseline on the most criteria:

| Rank | Variant | Beats baseline on | vs control bbv03 | Net PnL | MaxDD | PF | Trades | Streak (trades/days/cluster) |
|------|---------|-------------------|------------------|---------|-------|----|--------|-------------------------------|
| 1 | bbv16_rsi_band | DD, PF (2/4) | better on PnL, DD, PF, WR | 44,777 | 17.69% | 2.52 | 144 | 5 / 1 / 5 |
| 2 | bbv19_vwap | DD, PF (2/4) | better on PnL, DD, PF, WR | 40,621 | 24.53% | 2.22 | 154 | 5 / 1 / 5 |
| 3 | bbv08_bbw_expand | PF (1/4) | PnL +, DD lower, PF 2.47 | 38,239 | 27.68% | 2.47 | 125 | 5 / 1 / 5 |
| 4 | bbv17_mfi | PF (1/4) | PnL lower, DD lower | 33,808 | 27.94% | 2.08 | 145 | 5 / 1 / 5 |
| 5 | bbv18_cmf | PF (1/4) | PnL +, DD worse (43%) | 36,762 | 43.00% | 2.24 | 138 | 3 / 1 / 4 |

Gate FAIL (cannot be top): bbv04 (6 loss trades), bbv09 (6), bbv14 (6), bbv15 (7), bbv20 (6). Not run: bbv06_keltner.

Findings and caveats:
- The streak gate is only weakly met: the best reductions are 6 -> 3 to 5 consecutive loss trades. Worst 5-trade cluster is still `LLLLL` for most variants, so patterned loss clusters are NOT eliminated. Only bbv02, bbv05, bbv13, bbv18 reduced the cluster to 4 losses.
- bbv10 (HMA), bbv11 (KAMA) are trade-for-trade identical to bbv03, and bbv13 (ZLEMA) differs by one trade: after a >2-sigma BB breakout with RSI > 70, the trend gate is redundant. Those are not independent variants in effect.
- Guards raised MaxDD (bbv01-bbv03 DD 34-36% vs 25.2%) while lifting PF; skipping sessions and compounding order, not safer sizing.
- 2026 regime: baseline PF falls from 2.79 (2025 part, 131 trades) to 1.28 (2026 part, 136 trades). bbv16 holds PF 1.61, bbv08 1.85, bbv18 1.88, bbv19 1.54 in 2026. Samples are 53-136 trades per part; treat as indicative.
- 20 variants on one 18-month sample: selection bias is likely, so ranks are hypotheses. Keep the baseline unless forward-tested.
- Offline path: cache-only, results use the same engine; sentinel token rejects any live call. bbv06 needs option candles for contracts not cached and was not run.
