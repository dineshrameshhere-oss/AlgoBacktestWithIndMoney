# 20 BB variants: design (single source of truth)

Baseline B = Rust preset `bb_h15_sl65_tp180` (5m futures BB(20,2) + ST-SMA(10,3) + RSI14 70/30 + daily R1/S1 + VIX 1.05x15d + fake-breakout veto; SL x0.65, TP x1.80, hold 15m, cooldown 10m).
Deployed Tradetron template 999606474 uses SL x0.80 / TP x1.40 / hold 20m (flagged mismatch).

## Streak guards (all variants, strictness varies)

| Id | Guard | Rust params |
|----|-------|-------------|
| GD1 | Intraday: stop entries for the day after N losing trades (N=1 strict) | `day_loss_cap` |
| GD2 | Multi-day: skip next K sessions after a losing day | `skip_sessions_after_loss_day` |
| GD3 | Pattern: block same 30-min slot + same side for K sessions after a loss there | `slot_blacklist_sessions` |
| GD4 | Pattern: escalating cooldown after a loss (base x 3^losses today) | `loss_cooldown_escalation` |
| GD5 | Pattern/regime: after a loss on side S block S until the other side trades (or next session) | `side_lockout_after_loss` |

## Variants

| # | Name | Family | Change vs prior | Quantitative hypothesis |
|---|------|--------|-----------------|--------------------------|
| 1 | bbv01_g_dayloss1 | Guard | B + GD1(N=1) | Losses cluster intraday (6-loss baseline run); cutting after first loss lowers max loss-run, small PnL cost |
| 2 | bbv02_g_skipday | Guard | V1 + GD2(K=1) | Losing days cluster (2026 decay); one-session pause breaks multi-day streaks |
| 3 | bbv03_g_slot | Guard | V2 + GD3(K=5) | Same-slot repeat losses (09:30-10:00 whipsaws) are a pattern; blacklist removes them. CONTROL for signal variants |
| 4 | bbv04_g_escalate | Guard | B + GD4(base 10m) + day cap 2 | Keeps trade count; escalating wait breaks loss-win-loss-loss clusters. Not strict (max 2 intraday) |
| 5 | bbv05_g_sidelock | Guard | B + day cap 2 + GD2(K=1) + GD5 | Same-direction repeat losses in one regime; after a loss only the opposite side may trade (cap 2, so intraday max 2, not strict) |
| 6 | bbv06_keltner | Volatility | V3, BB -> Keltner(EMA20, ATR10, x2.0) | ATR bands do not collapse in low vol, fewer band-touch whipsaws than stdev bands |
| 7 | bbv07_donchian | Volatility | V3, BB -> Donchian(20) prior-high break | Range breakout of a real 20-bar extreme avoids marginal band pokes |
| 8 | bbv08_bbw_expand | Volatility | V3 + BB width rising and < 2x its SMA20 | Breakouts from compression (expanding, not exhausted width) follow through |
| 9 | bbv09_atr_stretch | Volatility | V3 + (close-band)/ATR14 <= 0.5 | Over-extended closes (>0.5 ATR past band) mean-revert; cap them |
| 10 | bbv10_hma_gate | Trend | V3, ST gate -> Hull MA(21) slope | HMA lag ~ half of SMA/ST; earlier gate, fewer late entries |
| 11 | bbv11_kama_gate | Trend | V3, ST gate -> KAMA(10,2,30) slope | KAMA flattens in chop so gate filters sideways breakouts |
| 12 | bbv12_chop_gate | Trend | V3 + Choppiness(14) < 50 | Trending regime only; chop index > 50 is range where band breaks fail |
| 13 | bbv13_zlema_st | Trend | V3 + ZLEMA(21) side agrees with ST | Two independent trend measures cut false signals, lower count |
| 14 | bbv14_stochrsi | Momentum | V3, RSI>70 -> StochRSI K>80 and K>D | Faster momentum turn than RSI extreme |
| 15 | bbv15_willr | Momentum | V3, RSI -> Williams%R(14) > -20 / < -80 | Close-in-range momentum less lagged than RSI smoothing |
| 16 | bbv16_rsi_band | Momentum | V3, RSI 70..82 and rising | Cap RSI climax (>82) reversal entries; require rising momentum |
| 17 | bbv17_mfi | Volume | V3 + MFI(14) > 60 / < 40 | Money flow confirms price breakout with participation |
| 18 | bbv18_cmf | Volume | V3 + CMF(20) > 0.05 / < -0.05 | Accumulation/distribution bias confirms direction |
| 19 | bbv19_vwap | Volume | V3 + close vs session VWAP Series | Institutional side bias; breakouts against VWAP fail |
| 20 | bbv20_composite | Composite | V3 + Chop<50 + MFI + ATR stretch | Independent confirmations (regime, flow, extension) compound; iterates 9, 12, 17 |

Composite 20 is a pre-registered iteration of the three single-factor variants; after the gate it may be swapped for the best three if the router agrees.
