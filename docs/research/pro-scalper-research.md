# Pro-scalper research: verdict

Date 2026-12-10. Constraints and pre-registered bar: `pro-scalper-constraints.md`. Scripts and raw screen output: `screens/` (in-sample only; loader refuses dates >= 2026-05-01).

## Verdict
No candidate survives the screen. No option backtest and no holdout run was performed, so the holdout is still sealed. Nothing here beats the live exit_80_140 baseline, and no evidence suggests such a strategy can be built from the data in the cache. I am not claiming one exists.

## 1. Data audit (what the cache really holds)
- Index 1m OHLC 2025-04-01..2026-10-29, volume 0. VIX daily only. Futures 1m with volume, per-contract last ~month, stitch gives 267/267 in-sample days.
- No open interest, PCR, bid/ask or ticks anywhere. The "new information source" family (OI/PCR) cannot be tested from in-house data; it would need a new fetch and a provider that serves OI. Not attempted.
- Option premiums: 1,812 instruments, 1-3 days each, only on days earlier strategies traded. Cannot be used to screen. Any new signal's option backtest needs new strikes fetched (token run).

## 2. Hypotheses and sources
Literature search delegated to a web-enabled subagent; it fetched abstracts/pages and quoted them. I did not re-fetch. Gao et al. was confirmed only via a RePEc summary page. India-specific evidence for any directional intraday NIFTY signal: none found.

| id | Hypothesis | Source (as reported verified) | Tested here |
|---|---|---|---|
| H1 | Rest-of-day return (prev close to 15:00) predicts last 30 min | Baltussen, Da, Lammers, Martens, JFE 142(1) 2021, https://econpapers.repec.org/RePEc:eee:jfinec:v:142:y:2021:i:1:p:377-403 . "The return during the last 30 minutes ... is positively predicted by the return during the rest of the day". 60+ futures 1974-2020; authors say transaction costs ignored | Yes (S1) |
| H2 | First-half-hour return predicts last half hour | Gao, Han, Li, Zhou, JFE 129(2) 2018, https://ideas.repec.org/a/eee/jfinec/v129y2018i2p394-414.html , S&P ETF 1993-2013. Baltussen finds it weaker, negative OOS R2 in extended futures | Yes (S2a, S2b) |
| H3 | Effect stronger when volatility high | Li, Sakkas, Urquhart, J. Financial Markets 57, 2022, https://ideas.repec.org/a/eee/finmar/v57y2022ics138641812100001x.html (16 developed markets, not India) | Yes (VIX > median filter) |
| H4 | Expiry proximity gate | none (own proxy; Maniar et al. 2009, https://econpapers.repec.org/RePEc:eee:reveco:v:18:y:2009:i:3:p:381-391, found volatility effects only, no direction) | Yes (DTE<=1 filter) |
| H5 | Time-of-day volatility windows | Singh & Gangwar, MPRA 89689, 2018, https://mpra.ub.uni-muenchen.de/89689/ (Nifty futures U-shape vol); not directional | Folded into seasonality scan |
| H6 | Hold intraday only | Bhat, Pandey, Rao, J. Futures Markets 44(8) 2024, https://ideas.repec.org/a/wly/jfutmk/v44y2024i8p1320-1337.html : sellers earn overnight; structural, not a signal | Not a signal |
| H7 | Realized semivariance | Patton & Sheppard, REStat 2015, https://econpapers.repec.org/RePEc:tpr:restat:v:97:y:2015:i:2:p:683-697 : daily-to-monthly horizon, non-directional | Not tested (wrong horizon, no direction) |
| H8 | Futures leads spot | Pati & Rajib 2011 (https://ideas.repec.org/a/taf/apeclt/v18y2011i6p567-574.html); Sundararajan & Balasubramanian 2023 (https://ideas.repec.org/a/eme/ijoemp/ijoem-07-2022-1097.html) | Yes (S5) |
| H9 | Overnight vs intraday | Lou, Polk, Skouras JFE 2019 (https://researchonline.lse.ac.uk/id/eprint/87481): stock cross-section, not index | Prior-day carry (S10, S12) |
Unverified, not relied on: Fung/Mok/Lam 2000 and Grant/Wolf/Yu 2005 (fade ideas, banned anyway). SEBI FY25 study: ~91% of individual F&O traders lost money (context only).

Added by me, not from papers: prior-day-return carry, prior-day VIX-change carry, and a 5-minute time-of-day drift scan.

## 3. Screening table (in-sample 2025-04-01..2026-04-30 only)
Forward signed index move in points, entry at open of signal minute, exit at open h minutes later. Hurdle is the DTE-weighted break-even from the constraint sheet. t is day-clustered or one observation per day.
S1/S2 were re-run with the forward move taken from futures opens (what options track), because the index target is contaminated by the 15:00-15:15 sawtooth. Result: max t 2.30 (S2b agree, 14:45, h=15, 216 days, mean 4.38, hurdle 3.45), 32 of 135 cells net>0, none near threshold. Output: `screens/screen_s12_fut.csv`.

Cells run: S1/S2 on index 135, S1/S2 on futures 135, S5 30, carry 10, seasonality 142 = ~452. The sheet pre-registered ~150 cells and t >= 3.5; I widened the search after registering, so I apply the stricter Bonferroni threshold t >= 3.9 (two-sided p = 0.05/452).

| Family | Best cell | n | mean pts | t | hurdle | net pts | Verdict |
|---|---|---|---|---|---|---|---|
| S1 rest-of-day momentum, entry 14:30/14:45/15:00, 5 horizons, 3 filters (index target) | 14:45, h=15, VIX>median | 119 | 7.07 | 2.22 | 3.54 | +3.5 | t fails; halves 1.5 / 12.6 (unstable) |
| S2a first-half-hour momentum, same grid | 14:45, h=1, DTE<=1 | 108 | 1.78 | 2.36 | 1.10 | +0.7 | t fails |
| S2b both agree | 14:45, h=15 | 216 | 4.63 | 2.46 | 3.45 | +1.2 | t fails |
| S5 basis change lead-lag (L=5,15), target = index, enter on signal bar close | L=15, h=1 | 1,719 | 1.44 | 7.53 | 1.16 | +0.3 | looks significant, see below |
| S5, entry delayed 1 minute, target = index | L=15, h=3 | 1,719 | 0.94 | 3.06 | 1.49 | -0.55 | dead |
| S5, entry delayed 1 minute, target = futures (what options track) | L=5, h=15 | 1,748 | 0.87 | 1.27 | 3.46 | -2.59 | dead |
| S10 prior-day return carry at 09:20 | h=1 | 264 | -0.71 | -0.84 | 1.16 | negative | dead |
| S12 prior-day VIX-change carry | h=5 | 261 | 2.54 | 1.44 | 1.81 | +0.7 | t fails |
| Seasonality scan, index, 5-min grid | 15:10, h=5 | 266 | -3.12 | -4.27 | ~1.6 | +1.5 | clears t on index only |
| Seasonality, same window on futures | 15:10 to 15:15 | 266 | -2.31 | -3.63 | ~1.6 | +0.7 | t 3.63 < 3.8; 15:11 start gives -0.48 (t -0.6) |

Findings in prose:
- Published intraday momentum (H1, H2) does not reproduce on NIFTY in-sample, on either the index target (max t 2.46) or the futures target (max t 2.30), each over 135 cells: about what null cells produce by chance.
- S5 is a measurement artifact, not a tradable edge. The spot index lags the futures; after a 1-minute entry delay the index effect drops to t ~3 and below the hurdle, and on the futures price (which ATM options reference) it vanishes (t ~1).
- The 15:10 minute is a sawtooth in the index (up into 15:10, down after) and shows the same artifact in weaker form on futures. It fails the corrected threshold, depends on one exact minute, and net edge is about 0.7 index points (about Rs 23 per trade before the 15:20 flatten). Even at 250 trades it cannot approach the baseline's +Rs 33,344 in-sample. It would also need PE legs (unproven on Tradetron). Not carried forward.

## 4. Survivors
None. Holdout sealed and unused. Full backtest metrics and holdout metrics: not applicable.

## 5. Verdict vs pre-registered bar
Bar: beat baseline in both windows on net P&L, PF and MTM DD with >=60 in-sample and >=25 holdout trades.
Baseline (equity curve split at 2026-05-01): in-sample net +33,344, PF 1.70, MTM DD Rs 9,123; holdout net +3,181, PF 1.10, MTM DD Rs 9,079. No candidate reached the option-backtest stage, so none passes.
Bar table uses closed-trade net P&L (trades.parquet). The equity curve is lower: full window +35,107 vs +36,524 closed-trade (gap Rs 1,417); in-sample +32,466 vs +33,344; holdout +2,641 vs +3,181. Unexplained; does not change the verdict.
Side finding: baseline `metrics.json` max_drawdown_amount (4,488) disagrees with the equity-curve peak-to-trough (9,123 Rs, 27.17%). Needs a look in the metrics code; I did not touch it.

## 6. Cost hurdle takeaway
At DTE 0 a long ATM option needs the underlying to move ~2.5 points in 5 minutes and ~6 in 15 just to break even (theta dominates). At DTE 1+ the hurdle is 1.6-3.5 points. Typical 5-minute NIFTY range is ~8-9 points, so a signal needs about 0.2 of a typical bar's move as mean directional drift. None of the screened families gives that.

## 7. Tradetron keyword lists
No survivor, so no list. The near-miss (15:10 PE, 5-minute time exit) would need: time window 15:10, PE leg ATM SPOT (unproven PE-side), Traded Instrument 'time' exit. Not recommended.

## 8. Commands for the main session
None required. Nothing needs the token. Optional, only if the user wants the single near-miss tested anyway (needs new strategy code first, not written): a 15:10 PE 5-minute-exit runner via `bhav run`, in-sample window only. I recommend against it.
Free Tradetron tools (tt_check_edge, tt_straddle_decay, tt_backtest_idea): none requested. Wallet Rs 0; no Tradetron run planned.

## 9. Caveats
- Spread is an assumption (Rs 0.20 per round trip on premium); no quote data.
- Delta/theta come from sparse, selection-biased cached bars. Theta includes IV drift in those days.
- Convexity of option exits (cut losers, run winners) is not credited in the screen; it can only help a signal that already has directional edge, and none does.
- Search not exhaustive: OI/PCR, tick/order-book and cross-asset (SGX/global) signals were out of reach of the data or the exclusion list.
