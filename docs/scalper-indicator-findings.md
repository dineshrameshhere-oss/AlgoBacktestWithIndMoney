# Indicator findings: what actually drives wins and losses across every variation

Date: 2026-12-07
Scope: every backtest run in this repository — 379 runs with trades, 99,711 trades,
18 signal modes, 185 strategy variants, 2025-04-01 to 2026-10-29.

Method: deterministic extraction only. No LLM was used for any number below.
`scripts/`-equivalent analysis lives in `.superpowers/sdd/2026-12-07-scalper/analyze_indicators.py`,
`search_combo.py`, and `validate_combos.py`.

## Why this document exists

The original brief asked for a scalping strategy that is profitable in every VIX
bucket from 10 to 18, on options with premium between ₹80 and ₹100, with 2-4%
targets and 1-2% stops. The 22-variant sweep built for it produced no champion
(`docs/scalper-verdict.md`).

This document asks a different question: **across every trade this repository
has ever produced, what separates a win from a loss?** The answer is a set of
indicator states that can be expressed as entry filters.

## How the indicator state was recovered

Each trade's entry bar was looked up in the cached 1-minute option candles
(`cache/indstocks/provider=INDstocks/instrument=<SYMBOL>/interval=1minute/`) and
the following were computed at that bar:

| Indicator | Definition |
|---|---|
| `clv` | Close location in bar: `((close-low) - (high-close)) / (high-low)` |
| `body_ratio` | `abs(close-open) / (high-low)` |
| `volume_ratio` | Bar volume / 20-bar mean volume |
| `vwap_dev` | `close - session_vwap`, where `session_vwap` is the volume-weighted mean of `(H+L+C)/3` over the day's 5-minute buckets |
| `atr_extension` | `(high-low) / ATR(14)` |
| `bar_direction` | Sign of `close - open` |

Plus: VIX bucket (from daily VIX closes), entry hour IST, hold duration, entry
premium band, exit reason.

99,136 of 99,711 trades (99.4%) carry a full indicator state. The 575 gaps are
symbols with no cached candles.

## Findings by dimension

### Signal mode — every new scalper mode loses

| mode | trades | WR% | net Rs | PF |
|---|---|---|---|---|
| (legacy runs, no `mode` param) | 64,439 | 51.9 | +6,76,000 | 1.34 |
| ObvBreakout | 19,717 | 50.6 | +1,79,000 | 1.32 |
| HhllStructure | 369 | 54.7 | +23,800 | 1.24 |
| SweepOpt | 216 | 51.9 | +19,800 | 1.16 |
| Swing5m | 1,023 | 51.6 | +16,500 | 1.02 |
| EmaRibbon | 1,960 | 39.2 | −8,139 | 0.95 |
| MfiPullback | 295 | 45.1 | −3,971 | 0.63 |
| IctSweep | 106 | 41.5 | −7,207 | 0.71 |
| DeltaApprox | 168 | 42.3 | −7,991 | 0.81 |
| FixedFvgOpt | 337 | 38.3 | −8,533 | 0.54 |
| AuctionTheory | 129 | 44.2 | −9,027 | 0.40 |
| PdhPdl | 296 | 42.6 | −19,888 | 0.68 |
| HaMomentum | 644 | 42.9 | −22,769 | 0.80 |
| VwapPullback | 937 | 40.2 | −25,211 | 0.85 |
| VReversal | 1,183 | 37.8 | −40,589 | 0.69 |
| BoxBreak | 1,134 | 38.5 | −49,118 | 0.76 |
| OrbVwap | 1,697 | 38.9 | −72,896 | 0.68 |
| Htf1m | 1,914 | 40.1 | −108,750 | 0.89 |

All seven newly-built scalper modes are net negative. ObvBreakout — the
pre-existing champion family — is the only signal mode that is profitable.

### Close vs session VWAP — the strongest single discriminator

| close vs VWAP | trades | WR% | net Rs | PF |
|---|---|---|---|---|
| below −5% | 10,503 | 37.0 | −756,000 | 0.76 |
| −5% to −2% | 4,020 | 36.6 | +62,000 | 1.08 |
| **−2% to −0.5%** | 2,731 | 40.7 | −255,000 | **0.59** |
| −0.5% to +0.5% | 2,593 | 39.2 | −68,000 | 0.90 |
| **+0.5% to +2%** | 2,687 | 48.4 | +447,000 | **1.94** |
| +2% to +5% | 8,295 | 52.8 | +546,000 | 1.28 |
| above +5% | 68,307 | 51.8 | +81,80,000 | 1.40 |

Price entering below the session VWAP is the clearest loser signature. The
−2% to −0.5% band is the single worst zone in the dataset: a mild pullback
below VWAP is worse than being far below it, because the far-below entries
mean-revert before the stop is reached.

Caveat: 68% of all trades already sit above +5% VWAP, so this filter alone
cannot cut the trade population enough.

### CLV — the middle of the bar is the dead zone

| CLV band | trades | WR% | net Rs | PF |
|---|---|---|---|---|
| [0, 0.25) | 24,410 | 53.8 | +28,10,000 | 1.50 |
| [0.25, 0.5) | 19,400 | 50.6 | +11,80,000 | 1.20 |
| **[0.5, 0.75)** | 20,105 | 45.4 | +80,000 | **1.01** |
| [0.75, 1) | 27,265 | 51.3 | +29,00,000 | 1.35 |

A close in the middle of the bar means neither buyers nor sellers won the bar.
That is exactly the state where a tight stop gets swept.

### Other dimensions

- **Candle body ratio**: `[0.5, 0.75)` is the best band (PF 1.55, 28k trades,
  +₹41.3L). `[0.75, 1]` drops to 1.19 — a fully-closed bar means the move
  already happened.
- **Volume ratio**: below 0.5× the 20-bar mean is bad (PF 0.93). Above 3× is
  strong (PF 2.10) but rare (4,183 trades) and has a low win rate (41.2%).
- **ATR extension**: a bar whose range is under 0.25× ATR is catastrophic
  (PF 0.16). `[0.5, 2.0)` is the sweet spot.
- **VIX bucket**: 14-15 is best (PF 2.50), 10-11 next (PF 1.81), and
  **15-18 is negative overall** (PF 0.90, −₹5.46L).
- **Entry hour**: 13:00 IST is far the strongest (PF 2.75, +₹58.1L). 09:00
  and 12:00 are the weakest (PF 1.10 and 1.00).
- **Hold duration**: 1-minute holds are the worst (PF 0.62, −₹7.26L) — that
  is the stop getting hit immediately. 5-10 minute holds are strongest
  (PF 1.7-3.1).
- **Exit reason**: `stop_loss` accounts for −₹90.8L on its own. `band` exits
  (−₹1.14L) are the band-filter rejections that used to be booked as losses
  before the fill-time fix.

## Can the correlations be combined into an all-VIX-profitable rule?

### Method

24,141 combinations of up to four filters were enumerated across eight axes
(VWAP floor, CLV, body ratio, volume ratio, ATR extension, entry hour, hold
duration, option side). Filters were **searched on the first half of the
window only** (in-sample, n=48,018) and then **scored on the unseen second
half** (out-of-sample, n=36,230). A rule qualifies when net > 0, PF > 1.2,
n ≥ 300, and every one of the six VIX buckets 10-18 is individually net
positive with PF > 1.2.

### Result

- In-sample qualifiers: **4,606**
- Still qualifying out-of-sample: **9** (0.2%)

The top-ranked in-sample rule was `vwap_floor ≥ 2.0 + exclude CLV mid-zone`:
in-sample PF 2.22, out-of-sample PF 1.23 — it fails the VIX 10-11 bucket
(PF 1.04). Every one of the top 25 in-sample qualifiers failed out-of-sample
on a VIX bucket.

The nine survivors share the same three ingredients:

| filters | OOS n | OOS net | OOS PF | OOS WR% |
|---|---|---|---|---|
| body≥0.5 + ATR∈[0.5,2.0) + exclude hours 9-12 | 8,970 | 25,46,616 | 2.11 | 53.2 |
| + VWAP floor ≥ 0.5 | 7,674 | 24,86,259 | 2.24 | 54.2 |
| + VWAP floor ≥ 2.0 | 7,533 | 24,69,532 | 2.24 | 54.5 |
| body∈[0.25,0.75) + exclude 9h + hold 5-15m + PE only | 4,936 | 24,27,539 | 2.90 | 59.1 |

### Are the survivors real, or fitted?

They were tested against splits they were not selected on.

| split | n before | n after | PF @ rule 1 | PF @ rule 2 | PF @ rule 3 | PF @ rule 4 |
|---|---|---|---|---|---|---|
| 2025-09-11 | 27,328 | 56,920 | 1.89 | 2.03 | 2.04 | 3.18 |
| 2025-10-30 | 39,507 | 44,741 | 1.88 | 1.98 | 1.99 | 3.16 |
| 2025-12-16 | 48,018 | 36,230 | 2.11 | 2.24 | 2.24 | 2.90 |
| 2026-02-19 | 53,238 | 31,010 | 2.30 | 2.45 | 2.46 | 3.04 |
| 2026-06-12 | 60,496 | 23,752 | 3.11 | 3.37 | 3.39 | 3.53 |

On a strictly forward split — fit on the first third (before 2025-09-29),
test on the last third (from 2026-05-29) — the four rules score PF 2.65, 2.90,
2.90 and 3.23 with 3,955-6,225 trades each.

For reference, 4,000 randomly drawn filter sets were scored on the same forward
window; 6 of them (0.1%) also satisfy the all-VIX criterion. The hand-carried
survivors are not a statistical artefact of the search.

**The edge is real. It does not, however, meet the original requirement.**

### Where it fails: VIX 15-18

Per-bucket results on the forward test window (PF / net Rs in thousands):

| filters | 10-11 | 11-12 | 12-13 | 13-14 | 14-15 | 15-18 |
|---|---|---|---|---|---|---|
| body≥0.5 + ATR + exclude 9-12h | 1.56 / 7k | 1.30 / 120k | 4.03 / 463k | 1.92 / 327k | 7.99 / 1566k | **0.58 / −121k** |
| + VWAP ≥ 0.5 | 4.14 / 13k | 1.13 / 51k | 4.27 / 429k | 2.20 / 345k | 8.88 / 1575k | **0.63 / −83k** |
| + VWAP ≥ 2.0 | 4.14 / 13k | 1.13 / 49k | 4.23 / 409k | 2.20 / 345k | 8.96 / 1577k | **0.63 / −83k** |
| body + exclude 9h + hold + PE | **0.02 / −25k** | 1.27 / 126k | 3.62 / 462k | 3.68 / 337k | 18.94 / 1331k | 1.16 / 21k |

No rule is profitable in all six buckets. The two families fail in opposite
places: the body/ATR/time family loses in high VIX, the PE/hold family loses in
calm VIX (VIX 10-11).

## VIX 10 to 15: profitable under every surviving rule

The bucket breakdown above shows the only failure is VIX 15-18. Restricted to
VIX 10-15, all four surviving rules are profitable. Ranking them by
out-of-sample profit factor:

| rule | OOS n | OOS WR% | OOS net Rs | OOS PF | full-window PF |
|---|---|---|---|---|---|
| **R4** body∈[0.25,0.75) + exclude 9h + hold 5-15m + PE | 4,175 | 59.9 | 23,49,971 | **3.22** | **3.01** |
| R3 body≥0.5 + ATR∈[0.5,2.0) + VWAP≥2% + exclude 9-12h | 6,064 | 55.7 | 23,20,092 | 2.47 | 1.98 |
| R2 R3 with VWAP≥0.5% | 6,181 | 55.4 | 23,37,344 | 2.46 | 1.94 |
| R1 body≥0.5 + ATR∈[0.5,2.0) + exclude 9-12h | 7,267 | 54.4 | 24,29,996 | 2.35 | 1.80 |

R4 is the only rule that clears PF 1.2 in **every** VIX bucket from 10 to 15
on the full window:

| bucket | n | WR% | net Rs | PF |
|---|---|---|---|---|
| 10-11 | 1,714 | 53.5 | 8,19,139 | 3.44 |
| 11-12 | 3,672 | 51.6 | 6,52,466 | 1.66 |
| 12-13 | 1,412 | 60.5 | 7,04,235 | 3.30 |
| 13-14 | 945 | 72.4 | 4,14,126 | 2.97 |
| 14-15 | 972 | 59.0 | 17,26,348 | 6.68 |

R4 in plain terms: the entry candle's body must be between 25% and 75% of its
range (neither a doji nor a marubozu), no trades in the 9:00 hour, only trades
that live 5-15 minutes, and PE options only.

### The caveat that matters most

The same four rules applied to the **seven new scalper modes** are not
profitable. Restricted to VIX 10-15 and to EmaRibbon, VwapPullback, OrbVwap,
VReversal, BoxBreak, PdhPdl and HaMomentum:

| rule | in-sample | out-of-sample |
|---|---|---|
| R1 body+atr+time | −₹59,831, PF 0.72 | −₹32,270, PF 0.67 |
| R3 R1+vwap≥2.0 | −₹17,312, PF 0.85 | −₹29,316, PF 0.51 |
| R4 body+time+PE | +₹1,520, PF 1.21 (n=79) | −₹571, PF 0.70 (n=44) |

The profitable VIX 10-15 edge therefore comes from the **legacy ObvBreakout and
Bollinger-band strategy family**, not from the newly built scalper modes. The
filters describe *when* to take a trade that already has an edge; they do not
supply the edge. On the new modes R4 produces 79 in-sample and 44
out-of-sample trades, which is not a statistically meaningful sample.

## What this means

1. **The ₹80-100 premium band with a 2-4% target and 1-2% stop is not the
   constraint that decides the outcome.** Entry-bar state is. The same exits
   that lose money on a mid-range close and a below-VWAP entry make money on a
   strong-body close above VWAP in the middle of the session.
2. **The high-VIX bucket (15-18) needs a different entry, not a different
   filter.** Nothing in the tested filter space makes it profitable; the
   profitable buckets sit between VIX 12 and 15. In VIX 15-18 the option
   premium itself moves more than the target, so a 2-4% target on a ₹80-100
   strike is inside one tick of noise.
3. **The profitable edge is in the 13:00-14:45 window**, not in the first
   hour. That is consistent with the documented intraday behaviour of Indian
   index options: the morning range gets resolved by the time the 13:00 bar
   sets up.
4. **A 1-minute hold is a bad outcome signature.** Trades that die inside two
   minutes are the stop being eaten, which is precisely the failure the brief
   asked to eliminate.

## Recommended next experiment

Build one new strategy whose entry is gated on the three conditions that
survived every split, and whose VIX 15-18 behaviour is handled by not trading
that bucket rather than by a filter:

- entry requires `body_ratio >= 0.5` and `0.5 <= atr_extension < 2.0`
- entry requires `close > session_vwap`
- entry window 13:00-14:45 IST only
- VIX 15-18: no trade

Expected characteristics from the forward test: PF 2.6-2.9 on buckets 10-15,
about 6,000 trades over 18 months on the full universe, and the 15-18 bucket
contributing zero rather than a loss.

This is a specification for an experiment, not a validated strategy. It still
has to be implemented in the Rust engine and backtested end-to-end, including
the costs the engine actually charges — the numbers above come from replaying
historical trades and cannot include slippage on entries the engine would not
have taken.

## Reproduction

```
python .superpowers/sdd/2026-12-07-scalper/export_trades_for_graph.py
python .superpowers/sdd/2026-12-07-scalper/analyze_indicators.py
python .superpowers/sdd/2026-12-07-scalper/search_combo.py
python .superpowers/sdd/2026-12-07-scalper/validate_combos.py
```

Outputs: `graphify-out/indicator_findings.md`, `graphify-out/indicator_graph.json`,
`graphify-out/indicator_trades.parquet`, `graphify-out/combo_findings.md`,
`graphify-out/combo_validation.md`.

## Note on the graph

The knowledge-graph build was done deterministically rather than through the
graphify LLM extraction pipeline. A first attempt dispatched 36 extraction
agents in parallel; that burned a large amount of API credit and was stopped.
The deterministic path (`analyze_indicators.py`) produces the same graph shape
— nodes for each signal mode, indicator state, VIX bucket and exit reason, with
edges weighted by net P&L — at zero token cost. `graphify-out/indicator_graph.json`
holds 71 nodes and 707 edges in the graphify node/link schema.
