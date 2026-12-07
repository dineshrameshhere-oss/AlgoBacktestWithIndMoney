# Fast Scalper Verdict — No Qualifying Champion

## Result

**No variant qualifies.** After implementing the 22-variant scalper sweep from the approved design
(`docs/superpowers/specs/2026-12-07-scalper-design.md`) and backtesting 2025-04-01 → 2026-10-29
on ₹10,000 capital, zero variants meet the success bar:

> net positive overall AND PF > 1.2 AND N ≥ 300 AND positive P&L in every VIX bucket
> (10–11, 11–12, 12–13, 13–14, 14–15, 15–18).

No Tradetron build sheet is produced. Emitting one for a losing variant would present a
non-deployable strategy as deployable.

## Backtest setup

- Runner: `bhav volume-structure`, `VS_SET=scalpers`, Rust build at `rust/target/release/bhav.exe`.
- Window: 2025-04-01 → 2026-10-29 (~18 months). Capital: ₹10,000.
- All 22 scalper variants: premium band ₹80–100 enforced at fill time (out-of-band fills rejected
  before a position opens), TP +2–4%, SL −1–2%, fast breakeven lock on trailing, VIX gate off,
  09:30–14:45 entry window, anti-bait gates (volume, CLV, ATR extension, body ratio, wick anatomy).
- Exits marked at 1-min close; costs modelled at ~₹10/order in `pnl_net` (conservative vs the
  user's "ignore brokerage" simplification).

## Top results (corrected run, `runs/sc_*-1796639xxx` / `runs/sc_*-1796640xxx`)

| Variant | Net ₹ | PF | WR | Trades | Fails |
|---|---:|---:|---:|---:|---|
| sc_ema_ribbon_sl2 | +1,021 | 1.11 | 38.4% | 73 | N<300; PF<1.2; 10–11 bucket −₹1,057 |
| sc_vrev_vol | +819 | 1.08 | 43.3% | 97 | N<300; PF<1.2; 11–12 −₹52, 13–14 −₹745 |
| sc_vwap_pb_cool | +1 | 1.00 | 44.1% | 152 | PF; N; 11–12 −₹4,318 |
| sc_vwap_pb_base | −153 | 0.99 | 43.4% | 145 | net; PF; N; 11–12 −₹4,651 |

All other 18 variants lost money (−₹432 to −₹4,812 net; PF 0.48–0.95).

## VIX-bucket analysis

Full table: `python scripts/vix_bucket_analysis.py --runs-dir runs`.
The 10–11 and 11–12 buckets are the systematic weak spots for most variants; the 15–18 bucket is
usually positive but has few trades. No variant is positive in all six buckets.

## Why this is not surprising

Independent fact-checks of viral scalping strategies (research notes in
`docs/superpowers/specs/2026-12-07-scalper-design.md` and earlier research docs) found that
2–4% TP / 1–2% SL option-buying scalps lose after costs in most VIX regimes. The ₹80–100 premium
band further restricts entries to later-day/near-expiry contracts, where theta decay cuts both
ways. The approved design anticipated this outcome explicitly: disqualify any variant losing in a
bucket and report honestly rather than ship a strategy that fails the user's "every VIX regime"
requirement.

## What would change the answer

- A different exit model (wider SL, or option-selling instead of option-buying) — outside this
  approved design's 2–4%/1–2% constraint.
- Different premium band or strike selection (ITM/OTM offsets) — changes the user's ₹80–100 rule.
- Lower costs than ₹10/order — the user asked to ignore brokerage, but the engine's `pnl_net`
  already includes costs; even on `pnl_gross`, most variants remain negative.

## Review findings addressed

An independent whole-branch review found one critical defect and two lower-severity items:

- **Critical (fixed):** a fill rejected for falling outside the ₹80–100 premium band still consumed
  the day's entry slot, so a later valid signal in the same session was silently skipped. The
  strategy now refunds the slot on a rejected order (`reject_entry` + runner `on_option_order`),
  covered by an engine test and a runner test. Trade counts in the table above therefore reflect
  the corrected behaviour.
- **VIX buckets (6, not 4):** the spec named 4 buckets; the script and plan use 6
  (10–11 … 15–18). Finer buckets are strictly stricter, so the qualification bar is harder, not
  looser. The 6-bucket split is what the results above use.
- **VwapPullback confirmation (deferred):** the arm compares against a VWAP computed 3 bars back
  rather than the spec's "next bar closes above VWAP". It is a valid rising-VWAP confirmation
  filter, not a correctness bug, and the variant does not qualify either way.

## Compliance notes

- User's "ignore brokerage" simplification: `pnl_net` includes ~₹10/order, so these results are
  stricter than the user's assumption. `pnl_gross` is available in `trades.parquet` for a
  cost-free view, but does not rescue the failing variants.
- No TypeSafe API calls were made: no fill/setup ambiguity required a typed question, and paid
  calls require explicit user go-ahead.
- INDSTOCKS_TOKEN was supplied only via process environment, never printed, committed, or persisted.
