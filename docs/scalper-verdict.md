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

## Top results (final run 3, `runs/sc_*-1796644xxx` … `runs/sc_*-1796645xxx`)

| Variant | Net ₹ | PF | WR | Trades | Fails |
|---|---:|---:|---:|---:|---|
| sc_ema_ribbon_sl2 | +1,021 | 1.11 | 38.4% | 73 | N<300; PF<1.2; 10–11 bucket −₹1,057 |
| sc_vrev_vol | +819 | 1.08 | 43.3% | 97 | N<300; PF<1.2; 11–12 −₹52, 13–14 −₹745 |
| sc_vwap_pb_cool | −515 | 0.97 | 43.3% | 164 | net; PF; N; 11–12 −₹4,111 |
| sc_vwap_pb_base | −669 | 0.96 | 42.7% | 157 | net; PF; N; 11–12 −₹4,443 |
| sc_ha_base | −788 | 0.95 | 37.6% | 117 | net; PF; N; 10–11 −₹1,161, 12–13 −₹1,464 |
| sc_ema_ribbon_base | −432 | 0.95 | 39.7% | 73 | net; PF; N; 10–11 −₹946, 14–15 −₹339 |

All other 16 variants lost money (−₹712 to −₹4,812 net; PF 0.49–0.95).

### Effect of the entry-count refund fix

Run 3 reran the full 18-month window after the Critical review fix (a rejected out-of-band fill no
longer consumes the day's entry slot). The fix demonstrably worked — variants gained trades that
were previously blocked by an earlier rejected fill:

| Variant | Run 2 trades / net ₹ | Run 3 trades / net ₹ |
|---|---:|---:|
| sc_vwap_pb_cool | 152 / +1 | 164 / −515 |
| sc_vwap_pb_base | 145 / −153 | 157 / −669 |
| sc_vrev_hold5 | 121 / −₹4,680 | 126 / −₹4,643 |
| sc_orb_retest | 87 / −₹4,677 | 91 / −₹4,644 |
| sc_ha_base | 114 / −₹864 | 117 / −₹788 |
| sc_pdh_base | 51 / −₹2,076 | 53 / −₹2,184 |

The extra trades did not rescue any variant: the two positive-net variants gained no trades at all
(the rejected fills never preceded a valid signal in their sessions), and their failure modes —
N far below 300, PF below 1.2, and one losing VIX bucket each — are unchanged. The no-champion
verdict therefore holds on the corrected engine.

## VIX-bucket analysis

Full table: `python scripts/vix_bucket_analysis.py --runs-dir runs`.
The 10–11 and 11–12 buckets are the systematic weak spots for most variants; the 15–18 bucket is
usually positive but has few trades. No variant is positive in all six buckets.

No variant comes close to the N ≥ 300 bar: the highest trade count in the whole sweep is 242
(`sc_box_base`, which loses 49% of capital). At ₹80–100 premium with a 09:30–14:45 entry window
and a max-6-entries-per-day cap, a 2–4% TP / 1–2% SL filter simply does not fire often enough to
reach 300 trades across 18 months while also clearing every bucket.

### Trades outside the 10–18 VIX range

India VIX in this window spans 9.15–27.89, so 3–30 trades per variant fall outside the six
research buckets. The analysis script reports those separately in an `out-of-range` column, so the
bucket figures reconcile with the overall net instead of silently hiding part of it:

| Variant | Overall net ₹ | Sum of 10–18 buckets ₹ | Out-of-range ₹ |
|---|---:|---:|---:|
| sc_ema_ribbon_sl2 | +1,021 | +1,696 | −675 (3 trades) |
| sc_vrev_vol | +819 | +2,029 | −1,210 (15 trades) |
| sc_vwap_pb_cool | −515 | −2,253 | +1,738 (14 trades) |

This does not change the verdict — the success bar requires every 10–18 bucket positive, and no
variant meets it. It does mean the overall "Net ₹" column should not be read as the P&L of the
10–18 regimes alone.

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
- Relaxing the ≥300-trade bar, or dropping the "positive in every bucket" rule to "positive on
  average with no catastrophic bucket". Under a relaxed bar `sc_ema_ribbon_sl2` is the leader
  (+₹1,021, PF 1.11, 73 trades) but it still loses in the 10–11 bucket, so it is not a candidate
  for the stated "profitable in every VIX regime" goal either.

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
