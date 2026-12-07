"""Post-hoc VIX-regime analysis for scalper backtest runs.

Joins each run's trades.parquet entry date to India VIX daily close, then reports
P&L by VIX bucket. Run from the repo root:

    python scripts/vix_bucket_analysis.py
    python scripts/vix_bucket_analysis.py --self-test
"""

import argparse
import glob
import os
from collections import defaultdict
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

KOLKATA = ZoneInfo("Asia/Kolkata")
BUCKETS = [(10, 11), (11, 12), (12, 13), (13, 14), (14, 15), (15, 18)]
VIX_GLOB = (
    "cache/indstocks/provider=INDstocks/instrument=NIDX_40000107/"
    "interval=1day/trading_date=*/part-*.parquet"
)


def bucket_of(vix):
    """Bucket a VIX close; None means outside the 10-18 research range."""
    for lo, hi in BUCKETS:
        if lo <= vix < hi:
            return (lo, hi)
    if abs(vix - 18.0) < 1e-9:
        return (15, 18)
    return None


def load_vix_closes():
    out = {}
    for path in glob.glob(VIX_GLOB):
        date = os.path.basename(os.path.dirname(path)).split("=")[1]
        table = pq.read_table(path, columns=["close", "coverage_state"])
        closes = [c for c, s in zip(table["close"].to_pylist(), table["coverage_state"].to_pylist())
                  if s == "ready" and c is not None]
        if closes:
            out[pd.Timestamp(date).date()] = closes[-1]
    return out


def metrics(trades):
    n = len(trades)
    if n == 0:
        return {"n": 0, "wr": 0.0, "pf": 0.0, "pnl": 0.0}
    wins = trades[trades > 0]
    losses = trades[trades < 0]
    gross_win = wins.sum()
    gross_loss = -losses.sum()
    pf = gross_win / gross_loss if gross_loss > 0 else float("inf")
    return {"n": n, "wr": len(wins) / n, "pf": pf, "pnl": trades.sum()}


def analyse_runs(runs_dir="runs", prefix="sc_"):
    vix = load_vix_closes()
    rows = []
    for path in sorted(glob.glob(os.path.join(runs_dir, prefix + "*", "trades.parquet"))):
        name = os.path.basename(os.path.dirname(path))
        df = pd.read_parquet(path, columns=["entry_time", "pnl_net"])
        if df.empty:
            continue
        dates = df["entry_time"].dt.tz_convert(KOLKATA).dt.date
        vix_vals = [vix.get(d) for d in dates]
        by_bucket = defaultdict(list)
        for v, pnl in zip(vix_vals, df["pnl_net"]):
            if v is not None:
                b = bucket_of(v)
                if b:
                    by_bucket[b].append(pnl)
        overall = metrics(df["pnl_net"].to_numpy())
        bmetrics = {b: metrics(pd.Series(by_bucket.get(b, []), dtype=float).to_numpy())
                    for b in BUCKETS}
        passes = (overall["pnl"] > 0 and overall["pf"] > 1.2 and overall["n"] >= 300
                  and all(m["pnl"] > 0 for m in bmetrics.values()))
        rows.append((name, overall, bmetrics, passes))
    rows.sort(key=lambda r: (r[3], r[1]["pnl"]), reverse=True)
    return rows


def report(rows):
    print(f"{'variant':<26} {'net':>10} {'PF':>5} {'WR':>5} {'N':>5} "
          + " ".join(f"{lo}-{hi}" for lo, hi in BUCKETS) + "  PASS")
    for name, o, bm, passes in rows:
        cells = " ".join(f"{bm[b]['pnl']:>8.0f}({bm[b]['n']:>3})" for b in BUCKETS)
        print(f"{name:<26} {o['pnl']:>10.0f} {o['pf']:>5.2f} {o['wr']:>5.1%} {o['n']:>5} "
              f"{cells}  {'YES' if passes else 'no'}")
    winners = [r[0] for r in rows if r[3]]
    print(f"\nQualifying variants (net>0, PF>1.2, N>=300, every bucket>0): {winners or 'NONE'}")


def self_test():
    assert bucket_of(10.0) == (10, 11)
    assert bucket_of(10.999) == (10, 11)
    assert bucket_of(11.0) == (11, 12)
    assert bucket_of(14.5) == (14, 15)
    assert bucket_of(18.0) == (15, 18)
    assert bucket_of(9.9) is None
    assert bucket_of(18.1) is None
    m = metrics(pd.Series([100.0, -50.0, 50.0]).to_numpy())
    assert m["n"] == 3 and abs(m["wr"] - 2 / 3) < 1e-9 and abs(m["pf"] - 3.0) < 1e-9
    print("self-test OK")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--runs-dir", default="runs")
    args = ap.parse_args()
    if args.self_test:
        self_test()
    else:
        report(analyse_runs(args.runs_dir))
