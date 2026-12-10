"""Record the live NIFTY option chain (OI, bid/ask, IV, Greeks) once a minute.

IndMoney has no historical OI, so this builds the dataset forward. One JSON line per
snapshot goes to rust/cache/oi_snapshots/YYYY-MM-DD.jsonl (raw chain, nearest expiry).

Token comes from the INDSTOCKS_TOKEN env var only and is never written or printed.
Run it each trading day with a fresh token; it exits after market close.

    $env:INDSTOCKS_TOKEN = "<token>"; python scripts/oi_collector.py
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path

BASE = "https://api.indstocks.com"
IST = timezone(timedelta(hours=5, minutes=30))
SESSION_OPEN, SESSION_CLOSE = dtime(9, 15), dtime(15, 35)
NIFTY_SCRIP = "40000001"  # SECURITY_ID of NIFTY 50 in the index instruments file
DEFAULT_OUT = Path(__file__).resolve().parent.parent / "rust" / "cache" / "oi_snapshots"


class AuthError(Exception):
    pass


def get(path, params, token):
    url = f"{BASE}{path}?{urllib.parse.urlencode(params)}"
    request = urllib.request.Request(url, headers={"Authorization": token})
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code in (401, 403):
            raise AuthError(f"HTTP {error.code}: token rejected or expired") from None
        raise


def nearest_expiry(expiries, today):
    """First expiry on or after today; `expiries` is ascending ISO dates."""
    return next((e for e in expiries if e >= today.isoformat()), None)


def snapshot(token, expiry, strikes):
    body = get(
        "/market/option-chain",
        {"exchange": "NSE", "segment": "INDEX", "underlying-scrip": NIFTY_SCRIP,
         "expiry": expiry, "strike_count": strikes},
        token,
    )
    data = body["data"]
    return {
        "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "expiry": data["expiry"],
        "underlying_ltp": data["underlying_ltp"],
        "strikes": data["strikes"],
    }


def append(out_dir, record):
    out_dir.mkdir(parents=True, exist_ok=True)
    day = datetime.fromisoformat(record["ts"]).astimezone(IST).date().isoformat()
    with open(out_dir / f"{day}.jsonl", "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, separators=(",", ":")) + "\n")


def list_expiries(token):
    return get("/market/instruments/expiries", {"underlying": "NIFTY", "segment": "DERIVATIVE"}, token)["data"]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--interval", type=int, default=60, help="seconds between snapshots")
    parser.add_argument("--strikes", type=int, default=10, help="strikes per side of ATM")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--once", action="store_true", help="take one snapshot now and exit")
    args = parser.parse_args(argv)

    token = os.environ.get("INDSTOCKS_TOKEN")
    if not token:
        print("INDSTOCKS_TOKEN is not set", file=sys.stderr)
        return 2

    expiry, written, failures = None, 0, 0
    try:
        while True:
            now = datetime.now(IST)
            if not args.once:
                if now.weekday() >= 5 or now.time() > SESSION_CLOSE:
                    break
                if now.time() < SESSION_OPEN:
                    time.sleep(min(30, args.interval))
                    continue
            started = time.monotonic()
            try:
                if expiry is None or expiry < now.date().isoformat():
                    expiry = nearest_expiry(list_expiries(token), now.date())
                    if expiry is None:
                        raise ValueError("no upcoming expiry returned")
                append(args.out, snapshot(token, expiry, args.strikes))
                written += 1
            except AuthError as error:
                print(f"auth failed: {error}. wrote {written} snapshots", file=sys.stderr)
                return 2
            except (urllib.error.URLError, ValueError, KeyError) as error:
                failures += 1
                print(f"{now:%H:%M:%S} snapshot failed: {type(error).__name__}: {error}", file=sys.stderr)
                if isinstance(error, urllib.error.HTTPError) and error.code == 429:
                    time.sleep(5)
            if args.once:
                break
            time.sleep(max(1.0, args.interval - (time.monotonic() - started)))
    except KeyboardInterrupt:
        pass
    print(f"done: {written} snapshots, {failures} failures -> {args.out}")
    return 0 if written or not args.once else 1


if __name__ == "__main__":
    sys.exit(main())
