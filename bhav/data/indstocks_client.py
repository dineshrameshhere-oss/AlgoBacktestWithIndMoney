"""INDstocks historical market-data client for Bhav."""
from __future__ import annotations

import csv
import io
import time
from dataclasses import dataclass
from datetime import date, datetime, time as day_time, timedelta
from zoneinfo import ZoneInfo

import httpx

from bhav.data.underlyings import by_key
from bhav.data.futures import FuturesRoll

BASE_URL = "https://api.indstocks.com"
IST = ZoneInfo("Asia/Kolkata")


class IndstocksError(Exception):
    """Raised when INDstocks cannot provide the requested market data."""


class IndstocksTokenError(IndstocksError):
    """Raised when the INDstocks access token is missing, invalid, or expired."""


@dataclass(frozen=True)
class OptionContract:
    instrument_key: str
    strike: int
    option_type: str
    expiry: date


class IndstocksClient:
    """Adapter for the INDstocks historical, expired-candle and contract APIs."""

    def __init__(self, token: str, *, timeout: float = 30.0, retries: int = 3) -> None:
        if not token or token == "PASTE_YOUR_TOKEN_HERE":
            raise IndstocksError("Missing INDSTOCKS_TOKEN access token")
        self._client = httpx.Client(
            base_url=BASE_URL,
            timeout=timeout,
            headers={"Authorization": token, "Accept": "application/json"},
        )
        self._retries = retries
        self._last_request = 0.0
        self._index_codes: dict[str, str] | None = None

    def __enter__(self) -> IndstocksClient:
        return self

    def __exit__(self, *_: object) -> None:
        self._client.close()

    def close(self) -> None:
        self._client.close()

    def _get(self, path: str, params: dict | None = None, *, csv_response: bool = False):
        last_error: Exception | None = None
        for attempt in range(self._retries):
            try:
                delay = 0.21 - (time.monotonic() - self._last_request)
                if delay > 0:
                    time.sleep(delay)
                response = self._client.get(path, params=params)
                self._last_request = time.monotonic()
                if response.status_code == 401 or response.status_code == 403:
                    raise IndstocksTokenError(
                        "INDstocks rejected the access token. Generate a fresh token; tokens expire at 07:00 IST the next day."
                    )
                if response.status_code == 429 or response.status_code >= 500:
                    time.sleep(0.5 * (2**attempt))
                    continue
                response.raise_for_status()
                if csv_response:
                    return response.text
                body = response.json()
                if body.get("success") is False or body.get("status") == "error":
                    raise IndstocksError(body.get("debug_info") or body.get("message") or "INDstocks API error")
                return body.get("data", {})
            except (httpx.TransportError, httpx.TimeoutException) as exc:
                last_error = exc
                time.sleep(0.5 * (2**attempt))
        raise IndstocksError(f"INDstocks request failed after {self._retries} attempts: {last_error}") from last_error

    @staticmethod
    def _exchange_and_underlying(key: str) -> tuple[str, str]:
        if key.upper() in {"INDIA VIX", "INDIA_VIX"}:
            return "NSE", "INDIA VIX"
        spec = by_key(key)
        if not spec or not spec.futures_name:
            raise IndstocksError(f"Unsupported index key for INDstocks: {key}")
        exchange = "BSE" if key.startswith("BSE_") else "NSE"
        return exchange, spec.futures_name

    @staticmethod
    def _index_alias(key: str) -> str:
        if key.upper() in {"INDIA VIX", "INDIA_VIX"}:
            return "INDIA VIX"
        aliases = {
            "NSE_INDEX|Nifty 50": "NIFTY 50",
            "NSE_INDEX|Nifty Bank": "NIFTY BANK",
            "NSE_INDEX|Nifty Fin Service": "NIFTY FIN SERVICE",
            "NSE_INDEX|NIFTY MID SELECT": "NIFTY MID SELECT",
            "NSE_INDEX|Nifty Next 50": "NIFTY NEXT 50",
            "BSE_INDEX|SENSEX": "SENSEX",
            "BSE_INDEX|BANKEX": "BANKEX",
            "BSE_INDEX|SENSEX 50": "SENSEX 50",
        }
        if key not in aliases:
            raise IndstocksError(f"Unsupported index key for INDstocks: {key}")
        return aliases[key]

    def _load_index_codes(self) -> dict[str, str]:
        if self._index_codes is None:
            text = self._get("/market/instruments", {"source": "index"}, csv_response=True)
            rows = csv.reader(io.StringIO(text))
            next(rows, None)
            self._index_codes = {
                f"{row[0].strip().upper()}:{row[1].strip().upper()}": row[2].strip()
                for row in rows if len(row) >= 3
            }
        return self._index_codes

    @staticmethod
    def _epoch_ms(d: date) -> int:
        return int(datetime.combine(d, day_time.min, IST).timestamp() * 1000)

    @staticmethod
    def _candles(data: dict, code: str) -> list[list]:
        raw = (data.get(code) or {}).get("candles") or []
        return [
            [datetime.fromtimestamp(int(c["ts"]), IST).isoformat(), c["o"], c["h"], c["l"], c["c"], c["v"]]
            for c in raw
        ]

    def get_index_candles(self, instrument_key: str, interval: str, from_date: date, to_date: date) -> list[list]:
        if instrument_key.startswith(("NFO_", "BFO_")):
            data = self._get(
                f"/market/historical/{interval}",
                {"scrip-codes": instrument_key, "start_time": self._epoch_ms(from_date), "end_time": self._epoch_ms(to_date + timedelta(days=1))},
            )
            return self._candles(data, instrument_key)
        if instrument_key.endswith("FUT"):
            return self.get_expired_option_candles(instrument_key, interval, from_date, to_date)
        exchange, _ = self._exchange_and_underlying(instrument_key)
        index_name = self._index_alias(instrument_key)
        index_id = self._load_index_codes().get(f"{exchange.upper()}:{index_name.upper()}")
        if not index_id:
            raise IndstocksError(f"INDstocks index master has no entry for {index_name}")
        # Index historical data uses the index scrip-code namespace (NIDX_/BIDX_),
        # not the plain exchange prefix (NSE_/BSE_) — the latter returns DATA_NOT_AVAILABLE.
        idx_prefix = {"NSE": "NIDX", "BSE": "BIDX"}.get(exchange.upper(), f"{exchange.upper()}IDX")
        code = f"{idx_prefix}_{index_id}"
        data = self._get(
            f"/market/historical/{interval}",
            {"scrip-codes": code, "start_time": self._epoch_ms(from_date), "end_time": self._epoch_ms(to_date + timedelta(days=1))},
        )
        return self._candles(data, code)

    def get_expired_expiries(self, underlying_key: str) -> list[date]:
        _, underlying = self._exchange_and_underlying(underlying_key)
        today = datetime.now(IST).date()
        start = today - timedelta(days=365 * 5)
        expiries: set[date] = set()
        cursor = start
        while cursor <= today:
            chunk_end = min(cursor + timedelta(days=364), today)
            data = self._get(
                "/market/instruments/expired/expiries",
                {"underlying": underlying, "segment": "DERIVATIVE", "expiry_from": cursor.isoformat(), "expiry_to": chunk_end.isoformat()},
            )
            expiries.update(date.fromisoformat(value) for value in data or [])
            cursor = chunk_end + timedelta(days=1)
        live = self._get(
            "/market/instruments/expiries",
            {"underlying": underlying, "segment": "DERIVATIVE"},
        )
        expiries.update(date.fromisoformat(value) for value in live or [])
        return sorted(expiries)

    def get_expired_contracts(self, underlying_key: str, expiry: date) -> list[OptionContract]:
        exchange, underlying = self._exchange_and_underlying(underlying_key)
        code_prefix = "BFO" if exchange == "BSE" else "NFO"
        today = datetime.now(IST).date()
        if expiry < today:
            data = self._get(
                "/market/instruments/expired/contracts",
                {"underlying": underlying, "segment": "DERIVATIVE", "expiry": expiry.isoformat(), "instrument_type": "OPTIDX"},
            )
            live = False
        else:
            page = 1
            data = []
            while True:
                result = self._get(
                    "/market/instruments/search",
                    {"underlying": underlying, "segment": "DERIVATIVE", "expiry": expiry.isoformat(), "instrument_type": "OPTIDX", "page": page, "page_size": 100},
                )
                page_data = result.get("instruments", [])
                data.extend(page_data)
                if len(data) >= int(result.get("count", len(data))) or not page_data:
                    break
                page += 1
            live = True
        return [
            OptionContract(
                f"{code_prefix}_{c['security_id']}" if live else c["trading_symbol"],
                int(float(c["strike_price"])), c["option_type"], expiry
            )
            for c in data or []
            if (c.get("security_id") if live else c.get("trading_symbol"))
            and c.get("option_type") in ("CE", "PE")
            and c.get("strike_price") is not None
        ]

    def futures_roll(self, underlying_key: str, start: date, end: date) -> FuturesRoll:
        """Build a daily front-month index-futures roll from INDstocks contracts."""
        exchange, underlying = self._exchange_and_underlying(underlying_key)
        code_prefix = "BFO" if exchange == "BSE" else "NFO"
        today = datetime.now(IST).date()
        expiry_to_key: dict[date, str] = {}
        expired_to = min(end, today)
        if start <= expired_to:
            expiry_values = self._get(
                "/market/instruments/expired/expiries",
                {"underlying": underlying, "segment": "DERIVATIVE", "expiry_from": start.isoformat(), "expiry_to": expired_to.isoformat()},
            )
            for expiry_value in expiry_values or []:
                expiry = date.fromisoformat(expiry_value)
                rows = self._get(
                    "/market/instruments/expired/contracts",
                    {"underlying": underlying, "segment": "DERIVATIVE", "expiry": expiry_value, "instrument_type": "FUTIDX"},
                )
                for contract in rows or []:
                    symbol = contract.get("trading_symbol")
                    if symbol and symbol.endswith("FUT"):
                        expiry_to_key[expiry] = symbol

        page = 1
        while True:
            result = self._get(
                "/market/instruments/search",
                {"underlying": underlying, "segment": "DERIVATIVE", "instrument_type": "FUTIDX", "page": page, "page_size": 100},
            )
            rows = result.get("instruments", [])
            for contract in rows:
                if contract.get("security_id") and contract.get("expiry"):
                    expiry = date.fromisoformat(contract["expiry"])
                    expiry_to_key[expiry] = f"{code_prefix}_{contract['security_id']}"
            if len(rows) >= int(result.get("count", len(rows))) or not rows:
                break
            page += 1

        if not expiry_to_key:
            raise IndstocksError(f"INDstocks returned no {underlying} futures for {start} to {end}")
        return FuturesRoll([(expiry, key) for expiry, key in expiry_to_key.items()])

    def get_expired_option_candles(self, expired_key: str, interval: str, from_date: date, to_date: date) -> list[list]:
        max_days = 15 if interval in ("60minute", "120minute", "180minute", "240minute") else 7
        out: list[list] = []
        cursor = from_date
        while cursor <= to_date:
            chunk_end = min(cursor + timedelta(days=max_days - 1), to_date)
            times = {"start_time": self._epoch_ms(cursor), "end_time": self._epoch_ms(chunk_end + timedelta(days=1))}
            if expired_key.startswith(("NFO_", "BFO_")):
                data = self._get(f"/market/historical/{interval}", {"scrip-codes": expired_key, **times})
            else:
                segment = "BFO" if expired_key.startswith(("SENSEX", "BANKEX")) else "NFO"
                data = self._get(
                    f"/market/historical/expired/{interval}",
                    {"trading-symbols": expired_key, "segment": segment, **times},
                )
            out.extend(self._candles(data, expired_key))
            cursor = chunk_end + timedelta(days=1)
        return out
