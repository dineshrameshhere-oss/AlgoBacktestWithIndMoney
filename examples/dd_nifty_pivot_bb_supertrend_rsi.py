"""NIFTY long-option breakout using the selected BB/ST/RSI/Pivot settings.

Rule translation used here: enter only when all filters agree. Longs require a
close breakout above both the upper Bollinger band and daily R1; shorts require
the corresponding lower-band/S1 breakout. India VIX is allowed up to 1.05 times
the daily close from the session before it. That VIX interpretation is an
assumption because the original Tradetron condition expression was not supplied.
"""
from __future__ import annotations

from datetime import date, timedelta
from math import sqrt

import polars as pl

from bhav.data.indstocks_client import IndstocksClient
from bhav.data.reader import DataReader
from bhav.engine.strategy import Context, Strategy

VIX_KEY = "INDIA VIX"


def _previous_session(
    ctx: Context,
    key: str,
    *,
    before: date | None = None,
    interval: str = "1minute",
) -> tuple[date, pl.DataFrame] | None:
    before = before or ctx.date
    for days_back in range(1, 11):
        day = before - timedelta(days=days_back)
        frame = ctx.reader.spot_bars(key, day, interval)
        if not frame.is_empty():
            return day, frame
    return None


def _rsi(values: list[float], period: int = 14) -> float | None:
    if len(values) <= period:
        return None
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(change, 0.0) for change in changes[:period]]
    losses = [max(-change, 0.0) for change in changes[:period]]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    for change in changes[period:]:
        avg_gain = (avg_gain * (period - 1) + max(change, 0.0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-change, 0.0)) / period
    if avg_loss == 0:
        return 100.0
    return 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)


def _bollinger(values: list[float], period: int = 20, deviation: float = 1.5) -> tuple[float, float] | None:
    if len(values) < period:
        return None
    window = values[-period:]
    mean = sum(window) / period
    std = sqrt(sum((value - mean) ** 2 for value in window) / period)
    return mean + deviation * std, mean - deviation * std


def _supertrend_direction(
    highs: list[float], lows: list[float], closes: list[float], period: int = 7, multiplier: float = 2.0
) -> int | None:
    if len(closes) < period + 1:
        return None
    true_ranges = [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))
    ]
    atr = sum(true_ranges[:period]) / period
    direction = 1
    final_upper = final_lower = 0.0
    for i in range(period, len(closes)):
        if i > period:
            atr = (atr * (period - 1) + true_ranges[i - 1]) / period
        mid = (highs[i] + lows[i]) / 2.0
        basic_upper, basic_lower = mid + multiplier * atr, mid - multiplier * atr
        if i == period:
            final_upper, final_lower = basic_upper, basic_lower
            direction = 1 if closes[i] >= mid else -1
        else:
            final_upper = basic_upper if basic_upper < final_upper or closes[i - 1] > final_upper else final_upper
            final_lower = basic_lower if basic_lower > final_lower or closes[i - 1] < final_lower else final_lower
            if direction < 0 and closes[i] > final_upper:
                direction = 1
            elif direction > 0 and closes[i] < final_lower:
                direction = -1
    return direction


class NiftyPivotBollingerSupertrendRSI(Strategy):
    name = "dd_nifty_pivot_bb_supertrend_rsi"
    required_data_source = "indstocks"

    def __init__(self) -> None:
        self._pivot_r1: float | None = None
        self._pivot_s1: float | None = None
        self._vix_filter_passes = False
        self._side: str | None = None

    def on_start(self, ctx: Context) -> None:
        if not isinstance(ctx.reader, DataReader) or not isinstance(
            ctx.reader.client, IndstocksClient
        ):
            raise RuntimeError(
                "This strategy requires historical candles from INDstocks; "
                "CSV, Excel, synthetic, and other-provider data are not supported."
            )

    def on_day_start(self, ctx: Context) -> None:
        self._side = None
        self._pivot_r1 = self._pivot_s1 = None

        prior_session = _previous_session(ctx, ctx.bar_key)
        if prior_session is not None:
            _, prior = prior_session
            high = float(prior["high"].max())
            low = float(prior["low"].min())
            close = float(prior["close"][-1])
            pivot = (high + low + close) / 3.0
            self._pivot_r1 = 2.0 * pivot - low
            self._pivot_s1 = 2.0 * pivot - high

        prior_vix_session = _previous_session(
            ctx, VIX_KEY, interval="1day"
        )
        if prior_vix_session is None:
            raise RuntimeError(
                f"INDstocks returned no daily India VIX candles before {ctx.date}"
            )
        prior_vix_date, prior_vix = prior_vix_session
        earlier_vix_session = _previous_session(
            ctx, VIX_KEY, before=prior_vix_date, interval="1day"
        )
        if earlier_vix_session is None:
            raise RuntimeError(
                f"INDstocks returned fewer than two completed daily India VIX sessions before {ctx.date}"
            )
        _, earlier_vix = earlier_vix_session
        previous_close = float(prior_vix["close"][-1])
        earlier_close = float(earlier_vix["close"][-1])
        # Use only completed sessions: VIX close must not be over 5% above
        # the close from the session before it (the 1.05 filter).
        self._vix_filter_passes = previous_close <= earlier_close * 1.05

    def on_bar(self, ctx: Context) -> None:
        if self._pivot_r1 is None or self._pivot_s1 is None or not self._vix_filter_passes:
            return

        spot = ctx.reader.spot_bars(ctx.bar_key, ctx.date)
        through_now = spot.filter(pl.col("timestamp") <= ctx.bar.timestamp)
        if through_now.height < 21:
            return

        closes = through_now["close"].to_list()
        highs = through_now["high"].to_list()
        lows = through_now["low"].to_list()
        bands = _bollinger(closes, 20, 1.5)
        previous_bands = _bollinger(closes[:-1], 20, 1.5)
        rsi = _rsi(closes, 14)
        trend = _supertrend_direction(highs, lows, closes, 7, 2.0)
        if bands is None or previous_bands is None or rsi is None or trend is None:
            return

        previous_close, close = closes[-2], closes[-1]
        long_signal = (
            previous_close <= previous_bands[0]
            and close > bands[0]
            and previous_close <= self._pivot_r1 < close
            and trend > 0
            and rsi >= 65
        )
        short_signal = (
            previous_close >= previous_bands[1]
            and close < bands[1]
            and previous_close >= self._pivot_s1 > close
            and trend < 0
            and rsi <= 35
        )

        if self._side == "long" and short_signal:
            ctx.close_all(reason="opposite_short_signal")
            self._side = None
        elif self._side == "short" and long_signal:
            ctx.close_all(reason="opposite_long_signal")
            self._side = None
        elif not ctx.portfolio.positions:
            if long_signal:
                key = ctx.buy_option(option_type="CE", strike_offset=0, lots=1)
                if key:
                    self._side = "long"
            elif short_signal:
                key = ctx.buy_option(option_type="PE", strike_offset=0, lots=1)
                if key:
                    self._side = "short"


strategy = NiftyPivotBollingerSupertrendRSI()
