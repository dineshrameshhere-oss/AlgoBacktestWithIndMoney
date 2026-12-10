# (b) Research synthesis: family weaknesses and Tradetron replacements

Honesty note: only 3 pages were fully opened (Tradetron keyword documentation, CXO Advisory, one MQL5 post); the rest are search-result summaries, mostly practitioner or self-published. No NSE intraday head-to-head test of these indicators was found. Replacements are therefore hypotheses to be tested on our own 18-month data, not conclusions. Deflated Sharpe / backtest-haircut papers warn that testing 20 variants on one sample makes false positives likely: the blind control (V3) is the yardstick.

| Family | Weakness (source) | Tradetron replacement | Variant |
|--------|-------------------|-----------------------|---------|
| Volatility | BB squeeze breakouts showed no continuation edge on daily SPY, n=86 (cxoadvisory.com/?p=4461); 20M-test self-published study found no significant squeeze results (TradingView); CHOP as regime filter (babypips.com/learn/forex/choppiness-index-chop). | Keltner Channels, Donchain Ch Upper/Lower, Bolinger Band width, ATR, Choppiness Index | 6-9, 12, 20 |
| Trend | SuperTrend whipsaws sideways, fixed multiplier (fxnx.com ADX+SuperTrend article); HMA/ZLEMA cut lag but overshoot in chop (fidelity.com HMA guide); KAMA damps chop, no backtest found (groww.in KAMA). | Hull MA, Kaufman Adaptive MA, Zero Lag EMA | 10, 11, 13 |
| Momentum | RSI OB/OS is a range tool, trend markets keep it pinned (schwab.com overbought/oversold); no-edge claim after multiple-testing correction (self-published TradingView). No source on StochRSI / Williams %R / CMO failure modes. | StochRsiK/D, WILLR, RSI band cap | 14-16 |
| Volume | MFI extremes not automatic signals (cmcmarkets.com MFI); OBV misleads on spikes (fyers.in); futures volume concentrates near expiry (equitiesindia.com summary). | MFI, Chaikin Money Flow, VWAP Series | 17-19 |
| Loss streaks | Daily loss cap on a no-edge breakout EA cut trades 23-34% and gold DD 68% -> 50% but did not raise expectancy; a blind "max 1 trade/day" control matched it (mql5.com/en/blogs/post/783318, opened). Backtest max losing streak is one sample, buffer ~1.5x (mql5.com/en/blogs/post/776451). | Runtime-var guards (GD1-GD5) | 1-5 |
| NSE context | 91% of individual F&O traders lost money in FY25 (SEBI Jul 2025 study, sebi.gov.in PDF). Opening-range false breakouts (onetradejournal.com). No source on expiry-day theta distortion. | Existing expiry-day block + VIX gate retained | all |

Expectation set by the evidence: guards reduce exposure, tail days and streaks; they should not be expected to raise expectancy. Signal variants must beat V3, not the unguarded baseline.
