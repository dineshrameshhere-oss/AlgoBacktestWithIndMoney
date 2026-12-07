//! Indicator calculations ported from the bundled NIFTY strategy.

use crate::strategy::FiveMinuteBar;

/// Bollinger upper and lower bands using population standard deviation.
pub fn bollinger(values: &[f64], period: usize, deviation: f64) -> Option<(f64, f64)> {
    if period == 0 || values.len() < period || !deviation.is_finite() {
        return None;
    }
    let window = &values[values.len() - period..];
    let mean = window.iter().sum::<f64>() / period as f64;
    let variance = window
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / period as f64;
    let width = deviation * variance.sqrt();
    Some((mean + width, mean - width))
}

/// Wilder-smoothed RSI, matching the bundled Python strategy's initialization.
pub fn rsi(values: &[f64], period: usize) -> Option<f64> {
    if period == 0 || values.len() <= period {
        return None;
    }
    let changes = values.windows(2).map(|pair| pair[1] - pair[0]);
    let changes = changes.collect::<Vec<_>>();
    let (initial_gains, initial_losses) = changes[..period]
        .iter()
        .fold((0.0, 0.0), |(gains, losses), change| {
            (gains + change.max(0.0), losses + (-change).max(0.0))
        });
    let mut average_gain = initial_gains / period as f64;
    let mut average_loss = initial_losses / period as f64;
    for change in &changes[period..] {
        average_gain = (average_gain * (period - 1) as f64 + change.max(0.0)) / period as f64;
        average_loss = (average_loss * (period - 1) as f64 + (-change).max(0.0)) / period as f64;
    }
    if average_loss == 0.0 {
        Some(100.0)
    } else {
        Some(100.0 - 100.0 / (1.0 + average_gain / average_loss))
    }
}

/// Supertrend direction ported with the same true-range and ATR recurrence.
pub fn supertrend_direction(
    highs: &[f64],
    lows: &[f64],
    closes: &[f64],
    period: usize,
    multiplier: f64,
) -> Option<i8> {
    if period == 0
        || closes.len() < period + 1
        || highs.len() != closes.len()
        || lows.len() != closes.len()
        || !multiplier.is_finite()
    {
        return None;
    }
    let true_ranges = (1..closes.len())
        .map(|index| {
            (highs[index] - lows[index])
                .max((highs[index] - closes[index - 1]).abs())
                .max((lows[index] - closes[index - 1]).abs())
        })
        .collect::<Vec<_>>();
    let mut atr = true_ranges[..period].iter().sum::<f64>() / period as f64;
    let mut direction = 1_i8;
    let (mut final_upper, mut final_lower) = (0.0, 0.0);
    for index in period..closes.len() {
        if index > period {
            atr = (atr * (period - 1) as f64 + true_ranges[index - 1]) / period as f64;
        }
        let midpoint = (highs[index] + lows[index]) / 2.0;
        let basic_upper = midpoint + multiplier * atr;
        let basic_lower = midpoint - multiplier * atr;
        if index == period {
            final_upper = basic_upper;
            final_lower = basic_lower;
            direction = if closes[index] >= midpoint { 1 } else { -1 };
        } else {
            if basic_upper < final_upper || closes[index - 1] > final_upper {
                final_upper = basic_upper;
            }
            if basic_lower > final_lower || closes[index - 1] < final_lower {
                final_lower = basic_lower;
            }
            if direction < 0 && closes[index] > final_upper {
                direction = 1;
            } else if direction > 0 && closes[index] < final_lower {
                direction = -1;
            }
        }
    }
    Some(direction)
}

/// SMA-smoothed Supertrend direction (Tradetron `ST SMA`): classic bands with the
/// true-range average replaced by a simple moving average.
pub fn supertrend_sma_direction(
    highs: &[f64],
    lows: &[f64],
    closes: &[f64],
    period: usize,
    multiplier: f64,
) -> Option<i8> {
    if period == 0
        || closes.len() < period + 1
        || highs.len() != closes.len()
        || lows.len() != closes.len()
        || !multiplier.is_finite()
    {
        return None;
    }
    let true_ranges = (1..closes.len())
        .map(|index| {
            (highs[index] - lows[index])
                .max((highs[index] - closes[index - 1]).abs())
                .max((lows[index] - closes[index - 1]).abs())
        })
        .collect::<Vec<_>>();
    let mut direction = 1_i8;
    let (mut final_upper, mut final_lower) = (0.0, 0.0);
    for index in period..closes.len() {
        let range = true_ranges[index - period..index].iter().sum::<f64>() / period as f64;
        let midpoint = (highs[index] + lows[index]) / 2.0;
        let basic_upper = midpoint + multiplier * range;
        let basic_lower = midpoint - multiplier * range;
        if index == period {
            final_upper = basic_upper;
            final_lower = basic_lower;
            direction = if closes[index] >= midpoint { 1 } else { -1 };
        } else {
            if basic_upper < final_upper || closes[index - 1] > final_upper {
                final_upper = basic_upper;
            }
            if basic_lower > final_lower || closes[index - 1] < final_lower {
                final_lower = basic_lower;
            }
            if direction < 0 && closes[index] > final_upper {
                direction = 1;
            } else if direction > 0 && closes[index] < final_lower {
                direction = -1;
            }
        }
    }
    Some(direction)
}

/// ADX (Average Directional Index) with +DM/-DM, Wilder smoothing.
/// Returns the ADX value (positive number); returns None if not enough history.
pub fn adx(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> Option<f64> {
    if period == 0
        || closes.len() < period + 1
        || highs.len() != closes.len()
        || lows.len() != closes.len()
    {
        return None;
    }
    // Build +DM, -DM, TR series from close-to-close moves.
    let plus_dm: Vec<f64> = closes
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).max(0.0))
        .collect();
    let minus_dm: Vec<f64> = closes
        .windows(2)
        .map(|pair| (pair[0] - pair[1]).max(0.0))
        .collect();
    let tr: Vec<f64> = (1..closes.len())
        .map(|i| {
            (highs[i] - lows[i])
                .max((highs[i] - closes[i - 1]).abs())
                .max((lows[i] - closes[i - 1]).abs())
        })
        .collect();

    // Wilder smoothing: first value = SMA of first `period` bars, then recursive.
    let mut plus_smoothed: f64 = plus_dm[..period].iter().sum::<f64>() / period as f64;
    let mut minus_smoothed: f64 = minus_dm[..period].iter().sum::<f64>() / period as f64;
    let mut tr_smoothed: f64 = tr[..period].iter().sum::<f64>() / period as f64;
    let alpha = 1.0 / period as f64;

    let mut adx_vals = Vec::new();
    for i in period..closes.len() {
        plus_smoothed = plus_smoothed + alpha * (plus_dm[i - 1] - plus_smoothed);
        minus_smoothed = minus_smoothed + alpha * (minus_dm[i - 1] - minus_smoothed);
        tr_smoothed = tr_smoothed + alpha * (tr[i - 1] - tr_smoothed);
        if tr_smoothed > 0.0 {
            let plus_di = 100.0 * plus_smoothed / tr_smoothed;
            let minus_di = 100.0 * minus_smoothed / tr_smoothed;
            let di_sum = plus_di + minus_di;
            let dx = if di_sum > 0.0 {
                100.0 * ((plus_di - minus_di).abs() / di_sum)
            } else {
                0.0
            };
            adx_vals.push(dx);
        }
    }
    // Smooth DX into ADX: first ADX = SMA of first `period` DX values, then recursive.
    if adx_vals.len() < period {
        return None;
    }
    let mut adx_smoothed: f64 = adx_vals[..period].iter().sum::<f64>() / period as f64;
    for i in period..adx_vals.len() {
        adx_smoothed = adx_smoothed + alpha * (adx_vals[i] - adx_smoothed);
    }
    Some(adx_smoothed)
}

/// Keltner Channels: EMA(period) of typical price ± multiplier × ATR(period).
pub fn keltner(
    highs: &[f64],
    lows: &[f64],
    closes: &[f64],
    period: usize,
    multiplier: f64,
) -> Option<(f64, f64)> {
    if period == 0
        || closes.len() < period + 1
        || highs.len() != closes.len()
        || lows.len() != closes.len()
        || !multiplier.is_finite()
    {
        return None;
    }
    // EMA of typical price (high+low+close)/3
    let alpha = 2.0 / (period as f64 + 1.0);
    // ATR Wilder smoothing
    let mut atr: f64 = (1..period)
        .map(|i| {
            (highs[i] - lows[i])
                .max((highs[i] - closes[i - 1]).abs())
                .max((lows[i] - closes[i - 1]).abs())
        })
        .collect::<Vec<_>>()
        .iter()
        .sum::<f64>()
        / period as f64;
    let mut basic_ema: f64 = (1..period)
        .map(|i| (highs[i] + lows[i] + closes[i]) / 3.0)
        .collect::<Vec<_>>()
        .iter()
        .sum::<f64>()
        / period as f64;
    for i in period..closes.len() {
        let tp = (highs[i] + lows[i] + closes[i]) / 3.0;
        basic_ema = basic_ema + alpha * (tp - basic_ema);
        let tr = (highs[i] - lows[i])
            .max((highs[i] - closes[i - 1]).abs())
            .max((lows[i] - closes[i - 1]).abs());
        atr = atr + (tr - atr) / period as f64;
    }
    let upper = basic_ema + multiplier * atr;
    let lower = basic_ema - multiplier * atr;
    Some((upper, lower))
}

/// Donchian breakout levels from the `period` bars before the current signal bar.
pub fn donchian(highs: &[f64], lows: &[f64], period: usize) -> Option<(f64, f64)> {
    if period == 0 || highs.len() <= period || lows.len() <= period || highs.len() != lows.len() {
        return None;
    }
    let end = highs.len() - 1;
    let window_h = &highs[end - period..end];
    let window_l = &lows[end - period..end];
    let upper = window_h.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let lower = window_l.iter().cloned().fold(f64::INFINITY, f64::min);
    Some((upper, lower))
}

/// Volume SMA (simple moving average of volume).
pub fn volume_sma(volumes: &[u64], period: usize) -> Option<f64> {
    if period == 0 || volumes.len() < period {
        return None;
    }
    let window = &volumes[volumes.len() - period..];
    Some(window.iter().map(|&v| v as f64).sum::<f64>() / period as f64)
}

/// VWAP for the session (typical price × volume / cumulative volume).
/// `bars` must be the current session's bars; pass only the current session's bars.
pub fn vwap(bars: &[FiveMinuteBar]) -> Option<f64> {
    let total_vol: u64 = bars.iter().map(|b| b.volume).sum();
    if total_vol == 0 {
        return None;
    }
    let weighted: f64 = bars
        .iter()
        .map(|b| ((b.high + b.low + b.close) / 3.0) * (b.volume as f64))
        .sum();
    Some(weighted / total_vol as f64)
}

/// Absolute ATR in points: mean true range over `period`, using the last `period` bars.
pub fn atr(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> Option<f64> {
    if period == 0 || closes.len() < period + 1 || highs.len() != closes.len() || lows.len() != closes.len() {
        return None;
    }
    let sum = (closes.len() - period..closes.len())
        .map(|index| {
            (highs[index] - lows[index])
                .max((highs[index] - closes[index - 1]).abs())
                .max((lows[index] - closes[index - 1]).abs())
        })
        .sum::<f64>();
    Some(sum / period as f64)
}

/// Close location value in [-1, 1]. `None` on a zero-range bar.
pub fn clv(high: f64, low: f64, close: f64) -> Option<f64> {
    let range = high - low;
    if !range.is_finite() || range <= 0.0 {
        return None;
    }
    Some((2.0 * close - high - low) / range)
}

/// Last value of an exponential moving average seeded with the first window's SMA.
pub fn ema_last(values: &[f64], period: usize) -> Option<f64> {
    if period == 0 || values.len() < period {
        return None;
    }
    let seed = values[..period].iter().sum::<f64>() / period as f64;
    let alpha = 2.0 / (period as f64 + 1.0);
    Some(
        values[period..]
            .iter()
            .fold(seed, |ema, value| ema + alpha * (value - ema)),
    )
}
