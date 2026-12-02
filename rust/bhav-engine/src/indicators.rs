//! Indicator calculations ported from the bundled NIFTY strategy.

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
