//! Tradetron-native indicators used by the BB research variants (HMA, KAMA, ZLEMA, CHOP, ...).
//! All functions return the value on the last bar of the input slices.

use crate::indicators::rsi;

fn wma_last(values: &[f64], period: usize) -> Option<f64> {
    if period == 0 || values.len() < period {
        return None;
    }
    let window = &values[values.len() - period..];
    let weights: f64 = (period * (period + 1) / 2) as f64;
    Some(window.iter().enumerate().map(|(i, v)| v * (i + 1) as f64).sum::<f64>() / weights)
}

/// Hull MA: WMA(2*WMA(n/2) - WMA(n), sqrt(n)).
pub fn hma_last(values: &[f64], period: usize) -> Option<f64> {
    let half = (period / 2).max(1);
    let root = (period as f64).sqrt().round().max(1.0) as usize;
    if values.len() < period + root {
        return None;
    }
    let raw: Vec<f64> = (values.len() - root..values.len())
        .map(|end| {
            let w = &values[..=end];
            Some(2.0 * wma_last(w, half)? - wma_last(w, period)?)
        })
        .collect::<Option<_>>()?;
    wma_last(&raw, root)
}

/// Kaufman Adaptive MA with efficiency-ratio window `er_period` and fast/slow EMA spans.
pub fn kama_last(values: &[f64], er_period: usize, fast: usize, slow: usize) -> Option<f64> {
    if er_period == 0 || values.len() <= er_period {
        return None;
    }
    let (fast_sc, slow_sc) = (2.0 / (fast as f64 + 1.0), 2.0 / (slow as f64 + 1.0));
    let mut kama = values[er_period - 1];
    for i in er_period..values.len() {
        let change = (values[i] - values[i - er_period]).abs();
        let volatility: f64 = (i - er_period + 1..=i).map(|j| (values[j] - values[j - 1]).abs()).sum();
        let er = if volatility > 0.0 { change / volatility } else { 0.0 };
        let sc = (er * (fast_sc - slow_sc) + slow_sc).powi(2);
        kama += sc * (values[i] - kama);
    }
    Some(kama)
}

pub fn ema_plain(values: &[f64], period: usize) -> Option<f64> {
    crate::indicators::ema_last(values, period)
}

/// Zero-lag EMA: EMA over 2*price - price[lag].
pub fn zlema_last(values: &[f64], period: usize) -> Option<f64> {
    let lag = (period.saturating_sub(1)) / 2;
    if period == 0 || values.len() < period + lag {
        return None;
    }
    let adjusted: Vec<f64> = (lag..values.len()).map(|i| 2.0 * values[i] - values[i - lag]).collect();
    crate::indicators::ema_last(&adjusted, period)
}

/// Choppiness Index: 100 * log10(sum TR / (max high - min low)) / log10(period).
pub fn choppiness(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> Option<f64> {
    let n = closes.len();
    if period < 2 || n < period + 1 || highs.len() != n || lows.len() != n {
        return None;
    }
    let range = n - period..n;
    let tr_sum: f64 = range
        .clone()
        .map(|i| (highs[i] - lows[i]).max((highs[i] - closes[i - 1]).abs()).max((lows[i] - closes[i - 1]).abs()))
        .sum();
    let hi = highs[n - period..].iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let lo = lows[n - period..].iter().cloned().fold(f64::INFINITY, f64::min);
    if hi <= lo || tr_sum <= 0.0 {
        return None;
    }
    Some(100.0 * (tr_sum / (hi - lo)).log10() / (period as f64).log10())
}

/// Williams %R in [-100, 0].
pub fn williams_r(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> Option<f64> {
    let n = closes.len();
    if period == 0 || n < period || highs.len() != n || lows.len() != n {
        return None;
    }
    let hi = highs[n - period..].iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let lo = lows[n - period..].iter().cloned().fold(f64::INFINITY, f64::min);
    if hi <= lo {
        return None;
    }
    Some(-100.0 * (hi - closes[n - 1]) / (hi - lo))
}

/// TA-Lib style StochRSI (the Tradetron StochRsiK/D parameters 14, 5, 3): (K, D) in 0..100.
pub fn stoch_rsi_kd(closes: &[f64], rsi_period: usize, fast_k: usize, fast_d: usize) -> Option<(f64, f64)> {
    let need = rsi_period + fast_k + fast_d;
    if closes.len() < need + 1 || fast_k == 0 || fast_d == 0 {
        return None;
    }
    let rsis: Vec<f64> = (closes.len() - (fast_k + fast_d - 1)..=closes.len())
        .map(|end| rsi(&closes[..end], rsi_period))
        .collect::<Option<_>>()?;
    let ks: Vec<f64> = (fast_k - 1..rsis.len())
        .map(|i| {
            let w = &rsis[i + 1 - fast_k..=i];
            let hi = w.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            let lo = w.iter().cloned().fold(f64::INFINITY, f64::min);
            if hi > lo { 100.0 * (rsis[i] - lo) / (hi - lo) } else { 0.0 }
        })
        .collect();
    let d_window = &ks[ks.len().saturating_sub(fast_d)..];
    Some((*ks.last()?, d_window.iter().sum::<f64>() / d_window.len() as f64))
}

/// Money Flow Index over the last `period` typical-price changes.
pub fn mfi(highs: &[f64], lows: &[f64], closes: &[f64], volumes: &[f64], period: usize) -> Option<f64> {
    let n = closes.len();
    if period == 0 || n < period + 1 || highs.len() != n || lows.len() != n || volumes.len() != n {
        return None;
    }
    let typical = |i: usize| (highs[i] + lows[i] + closes[i]) / 3.0;
    let (mut pos, mut neg) = (0.0, 0.0);
    for i in n - period..n {
        let flow = typical(i) * volumes[i];
        if typical(i) > typical(i - 1) { pos += flow } else if typical(i) < typical(i - 1) { neg += flow }
    }
    if pos + neg == 0.0 {
        return None;
    }
    Some(if neg == 0.0 { 100.0 } else { 100.0 - 100.0 / (1.0 + pos / neg) })
}

/// Chaikin Money Flow over `period` bars, in [-1, 1].
pub fn cmf(highs: &[f64], lows: &[f64], closes: &[f64], volumes: &[f64], period: usize) -> Option<f64> {
    let n = closes.len();
    if period == 0 || n < period || highs.len() != n || lows.len() != n || volumes.len() != n {
        return None;
    }
    let (mut flow, mut vol) = (0.0, 0.0);
    for i in n - period..n {
        if let Some(c) = crate::indicators::clv(highs[i], lows[i], closes[i]) {
            flow += c * volumes[i];
        }
        vol += volumes[i];
    }
    (vol > 0.0).then(|| flow / vol)
}

/// Keltner bands: EMA(ema_period) of close +/- mult x ATR(atr_period).
pub fn keltner_bands(highs: &[f64], lows: &[f64], closes: &[f64], ema_period: usize, atr_period: usize, mult: f64) -> Option<(f64, f64)> {
    let mid = crate::indicators::ema_last(closes, ema_period)?;
    let atr = crate::indicators::atr(highs, lows, closes, atr_period)?;
    Some((mid + mult * atr, mid - mult * atr))
}

/// Absolute Bollinger band width (upper - lower) for each bar once `period` bars exist; earlier bars are 0.
pub fn bb_width_series(closes: &[f64], period: usize, dev: f64) -> Vec<f64> {
    (0..closes.len())
        .map(|end| {
            crate::indicators::bollinger(&closes[..=end], period, dev).map(|(u, l)| u - l).unwrap_or(0.0)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ramp(n: usize) -> Vec<f64> {
        (0..n).map(|i| 100.0 + i as f64).collect()
    }

    #[test]
    fn hma_follows_a_linear_ramp_with_less_lag_than_sma() {
        let v = ramp(60);
        let hma = hma_last(&v, 21).unwrap();
        let sma = v[v.len() - 21..].iter().sum::<f64>() / 21.0;
        assert!((159.0 - hma).abs() < (159.0 - sma).abs());
        assert!(hma > hma_last(&v[..59], 21).unwrap());
    }

    #[test]
    fn kama_is_flat_on_constant_input_and_rises_on_a_ramp() {
        assert!((kama_last(&vec![50.0; 40], 10, 2, 30).unwrap() - 50.0).abs() < 1e-9);
        let v = ramp(60);
        assert!(kama_last(&v, 10, 2, 30).unwrap() > kama_last(&v[..59], 10, 2, 30).unwrap());
    }

    #[test]
    fn zlema_sits_closer_to_price_than_ema_on_a_ramp() {
        let v = ramp(80);
        let z = zlema_last(&v, 21).unwrap();
        let e = ema_plain(&v, 21).unwrap();
        assert!(z > e && z <= 179.0);
    }

    #[test]
    fn choppiness_is_low_on_a_trend_and_high_on_a_range() {
        let up = ramp(40);
        let hi: Vec<f64> = up.iter().map(|x| x + 0.5).collect();
        let lo: Vec<f64> = up.iter().map(|x| x - 0.5).collect();
        let trend = choppiness(&hi, &lo, &up, 14).unwrap();
        let rc: Vec<f64> = (0..40).map(|i| if i % 2 == 0 { 100.0 } else { 101.0 }).collect();
        let rh: Vec<f64> = rc.iter().map(|x| x + 0.5).collect();
        let rl: Vec<f64> = rc.iter().map(|x| x - 0.5).collect();
        let range = choppiness(&rh, &rl, &rc, 14).unwrap();
        assert!(trend < 38.2 && range > 61.8, "{trend} {range}");
    }

    #[test]
    fn williams_r_is_zero_at_the_high_and_minus_100_at_the_low() {
        let h = vec![10.0; 14];
        let l = vec![0.0; 14];
        let mut c = vec![5.0; 14];
        c[13] = 10.0;
        assert_eq!(williams_r(&h, &l, &c, 14).unwrap(), 0.0);
        c[13] = 0.0;
        assert_eq!(williams_r(&h, &l, &c, 14).unwrap(), -100.0);
    }

    #[test]
    fn stoch_rsi_k_is_100_after_a_fresh_rsi_high() {
        let mut c: Vec<f64> = (0..40).map(|i| 100.0 + (i % 3) as f64).collect();
        c.extend([110.0, 120.0, 130.0, 140.0, 150.0]);
        let (k, _d) = stoch_rsi_kd(&c, 14, 5, 3).unwrap();
        assert!(k > 80.0, "{k}");
    }

    #[test]
    fn mfi_is_100_on_pure_inflow_and_cmf_sign_follows_close_location() {
        let c = ramp(30);
        let h: Vec<f64> = c.iter().map(|x| x + 1.0).collect();
        let l: Vec<f64> = c.iter().map(|x| x - 1.0).collect();
        let v = vec![1000.0; 30];
        assert!((mfi(&h, &l, &c, &v, 14).unwrap() - 100.0).abs() < 1e-9);
        let hi_close: Vec<f64> = h.clone();
        assert!(cmf(&h, &l, &hi_close, &v, 20).unwrap() > 0.9);
        assert!(cmf(&h, &l, &l, &v, 20).unwrap() < -0.9);
    }

    #[test]
    fn keltner_bands_straddle_the_ema_by_mult_times_atr() {
        let c = vec![100.0; 40];
        let h = vec![101.0; 40];
        let l = vec![99.0; 40];
        let (u, lo) = keltner_bands(&h, &l, &c, 20, 10, 2.0).unwrap();
        assert!((u - 104.0).abs() < 1e-6 && (lo - 96.0).abs() < 1e-6, "{u} {lo}");
    }

    #[test]
    fn bb_width_series_expands_after_a_volatile_bar() {
        let mut c = vec![100.0; 30];
        c.push(110.0);
        let w = bb_width_series(&c, 20, 2.0);
        assert!(w[w.len() - 1] > w[w.len() - 2] && w[w.len() - 2] == 0.0);
    }
}
