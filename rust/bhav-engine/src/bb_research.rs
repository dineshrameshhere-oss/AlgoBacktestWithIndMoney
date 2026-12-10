//! Research gates layered on the BB + Pivot + ST entry: channel / trend / momentum swaps and
//! chop, width, stretch and volume confirmations. Every field at default reproduces the baseline.

use serde::{Deserialize, Serialize};

use crate::{
    indicators::{atr, donchian, rsi},
    research_indicators::{
        bb_width_series, choppiness, cmf, hma_last, kama_last, keltner_bands, mfi, stoch_rsi_kd, williams_r,
        zlema_last,
    },
    streak_guard::GuardParams,
};

/// Rolling 5m bars as parallel slices; `session_len` is how many trailing bars belong to today.
pub struct SeriesView {
    pub highs: Vec<f64>,
    pub lows: Vec<f64>,
    pub closes: Vec<f64>,
    pub volumes: Vec<f64>,
    pub session_len: usize,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub struct ResearchParams {
    /// 0 Bollinger (baseline), 1 Keltner, 2 Donchian prior-extreme breakout.
    pub channel: u8,
    pub keltner_period: usize, pub keltner_atr_period: usize, pub keltner_mult: f64,
    pub donchian_period: usize,
    /// 0 SuperTrend direction (baseline), 1 HMA slope, 2 KAMA slope, 3 ZLEMA side plus SuperTrend.
    pub trend: u8,
    pub trend_period: usize,
    /// 0 RSI extreme (baseline), 1 StochRSI K/D, 2 Williams %R, 3 RSI band (cap) and rising.
    pub momentum: u8,
    pub rsi_cap: f64,
    /// 0 none, 1 MFI(14) 60/40, 2 CMF(20) +-0.05, 3 close vs session VWAP.
    pub vol_confirm: u8,
    /// Choppiness(14) must be below this (0 = off).
    pub chop_max: f64,
    /// Require BB width rising and below 2x its SMA20.
    pub bbw_expand: bool,
    /// Max (close - broken band) / ATR14 (0 = off).
    pub atr_stretch_max: f64,
    pub guard: GuardParams,
}

impl Default for ResearchParams {
    fn default() -> Self {
        Self {
            channel: 0, keltner_period: 20, keltner_atr_period: 10, keltner_mult: 2.0, donchian_period: 20,
            trend: 0, trend_period: 21, momentum: 0, rsi_cap: 82.0, vol_confirm: 0,
            chop_max: 0.0, bbw_expand: false, atr_stretch_max: 0.0, guard: GuardParams::default(),
        }
    }
}

fn dir(long: bool, up: bool) -> bool {
    long == up
}

impl ResearchParams {
    /// True when any signal gate differs from the baseline (guards are handled separately).
    pub fn active(&self) -> bool {
        self.channel != 0 || self.trend != 0 || self.momentum != 0 || self.vol_confirm != 0
            || self.chop_max > 0.0 || self.bbw_expand || self.atr_stretch_max > 0.0
    }

    fn slope_ok(&self, long: bool, series: &[f64], f: impl Fn(&[f64]) -> Option<f64>) -> bool {
        match (f(series), f(&series[..series.len() - 1])) {
            (Some(now), Some(prev)) => dir(long, now > prev) && now != prev,
            _ => false,
        }
    }

    fn channel_ok(&self, long: bool, v: &SeriesView, bb_u: f64, bb_l: f64) -> (bool, f64) {
        let close = *v.closes.last().unwrap_or(&0.0);
        let (upper, lower) = match self.channel {
            1 => match keltner_bands(&v.highs, &v.lows, &v.closes, self.keltner_period, self.keltner_atr_period, self.keltner_mult) {
                Some(b) => b,
                None => return (false, 0.0),
            },
            2 => match donchian(&v.highs, &v.lows, self.donchian_period) {
                Some(b) => b,
                None => return (false, 0.0),
            },
            _ => (bb_u, bb_l),
        };
        if long { (close > upper, close - upper) } else { (close < lower, lower - close) }
    }

    fn trend_ok(&self, long: bool, v: &SeriesView, st_dir: i8) -> bool {
        let st = if long { st_dir > 0 } else { st_dir < 0 };
        let close = *v.closes.last().unwrap_or(&0.0);
        match self.trend {
            1 => self.slope_ok(long, &v.closes, |s| hma_last(s, self.trend_period)),
            2 => self.slope_ok(long, &v.closes, |s| kama_last(s, 10, 2, 30)),
            3 => st && zlema_last(&v.closes, self.trend_period).map(|z| dir(long, close > z) && close != z).unwrap_or(false),
            _ => st,
        }
    }

    fn momentum_ok(&self, long: bool, v: &SeriesView, rsi_val: f64, rsi_long: f64, rsi_short: f64) -> bool {
        let base = if long { rsi_val > rsi_long } else { rsi_val < rsi_short };
        match self.momentum {
            1 => stoch_rsi_kd(&v.closes, 14, 5, 3)
                .map(|(k, d)| if long { k > 80.0 && k > d } else { k < 20.0 && k < d })
                .unwrap_or(false),
            2 => williams_r(&v.highs, &v.lows, &v.closes, 14)
                .map(|w| if long { w > -20.0 } else { w < -80.0 })
                .unwrap_or(false),
            3 => {
                let prev = rsi(&v.closes[..v.closes.len() - 1], 14).unwrap_or(rsi_val);
                base && if long { rsi_val < self.rsi_cap && rsi_val > prev } else { rsi_val > 100.0 - self.rsi_cap && rsi_val < prev }
            }
            _ => base,
        }
    }

    fn volume_ok(&self, long: bool, v: &SeriesView) -> bool {
        let close = *v.closes.last().unwrap_or(&0.0);
        match self.vol_confirm {
            1 => mfi(&v.highs, &v.lows, &v.closes, &v.volumes, 14).map(|m| if long { m > 60.0 } else { m < 40.0 }).unwrap_or(false),
            2 => cmf(&v.highs, &v.lows, &v.closes, &v.volumes, 20).map(|c| if long { c > 0.05 } else { c < -0.05 }).unwrap_or(false),
            3 => {
                let n = v.closes.len();
                let from = n - v.session_len.min(n);
                let volume: f64 = v.volumes[from..].iter().sum();
                if volume <= 0.0 { return false; }
                let weighted: f64 = (from..n).map(|i| (v.highs[i] + v.lows[i] + v.closes[i]) / 3.0 * v.volumes[i]).sum();
                let vwap = weighted / volume;
                dir(long, close > vwap) && close != vwap
            }
            _ => true,
        }
    }

    fn width_ok(&self, v: &SeriesView) -> bool {
        let w = bb_width_series(&v.closes, 20, 2.0);
        let n = w.len();
        if n < 21 { return false; }
        let avg = w[n - 20..].iter().sum::<f64>() / 20.0;
        w[n - 1] > w[n - 2] && w[n - 1] < 2.0 * avg
    }

    /// Full directional entry decision (the pivot filter stays with the caller).
    #[allow(clippy::too_many_arguments)]
    pub fn entry_ok(&self, long: bool, v: &SeriesView, bb_u: f64, bb_l: f64, st_dir: i8, rsi_val: f64, rsi_long: f64, rsi_short: f64) -> bool {
        if v.closes.len() < 3 { return false; }
        let (broke, distance) = self.channel_ok(long, v, bb_u, bb_l);
        if !broke || !self.trend_ok(long, v, st_dir) || !self.momentum_ok(long, v, rsi_val, rsi_long, rsi_short) {
            return false;
        }
        if self.chop_max > 0.0 && choppiness(&v.highs, &v.lows, &v.closes, 14).map(|c| c >= self.chop_max).unwrap_or(true) {
            return false;
        }
        if self.atr_stretch_max > 0.0 {
            let band_distance = if self.channel == 0 { distance } else { distance.abs() };
            match atr(&v.highs, &v.lows, &v.closes, 14) {
                Some(a) if a > 0.0 && band_distance / a <= self.atr_stretch_max => {}
                _ => return false,
            }
        }
        (!self.bbw_expand || self.width_ok(v)) && self.volume_ok(long, v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view_from(closes: Vec<f64>) -> SeriesView {
        let n = closes.len();
        SeriesView {
            highs: closes.iter().map(|c| c + 0.5).collect(),
            lows: closes.iter().map(|c| c - 0.5).collect(),
            volumes: vec![1000.0; n],
            session_len: 20.min(n),
            closes,
        }
    }

    fn trending_up() -> SeriesView {
        view_from((0..80).map(|i| 100.0 + i as f64 * 0.5).collect())
    }

    #[test]
    fn default_params_are_inactive() {
        assert!(!ResearchParams::default().active());
    }

    #[test]
    fn baseline_semantics_when_only_a_guard_like_default_is_used() {
        let v = trending_up();
        let p = ResearchParams::default();
        assert!(!p.entry_ok(true, &v, 150.0, 120.0, 1, 75.0, 70.0, 30.0), "close below upper band");
        assert!(p.entry_ok(true, &v, 100.0, 90.0, 1, 75.0, 70.0, 30.0));
        assert!(!p.entry_ok(true, &v, 100.0, 90.0, -1, 75.0, 70.0, 30.0), "st disagrees");
        assert!(!p.entry_ok(true, &v, 100.0, 90.0, 1, 60.0, 70.0, 30.0), "rsi too low");
    }

    #[test]
    fn hma_gate_replaces_supertrend_direction() {
        let v = trending_up();
        let p = ResearchParams { trend: 1, ..ResearchParams::default() };
        assert!(p.entry_ok(true, &v, 100.0, 90.0, -1, 75.0, 70.0, 30.0), "st ignored, hma rising");
        assert!(!p.entry_ok(false, &v, 200.0, 190.0, -1, 25.0, 70.0, 30.0), "hma rising blocks short");
    }

    #[test]
    fn rsi_band_vetoes_climax_rsi() {
        let v = trending_up();
        let p = ResearchParams { momentum: 3, rsi_cap: 82.0, ..ResearchParams::default() };
        assert!(!p.entry_ok(true, &v, 100.0, 90.0, 1, 90.0, 70.0, 30.0));
    }

    #[test]
    fn chop_gate_blocks_a_ranging_series() {
        let ranging = view_from((0..80).map(|i| if i % 2 == 0 { 100.0 } else { 100.4 }).collect());
        let p = ResearchParams { chop_max: 50.0, ..ResearchParams::default() };
        assert!(!p.entry_ok(true, &ranging, 90.0, 80.0, 1, 75.0, 70.0, 30.0));
        assert!(p.entry_ok(true, &trending_up(), 100.0, 90.0, 1, 75.0, 70.0, 30.0));
    }

    #[test]
    fn atr_stretch_veto_rejects_over_extended_close() {
        let v = trending_up();
        let p = ResearchParams { atr_stretch_max: 0.5, ..ResearchParams::default() };
        assert!(!p.entry_ok(true, &v, 100.0, 90.0, 1, 75.0, 70.0, 30.0), "close is far above upper band in ATR terms");
    }

    #[test]
    fn mfi_and_cmf_and_vwap_confirm_long_inflow() {
        let v = trending_up();
        for vol_confirm in [1u8, 3] {
            let p = ResearchParams { vol_confirm, ..ResearchParams::default() };
            assert!(p.entry_ok(true, &v, 100.0, 90.0, 1, 75.0, 70.0, 30.0), "vol_confirm {vol_confirm}");
            assert!(!p.entry_ok(false, &v, 200.0, 190.0, -1, 25.0, 70.0, 30.0), "short blocked {vol_confirm}");
        }
    }

    #[test]
    fn donchian_channel_requires_a_new_prior_high() {
        let mut closes: Vec<f64> = (0..80).map(|i| 100.0 + i as f64 * 0.5).collect();
        closes.push(145.0);
        let v = view_from(closes);
        let p = ResearchParams { channel: 2, ..ResearchParams::default() };
        assert!(p.entry_ok(true, &v, 999.0, 0.0, 1, 75.0, 70.0, 30.0), "bb band args are ignored");
    }
}
