//! Volume-Confirmed Structure Breakout — 3 fresh entry families sharing the champion exit stack.
//! Modes: MfiPullback (MFI 50-cross + swing-high break + EMA50 trend),
//!        ObvBreakout (price 20-bar extreme + OBV confirmation),
//!        HhllStructure (swing HH-HL trend + break of last swing high).
//! Exits: premium SL 0.65x / TP 1.80x, trail arms +8% step 8%, max hold 15, VIX regime gate.

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};
use crate::{
    engine::StrategyBar,
    indicators::{atr, ema_last, vwap},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum EntryMode { MfiPullback, ObvBreakout, HhllStructure, DeltaApprox, AuctionTheory, IctSweep,
    EmaRibbon, VwapPullback, OrbVwap, VReversal, BoxBreak, PdhPdl, HaMomentum }

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct VolumeStructureParams {
    pub mode: EntryMode,
    pub mfi_period: usize,
    pub breakout_lookback: usize,
    pub ema_period: usize,
    pub option_sl_mult: f64, pub option_tp_mult: f64,
    pub trailing_trigger_r: f64, pub trailing_step_pct: f64,
    pub max_hold_minutes: i64,
    pub entry_start_minute: u32, pub entry_end_minute: u32,
    pub vix_hard_cap: f64, pub vix_ratio_cap: f64, pub vix_lookback_days: usize,
    /// VIX regime band (0.0 = unbounded). Only trade when prior-day VIX is within [min, max).
    /// Used to split the same edge into a low-vol (VIX<15) and high-vol (VIX>=15) strategy.
    pub vix_regime_min: f64, pub vix_regime_max: f64,
    pub reentry_cooldown_minutes: i64,
    /// ObvBreakout selectivity gates (0 = off): breakout-bar volume vs its 20-bar SMA, and EMA trend gate.
    pub volume_filter_mult: f64, pub obv_ema_period: usize,
    /// ObvBreakout conditioning (0 = off): CLV floor for the breakout bar (0.5 = close in top 25% of range for longs, mirrored shorts)
    /// and max extension above/below session VWAP in ATR(14) units.
    pub clv_min: f64, pub ext_max_atr: f64,
    /// ObvBreakout candle anatomy (user @871@): breakout bar body ≥ candle_body_ratio_min × previous bar body (0 = off),
    /// and wick gate (CE: upper wick < lower wick, PE mirrored) — needs tracked 5m opens.
    pub candle_body_ratio_min: f64, pub wick_anatomy: bool,
    /// Round 8 (stair-ladder): skip CE entries after this minute (default 885 = off; 840 = 14:00 test). PE unaffected.
    pub ce_entry_end_minute: u32,
    /// Scalper premium band (0.0/0.0 = inactive, classic runs unchanged).
    pub premium_min: f64, pub premium_max: f64,
    /// Scalper signal tuning (defaults preserve classic modes).
    pub ema_fast_period: usize, pub ema_slow_period: usize, pub ema_trend_period: usize,
    pub or_bars: usize, pub box_lookback: usize, pub sweep_lookback: usize, pub ha_streak_min: usize,
    /// OrbVwap: enter on pullback to OR edge instead of fresh close break.
    pub orb_pullback: bool,
}
impl Default for VolumeStructureParams {
    fn default() -> Self {
        Self {
            mode: EntryMode::MfiPullback,
            mfi_period: 14, breakout_lookback: 10, ema_period: 50,
            option_sl_mult: 0.65, option_tp_mult: 1.80,
            trailing_trigger_r: 0.08, trailing_step_pct: 0.08,
            max_hold_minutes: 15,
            entry_start_minute: 570, entry_end_minute: 885,
            vix_hard_cap: 100.0, vix_ratio_cap: 1.05, vix_lookback_days: 15,
            vix_regime_min: 0.0, vix_regime_max: 0.0,
            reentry_cooldown_minutes: 10,
            volume_filter_mult: 0.0, obv_ema_period: 0,
            clv_min: 0.0, ext_max_atr: 0.0,
            candle_body_ratio_min: 0.0, wick_anatomy: false,
            ce_entry_end_minute: 885,
            premium_min: 0.0, premium_max: 0.0,
            ema_fast_period: 9, ema_slow_period: 15, ema_trend_period: 50,
            or_bars: 3, box_lookback: 8, sweep_lookback: 10, ha_streak_min: 3,
            orb_pullback: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveTrade {
    side: SignalSide, entry_premium: f64, sl_premium: f64, tp_premium: f64,
    peak_premium: f64, trailing_active: bool, entry_time: i64,
}

pub struct VolumeStructureBreakout {
    params: VolumeStructureParams,
    bars_5m: Vec<FiveMinuteBar>, bucket: Option<FiveMinuteBar>, bucket_start: Option<u32>,
    opens_5m: Vec<f64>, pending_open: Option<f64>,
    active_trade: Option<ActiveTrade>, last_exit_time: Option<i64>, vix_ok: bool,
    entries_today: usize,
    knn_hist: Vec<f64>, knn_pending: Vec<(usize, i8, f64)>,
    prev_day_high: Option<f64>, prev_day_low: Option<f64>,
}

impl VolumeStructureBreakout {
    pub fn new(params: VolumeStructureParams) -> Self {
        Self { params, bars_5m: Vec::new(), bucket: None, bucket_start: None,
            opens_5m: Vec::new(), pending_open: None,
            active_trade: None, last_exit_time: None, vix_ok: true, entries_today: 0,
            knn_hist: Vec::new(), knn_pending: Vec::new(),
            prev_day_high: None, prev_day_low: None }
    }

    pub fn start_session(&mut self, _date: NaiveDate, vix_closes: &[f64]) {
        // Capture the completed session's extremes before wiping the bar buffers (PdhPdl needs them).
        if !self.bars_5m.is_empty() {
            self.prev_day_high = Some(self.bars_5m.iter().map(|b| b.high).fold(f64::MIN, f64::max));
            self.prev_day_low = Some(self.bars_5m.iter().map(|b| b.low).fold(f64::MAX, f64::min));
        }
        self.active_trade = None; self.bucket = None; self.bucket_start = None;
        self.last_exit_time = None; self.entries_today = 0;
        self.bars_5m.clear(); self.opens_5m.clear(); self.pending_open = None;
        self.vix_ok = check_vix_ok(vix_closes, self.params.vix_hard_cap, self.params.vix_ratio_cap, self.params.vix_lookback_days)
            && check_vix_regime(vix_closes, self.params.vix_regime_min, self.params.vix_regime_max);
        if std::env::var("VS_DEBUG").as_deref() == Ok("1") { eprintln!("VS start {} vix_len={} vix_ok={}", _date, vix_closes.len(), self.vix_ok); }
    }

    /// Entry slots consumed today (max 6).
    pub fn entries_today(&self) -> usize {
        self.entries_today
    }

    /// Called when the executor rejects an entry order (e.g. premium outside the band).
    /// Refunds the daily entry slot so the scalper can retry on a later bar.
    pub fn reject_entry(&mut self) {
        self.active_trade = None;
        self.entries_today = self.entries_today.saturating_sub(1);
    }

    pub fn on_bar(&mut self, bar: &StrategyBar, pos: Option<&TradetronPositionView>) -> TradetronAction {
        let minute = bar.candle.timestamp_utc.with_timezone(&Kolkata).hour() * 60
            + bar.candle.timestamp_utc.with_timezone(&Kolkata).minute();
        let bucket_start = (minute / 5) * 5;
        let mut completed: Option<FiveMinuteBar> = None;
        let mut completed_open: Option<f64> = None;
        if self.bucket_start != Some(bucket_start) {
            completed = self.bucket.take();
            completed_open = self.pending_open.take();
            self.pending_open = Some(bar.candle.open);
            self.bucket_start = Some(bucket_start);
        }
        let b = FiveMinuteBar { high: bar.candle.high, low: bar.candle.low,
            close: bar.candle.close, volume: bar.candle.volume };
        match self.bucket.as_mut() {
            Some(k) => { k.high = k.high.max(b.high); k.low = k.low.min(b.low); k.close = b.close; k.volume += b.volume; }
            None => self.bucket = Some(b),
        }
        if let Some(cb) = completed {
            self.bars_5m.push(cb);
            self.opens_5m.push(completed_open.unwrap_or(cb.close));
            if self.bars_5m.len() > 300 { self.bars_5m.remove(0); self.opens_5m.remove(0); }
            // kNN stage-1 (user @904@): scalar v=(H+L+O+C)/2 ring of last 200; predict next-3 mean direction;
            // env-gated so production runs are untouched. Two parallel variants write the same rows -> dedupe in analysis.
            if let Ok(log_path) = std::env::var("KNN_LOG") {
                let n0 = self.bars_5m.len() - 1;
                let v = (self.bars_5m[n0].high + self.bars_5m[n0].low + self.bars_5m[n0].close + self.opens_5m[n0]) / 2.0;
                self.knn_hist.push(v);
                let n = self.knn_hist.len();
                let mut still: Vec<(usize, i8, f64)> = Vec::new();
                for (pi, pd, pv) in self.knn_pending.drain(..) {
                    if n >= pi + 4 {
                        let fwd = (self.knn_hist[pi + 1] + self.knn_hist[pi + 2] + self.knn_hist[pi + 3]) / 3.0;
                        let actual = if fwd > pv { 1i8 } else if fwd < pv { -1i8 } else { 0i8 };
                        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&log_path) {
                            use std::io::Write;
                            let _ = writeln!(f, "{},{},{}", pi, pd, actual);
                        }
                    } else { still.push((pi, pd, pv)); }
                }
                self.knn_pending = still;
                if n >= 203 {
                    let v_now = self.knn_hist[n - 1];
                    let start = n - 203;
                    let cands_len = (n - 3).saturating_sub(start);
                    let k = 50.min(cands_len);
                    if k > 0 {
                        let mut cands: Vec<(f64, usize)> = (start..n - 3)
                            .map(|j| ((self.knn_hist[j] - v_now).abs(), j))
                            .collect();
                        cands.select_nth_unstable_by(k - 1, |a, b| a.0.total_cmp(&b.0));
                        let mean_fwd: f64 = cands[..k].iter()
                            .map(|&(_, j)| (self.knn_hist[j + 1] + self.knn_hist[j + 2] + self.knn_hist[j + 3]) / 3.0 - self.knn_hist[j])
                            .sum::<f64>() / k as f64;
                        let dir = if mean_fwd > 0.0 { 1i8 } else { -1i8 };
                        self.knn_pending.push((n - 1, dir, v_now));
                    }
                }
            }
        }
        if std::env::var("VS_DEBUG").as_deref() == Ok("1") && completed.is_some() && minute % 60 == 0 { eprintln!("VS {} m={} bars={} vix_ok={}", bar.trading_date, minute, self.bars_5m.len(), self.vix_ok); }

        if let Some(pos) = pos {
            let mut trade = match self.active_trade.take() { Some(t) => t, None => return TradetronAction::Hold };
            if let Some(r) = update_trailing(&self.params, &mut trade, pos) {
                self.last_exit_time = Some(minute as i64);
                self.entries_today = self.entries_today.saturating_sub(1);
                return TradetronAction::Exit(r);
            }
            let reason = check_exits(&self.params, &trade, pos, minute);
            if let Some(r) = reason {
                self.last_exit_time = Some(minute as i64);
                return TradetronAction::Exit(r);
            }
            self.active_trade = Some(trade);
            if minute >= self.params.entry_end_minute + 30 { self.active_trade = None; return TradetronAction::Exit("eod"); }
            return TradetronAction::Hold;
        }
        self.active_trade = None;
        if completed.is_none() || !self.vix_ok { return TradetronAction::Hold; }
        if minute < self.params.entry_start_minute || minute > self.params.entry_end_minute { return TradetronAction::Hold; }
        if let Some(le) = self.last_exit_time { if (minute as i64 - le) < self.params.reentry_cooldown_minutes { return TradetronAction::Hold; } }
        if self.entries_today >= 6 { return TradetronAction::Hold; }

        let min_bars = match self.params.mode {
            EntryMode::MfiPullback => self.params.mfi_period.max(self.params.ema_period).max(self.params.breakout_lookback + 2),
            EntryMode::ObvBreakout => self.params.breakout_lookback.max(20).max(if self.params.obv_ema_period > 0 { self.params.obv_ema_period } else { 0 }) + 2,
            EntryMode::HhllStructure => self.params.breakout_lookback + 6,
            EntryMode::DeltaApprox => self.params.breakout_lookback.max(10) + 8,
            EntryMode::AuctionTheory => 14,
            EntryMode::IctSweep => self.params.breakout_lookback.max(10) + 6,
            // scalper modes are implemented in the following tasks
            EntryMode::EmaRibbon => self.params.ema_trend_period.max(self.params.ema_slow_period) + 2,
            EntryMode::VwapPullback => 5,
            EntryMode::OrbVwap => self.params.or_bars + 2,
            EntryMode::VReversal => self.params.sweep_lookback.max(10) + 2,
            EntryMode::BoxBreak => self.params.box_lookback + 2,
            EntryMode::PdhPdl => 3,
            EntryMode::HaMomentum => self.params.ema_trend_period.max(self.params.ha_streak_min + 2),
        };
        if self.bars_5m.len() < min_bars { return TradetronAction::Hold; }
        let closes: Vec<f64> = self.bars_5m.iter().map(|b| b.close).collect();
        let highs: Vec<f64> = self.bars_5m.iter().map(|b| b.high).collect();
        let lows: Vec<f64> = self.bars_5m.iter().map(|b| b.low).collect();
        let vols: Vec<f64> = self.bars_5m.iter().map(|b| b.volume as f64).collect();
        let close = *closes.last().unwrap();
        let prev_close = closes[closes.len() - 2];
        let open_cur = *self.opens_5m.last().unwrap_or(&close);
        let open_prev = if self.opens_5m.len() >= 2 { self.opens_5m[self.opens_5m.len() - 2] } else { prev_close };

        let (mut long_sig, mut short_sig) = match self.params.mode {
            EntryMode::MfiPullback => {
                let mfi = mfi_series(&highs, &lows, &closes, &vols, self.params.mfi_period);
                if mfi.len() < 2 { return TradetronAction::Hold; }
                let (cur, prev) = (*mfi.last().unwrap(), mfi[mfi.len() - 2]);
                let ema = match ema_last(&closes, self.params.ema_period) { Some(e) => e, None => return TradetronAction::Hold };
                let lb = self.params.breakout_lookback;
                let hh = highs[highs.len()-1-lb..highs.len()-1].iter().cloned().fold(f64::MIN, f64::max);
                let ll = lows[lows.len()-1-lb..lows.len()-1].iter().cloned().fold(f64::MAX, f64::min);
                (prev <= 50.0 && cur > 50.0 && close > hh && close > ema,
                 prev >= 50.0 && cur < 50.0 && close < ll && close < ema)
            }
            EntryMode::ObvBreakout => {
                let lb = self.params.breakout_lookback.max(20);
                let hh = highs[highs.len()-1-lb..highs.len()-1].iter().cloned().fold(f64::MIN, f64::max);
                let ll = lows[lows.len()-1-lb..lows.len()-1].iter().cloned().fold(f64::MAX, f64::min);
                let obv = obv_series(&closes, &vols);
                let cur_obv = *obv.last().unwrap();
                let obv_max = obv[obv.len()-1-lb..obv.len()-1].iter().cloned().fold(f64::MIN, f64::max);
                let obv_min = obv[obv.len()-1-lb..obv.len()-1].iter().cloned().fold(f64::MAX, f64::min);
                let mut long_sig = close > hh && cur_obv > obv_max;
                let mut short_sig = close < ll && cur_obv < obv_min;
                if self.params.volume_filter_mult > 0.0 {
                    let vs = vols[vols.len()-20..].iter().sum::<f64>() / 20.0;
                    let vol_ok = vols[vols.len()-1] > vs * self.params.volume_filter_mult;
                    long_sig &= vol_ok; short_sig &= vol_ok;
                }
                if self.params.obv_ema_period > 0 {
                    if let Some(ema) = ema_last(&closes, self.params.obv_ema_period) {
                        long_sig &= close > ema; short_sig &= close < ema;
                    }
                }
                // Conditioning: bar-close anatomy (CLV) + don't-chase extension cap (VWAP/ATR), 0 = off.
                let bar_h = *highs.last().unwrap(); let bar_l = *lows.last().unwrap();
                let clv = if bar_h > bar_l { ((close - bar_l) - (bar_h - close)) / (bar_h - bar_l) } else { 0.0 };
                if self.params.clv_min > 0.0 {
                    long_sig &= clv >= self.params.clv_min;
                    short_sig &= clv <= -self.params.clv_min;
                }
                if self.params.ext_max_atr > 0.0 {
                    let atr_v = atr(&highs, &lows, &closes, 14);
                    let vw = vwap(&self.bars_5m);
                    if let (Some(a), Some(v)) = (atr_v, vw) {
                        if a > 0.0 {
                            let ext = (close - v) / a;
                            long_sig &= ext <= self.params.ext_max_atr;
                            short_sig &= -ext <= self.params.ext_max_atr;
                        }
                    }
                }
                if minute > self.params.ce_entry_end_minute { long_sig = false; }
                if self.params.candle_body_ratio_min > 0.0 && self.opens_5m.len() >= 2 {
                    let open_cur = self.opens_5m[self.opens_5m.len() - 1];
                    let open_prev = self.opens_5m[self.opens_5m.len() - 2];
                    let body = (close - open_cur).abs();
                    let prev_body = (prev_close - open_prev).abs();
                    if prev_body > 1e-9 {
                        long_sig &= body >= self.params.candle_body_ratio_min * prev_body;
                        short_sig &= body >= self.params.candle_body_ratio_min * prev_body;
                    }
                }
                if self.params.wick_anatomy && self.opens_5m.len() >= 1 {
                    let o = self.opens_5m[self.opens_5m.len() - 1];
                    let upper = bar_h - o.max(close);
                    let lower = o.min(close) - bar_l;
                    long_sig &= upper < lower;
                    short_sig &= upper > lower;
                }
                (long_sig, short_sig)
            }
            EntryMode::HhllStructure => {
                let (swing_hi, swing_lo) = swings(&highs, &lows);
                if swing_hi.len() < 2 || swing_lo.len() < 2 { return TradetronAction::Hold; }
                let (h1, h0) = (swing_hi[swing_hi.len()-2], swing_hi[swing_hi.len()-1]);
                let (l1, l0) = (swing_lo[swing_lo.len()-2], swing_lo[swing_lo.len()-1]);
                (h0 > h1 && l0 > l1 && close > h0 && prev_close <= h0,
                 h0 < h1 && l0 < l1 && close < l0 && prev_close >= l0)
            }
            // CVD divergence at swings (AlgoBars rules): price new swing low + CVD higher low = bullish,
            // confirmed by an up-close (mirror for bearish). Delta proxy needs no tick data.
            EntryMode::DeltaApprox => {
                let cvd = cvd_series(&highs, &lows, &closes, &vols);
                let (hi_idx, lo_idx) = swing_indices(&highs, &lows);
                if hi_idx.len() < 2 || lo_idx.len() < 2 { return TradetronAction::Hold; }
                let (i1, i0) = (lo_idx[lo_idx.len()-2], lo_idx[lo_idx.len()-1]);
                let (j1, j0) = (hi_idx[hi_idx.len()-2], hi_idx[hi_idx.len()-1]);
                (lows[i0] < lows[i1] && cvd[i0] > cvd[i1] && close > prev_close,
                 highs[j0] > highs[j1] && cvd[j0] < cvd[j1] && close < prev_close)
            }
            // Auction Market Theory: session volume profile -> value area; trade acceptance reclaims.
            EntryMode::AuctionTheory => {
                let Some((vah, val)) = value_area(&highs, &lows, &vols) else { return TradetronAction::Hold };
                (prev_close < val && close >= val && close > prev_close,
                 prev_close > vah && close <= vah && close < prev_close)
            }
            // ICT: liquidity sweep of prior fractal swing + displacement candle closing back inside.
            EntryMode::IctSweep => {
                let (swing_hi, swing_lo) = swings(&highs, &lows);
                if swing_hi.is_empty() || swing_lo.is_empty() { return TradetronAction::Hold; }
                let n = highs.len();
                let (bar_h, bar_l) = (highs[n-1], lows[n-1]);
                let avg_rng = highs.iter().zip(lows.iter()).rev().take(10).map(|(h, l)| h - l).sum::<f64>() / 10.0;
                let displacement = (bar_h - bar_l) > 1.3 * avg_rng;
                let strong_up = close > bar_l + 0.5 * (bar_h - bar_l);
                let strong_dn = close < bar_h - 0.5 * (bar_h - bar_l);
                (bar_l < *swing_lo.last().unwrap() && close > *swing_lo.last().unwrap() && displacement && strong_up,
                 bar_h > *swing_hi.last().unwrap() && close < *swing_hi.last().unwrap() && displacement && strong_dn)
            }
            EntryMode::EmaRibbon => {
                let n = closes.len();
                let (Some(ef), Some(es), Some(et), Some(efp), Some(esp)) = (
                    ema_last(&closes, self.params.ema_fast_period),
                    ema_last(&closes, self.params.ema_slow_period),
                    ema_last(&closes, self.params.ema_trend_period),
                    ema_last(&closes[..n - 1], self.params.ema_fast_period),
                    ema_last(&closes[..n - 1], self.params.ema_slow_period),
                ) else { return TradetronAction::Hold };
                let bar_l = lows[n - 1]; let bar_h = highs[n - 1];
                let open_cur = *self.opens_5m.last().unwrap_or(&close);
                (ef > es && es > et && ef > efp && es > esp && bar_l <= ef && close > ef && close > open_cur,
                 ef < es && es < et && ef < efp && es < esp && bar_h >= ef && close < ef && close < open_cur)
            }
            EntryMode::VwapPullback => {
                let n = self.bars_5m.len();
                let (Some(vw), Some(vwp)) = (vwap(&self.bars_5m), vwap(&self.bars_5m[..n - 3]))
                else { return TradetronAction::Hold };
                let bar_l = *lows.last().unwrap(); let bar_h = *highs.last().unwrap();
                let open_cur = *self.opens_5m.last().unwrap_or(&close);
                (close > vw && vw > vwp && bar_l <= vw && close > open_cur,
                 close < vw && vw < vwp && bar_h >= vw && close < open_cur)
            }
            EntryMode::OrbVwap => {
                let orb = &self.bars_5m[..self.params.or_bars];
                let or_h = orb.iter().map(|b| b.high).fold(f64::MIN, f64::max);
                let or_l = orb.iter().map(|b| b.low).fold(f64::MAX, f64::min);
                let Some(vw) = vwap(&self.bars_5m) else { return TradetronAction::Hold };
                let bar_l = *lows.last().unwrap(); let bar_h = *highs.last().unwrap();
                let open_cur = *self.opens_5m.last().unwrap_or(&close);
                let lo = if self.params.orb_pullback {
                    (close > or_h && bar_l <= or_h && close > open_cur && close > vw,
                     close < or_l && bar_h >= or_l && close < open_cur && close < vw)
                } else {
                    (close > or_h && prev_close <= or_h && close > vw,
                     close < or_l && prev_close >= or_l && close < vw)
                };
                lo
            }
            EntryMode::VReversal => {
                let n = highs.len();
                let look = self.params.sweep_lookback.min(n - 2);
                let recent_lo = lows[n - 1 - look..n - 1].iter().cloned().fold(f64::MAX, f64::min);
                let recent_hi = highs[n - 1 - look..n - 1].iter().cloned().fold(f64::MIN, f64::max);
                let bar_l = lows[n - 1]; let bar_h = highs[n - 1];
                let strong_up = close > bar_l + 0.5 * (bar_h - bar_l);
                let strong_dn = close < bar_h - 0.5 * (bar_h - bar_l);
                (bar_l < recent_lo && close > recent_lo && strong_up,
                 bar_h > recent_hi && close < recent_hi && strong_dn)
            }
            EntryMode::BoxBreak => {
                let lb = self.params.box_lookback;
                let box_hs = &highs[highs.len() - 1 - lb..highs.len() - 1];
                let box_ls = &lows[lows.len() - 1 - lb..lows.len() - 1];
                let box_h = box_hs.iter().cloned().fold(f64::MIN, f64::max);
                let box_lv = box_ls.iter().cloned().fold(f64::MAX, f64::min);
                (close > box_h && prev_close <= box_h, close < box_lv && prev_close >= box_lv)
            }
            EntryMode::PdhPdl => match (self.prev_day_high, self.prev_day_low) {
                (Some(pdh), Some(pdl)) =>
                    (close > pdh && prev_close <= pdh, close < pdl && prev_close >= pdl),
                _ => (false, false), // first session: no previous day yet
            },
            EntryMode::HaMomentum => {
                let n = self.bars_5m.len();
                let (Some(et), Some(etp)) = (ema_last(&closes, self.params.ema_trend_period),
                    ema_last(&closes[..n - 1], self.params.ema_trend_period))
                else { return TradetronAction::Hold };
                // Heikin-Ashi proxy: HA close = (O+H+L+C)/4, HA open = previous (HA open + HA close)/2.
                let mut ha_open = (self.opens_5m[0] + self.bars_5m[0].high + self.bars_5m[0].low + self.bars_5m[0].close) / 4.0;
                let mut ha_closes = Vec::with_capacity(n);
                let mut ha_opens = Vec::with_capacity(n);
                for i in 0..n {
                    let b = &self.bars_5m[i];
                    let o = if i == 0 { self.opens_5m[0] } else { self.opens_5m[i] };
                    let hc = (o + b.high + b.low + b.close) / 4.0;
                    ha_opens.push(ha_open); ha_closes.push(hc);
                    ha_open = (ha_open + hc) / 2.0;
                }
                let streak = self.params.ha_streak_min;
                let bull = (n - streak..n).all(|i| ha_closes[i] > ha_opens[i]);
                let bear = (n - streak..n).all(|i| ha_closes[i] < ha_opens[i]);
                (bull && close > et && et > etp && close > prev_close,
                 bear && close < et && et < etp && close < prev_close)
            }
        };

        // Scalper modes share the anti-bait gates; classic modes keep their original behavior.
        if matches!(self.params.mode, EntryMode::EmaRibbon | EntryMode::VwapPullback | EntryMode::OrbVwap
            | EntryMode::VReversal | EntryMode::BoxBreak | EntryMode::PdhPdl | EntryMode::HaMomentum) {
            scalper_gates(&self.params, &mut long_sig, &mut short_sig,
                *highs.last().unwrap(), *lows.last().unwrap(), close, prev_close,
                open_cur, open_prev, &highs, &lows, &closes, &vols, minute, &self.bars_5m, &self.opens_5m);
        }

        if (long_sig || short_sig) && std::env::var("VS_DEBUG").as_deref() == Ok("1") { eprintln!("VS SIGNAL {} mode={:?} m={} long={}", bar.trading_date, self.params.mode, minute, long_sig); }
        if long_sig || short_sig {
            self.entries_today += 1;
            self.active_trade = Some(ActiveTrade {
                side: if long_sig { SignalSide::Long } else { SignalSide::Short },
                entry_premium: 0.0, sl_premium: 0.0, tp_premium: 0.0,
                peak_premium: 0.0, trailing_active: false, entry_time: minute as i64 });
            return if long_sig { TradetronAction::EnterLong } else { TradetronAction::EnterShort };
        }
        TradetronAction::Hold
    }
}

fn mfi_series(highs: &[f64], lows: &[f64], closes: &[f64], vols: &[f64], period: usize) -> Vec<f64> {
    let n = closes.len();
    if n < period + 1 { return Vec::new(); }
    let tp: Vec<f64> = (0..n).map(|i| (highs[i] + lows[i] + closes[i]) / 3.0).collect();
    let raw: Vec<f64> = (0..n).map(|i| tp[i] * vols[i]).collect();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        if i < period { continue; }
        let (mut pos, mut neg) = (0.0, 0.0);
        for j in (i + 1 - period)..=i {
            if tp[j] > tp[j-1] { pos += raw[j]; } else if tp[j] < tp[j-1] { neg += raw[j]; }
        }
        out.push(if pos == 0.0 && neg == 0.0 { 50.0 } else if neg == 0.0 { 100.0 } else { 100.0 - 100.0 / (1.0 + pos / neg) });
    }
    out
}

fn obv_series(closes: &[f64], vols: &[f64]) -> Vec<f64> {
    let mut obv = 0.0;
    let mut out = Vec::with_capacity(closes.len());
    for i in 0..closes.len() {
        if i > 0 {
            if closes[i] > closes[i-1] { obv += vols[i]; }
            else if closes[i] < closes[i-1] { obv -= vols[i]; }
        }
        out.push(obv);
    }
    out
}

fn swings(highs: &[f64], lows: &[f64]) -> (Vec<f64>, Vec<f64>) {
    let (hi_idx, lo_idx) = swing_indices(highs, lows);
    (hi_idx.iter().map(|&i| highs[i]).collect(), lo_idx.iter().map(|&i| lows[i]).collect())
}

fn swing_indices(highs: &[f64], lows: &[f64]) -> (Vec<usize>, Vec<usize>) {
    let mut hi = Vec::new(); let mut lo = Vec::new();
    for i in 2..highs.len().saturating_sub(2) {
        if highs[i] > highs[i-1] && highs[i] > highs[i-2] && highs[i] > highs[i+1] && highs[i] > highs[i+2] { hi.push(i); }
        if lows[i] < lows[i-1] && lows[i] < lows[i-2] && lows[i] < lows[i+1] && lows[i] < lows[i+2] { lo.push(i); }
    }
    (hi, lo)
}

// Intrabar delta proxy: position of the close within the bar's range × volume, cumulated.
fn cvd_series(highs: &[f64], lows: &[f64], closes: &[f64], vols: &[f64]) -> Vec<f64> {
    let mut cvd = 0.0;
    let mut out = Vec::with_capacity(closes.len());
    for i in 0..closes.len() {
        let rng = (highs[i] - lows[i]).max(1e-9);
        cvd += ((closes[i] - lows[i]) - (highs[i] - closes[i])) / rng * vols[i];
        out.push(cvd);
    }
    out
}

// Session value area from OHLCV: spread each bar's volume across price rows, POC = max row,
// expand to 70% of volume. Returns (vah, val).
fn value_area(highs: &[f64], lows: &[f64], vols: &[f64]) -> Option<(f64, f64)> {
    let (mut lo, mut hi) = (f64::MAX, f64::MIN);
    for i in 0..highs.len() { lo = lo.min(lows[i]); hi = hi.max(highs[i]); }
    if !(hi > lo) || !hi.is_finite() { return None; }
    let rows = 24usize;
    let step = (hi - lo) / rows as f64;
    let mut profile = vec![0.0f64; rows];
    for i in 0..highs.len() {
        let r0 = (((lows[i] - lo) / step) as usize).min(rows - 1);
        let r1 = (((highs[i] - lo) / step) as usize).min(rows - 1);
        let per = vols[i] / (r1 - r0 + 1) as f64;
        for r in r0..=r1 { profile[r] += per; }
    }
    let total: f64 = profile.iter().sum();
    if total <= 0.0 { return None; }
    let mut poc = 0usize;
    for r in 1..rows { if profile[r] > profile[poc] { poc = r; } }
    let (mut a, mut b) = (poc, poc);
    let mut acc = profile[poc];
    while acc < 0.7 * total && (a > 0 || b + 1 < rows) {
        let up = if b + 1 < rows { profile[b + 1] } else { -1.0 };
        let dn = if a > 0 { profile[a - 1] } else { -1.0 };
        if up >= dn { b += 1; acc += up.max(0.0); } else { a -= 1; acc += dn.max(0.0); }
    }
    Some((lo + (b as f64 + 1.0) * step, lo + a as f64 * step))
}

fn update_trailing(params: &VolumeStructureParams, trade: &mut ActiveTrade, pos: &TradetronPositionView) -> Option<&'static str> {
    let m = pos.mark_price;
    if !m.is_finite() || m <= 0.0 { return None; }
    if trade.entry_premium == 0.0 {
        let fill = if pos.entry_price.is_finite() && pos.entry_price > 0.0 { pos.entry_price } else { m };
        trade.entry_premium = fill;
        trade.sl_premium = fill * params.option_sl_mult;
        trade.tp_premium = fill * params.option_tp_mult;
        trade.peak_premium = fill;
        return None;
    }
    trade.peak_premium = trade.peak_premium.max(m);
    let peak_gain = trade.peak_premium / trade.entry_premium - 1.0;
    if peak_gain >= params.trailing_trigger_r { trade.trailing_active = true; }
    if trade.trailing_active {
        let locked = (peak_gain - params.trailing_step_pct).max(0.0);
        let stop = trade.entry_premium * (1.0 + locked);
        if stop > trade.sl_premium { trade.sl_premium = stop; }
    }
    None
}

/// Anti-bait gates shared by the scalper entry modes. Port of the ObvBreakout inline gates;
/// the ObvBreakout arm itself is untouched.
fn scalper_gates(
    params: &VolumeStructureParams, long: &mut bool, short: &mut bool,
    bar_h: f64, bar_l: f64, close: f64, prev_close: f64,
    open_cur: f64, open_prev: f64, highs: &[f64], lows: &[f64],
    closes: &[f64], vols: &[f64], minute: u32, bars_5m: &[FiveMinuteBar], opens_5m: &[f64],
) {
    if params.volume_filter_mult > 0.0 && vols.len() >= 20 {
        let vs = vols[vols.len() - 20..].iter().sum::<f64>() / 20.0;
        let vol_ok = vols[vols.len() - 1] > vs * params.volume_filter_mult;
        *long &= vol_ok; *short &= vol_ok;
    }
    let clv = if bar_h > bar_l { ((close - bar_l) - (bar_h - close)) / (bar_h - bar_l) } else { 0.0 };
    if params.clv_min > 0.0 {
        *long &= clv >= params.clv_min;
        *short &= clv <= -params.clv_min;
    }
    if params.ext_max_atr > 0.0 {
        if let (Some(a), Some(v)) = (atr(highs, lows, closes, 14), vwap(bars_5m)) {
            if a > 0.0 {
                let ext = (close - v) / a;
                *long &= ext <= params.ext_max_atr;
                *short &= -ext <= params.ext_max_atr;
            }
        }
    }
    if minute > params.ce_entry_end_minute { *long = false; }
    if params.candle_body_ratio_min > 0.0 && opens_5m.len() >= 2 {
        let body = (close - open_cur).abs();
        let prev_body = (prev_close - open_prev).abs();
        if prev_body > 1e-9 {
            *long &= body >= params.candle_body_ratio_min * prev_body;
            *short &= body >= params.candle_body_ratio_min * prev_body;
        }
    }
    if params.wick_anatomy && opens_5m.len() >= 1 {
        let upper = bar_h - open_cur.max(close);
        let lower = open_cur.min(close) - bar_l;
        *long &= upper < lower;
        *short &= upper > lower;
    }
}

fn check_exits(params: &VolumeStructureParams, trade: &ActiveTrade, pos: &TradetronPositionView, minute: u32) -> Option<&'static str> {
    let m = pos.mark_price;
    if !m.is_finite() || m <= 0.0 || trade.entry_premium == 0.0 { return None; }
    if m <= trade.sl_premium { return Some("sl"); }
    if m >= trade.tp_premium { return Some("tp"); }
    if (minute as i64 - trade.entry_time) >= params.max_hold_minutes { return Some("time"); }
    None
}

fn check_vix_ok(vix_closes: &[f64], hard_cap: f64, ratio_cap: f64, lookback: usize) -> bool {
    if vix_closes.len() < lookback { return true; }
    let last = *vix_closes.last().unwrap();
    if !last.is_finite() || last <= 0.0 || last > hard_cap { return false; }
    let mean = vix_closes[vix_closes.len() - lookback..].iter().sum::<f64>() / lookback as f64;
    if mean > 0.0 && (last / mean) > ratio_cap { return false; }
    true
}

/// Regime band on the prior-day VIX close. 0.0 bounds are unbounded.
/// A missing VIX series fails open (never blocks a trade we cannot classify).
fn check_vix_regime(vix_closes: &[f64], min: f64, max: f64) -> bool {
    if min <= 0.0 && max <= 0.0 { return true; }
    let last = match vix_closes.last() { Some(&v) if v.is_finite() && v > 0.0 => v, _ => return true };
    if min > 0.0 && last < min { return false; }
    if max > 0.0 && last >= max { return false; }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mfi_neutral_when_no_direction() {
        let n = 20;
        let h = vec![10.0; n]; let l = vec![9.0; n]; let c = vec![9.5; n]; let v = vec![100.0; n];
        let m = mfi_series(&h, &l, &c, &v, 14);
        assert!(m.iter().all(|&x| (x - 50.0).abs() < 1e-9));
    }
    #[test]
    fn vix_regime_band_splits_low_and_high() {
        let vix = vec![12.0; 20];
        assert!(check_vix_regime(&vix, 0.0, 15.0));   // low band takes it
        assert!(!check_vix_regime(&vix, 15.0, 0.0));  // high band rejects it
        let vix = vec![18.0; 20];
        assert!(!check_vix_regime(&vix, 0.0, 15.0));
        assert!(check_vix_regime(&vix, 15.0, 0.0));
        assert!(check_vix_regime(&[], 0.0, 15.0));    // missing VIX fails open
        assert!(check_vix_regime(&vix, 0.0, 0.0));    // both 0 = unbounded
    }
    #[test]
    fn default_params_valid() {
        let p = VolumeStructureParams::default();
        assert!(p.option_sl_mult < 1.0 && p.option_tp_mult > 1.5);
        assert_eq!(p.max_hold_minutes, 15);
    }

    #[test]
    fn ha_streak_fires_in_uptrend() {
        use bhav_data::market_data::Candle;
        use chrono::{TimeZone, Utc};
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::HaMomentum, ha_streak_min: 3, ..Default::default() });
        s.start_session(date, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            let close = 100.0 + (m - 555) as f64 * 0.5;
            let bar = StrategyBar { trading_date: date,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open: close - 0.3,
                    high: close + 0.5, low: close - 1.0, close, volume: 1000 },
                instrument: "TEST".to_owned() };
            if matches!(s.on_bar(&bar, None), TradetronAction::EnterLong) { entered = true; break; }
        }
        assert!(entered, "HaMomentum should fire after a 3-bar HA streak in an uptrend");
    }

    #[test]
    fn clv_gate_blocks_weak_close() {
        use bhav_data::market_data::Candle;
        use chrono::{TimeZone, Utc};
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::BoxBreak, box_lookback: 8, clv_min: 0.8, ..Default::default() });
        s.start_session(date, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            let idx = (m - 555) / 5;
            // Break bar closes at the BOTTOM of its own range → CLV ≈ -1, gate must block.
            let (open, close, high, low) = if idx < 12 { (100.0, 100.0, 100.0, 100.0) }
                else { (101.5, 101.0, 101.6, 101.0) };
            let bar = StrategyBar { trading_date: date,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open, high, low, close, volume: 1000 },
                instrument: "TEST".to_owned() };
            if matches!(s.on_bar(&bar, None), TradetronAction::EnterLong) { entered = true; break; }
        }
        assert!(!entered, "CLV gate must block a weak-close box break");
    }

    #[test]
    fn box_break_fires_on_range_break() {
        use bhav_data::market_data::Candle;
        use chrono::{TimeZone, Utc};
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::BoxBreak, box_lookback: 8, ..Default::default() });
        s.start_session(date, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            // First 12 five-minute bars sit in a flat 100 box; the 13th closes at 101.5.
            let idx = (m - 555) / 5;
            let close = if idx < 12 { 100.0 } else { 101.5 };
            let bar = StrategyBar { trading_date: date,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open: close - 0.2,
                    high: close + 0.3, low: close - 0.3, close, volume: 1000 },
                instrument: "TEST".to_owned() };
            if matches!(s.on_bar(&bar, None), TradetronAction::EnterLong) { entered = true; break; }
        }
        assert!(entered, "BoxBreak should fire on a close above the prior box high");
    }

    #[test]
    fn pdhpdl_silent_first_session_then_fires() {
        use bhav_data::market_data::Candle;
        use chrono::{TimeZone, Utc};
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::PdhPdl, ..Default::default() });
        let d1 = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let d2 = NaiveDate::from_ymd_opt(2025, 4, 2).unwrap();
        s.start_session(d1, &[12.0; 15]);
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            let bar = StrategyBar { trading_date: d1,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open: 100.0, high: 100.0,
                    low: 100.0, close: 100.0, volume: 1000 }, instrument: "TEST".to_owned() };
            assert!(!matches!(s.on_bar(&bar, None), TradetronAction::EnterLong),
                "session 1 has no previous day — must stay silent");
        }
        s.start_session(d2, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 2, m / 60, m % 60, 0).unwrap();
            let close = if m < 700 { 100.0 } else { 101.0 };
            let bar = StrategyBar { trading_date: d2,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open: close - 0.2,
                    high: close + 0.2, low: close - 0.2, close, volume: 1000 },
                instrument: "TEST".to_owned() };
            if matches!(s.on_bar(&bar, None), TradetronAction::EnterLong) { entered = true; break; }
        }
        assert!(entered, "session 2 close above prev day high should fire EnterLong");
    }

    /// Drive 1-minute bars and return each bar's action.
    ///
    /// The strategy only evaluates a signal when a 5-minute bucket COMPLETES,
    /// and it evaluates the COMPLETED bucket (minutes m-5..m-1). So a close
    /// that must trigger a signal has to be produced during the bucket that
    /// ends at minute `m` - i.e. the value for bucket k must already differ
    /// at the START of that bucket.
    /// `close_pos` places the close inside the bar range: 0.0 = at the low,
    /// 1.0 = at the high. It matters because the VReversal signal requires the
    /// close in the upper half of the bar (`strong_up`), which a close at the
    /// midpoint can never satisfy.
    fn drive(
        s: &mut VolumeStructureBreakout,
        date: NaiveDate,
        close_of: impl Fn(u32) -> f64,
        span: f64,
        close_pos: f64,
    ) -> Vec<TradetronAction> {
        use bhav_data::market_data::Candle;
        use chrono::{TimeZone, Utc};
        let mut out = Vec::new();
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            let c = close_of(m);
            let high = c + span * (1.0 - close_pos);
            let low = c - span * close_pos;
            let bar = StrategyBar {
                trading_date: date,
                candle: Candle {
                    timestamp_utc: dt.with_timezone(&Utc),
                    open: c - span * 0.2,
                    high,
                    low,
                    close: c,
                    volume: 1000,
                },
                instrument: "TEST".to_owned(),
            };
            out.push(s.on_bar(&bar, None));
        }
        out
    }

    #[test]
    fn ema_ribbon_fires_when_fast_slow_trend_stack_aligned_and_price_reclaims() {
        use bhav_data::market_data::Candle;
        use chrono::{NaiveDate, TimeZone, Utc};
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::EmaRibbon,
            ema_fast_period: 3,
            ema_slow_period: 6,
            ema_trend_period: 9,
            ..Default::default()
        });
        s.start_session(date, &[12.0; 15]);
        // A steady uptrend stacks fast > slow > trend. The final bucket pulls
        // back to the fast EMA and closes back above it.
        let mut entered = false;
        for m in 555..900u32 {
            let base = 100.0 + (m - 555) as f64 * 0.5;
            let last_bucket = m >= 875;
            let c = if last_bucket { base - 1.5 } else { base };
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            let bar = StrategyBar {
                trading_date: date,
                candle: Candle {
                    timestamp_utc: dt.with_timezone(&Utc),
                    open: c - 0.1,
                    high: c + 0.1,
                    low: c - 0.4,
                    close: c,
                    volume: 1000,
                },
                instrument: "TEST".to_owned(),
            };
            if matches!(s.on_bar(&bar, None), TradetronAction::EnterLong) {
                entered = true;
                break;
            }
        }
        assert!(entered, "EmaRibbon should fire when the EMAs are stacked and price reclaims the fast EMA");
    }

    #[test]
    fn vwap_pullback_fires_when_price_reclaims_a_rising_vwap() {
        use chrono::NaiveDate;
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::VwapPullback,
            ..Default::default()
        });
        s.start_session(date, &[12.0; 15]);
        // A flat series keeps the 5-minute VWAP at 100. The final bucket closes
        // a hair above it, so price has pulled back TO the VWAP and reclaimed it.
        let acts = drive(&mut s, date, |m| if m >= 875 { 100.01 } else { 100.0 }, 0.4, 0.5);
        let entered = acts.iter().any(|a| matches!(a, TradetronAction::EnterLong));
        assert!(entered, "VwapPullback should fire on a VWAP reclaim in an uptrend");
    }

    #[test]
    fn orb_vwap_fires_when_price_breaks_the_opening_range_above_vwap() {
        use chrono::NaiveDate;
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::OrbVwap,
            or_bars: 3,
            orb_pullback: false,
            ..Default::default()
        });
        s.start_session(date, &[12.0; 15]);
        // The first three 5-minute bars sit at 100 (opening range 100). Price
        // breaks above that range only in the final bucket, so the PREVIOUS
        // close is still inside the range and the break is a genuine cross.
        let acts = drive(&mut s, date, |m| if m >= 875 { 101.5 } else { 100.0 }, 0.4, 0.5);
        let entered = acts.iter().any(|a| matches!(a, TradetronAction::EnterLong));
        assert!(entered, "OrbVwap should fire on an opening-range break above VWAP");
    }

    #[test]
    fn v_reversal_fires_when_a_sweep_low_reclaims_the_recent_low() {
        use chrono::NaiveDate;
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::VReversal,
            sweep_lookback: 10,
            ..Default::default()
        });
        s.start_session(date, &[12.0; 15]);
        // A flat 100.2 series establishes a recent low. The final bucket sweeps
        // strictly below that low and closes back above it (a reversal candle),
        // with the close in the upper half of its range so `strong_up` holds.
        let acts = drive(&mut s, date, |m| if m >= 875 { 100.0 } else { 100.2 }, 0.4, 0.7);
        let entered = acts.iter().any(|a| matches!(a, TradetronAction::EnterLong));
        assert!(entered, "VReversal should fire when a sweep low is reclaimed");
    }

    #[test]
    fn rejected_entry_refunds_daily_count_and_clears_pending_trade() {
        use bhav_data::market_data::Candle;
        use chrono::{TimeZone, Utc};
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let date2 = NaiveDate::from_ymd_opt(2025, 4, 2).unwrap();
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams {
            mode: EntryMode::PdhPdl, premium_min: 80.0, premium_max: 100.0,
            ..Default::default() });
        // Session 1 builds the previous-day high; session 2 breaks it.
        s.start_session(date, &[12.0; 15]);
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            let bar = StrategyBar { trading_date: date,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open: 100.0, high: 100.0,
                    low: 100.0, close: 100.0, volume: 1000 }, instrument: "TEST".to_owned() };
            let _ = s.on_bar(&bar, None);
        }
        s.start_session(date2, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 2, m / 60, m % 60, 0).unwrap();
            let close = if m < 700 { 100.0 } else { 101.0 };
            let bar = StrategyBar { trading_date: date2,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open: close - 0.2,
                    high: close + 0.2, low: close - 0.2, close, volume: 1000 },
                instrument: "TEST".to_owned() };
            if matches!(s.on_bar(&bar, None), TradetronAction::EnterLong) { entered = true; break; }
        }
        assert!(entered, "signal should fire an entry");
        assert_eq!(s.entries_today, 1, "entry signal consumes one daily slot");
        // The premium band rejected the fill: the slot must be refunded and the trade cleared.
        s.reject_entry();
        assert_eq!(s.entries_today, 0, "rejected fill must refund the daily entry count");
        assert!(s.active_trade.is_none(), "rejected fill must not leave a pending trade");
    }

    #[test]
    fn scalper_params_serde_roundtrip() {
        let p = VolumeStructureParams { mode: EntryMode::EmaRibbon,
            premium_min: 80.0, premium_max: 100.0, ..Default::default() };
        let s = serde_json::to_string(&p).unwrap();
        let q: VolumeStructureParams = serde_json::from_str(&s).unwrap();
        assert_eq!(q.mode, EntryMode::EmaRibbon);
        assert_eq!((q.premium_min, q.premium_max), (80.0, 100.0));
        // manifest safety: old JSON without new fields still parses
        let old: VolumeStructureParams = serde_json::from_str("{\"mode\":\"ObvBreakout\"}").unwrap();
        assert_eq!(old.mode, EntryMode::ObvBreakout);
        assert_eq!(old.premium_max, 0.0);
    }

    #[test]
    fn obv_breakout_fires_in_uptrend() {
        use bhav_data::market_data::Candle;
        use chrono::{TimeZone, Utc};
        let mut s = VolumeStructureBreakout::new(VolumeStructureParams { mode: EntryMode::ObvBreakout, ..Default::default() });
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        s.start_session(date, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Kolkata.with_ymd_and_hms(2025, 4, 1, m / 60, m % 60, 0).unwrap();
            let close = 100.0 + (m - 555) as f64 * 0.5;
            let bar = StrategyBar {
                trading_date: date,
                candle: Candle { timestamp_utc: dt.with_timezone(&Utc), open: close - 0.3, high: close + 0.5, low: close - 1.0, close, volume: 1000 },
                instrument: "TEST".to_owned(),
            };
            if matches!(s.on_bar(&bar, None), TradetronAction::EnterLong) { entered = true; break; }
        }
        assert!(entered, "ObvBreakout should fire on a persistent uptrend");
    }
}
