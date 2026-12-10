//! Enhanced BB + Pivot + SuperTrend + RSI + VIX (Approach D) - Premium-Based Exits
//!
//! Your winning combo upgraded with premium-based risk management like Tradetron.
//! - Fixed 1 lot, premium SL/TP multipliers, partial exits, trailing

use chrono::Timelike;
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    bb_research::{ResearchParams, SeriesView},
    portfolio::Trade,
    streak_guard::StreakGuard,
    engine::StrategyBar,
    indicators::{adx, bollinger, ema_last, rsi, supertrend_sma_direction, volume_sma},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct EnhancedBbPivotStParams {
    pub bb_period: usize, pub bb_dev: f64, pub st_period: usize, pub st_mult: f64,
    pub rsi_period: usize, pub rsi_long: f64, pub rsi_short: f64,
    pub vix_lookback: usize, pub vix_ratio_cap: f64, pub vix_hard_cap: f64,
    pub ema_period: usize, pub adx_period: usize, pub adx_threshold: f64,
    pub option_sl_mult: f64, pub option_tp_mult: f64,
    pub partial_exit_r: f64, pub trailing_trigger_r: f64, pub trailing_step_pct: f64,
    pub fake_breakout_veto: bool, pub fake_breakout_vol_ratio: f64, pub fake_breakout_close_frac: f64,
    pub pivot_filter: bool,
    /// Exit when SuperTrend flips against the position (original Tradetron behaviour).
    pub st_flip_exit: bool,
    pub volume_filter_mult: f64, pub max_hold_minutes: i64,
    pub entry_start_minute: u32, pub entry_end_minute: u32, pub reentry_cooldown_minutes: i64,
    /// 0 = unlimited. Cap new entries per session to truncate clustered-loss days.
    pub max_entries_per_day: usize,
    /// Veto entries whose breakout close lands between these fractions of the band width
    /// past the broken band. `hi <= lo` disables the guard.
    pub penetration_veto_lo: f64, pub penetration_veto_hi: f64,
    /// Research gates and streak guards (all off by default).
    pub research: ResearchParams,
}

impl Default for EnhancedBbPivotStParams {
    fn default() -> Self {
        Self {
            // Exact params from exit_80_140_veto (the best working variant)
            bb_period: 20, bb_dev: 2.0, st_period: 10, st_mult: 3.0,
            rsi_period: 14, rsi_long: 70.0, rsi_short: 30.0,
            vix_lookback: 15, vix_ratio_cap: 1.05, vix_hard_cap: 100.0,
            ema_period: 0, adx_period: 0, adx_threshold: 15.0,
            option_sl_mult: 0.80, option_tp_mult: 1.40,
            partial_exit_r: 1.0, trailing_trigger_r: 0.08, trailing_step_pct: 0.08,
            fake_breakout_veto: true, fake_breakout_vol_ratio: 0.7, fake_breakout_close_frac: 0.05,
            pivot_filter: true,
            st_flip_exit: true,
            volume_filter_mult: 0.0, max_hold_minutes: 20,
            entry_start_minute: 570, entry_end_minute: 900, reentry_cooldown_minutes: 10,
            max_entries_per_day: 0,
            penetration_veto_lo: 0.0, penetration_veto_hi: 0.0,
            research: ResearchParams::default(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ActivePosition {
    side: SignalSide,
    entry_premium: f64, sl_premium: f64, tp_premium: f64,
    peak_premium: f64, partial_taken: bool, trailing_active: bool,
    entry_time: i64,
}

pub struct EnhancedBbPivotSt {
    params: EnhancedBbPivotStParams,
    r1: Option<f64>, s1: Option<f64>, vix_ok: bool, blocked: bool,
    bars_5m: Vec<FiveMinuteBar>, bucket: Option<FiveMinuteBar>, bucket_start: Option<u32>,
    bar_idx: usize, active_pos: Option<ActivePosition>, last_exit_time: Option<i64>,
    last_st_dir: Option<i8>, entries_today: usize,
    guard: StreakGuard, session_start_idx: usize, closed_seen: usize, last_entry_long: bool,
}

impl EnhancedBbPivotSt {
    pub fn new(params: EnhancedBbPivotStParams) -> Self {
        Self { params, r1: None, s1: None, vix_ok: false, blocked: false, bars_5m: Vec::new(), bucket: None, bucket_start: None, bar_idx: 0, active_pos: None, last_exit_time: None, last_st_dir: None, entries_today: 0, guard: StreakGuard::new(params.research.guard), session_start_idx: 0, closed_seen: 0, last_entry_long: true }
    }

    /// Feed newly closed trades (net pnl) to the streak guard. Call before `start_session` and `on_bar`.
    pub fn sync_closed_trades(&mut self, trades: &[Trade]) {
        let minute_of_day = |t: &chrono::DateTime<chrono::Utc>| (t.with_timezone(&Kolkata).time().num_seconds_from_midnight() / 60) as i64;
        for trade in trades.iter().skip(self.closed_seen) {
            self.guard.record_trade(trade.pnl_net, minute_of_day(&trade.entry_time), minute_of_day(&trade.exit_time), self.last_entry_long);
        }
        self.closed_seen = trades.len();
    }

    pub fn start_session(&mut self, prior_hlc: Option<(f64,f64,f64)>, vix_closes: &[f64], blocked: bool) {
        self.active_pos = None; self.blocked = blocked; self.bucket = None; self.bucket_start = None;
        self.last_exit_time = None; self.last_st_dir = None; self.entries_today = 0;
        self.guard.start_session(); self.session_start_idx = self.bar_idx;
        if let Some((h,l,c)) = prior_hlc.filter(|(h,l,c)| h.is_finite() && l.is_finite() && c.is_finite() && h >= l) {
            let p = (h+l+c)/3.0; self.r1 = Some(2.0*p-l); self.s1 = Some(2.0*p-h);
        } else { self.r1 = None; self.s1 = None; }
        self.vix_ok = check_vix_ok(vix_closes, self.params.vix_hard_cap, self.params.vix_ratio_cap, self.params.vix_lookback);
    }

    pub fn on_bar(&mut self, bar: &StrategyBar, position: Option<TradetronPositionView>) -> TradetronAction {
        let local = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute = local.time().num_seconds_from_midnight() / 60; let bucket = minute / 5;
        let mut completed = false;
        match self.bucket_start { Some(start) if start == bucket => { if let Some(cur) = self.bucket.as_mut() { cur.high = cur.high.max(bar.candle.high); cur.low = cur.low.min(bar.candle.low); cur.close = bar.candle.close; cur.volume += bar.candle.volume; } } _ => { if let Some(prev) = self.bucket.take() { self.bars_5m.push(prev); if self.bars_5m.len() > 300 { self.bars_5m.drain(..self.bars_5m.len()-300); } completed = true; self.bar_idx += 1; } self.bucket = Some(FiveMinuteBar { high: bar.candle.high, low: bar.candle.low, close: bar.candle.close, volume: bar.candle.volume }); self.bucket_start = Some(bucket); } }

        // SuperTrend direction on every completed bar (needed for flip exits while in position).
        if completed {
            let hs: Vec<f64> = self.bars_5m.iter().map(|b| b.high).collect();
            let ls: Vec<f64> = self.bars_5m.iter().map(|b| b.low).collect();
            let cs: Vec<f64> = self.bars_5m.iter().map(|b| b.close).collect();
            self.last_st_dir = supertrend_sma_direction(&hs, &ls, &cs, self.params.st_period, self.params.st_mult);
        }

        if let Some(pos) = position {
            if let Some(mut trade) = self.active_pos.take() {
                self.update_trailing(&mut trade, &pos);
                let exit = self.check_exits(&trade, &pos, minute, self.last_st_dir);
                if let Some(r) = exit { self.active_pos = None; self.last_exit_time = Some(minute as i64); return TradetronAction::Exit(r); }
                self.active_pos = Some(trade);
            }
            if minute >= self.params.entry_end_minute + 30 { self.active_pos = None; return TradetronAction::Exit("eod"); }
            return TradetronAction::Hold;
        }
        self.active_pos = None;
        if !completed || !self.vix_ok || self.blocked { return TradetronAction::Hold; }
        if self.params.pivot_filter && (self.r1.is_none() || self.s1.is_none()) { return TradetronAction::Hold; }
        if minute < self.params.entry_start_minute || minute > self.params.entry_end_minute { return TradetronAction::Hold; }
        if let Some(le) = self.last_exit_time { if (minute as i64 - le) < self.params.reentry_cooldown_minutes { return TradetronAction::Hold; } }
        if self.params.max_entries_per_day > 0 && self.entries_today >= self.params.max_entries_per_day { return TradetronAction::Hold; }

        let min_bars = self.params.bb_period.max(self.params.rsi_period+1).max(self.params.st_period+1).max(self.params.adx_period+2);
        if self.bars_5m.len() < min_bars { return TradetronAction::Hold; }

        let closes: Vec<f64> = self.bars_5m.iter().map(|b| b.close).collect();
        let highs: Vec<f64> = self.bars_5m.iter().map(|b| b.high).collect();
        let lows: Vec<f64> = self.bars_5m.iter().map(|b| b.low).collect();
        let volumes: Vec<u64> = self.bars_5m.iter().map(|b| b.volume).collect();

        let Some((bb_u, bb_l)) = bollinger(&closes, self.params.bb_period, self.params.bb_dev) else { return TradetronAction::Hold; };
        let Some(rsi_val) = rsi(&closes, self.params.rsi_period) else { return TradetronAction::Hold; };
        let Some(st_dir) = self.last_st_dir else { return TradetronAction::Hold; };

        if self.params.adx_period > 0 { let Some(adx) = adx(&highs,&lows,&closes,self.params.adx_period) else { return TradetronAction::Hold; }; if adx < self.params.adx_threshold { return TradetronAction::Hold; } }
        if self.params.ema_period > 0 { let Some(ema) = ema_last(&closes, self.params.ema_period) else { return TradetronAction::Hold; }; let lc = *closes.last().unwrap(); if lc < ema { return TradetronAction::Hold; } }
        if self.params.volume_filter_mult > 0.0 { let Some(vs) = volume_sma(&volumes, self.params.bb_period) else { return TradetronAction::Hold; }; let lv = *volumes.last().unwrap_or(&0) as f64; if lv <= vs * self.params.volume_filter_mult { return TradetronAction::Hold; } }
        if self.params.fake_breakout_veto { let Some(vs) = volume_sma(&volumes, self.params.bb_period) else { return TradetronAction::Hold; }; let lv = *volumes.last().unwrap_or(&0) as f64; let lc = *closes.last().unwrap(); let lb = lc > bb_u; let sb = lc < bb_l; if lb || sb { let lv_ok = lv < vs * self.params.fake_breakout_vol_ratio; let bw = (bb_u-bb_l).abs().max(1e-9); let bb = if lb { (lc-bb_u).abs()/bw < self.params.fake_breakout_close_frac } else { (bb_l-lc).abs()/bw < self.params.fake_breakout_close_frac }; let lh = *highs.last().unwrap_or(&lc); let ll = *lows.last().unwrap_or(&lc); let ph = highs[highs.len().saturating_sub(2)]; let pl = lows[lows.len().saturating_sub(2)]; let ne = (lb && lh>ph) || (sb && ll<pl); if lv_ok && ne && bb { return TradetronAction::Hold; } } }

        let close = *closes.last().unwrap(); let r1 = self.r1.unwrap(); let s1 = self.s1.unwrap();

        let view = self.params.research.active().then(|| self.series_view(&highs, &lows, &closes, &volumes));
        let signal_ok = |long: bool| match &view {
            Some(v) => self.params.research.entry_ok(long, v, bb_u, bb_l, st_dir, rsi_val, self.params.rsi_long, self.params.rsi_short),
            None if long => close > bb_u && st_dir > 0 && rsi_val > self.params.rsi_long,
            None => close < bb_l && st_dir < 0 && rsi_val < self.params.rsi_short,
        };
        if signal_ok(true) && (!self.params.pivot_filter || close > r1) && self.guard.allows(minute as i64, true) {
            if self.penetration_vetoed(bb_u, bb_l, close, true) { return TradetronAction::Hold; }
            self.entries_today += 1; self.last_entry_long = true;
            self.active_pos = Some(ActivePosition { side: SignalSide::Long, entry_premium: 0.0, sl_premium: 0.0, tp_premium: 0.0, peak_premium: 0.0, partial_taken: false, trailing_active: false, entry_time: minute as i64 }); return TradetronAction::EnterLong;
        }
        if signal_ok(false) && (!self.params.pivot_filter || close < s1) && self.guard.allows(minute as i64, false) {
            if self.penetration_vetoed(bb_u, bb_l, close, false) { return TradetronAction::Hold; }
            self.entries_today += 1; self.last_entry_long = false;
            self.active_pos = Some(ActivePosition { side: SignalSide::Short, entry_premium: 0.0, sl_premium: 0.0, tp_premium: 0.0, peak_premium: 0.0, partial_taken: false, trailing_active: false, entry_time: minute as i64 }); return TradetronAction::EnterShort;
        }
        TradetronAction::Hold
    }

    fn series_view(&self, highs: &[f64], lows: &[f64], closes: &[f64], volumes: &[u64]) -> SeriesView {
        let session_len = (self.bar_idx - self.session_start_idx).min(closes.len());
        SeriesView { highs: highs.to_vec(), lows: lows.to_vec(), closes: closes.to_vec(), volumes: volumes.iter().map(|v| *v as f64).collect(), session_len }
    }

    /// True when the breakout close lands inside the guarded penetration slice.
    fn penetration_vetoed(&self, upper: f64, lower: f64, close: f64, long: bool) -> bool {
        if self.params.penetration_veto_hi <= self.params.penetration_veto_lo { return false; }
        let band_width = (upper - lower).abs().max(1e-9);
        let penetration = if long { (close - upper) / band_width } else { (lower - close) / band_width };
        penetration >= self.params.penetration_veto_lo && penetration <= self.params.penetration_veto_hi
    }

    fn update_trailing(&mut self, trade: &mut ActivePosition, pos: &TradetronPositionView) {
        let m = pos.mark_price;
        if !m.is_finite() || m <= 0.0 { return; }
        if trade.entry_premium == 0.0 {
            // Anchor levels to the actual fill price, like the original Tradetron logic.
            let fill = if pos.entry_price.is_finite() && pos.entry_price > 0.0 { pos.entry_price } else { m };
            trade.entry_premium = fill; trade.sl_premium = fill * self.params.option_sl_mult; trade.tp_premium = fill * self.params.option_tp_mult; trade.peak_premium = fill;
            return;
        }
        // Premium exits are side-agnostic: CE and PE are both long-premium positions.
        trade.peak_premium = trade.peak_premium.max(m);
        let peak_gain = trade.peak_premium / trade.entry_premium - 1.0;
        if !trade.partial_taken && peak_gain >= self.params.partial_exit_r { trade.partial_taken = true; trade.sl_premium = trade.entry_premium; }
        if !trade.trailing_active && peak_gain >= self.params.trailing_trigger_r { trade.trailing_active = true; }
        if trade.trailing_active {
            let locked = (peak_gain - self.params.trailing_step_pct).max(0.0);
            let stop = trade.entry_premium * (1.0 + locked);
            if stop > trade.sl_premium { trade.sl_premium = stop; }
        }
    }

    fn check_exits(&self, trade: &ActivePosition, pos: &TradetronPositionView, minute: u32, st_dir: Option<i8>) -> Option<&'static str> {
        if self.params.st_flip_exit {
            let flip = match (trade.side, st_dir) { (SignalSide::Long, Some(d)) => d < 0, (SignalSide::Short, Some(d)) => d > 0, _ => false };
            if flip { return Some("st_flip"); }
        }
        let m = pos.mark_price; if !m.is_finite() || m <= 0.0 || trade.entry_premium == 0.0 { return None; }
        if m <= trade.sl_premium { return Some("sl"); }
        if m >= trade.tp_premium { return Some("tp"); }
        if (minute as i64 - trade.entry_time) >= self.params.max_hold_minutes { return Some("time"); } None
    }
}

fn check_vix_ok(vix_closes: &[f64], hard_cap: f64, ratio_cap: f64, lookback: usize) -> bool { if vix_closes.len() < lookback { return true; } let last = *vix_closes.last().unwrap_or(&0.0); if !last.is_finite() || last <= 0.0 || last > hard_cap { return false; } let mean = vix_closes[vix_closes.len()-lookback..].iter().sum::<f64>()/lookback as f64; if mean > 0.0 && (last/mean) > ratio_cap { return false; } true }

#[cfg(test)] mod tests { use super::*; #[test] fn basic() { let s = EnhancedBbPivotSt::new(EnhancedBbPivotStParams::default()); assert_eq!(s.params.bb_period, 20); } }