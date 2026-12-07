//! Multi-Timeframe Confluence Strategy (Approach C) - Premium-Based Exits
//!
//! 15m trend + 5m structure + 1m trigger
//! - Exits: Option premium SL/TP + trailing

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    indicators::{ema_last, supertrend_direction},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct MtFConfluenceParams {
    pub trend_st_period: usize,
    pub trend_st_mult: f64,
    pub trend_ema_period: usize,
    pub structure_lookback: usize,
    pub structure_sweep_window: usize,
    pub trigger_rsi_period: usize,
    pub trigger_rsi_long: f64,
    pub trigger_rsi_short: f64,
    pub option_sl_mult: f64,
    pub option_tp_mult: f64,
    pub trailing_trigger_r: f64,
    pub trailing_step_pct: f64,
    pub max_hold_minutes: i64,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub vix_hard_cap: f64,
    pub vix_ratio_cap: f64,
    pub vix_lookback: usize,
}

impl Default for MtFConfluenceParams {
    fn default() -> Self {
        Self {
            trend_st_period: 10,
            trend_st_mult: 2.0,
            trend_ema_period: 0,
            structure_lookback: 10,
            structure_sweep_window: 15,
            trigger_rsi_period: 14,
            trigger_rsi_long: 40.0,
            trigger_rsi_short: 60.0,
            option_sl_mult: 0.85,
            option_tp_mult: 1.35,
            trailing_trigger_r: 1.0,
            trailing_step_pct: 0.08,
            max_hold_minutes: 90,
            entry_start_minute: 555,
            entry_end_minute: 885,
            vix_hard_cap: 100.0,
            vix_ratio_cap: 10.0,
            vix_lookback: 15,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TrendDir { Up, Down, Neutral }

#[derive(Clone, Copy, Debug)]
struct StructureLevel { price: f64, expires_idx: usize, is_bullish: bool }

#[derive(Clone, Copy, Debug)]
struct ActiveTrade {
    side: SignalSide,
    entry_premium: f64,
    sl_premium: f64,
    tp_premium: f64,
    peak_premium: f64,
    trailing_active: bool,
    entry_time: i64,
}

pub struct MtFConfluence {
    params: MtFConfluenceParams,
    bars_15m: Vec<FiveMinuteBar>,
    bucket_15m: Option<FiveMinuteBar>,
    bucket_15m_start: Option<u32>,
    bars_5m: Vec<FiveMinuteBar>,
    bucket_5m: Option<FiveMinuteBar>,
    bucket_5m_start: Option<u32>,
    bars_1m: Vec<FiveMinuteBar>,
    bar_1m_idx: usize,
    trend_dir: TrendDir,
    bull_structure: Option<StructureLevel>,
    bear_structure: Option<StructureLevel>,
    active_trade: Option<ActiveTrade>,
    vix_ok: bool,
    daily_pnl: f64,
    current_date: Option<NaiveDate>,
    pdh: Option<f64>,
    pdl: Option<f64>,
    day_high: Option<f64>,
    day_low: Option<f64>,
    last_exit_time: Option<i64>,
}

impl MtFConfluence {
    pub fn new(params: MtFConfluenceParams) -> Self {
        Self { params, bars_15m: Vec::new(), bucket_15m: None, bucket_15m_start: None, bars_5m: Vec::new(), bucket_5m: None, bucket_5m_start: None, bars_1m: Vec::new(), bar_1m_idx: 0, trend_dir: TrendDir::Neutral, bull_structure: None, bear_structure: None, active_trade: None, vix_ok: true, daily_pnl: 0.0, current_date: None, pdh: None, pdl: None, day_high: None, day_low: None, last_exit_time: None }
    }

    pub fn start_session(&mut self, date: NaiveDate, vix_closes: &[f64]) {
        if self.current_date != Some(date) {
            if let (Some(h), Some(l)) = (self.day_high.take(), self.day_low.take()) { self.pdh = Some(h); self.pdl = Some(l); }
            self.daily_pnl = 0.0; self.current_date = Some(date);
        }
        self.bucket_15m = None; self.bucket_15m_start = None; self.bucket_5m = None; self.bucket_5m_start = None;
        self.bull_structure = None; self.bear_structure = None; self.active_trade = None; self.last_exit_time = None;
        self.vix_ok = check_vix_ok(vix_closes, self.params.vix_hard_cap, self.params.vix_ratio_cap, self.params.vix_lookback);
    }

    pub fn record_closed_trade_pnl(&mut self, pnl: f64) { self.daily_pnl += pnl; }

    pub fn on_bar(&mut self, bar: &StrategyBar, position: Option<TradetronPositionView>) -> TradetronAction {
        let local = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute = local.time().num_seconds_from_midnight() / 60;

        self.day_high = Some(self.day_high.map_or(bar.candle.high, |h| h.max(bar.candle.high)));
        self.day_low = Some(self.day_low.map_or(bar.candle.low, |l| l.min(bar.candle.low)));

        let c1m = self.aggregate_1m(bar);
        let c5m = self.aggregate_5m(bar, minute);
        let c15m = self.aggregate_15m(bar, minute);

        if c15m { self.update_trend(); }
        if c5m { self.detect_structure(); }

        if let Some(pos) = position {
            if let Some(mut trade) = self.active_trade.take() {
                self.update_trailing(&mut trade, &pos);
                let exit = self.check_exits(&trade, &pos, minute);
                if let Some(r) = exit { self.active_trade = None; self.last_exit_time = Some(minute as i64); return TradetronAction::Exit(r); }
                self.active_trade = Some(trade);
            }
            if minute >= self.params.entry_end_minute + 30 { self.active_trade = None; return TradetronAction::Exit("eod"); }
            return TradetronAction::Hold;
        }

        self.active_trade = None;
        if !c1m || !self.vix_ok || minute < self.params.entry_start_minute || minute > self.params.entry_end_minute { return TradetronAction::Hold; }
        if let Some(last_exit) = self.last_exit_time { if (minute as i64 - last_exit) < 10 { return TradetronAction::Hold; } }

        let Some(structure) = self.get_active_structure() else { return TradetronAction::Hold; };
        let cur_1m = self.bars_1m.last().unwrap();
        if self.bars_1m.len() < self.params.trigger_rsi_period + 1 { return TradetronAction::Hold; }
        let closes_1m: Vec<f64> = self.bars_1m.iter().map(|b| b.close).collect();
        let Some(rsi_val) = crate::indicators::rsi(&closes_1m, self.params.trigger_rsi_period) else { return TradetronAction::Hold; };

        if self.trend_dir == TrendDir::Up && structure.is_bullish {
            if cur_1m.low <= structure.price && cur_1m.close > structure.price && rsi_val > self.params.trigger_rsi_long {
                self.active_trade = Some(ActiveTrade { side: SignalSide::Long, entry_premium: 0.0, sl_premium: 0.0, tp_premium: 0.0, peak_premium: 0.0, trailing_active: false, entry_time: minute as i64 });
                return TradetronAction::EnterLong;
            }
        }
        if self.trend_dir == TrendDir::Down && !structure.is_bullish {
            if cur_1m.high >= structure.price && cur_1m.close < structure.price && rsi_val < self.params.trigger_rsi_short {
                self.active_trade = Some(ActiveTrade { side: SignalSide::Short, entry_premium: 0.0, sl_premium: 0.0, tp_premium: 0.0, peak_premium: 0.0, trailing_active: false, entry_time: minute as i64 });
                return TradetronAction::EnterShort;
            }
        }
        TradetronAction::Hold
    }

    fn aggregate_1m(&mut self, bar: &StrategyBar) -> bool {
        self.bars_1m.push(FiveMinuteBar { high: bar.candle.high, low: bar.candle.low, close: bar.candle.close, volume: bar.candle.volume });
        if self.bars_1m.len() > 500 { self.bars_1m.drain(0..250); }
        self.bar_1m_idx += 1; true
    }

    fn aggregate_5m(&mut self, bar: &StrategyBar, minute: u32) -> bool {
        let start = (minute / 5) * 5; let mut completed = false;
        if self.bucket_5m_start != Some(start) { if let Some(prev) = self.bucket_5m.take() { self.bars_5m.push(prev); completed = true; } self.bucket_5m = Some(FiveMinuteBar { high: bar.candle.high, low: bar.candle.low, close: bar.candle.close, volume: bar.candle.volume }); self.bucket_5m_start = Some(start); }
        else if let Some(cur) = self.bucket_5m.as_mut() { cur.high = cur.high.max(bar.candle.high); cur.low = cur.low.min(bar.candle.low); cur.close = bar.candle.close; cur.volume = cur.volume.saturating_add(bar.candle.volume); }
        completed
    }

    fn aggregate_15m(&mut self, bar: &StrategyBar, minute: u32) -> bool {
        let start = (minute / 15) * 15; let mut completed = false;
        if self.bucket_15m_start != Some(start) { if let Some(prev) = self.bucket_15m.take() { self.bars_15m.push(prev); completed = true; } self.bucket_15m = Some(FiveMinuteBar { high: bar.candle.high, low: bar.candle.low, close: bar.candle.close, volume: bar.candle.volume }); self.bucket_15m_start = Some(start); }
        else if let Some(cur) = self.bucket_15m.as_mut() { cur.high = cur.high.max(bar.candle.high); cur.low = cur.low.min(bar.candle.low); cur.close = bar.candle.close; cur.volume = cur.volume.saturating_add(bar.candle.volume); }
        completed
    }

    fn update_trend(&mut self) {
        if self.bars_15m.len() < self.params.trend_st_period.max(self.params.trend_ema_period) + 2 { return; }
        let highs: Vec<f64> = self.bars_15m.iter().map(|b| b.high).collect();
        let lows: Vec<f64> = self.bars_15m.iter().map(|b| b.low).collect();
        let closes: Vec<f64> = self.bars_15m.iter().map(|b| b.close).collect();
        let st = supertrend_direction(&highs, &lows, &closes, self.params.trend_st_period, self.params.trend_st_mult).unwrap_or(0);
        let ema = ema_last(&closes, self.params.trend_ema_period).unwrap_or(0.0);
        let last = *closes.last().unwrap();
        self.trend_dir = match (st, last > ema) { (1, true) => TrendDir::Up, (-1, false) => TrendDir::Down, _ => TrendDir::Neutral };
    }

    fn detect_structure(&mut self) {
        let n = self.bars_5m.len(); if n < self.params.structure_lookback + 1 { return; }
        let cur = self.bars_5m[n - 1];
        let mut hi = f64::NEG_INFINITY; let mut lo = f64::INFINITY;
        for b in &self.bars_5m[n - 1 - self.params.structure_lookback..n - 1] { hi = hi.max(b.high); lo = lo.min(b.low); }
        if let Some(pdh) = self.pdh { hi = hi.max(pdh); } if let Some(pdl) = self.pdl { lo = lo.min(pdl); }
        let sweep_idx = self.bar_1m_idx + self.params.structure_sweep_window * 5;
        if cur.low < lo && cur.close > lo { self.bull_structure = Some(StructureLevel { price: lo, expires_idx: sweep_idx, is_bullish: true }); }
        if cur.high > hi && cur.close < hi { self.bear_structure = Some(StructureLevel { price: hi, expires_idx: sweep_idx, is_bullish: false }); }
    }

    fn get_active_structure(&self) -> Option<StructureLevel> {
        let bull = self.bull_structure.filter(|s| self.bar_1m_idx <= s.expires_idx);
        let bear = self.bear_structure.filter(|s| self.bar_1m_idx <= s.expires_idx);
        match (bull, bear) { (Some(b), None) => Some(b), (None, Some(b)) => Some(b), (Some(b1), Some(b2)) => if b1.expires_idx > b2.expires_idx { Some(b1) } else { Some(b2) }, _ => None }
    }

    fn update_trailing(&mut self, trade: &mut ActiveTrade, pos: &TradetronPositionView) {
        if pos.mark_price.is_finite() && pos.mark_price > 0.0 {
            if trade.entry_premium == 0.0 {
                // Anchor to actual fill price; premium exits are side-agnostic (CE and PE are both long-premium).
                let fill = if pos.entry_price.is_finite() && pos.entry_price > 0.0 { pos.entry_price } else { pos.mark_price };
                trade.entry_premium = fill; trade.sl_premium = fill * self.params.option_sl_mult; trade.tp_premium = fill * self.params.option_tp_mult; trade.peak_premium = fill;
            }
            else {
                trade.peak_premium = trade.peak_premium.max(pos.mark_price);
                let peak_gain = trade.peak_premium / trade.entry_premium - 1.0;
                if !trade.trailing_active && peak_gain >= self.params.trailing_trigger_r { trade.trailing_active = true; }
                if trade.trailing_active {
                    let locked = (peak_gain - self.params.trailing_step_pct).max(0.0);
                    let stop = trade.entry_premium * (1.0 + locked);
                    if stop > trade.sl_premium { trade.sl_premium = stop; }
                }
            }
        }
    }

    fn check_exits(&self, trade: &ActiveTrade, pos: &TradetronPositionView, minute: u32) -> Option<&'static str> {
        let m = pos.mark_price; if !m.is_finite() || m <= 0.0 || trade.entry_premium == 0.0 { return None; }
        if m <= trade.sl_premium { return Some("sl"); }
        if m >= trade.tp_premium { return Some("tp"); }
        if (minute as i64 - trade.entry_time) >= self.params.max_hold_minutes { return Some("time"); } None
    }
}

fn check_vix_ok(vix_closes: &[f64], hard_cap: f64, ratio_cap: f64, lookback: usize) -> bool { if vix_closes.len() < lookback { return true; } let last = *vix_closes.last().unwrap_or(&0.0); if !last.is_finite() || last <= 0.0 || last > hard_cap { return false; } let mean = vix_closes[vix_closes.len() - lookback..].iter().sum::<f64>() / lookback as f64; if mean > 0.0 && (last / mean) > ratio_cap { return false; } true }

#[cfg(test)] mod tests { use super::*; #[test] fn basic() { let s = MtFConfluence::new(MtFConfluenceParams::default()); assert_eq!(s.params.trend_st_period, 10); } }