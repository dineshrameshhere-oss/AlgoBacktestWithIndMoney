//! Hybrid Sweep + Trend Strategy (Approach A) - Fixed with Premium-Based Exits
//!
//! Combines liquidity sweep entry precision with trend-following discipline.
//! - Entry: 5m liquidity sweep of swing high/low + VWAP confirmation + SuperTrend/ADX trend filter
//! - Exits: Option premium based stops (like Tradetron) - SL at 0.85x, TP at 1.35x, TSL after 1R
//! - Risk: Fixed 1 lot, premium-based risk management
//! - Regime: VIX filter (disabled by default for testing)

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    indicators::{adx, supertrend_direction, vwap},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct HybridSweepTrendParams {
    pub swing_lookback: usize,
    pub sweep_window: usize,
    pub st_period: usize,
    pub st_multiplier: f64,
    pub adx_period: usize,
    pub adx_threshold: f64,
    pub option_sl_mult: f64,      // Option premium SL multiplier (e.g., 0.85 = -15%)
    pub option_tp_mult: f64,      // Option premium TP multiplier (e.g., 1.35 = +35%)
    pub trailing_trigger_r: f64,  // Activate trailing at this many R (premium gain / risk)
    pub trailing_step_pct: f64,   // Trailing step as % of entry premium
    pub max_hold_minutes: i64,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub vix_hard_cap: f64,
    pub vix_ratio_cap: f64,
    pub vix_lookback_days: usize,
    pub reentry_cooldown_minutes: i64,
}

impl Default for HybridSweepTrendParams {
    fn default() -> Self {
        Self {
            swing_lookback: 8,
            sweep_window: 10,
            st_period: 7,
            st_multiplier: 2.0,
            adx_period: 0,
            adx_threshold: 10.0,
            option_sl_mult: 0.85,
            option_tp_mult: 1.35,
            trailing_trigger_r: 1.0,
            trailing_step_pct: 0.08,
            max_hold_minutes: 90,
            entry_start_minute: 555,
            entry_end_minute: 885,
            vix_hard_cap: 100.0,
            vix_ratio_cap: 10.0,
            vix_lookback_days: 15,
            reentry_cooldown_minutes: 5,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct SweepLevel {
    price: f64,
    expires_idx: usize,
    is_bullish: bool,
}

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

pub struct HybridSweepTrend {
    params: HybridSweepTrendParams,
    bars_5m: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    bar_idx: usize,
    bull_sweep: Option<SweepLevel>,
    bear_sweep: Option<SweepLevel>,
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

impl HybridSweepTrend {
    pub fn new(params: HybridSweepTrendParams) -> Self {
        Self {
            params,
            bars_5m: Vec::new(),
            bucket: None,
            bucket_start: None,
            bar_idx: 0,
            bull_sweep: None,
            bear_sweep: None,
            active_trade: None,
            vix_ok: true,
            daily_pnl: 0.0,
            current_date: None,
            pdh: None,
            pdl: None,
            day_high: None,
            day_low: None,
            last_exit_time: None,
        }
    }

    pub fn start_session(&mut self, date: NaiveDate, vix_closes: &[f64]) {
        if self.current_date != Some(date) {
            if let (Some(h), Some(l)) = (self.day_high.take(), self.day_low.take()) {
                self.pdh = Some(h);
                self.pdl = Some(l);
            }
            self.daily_pnl = 0.0;
            self.current_date = Some(date);
        }
        self.bucket = None;
        self.bucket_start = None;
        self.bull_sweep = None;
        self.bear_sweep = None;
        self.active_trade = None;
        self.last_exit_time = None;
        self.vix_ok = check_vix_ok(vix_closes, self.params.vix_hard_cap, self.params.vix_ratio_cap, self.params.vix_lookback_days);
    }

    pub fn record_closed_trade_pnl(&mut self, pnl: f64) {
        self.daily_pnl += pnl;
    }

    pub fn on_bar(
        &mut self,
        bar: &StrategyBar,
        position: Option<TradetronPositionView>,
    ) -> TradetronAction {
        let local = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute = local.time().num_seconds_from_midnight() / 60;

        self.day_high = Some(self.day_high.map_or(bar.candle.high, |h| h.max(bar.candle.high)));
        self.day_low = Some(self.day_low.map_or(bar.candle.low, |l| l.min(bar.candle.low)));

        let completed = self.aggregate_5m(bar, minute);

        // Manage existing position
        if let Some(pos) = position {
            if let Some(mut trade) = self.active_trade.take() {
                self.update_trailing(&mut trade, &pos);
                let exit_reason = self.check_exits(&trade, &pos, minute);
                if let Some(reason) = exit_reason {
                    self.active_trade = None;
                    self.last_exit_time = Some(minute as i64);
                    return TradetronAction::Exit(reason);
                }
                self.active_trade = Some(trade);
            }
            if minute >= self.params.entry_end_minute + 30 {
                self.active_trade = None;
                return TradetronAction::Exit("eod_force_close");
            }
            return TradetronAction::Hold;
        }

        self.active_trade = None;
        if !completed || !self.vix_ok || minute < self.params.entry_start_minute || minute > self.params.entry_end_minute {
            return TradetronAction::Hold;
        }
        if let Some(last_exit) = self.last_exit_time {
            if (minute as i64 - last_exit) < self.params.reentry_cooldown_minutes {
                return TradetronAction::Hold;
            }
        }

        let min_bars = self.params.swing_lookback.max(self.params.adx_period + 2);
        if self.bars_5m.len() < min_bars {
            return TradetronAction::Hold;
        }

        // Detect sweeps
        self.detect_sweeps();

        // Check sweep retest entries
        let cur = self.bars_5m.last().unwrap();
        let session_vwap = vwap(&self.bars_5m).unwrap_or(cur.close);

        // ADX filter
        let highs: Vec<f64> = self.bars_5m.iter().map(|b| b.high).collect();
        let lows: Vec<f64> = self.bars_5m.iter().map(|b| b.low).collect();
        let closes: Vec<f64> = self.bars_5m.iter().map(|b| b.close).collect();
        let adx_val = adx(&highs, &lows, &closes, self.params.adx_period).unwrap_or(0.0);
        if adx_val < self.params.adx_threshold {
            return TradetronAction::Hold;
        }

        // SuperTrend direction
        let st_dir = supertrend_direction(&highs, &lows, &closes, self.params.st_period, self.params.st_multiplier).unwrap_or(0);
        if st_dir == 0 {
            return TradetronAction::Hold;
        }

        // Bullish entry: sweep low retest + trend up + close > VWAP
        if let Some(sweep) = self.bull_sweep.filter(|s| self.bar_idx <= s.expires_idx) {
            if cur.low <= sweep.price && cur.close > sweep.price && cur.close > session_vwap && st_dir > 0 {
                self.active_trade = Some(ActiveTrade {
                    side: SignalSide::Long,
                    entry_premium: 0.0, // Set on fill
                    sl_premium: 0.0,
                    tp_premium: 0.0,
                    peak_premium: 0.0,
                    trailing_active: false,
                    entry_time: minute as i64,
                });
                return TradetronAction::EnterLong;
            }
        }

        // Bearish entry: sweep high retest + trend down + close < VWAP
        if let Some(sweep) = self.bear_sweep.filter(|s| self.bar_idx <= s.expires_idx) {
            if cur.high >= sweep.price && cur.close < sweep.price && cur.close < session_vwap && st_dir < 0 {
                self.active_trade = Some(ActiveTrade {
                    side: SignalSide::Short,
                    entry_premium: 0.0,
                    sl_premium: 0.0,
                    tp_premium: 0.0,
                    peak_premium: 0.0,
                    trailing_active: false,
                    entry_time: minute as i64,
                });
                return TradetronAction::EnterShort;
            }
        }

        TradetronAction::Hold
    }

    fn aggregate_5m(&mut self, bar: &StrategyBar, minute: u32) -> bool {
        let start = (minute / 5) * 5;
        let mut completed = false;
        if self.bucket_start != Some(start) {
            if let Some(prev) = self.bucket.take() {
                self.bars_5m.push(prev);
                completed = true;
            }
            self.bucket = Some(FiveMinuteBar {
                high: bar.candle.high,
                low: bar.candle.low,
                close: bar.candle.close,
                volume: bar.candle.volume,
            });
            self.bucket_start = Some(start);
        } else if let Some(cur) = self.bucket.as_mut() {
            cur.high = cur.high.max(bar.candle.high);
            cur.low = cur.low.min(bar.candle.low);
            cur.close = bar.candle.close;
            cur.volume = cur.volume.saturating_add(bar.candle.volume);
        }
        if completed {
            self.bar_idx += 1;
        }
        completed
    }

    fn detect_sweeps(&mut self) {
        let n = self.bars_5m.len();
        if n < self.params.swing_lookback + 1 {
            return;
        }
        let cur = self.bars_5m[n - 1];
        let mut hi = f64::NEG_INFINITY;
        let mut lo = f64::INFINITY;
        for b in &self.bars_5m[n - 1 - self.params.swing_lookback..n - 1] {
            hi = hi.max(b.high);
            lo = lo.min(b.low);
        }
        if let Some(pdh) = self.pdh { hi = hi.max(pdh); }
        if let Some(pdl) = self.pdl { lo = lo.min(pdl); }

        let sweep_idx = self.bar_idx + self.params.sweep_window;
        if cur.low < lo && cur.close > lo {
            self.bull_sweep = Some(SweepLevel { price: lo, expires_idx: sweep_idx, is_bullish: true });
        }
        if cur.high > hi && cur.close < hi {
            self.bear_sweep = Some(SweepLevel { price: hi, expires_idx: sweep_idx, is_bullish: false });
        }
    }

    fn update_trailing(&mut self, trade: &mut ActiveTrade, pos: &TradetronPositionView) {
        if pos.mark_price.is_finite() && pos.mark_price > 0.0 {
            if trade.entry_premium == 0.0 {
                trade.entry_premium = pos.mark_price;
                trade.sl_premium = pos.mark_price * self.params.option_sl_mult;
                trade.tp_premium = pos.mark_price * self.params.option_tp_mult;
                trade.peak_premium = pos.mark_price;
            } else {
                trade.peak_premium = trade.peak_premium.max(pos.mark_price);
                let risk = trade.entry_premium - trade.sl_premium;
                let gain_r = (trade.peak_premium - trade.entry_premium).abs() / risk.abs();
                if gain_r >= self.params.trailing_trigger_r && !trade.trailing_active {
                    trade.trailing_active = true;
                }
                if trade.trailing_active {
                    let trail_step = trade.entry_premium * self.params.trailing_step_pct;
                    match trade.side {
                        SignalSide::Long => {
                            let new_sl = trade.peak_premium - trail_step;
                            if new_sl > trade.sl_premium {
                                trade.sl_premium = new_sl;
                            }
                        }
                        SignalSide::Short => {
                            let new_sl = trade.peak_premium + trail_step;
                            if new_sl < trade.sl_premium {
                                trade.sl_premium = new_sl;
                            }
                        }
                    }
                }
            }
        }
    }

    fn check_exits(&self, trade: &ActiveTrade, pos: &TradetronPositionView, minute: u32) -> Option<&'static str> {
        let mark = pos.mark_price;
        if !mark.is_finite() || mark <= 0.0 || trade.entry_premium == 0.0 {
            return None;
        }
        match trade.side {
            SignalSide::Long => {
                if mark <= trade.sl_premium { return Some("sl"); }
                if mark >= trade.tp_premium { return Some("tp"); }
            }
            SignalSide::Short => {
                if mark >= trade.sl_premium { return Some("sl"); }
                if mark <= trade.tp_premium { return Some("tp"); }
            }
        }
        if (minute as i64 - trade.entry_time) >= self.params.max_hold_minutes {
            return Some("time");
        }
        None
    }
}

fn check_vix_ok(vix_closes: &[f64], hard_cap: f64, ratio_cap: f64, lookback: usize) -> bool {
    if vix_closes.len() < lookback { return true; }
    let last = *vix_closes.last().unwrap_or(&0.0);
    if !last.is_finite() || last <= 0.0 || last > hard_cap { return false; }
    let mean = vix_closes[vix_closes.len() - lookback..].iter().sum::<f64>() / lookback as f64;
    if mean > 0.0 && (last / mean) > ratio_cap { return false; }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use bhav_data::market_data::Candle;
    use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Utc};

    fn make_bar(date: NaiveDate, min_from_midnight: u32, open: f64, high: f64, low: f64, close: f64) -> StrategyBar {
        let dt_ist = Kolkata.with_ymd_and_hms(date.year(), date.month(), date.day(), min_from_midnight / 60, min_from_midnight % 60, 0).unwrap();
        let ts_utc: DateTime<Utc> = dt_ist.with_timezone(&Utc);
        StrategyBar {
            trading_date: date,
            candle: Candle { timestamp_utc: ts_utc, open, high, low, close, volume: 1000 },
            instrument: "TEST".to_owned(),
        }
    }

    #[test]
    fn basic_structure() {
        let strat = HybridSweepTrend::new(HybridSweepTrendParams::default());
        assert_eq!(strat.params.swing_lookback, 8);
    }
}