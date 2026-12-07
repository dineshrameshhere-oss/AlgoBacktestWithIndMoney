//! Mean Reversion + Volatility Breakout Strategy (Approach B) - Premium-Based Exits
//!
//! High win-rate scalping: BB/Keltner squeeze + RSI + volume breakout
//! - Exits: Option premium SL/TP multipliers + trailing

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    indicators::{bollinger, keltner, rsi, volume_sma},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct MeanRevVolBreakoutParams {
    pub bb_period: usize,
    pub bb_dev: f64,
    pub kc_period: usize,
    pub kc_mult: f64,
    pub rsi_period: usize,
    pub rsi_long: f64,
    pub rsi_short: f64,
    pub option_sl_mult: f64,
    pub option_tp_mult: f64,
    pub trailing_trigger_r: f64,
    pub trailing_step_pct: f64,
    pub vol_sma_period: usize,
    pub vol_mult: f64,
    pub max_hold_minutes: i64,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub vix_hard_cap: f64,
    pub vix_ratio_cap: f64,
    pub vix_lookback: usize,
    pub squeeze_threshold: f64,
}

impl Default for MeanRevVolBreakoutParams {
    fn default() -> Self {
        Self {
            bb_period: 20,
            bb_dev: 2.0,
            kc_period: 20,
            kc_mult: 1.5,
            rsi_period: 14,
            rsi_long: 50.0,
            rsi_short: 50.0,
            option_sl_mult: 0.85,
            option_tp_mult: 1.30,
            trailing_trigger_r: 0.8,
            trailing_step_pct: 0.08,
            vol_sma_period: 20,
            vol_mult: 1.0,
            max_hold_minutes: 90,
            entry_start_minute: 555,
            entry_end_minute: 885,
            vix_hard_cap: 100.0,
            vix_ratio_cap: 10.0,
            vix_lookback: 15,
            squeeze_threshold: 1.0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ActivePosition {
    side: SignalSide,
    entry_premium: f64,
    sl_premium: f64,
    tp_premium: f64,
    peak_premium: f64,
    trailing_active: bool,
    entry_time: i64,
}

pub struct MeanRevVolBreakout {
    params: MeanRevVolBreakoutParams,
    bars_5m: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    active_pos: Option<ActivePosition>,
    vix_ok: bool,
    daily_pnl: f64,
    current_date: Option<NaiveDate>,
    last_exit_time: Option<i64>,
}

impl MeanRevVolBreakout {
    pub fn new(params: MeanRevVolBreakoutParams) -> Self {
        Self {
            params,
            bars_5m: Vec::new(),
            bucket: None,
            bucket_start: None,
            active_pos: None,
            vix_ok: true,
            daily_pnl: 0.0,
            current_date: None,
            last_exit_time: None,
        }
    }

    pub fn start_session(&mut self, date: NaiveDate, vix_closes: &[f64]) {
        if self.current_date != Some(date) {
            self.daily_pnl = 0.0;
            self.current_date = Some(date);
        }
        self.bucket = None;
        self.bucket_start = None;
        self.active_pos = None;
        self.last_exit_time = None;
        self.vix_ok = check_vix_ok(vix_closes, self.params.vix_hard_cap, self.params.vix_ratio_cap, self.params.vix_lookback);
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

        let completed = self.aggregate_5m(bar, minute);

        if let Some(pos) = position {
            if let Some(mut trade) = self.active_pos.take() {
                self.update_trailing(&mut trade, &pos);
                let exit_reason = self.check_exits(&trade, &pos, minute);
                if let Some(reason) = exit_reason {
                    self.active_pos = None;
                    self.last_exit_time = Some(minute as i64);
                    return TradetronAction::Exit(reason);
                }
                self.active_pos = Some(trade);
            }
            if minute >= self.params.entry_end_minute + 30 {
                self.active_pos = None;
                return TradetronAction::Exit("eod");
            }
            return TradetronAction::Hold;
        }

        self.active_pos = None;
        if !completed || !self.vix_ok || minute < self.params.entry_start_minute || minute > self.params.entry_end_minute {
            return TradetronAction::Hold;
        }
        if let Some(last_exit) = self.last_exit_time {
            if (minute as i64 - last_exit) < 10 { return TradetronAction::Hold; }
        }

        let min_bars = self.params.bb_period.max(self.params.kc_period).max(self.params.rsi_period + 1).max(self.params.vol_sma_period);
        if self.bars_5m.len() < min_bars {
            return TradetronAction::Hold;
        }

        let closes: Vec<f64> = self.bars_5m.iter().map(|b| b.close).collect();
        let highs: Vec<f64> = self.bars_5m.iter().map(|b| b.high).collect();
        let lows: Vec<f64> = self.bars_5m.iter().map(|b| b.low).collect();
        let volumes: Vec<u64> = self.bars_5m.iter().map(|b| b.volume).collect();

        let cur = self.bars_5m.last().unwrap();

        let Some((bb_upper, bb_lower)) = bollinger(&closes, self.params.bb_period, self.params.bb_dev) else { return TradetronAction::Hold; };
        let bb_width = bb_upper - bb_lower;
        let Some((kc_upper, kc_lower)) = keltner(&highs, &lows, &closes, self.params.kc_period, self.params.kc_mult) else { return TradetronAction::Hold; };
        let kc_width = kc_upper - kc_lower;

        let squeeze = bb_width < kc_width * self.params.squeeze_threshold;
        if !squeeze { return TradetronAction::Hold; }

        let Some(rsi_val) = rsi(&closes, self.params.rsi_period) else { return TradetronAction::Hold; };
        let Some(vol_sma) = volume_sma(&volumes, self.params.vol_sma_period) else { return TradetronAction::Hold; };
        let vol_ok = cur.volume as f64 > vol_sma * self.params.vol_mult;

        if cur.close > bb_upper && rsi_val < self.params.rsi_long && vol_ok {
            self.active_pos = Some(ActivePosition {
                side: SignalSide::Long,
                entry_premium: 0.0,
                sl_premium: 0.0,
                tp_premium: 0.0,
                peak_premium: 0.0,
                trailing_active: false,
                entry_time: minute as i64,
            });
            return TradetronAction::EnterLong;
        }

        if cur.close < bb_lower && rsi_val > self.params.rsi_short && vol_ok {
            self.active_pos = Some(ActivePosition {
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
            self.bucket = Some(FiveMinuteBar { high: bar.candle.high, low: bar.candle.low, close: bar.candle.close, volume: bar.candle.volume });
            self.bucket_start = Some(start);
        } else if let Some(cur) = self.bucket.as_mut() {
            cur.high = cur.high.max(bar.candle.high);
            cur.low = cur.low.min(bar.candle.low);
            cur.close = bar.candle.close;
            cur.volume = cur.volume.saturating_add(bar.candle.volume);
        }
        completed
    }

    fn update_trailing(&mut self, trade: &mut ActivePosition, pos: &TradetronPositionView) {
        if pos.mark_price.is_finite() && pos.mark_price > 0.0 {
            if trade.entry_premium == 0.0 {
                trade.entry_premium = pos.mark_price;
                trade.sl_premium = pos.mark_price * self.params.option_sl_mult;
                trade.tp_premium = pos.mark_price * self.params.option_tp_mult;
                trade.peak_premium = pos.mark_price;
            } else {
                trade.peak_premium = trade.peak_premium.max(pos.mark_price);
                let risk = (trade.entry_premium - trade.sl_premium).abs();
                let gain_r = (trade.peak_premium - trade.entry_premium).abs() / risk;
                if gain_r >= self.params.trailing_trigger_r && !trade.trailing_active {
                    trade.trailing_active = true;
                }
                if trade.trailing_active {
                    let trail_step = trade.entry_premium * self.params.trailing_step_pct;
                    match trade.side {
                        SignalSide::Long => {
                            let new_sl = trade.peak_premium - trail_step;
                            if new_sl > trade.sl_premium { trade.sl_premium = new_sl; }
                        }
                        SignalSide::Short => {
                            let new_sl = trade.peak_premium + trail_step;
                            if new_sl < trade.sl_premium { trade.sl_premium = new_sl; }
                        }
                    }
                }
            }
        }
    }

    fn check_exits(&self, trade: &ActivePosition, pos: &TradetronPositionView, minute: u32) -> Option<&'static str> {
        let mark = pos.mark_price;
        if !mark.is_finite() || mark <= 0.0 || trade.entry_premium == 0.0 { return None; }
        match trade.side {
            SignalSide::Long => { if mark <= trade.sl_premium { return Some("sl"); } if mark >= trade.tp_premium { return Some("tp"); } }
            SignalSide::Short => { if mark >= trade.sl_premium { return Some("sl"); } if mark <= trade.tp_premium { return Some("tp"); } }
        }
        if (minute as i64 - trade.entry_time) >= self.params.max_hold_minutes { return Some("time"); }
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
    #[test] fn basic() { let s = MeanRevVolBreakout::new(MeanRevVolBreakoutParams::default()); assert_eq!(s.params.bb_period, 20); }
}