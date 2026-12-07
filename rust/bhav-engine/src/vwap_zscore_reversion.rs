//! VWAP Z-Score Reversion Strategy (Combo 3)
//!
//! - z = (close - VWAP) / rolling_std(close - VWAP) over lookback completed 5m bars
//! - Long CE when z < -z_entry && RSI < rsi_oversold (stretched below VWAP)
//! - PE when z > +z_entry && RSI > rsi_overbought (stretched above VWAP)
//! - Exits: premium SL 0.85x, TP 1.25x (faster), trail, short time stop, EOD close

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    indicators::{rsi, vwap},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct VwapZscoreReversionParams {
    pub z_lookback: usize,      // completed 5m bars for rolling std of deviations
    pub z_entry: f64,
    pub rsi_period: usize,
    pub rsi_oversold: f64,
    pub rsi_overbought: f64,
    pub option_sl_mult: f64,
    pub option_tp_mult: f64,
    pub trailing_trigger_r: f64,
    pub trailing_step_pct: f64,
    pub max_hold_minutes: i64,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub vix_hard_cap: f64,
    pub vix_ratio_cap: f64,
    pub vix_lookback_days: usize,
    pub reentry_cooldown_minutes: i64,
}

impl Default for VwapZscoreReversionParams {
    fn default() -> Self {
        Self {
            z_lookback: 20,
            z_entry: 2.0,
            rsi_period: 14,
            rsi_oversold: 35.0,
            rsi_overbought: 65.0,
            option_sl_mult: 0.65,
            option_tp_mult: 1.80,
            trailing_trigger_r: 0.08,
            trailing_step_pct: 0.08,
            max_hold_minutes: 15,
            entry_start_minute: 555,
            entry_end_minute: 885,
            vix_hard_cap: 100.0,
            vix_ratio_cap: 1.05,
            vix_lookback_days: 15,
            reentry_cooldown_minutes: 10,
        }
    }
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

pub struct VwapZscoreReversion {
    params: VwapZscoreReversionParams,
    bars_5m: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    active_trade: Option<ActiveTrade>,
    vix_ok: bool,
    current_date: Option<NaiveDate>,
    last_exit_time: Option<i64>,
}

impl VwapZscoreReversion {
    pub fn new(params: VwapZscoreReversionParams) -> Self {
        Self {
            params,
            bars_5m: Vec::new(),
            bucket: None,
            bucket_start: None,
            active_trade: None,
            vix_ok: true,
            current_date: None,
            last_exit_time: None,
        }
    }

    pub fn start_session(&mut self, date: NaiveDate, vix_closes: &[f64]) {
        if self.current_date != Some(date) {
            self.current_date = Some(date);
        }
        self.bars_5m.clear();
        self.bucket = None;
        self.bucket_start = None;
        self.active_trade = None;
        self.last_exit_time = None;
        self.vix_ok = check_vix_ok(vix_closes, self.params.vix_hard_cap, self.params.vix_ratio_cap, self.params.vix_lookback_days);
    }

    pub fn on_bar(
        &mut self,
        bar: &StrategyBar,
        position: Option<TradetronPositionView>,
    ) -> TradetronAction {
        let local = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute = local.time().num_seconds_from_midnight() / 60;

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

        if self.bars_5m.len() < self.params.z_lookback + 1 {
            return TradetronAction::Hold;
        }

        let cur = *self.bars_5m.last().unwrap();
        let session_vwap = vwap(&self.bars_5m).unwrap_or(cur.close);
        let deviation = cur.close - session_vwap;

        // Rolling std of close-vs-VWAP deviations: each bar's close minus the session VWAP up to that bar
        let window_start = self.bars_5m.len() - self.params.z_lookback - 1;
        let mut deviations = Vec::with_capacity(self.params.z_lookback);
        for end in window_start..self.bars_5m.len() - 1 {
            let prefix = &self.bars_5m[..=end];
            let v = vwap(prefix).unwrap_or(session_vwap);
            deviations.push(prefix.last().unwrap().close - v);
        }
        let std = rolling_std(&deviations);
        if !std.is_finite() || std <= 1e-9 {
            return TradetronAction::Hold;
        }
        let z = deviation / std;

        let closes: Vec<f64> = self.bars_5m.iter().map(|b| b.close).collect();
        let rsi_val = rsi(&closes, self.params.rsi_period).unwrap_or(50.0);

        // Reversion long: price stretched below VWAP + oversold
        if z < -self.params.z_entry && rsi_val < self.params.rsi_oversold {
            self.active_trade = Some(ActiveTrade {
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
        // Reversion short: price stretched above VWAP + overbought
        if z > self.params.z_entry && rsi_val > self.params.rsi_overbought {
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
        completed
    }

    fn update_trailing(&mut self, trade: &mut ActiveTrade, pos: &TradetronPositionView) {
        let m = pos.mark_price;
        if !m.is_finite() || m <= 0.0 { return; }
        if trade.entry_premium == 0.0 {
            // Anchor levels to the actual fill price, like the original Tradetron logic.
            let fill = if pos.entry_price.is_finite() && pos.entry_price > 0.0 { pos.entry_price } else { m };
            trade.entry_premium = fill; trade.sl_premium = fill * self.params.option_sl_mult; trade.tp_premium = fill * self.params.option_tp_mult; trade.peak_premium = fill;
            return;
        }
        trade.peak_premium = trade.peak_premium.max(m);
        let peak_gain = trade.peak_premium / trade.entry_premium - 1.0;
        if peak_gain >= self.params.trailing_trigger_r { trade.trailing_active = true; }
        if trade.trailing_active {
            let locked = (peak_gain - self.params.trailing_step_pct).max(0.0);
            let stop = trade.entry_premium * (1.0 + locked);
            // Side-agnostic: CE and PE are both long-premium positions; stop only ratchets in favour.
            if stop > trade.sl_premium { trade.sl_premium = stop; }
        }
    }

    fn check_exits(&self, trade: &ActiveTrade, pos: &TradetronPositionView, minute: u32) -> Option<&'static str> {
        let mark = pos.mark_price;
        if !mark.is_finite() || mark <= 0.0 || trade.entry_premium == 0.0 {
            return None;
        }
        // Side-agnostic: both legs are long-premium; premium rise = profit.
        if mark <= trade.sl_premium { return Some("sl"); }
        if mark >= trade.tp_premium { return Some("tp"); }
        if (minute as i64 - trade.entry_time) >= self.params.max_hold_minutes {
            return Some("time");
        }
        None
    }
}

fn rolling_std(values: &[f64]) -> f64 {
    let n = values.len() as f64;
    if values.len() < 2 {
        return f64::NAN;
    }
    let mean = values.iter().sum::<f64>() / n;
    let var = values.iter().map(|v| (v - mean) * (v - mean)).sum::<f64>() / (n - 1.0);
    var.sqrt()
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

    #[test]
    fn rolling_std_matches_sample_formula() {
        let values = vec![2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0];
        let std = rolling_std(&values);
        assert!((std - 2.13809).abs() < 1e-4);
    }

    #[test]
    fn default_params_valid() {
        let params = VwapZscoreReversionParams::default();
        assert!(params.rsi_oversold < params.rsi_overbought);
        assert!(params.option_tp_mult > 1.35);
    }
}
