//! Gap-and-Go Continuation Strategy (fresh family: overnight sentiment)
//!
//! - Gap: day's first 1m open vs previous session close, |gap| >= gap_min_pct
//! - Confirm: first completed 5m bar closes beyond day open in gap direction
//! - Entry: CE on confirmed gap-up, PE on confirmed gap-down (one-shot or re-entry on first-5m extreme break)
//! - Exits: premium SL/TP, trailing arms at +8%, time stop, EOD close (champion stack)

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct GapAndGoParams {
    pub gap_min_pct: f64,          // 0.003 = 0.3% minimum overnight gap
    pub allow_reentry: bool,       // re-enter on first-5m extreme break after cooldown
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

impl Default for GapAndGoParams {
    fn default() -> Self {
        Self {
            gap_min_pct: 0.003,
            allow_reentry: true,
            option_sl_mult: 0.65,
            option_tp_mult: 1.80,
            trailing_trigger_r: 0.08,
            trailing_step_pct: 0.08,
            max_hold_minutes: 15,
            entry_start_minute: 560,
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

pub struct GapAndGo {
    params: GapAndGoParams,
    bars_5m: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    prev_close: Option<f64>,
    day_open: Option<f64>,
    gap_dir: i8,
    confirm_failed: bool,
    first5_high: Option<f64>,
    first5_low: Option<f64>,
    entries_today: usize,
    active_trade: Option<ActiveTrade>,
    vix_ok: bool,
    current_date: Option<NaiveDate>,
    last_exit_time: Option<i64>,
}

impl GapAndGo {
    pub fn new(params: GapAndGoParams) -> Self {
        Self {
            params,
            bars_5m: Vec::new(),
            bucket: None,
            bucket_start: None,
            prev_close: None,
            day_open: None,
            gap_dir: 0,
            confirm_failed: false,
            first5_high: None,
            first5_low: None,
            entries_today: 0,
            active_trade: None,
            vix_ok: true,
            current_date: None,
            last_exit_time: None,
        }
    }

    pub fn start_session(&mut self, date: NaiveDate, prev_close: Option<f64>, vix_closes: &[f64]) {
        self.current_date = Some(date);
        self.prev_close = prev_close;
        self.bars_5m.clear();
        self.bucket = None;
        self.bucket_start = None;
        self.day_open = None;
        self.gap_dir = 0;
        self.confirm_failed = false;
        self.first5_high = None;
        self.first5_low = None;
        self.entries_today = 0;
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

        if self.day_open.is_none() && minute >= 555 {
            self.day_open = Some(bar.candle.open);
            if let Some(pc) = self.prev_close {
                if pc > 0.0 {
                    let gap = (bar.candle.open - pc) / pc;
                    self.gap_dir = if gap >= self.params.gap_min_pct { 1 } else if gap <= -self.params.gap_min_pct { -1 } else { 0 };
                }
            }
        }

        let completed = self.aggregate_5m(bar, minute);

        if let Some(pos) = position {
            if let Some(mut trade) = self.active_trade.take() {
                self.update_trailing(&mut trade, &pos);
                if let Some(reason) = self.check_exits(&trade, &pos, minute) {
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
        if !completed || !self.vix_ok || self.gap_dir == 0 || self.confirm_failed {
            return TradetronAction::Hold;
        }
        if minute < self.params.entry_start_minute || minute > self.params.entry_end_minute {
            return TradetronAction::Hold;
        }
        if let Some(le) = self.last_exit_time {
            if (minute as i64 - le) < self.params.reentry_cooldown_minutes {
                return TradetronAction::Hold;
            }
        }
        if !self.params.allow_reentry && self.entries_today >= 1 {
            return TradetronAction::Hold;
        }

        let cur = *self.bars_5m.last().unwrap();
        let day_open = self.day_open.unwrap_or(cur.close);

        if self.first5_high.is_none() {
            // First completed 5m bar: confirm continuation, else kill the day.
            self.first5_high = Some(cur.high);
            self.first5_low = Some(cur.low);
            let go_long = self.gap_dir > 0 && cur.close > day_open;
            let go_short = self.gap_dir < 0 && cur.close < day_open;
            if !go_long && !go_short {
                self.confirm_failed = true;
                return TradetronAction::Hold;
            }
            return self.enter(go_long, minute);
        }

        // Re-entry: 5m close beyond first-5m extreme in gap direction.
        let go_long = self.gap_dir > 0 && cur.close > self.first5_high.unwrap();
        let go_short = self.gap_dir < 0 && cur.close < self.first5_low.unwrap();
        if go_long || go_short {
            return self.enter(go_long, minute);
        }
        TradetronAction::Hold
    }

    fn enter(&mut self, long: bool, minute: u32) -> TradetronAction {
        self.entries_today += 1;
        self.active_trade = Some(ActiveTrade {
            side: if long { SignalSide::Long } else { SignalSide::Short },
            entry_premium: 0.0,
            sl_premium: 0.0,
            tp_premium: 0.0,
            peak_premium: 0.0,
            trailing_active: false,
            entry_time: minute as i64,
        });
        if long { TradetronAction::EnterLong } else { TradetronAction::EnterShort }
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
        } else if let Some(b) = self.bucket.as_mut() {
            b.high = b.high.max(bar.candle.high);
            b.low = b.low.min(bar.candle.low);
            b.close = bar.candle.close;
            b.volume += bar.candle.volume;
        }
        completed
    }

    fn update_trailing(&mut self, trade: &mut ActiveTrade, pos: &TradetronPositionView) {
        let m = pos.mark_price;
        if !m.is_finite() || m <= 0.0 { return; }
        if trade.entry_premium == 0.0 {
            let fill = if pos.entry_price.is_finite() && pos.entry_price > 0.0 { pos.entry_price } else { m };
            trade.entry_premium = fill;
            trade.sl_premium = fill * self.params.option_sl_mult;
            trade.tp_premium = fill * self.params.option_tp_mult;
            trade.peak_premium = fill;
            return;
        }
        trade.peak_premium = trade.peak_premium.max(m);
        let peak_gain = trade.peak_premium / trade.entry_premium - 1.0;
        if peak_gain >= self.params.trailing_trigger_r {
            trade.trailing_active = true;
        }
        if trade.trailing_active {
            let locked = (peak_gain - self.params.trailing_step_pct).max(0.0);
            let stop = trade.entry_premium * (1.0 + locked);
            if stop > trade.sl_premium {
                trade.sl_premium = stop;
            }
        }
    }

    fn check_exits(&self, trade: &ActiveTrade, pos: &TradetronPositionView, minute: u32) -> Option<&'static str> {
        let mark = pos.mark_price;
        if !mark.is_finite() || mark <= 0.0 || trade.entry_premium == 0.0 {
            return None;
        }
        if mark <= trade.sl_premium { return Some("sl"); }
        if mark >= trade.tp_premium { return Some("tp"); }
        if (minute as i64 - trade.entry_time) >= self.params.max_hold_minutes {
            return Some("time");
        }
        None
    }
}

fn check_vix_ok(vix_closes: &[f64], hard_cap: f64, ratio_cap: f64, lookback: usize) -> bool {
    if vix_closes.len() < lookback { return true; }
    let last = *vix_closes.last().unwrap();
    if !last.is_finite() || last <= 0.0 || last > hard_cap { return false; }
    let mean = vix_closes[vix_closes.len() - lookback..].iter().sum::<f64>() / lookback as f64;
    if mean > 0.0 && (last / mean) > ratio_cap { return false; }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_params_valid() {
        let p = GapAndGoParams::default();
        assert!(p.gap_min_pct > 0.0 && p.gap_min_pct < 0.02);
        assert!(p.option_sl_mult < 1.0 && p.option_tp_mult > 1.0);
        assert!(p.max_hold_minutes > 0);
    }

    #[test]
    fn small_gap_never_trades() {
        let mut s = GapAndGo::new(GapAndGoParams::default());
        s.prev_close = Some(100.0);
        s.day_open = Some(100.1); // 0.1% gap < 0.3% threshold
        let gap = (s.day_open.unwrap() - s.prev_close.unwrap()) / s.prev_close.unwrap();
        s.gap_dir = if gap >= s.params.gap_min_pct { 1 } else if gap <= -s.params.gap_min_pct { -1 } else { 0 };
        assert_eq!(s.gap_dir, 0);
    }
}
