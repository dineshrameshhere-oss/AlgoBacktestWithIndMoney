//! Opening Range Breakout + VWAP + Volume Strategy (Combo 1)
//!
//! - OR: high/low of the first 15 minutes (9:15-9:30) on 1m bars
//! - Entry: 5m close beyond OR level + volume > vol_mult x 20-bar avg + price on correct VWAP side
//! - Long CE on OR-high break, PE on OR-low break
//! - Exits: premium SL/TP, trailing after 1R, time stop, EOD close

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    indicators::{volume_sma, vwap},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct OrbVwapVolumeParams {
    pub or_end_minute: u32,       // OR completes at 555 + 15 = 570
    pub vol_mult: f64,            // volume must exceed vol_mult x avg
    pub vol_lookback: usize,      // 5m bars for volume average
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

impl Default for OrbVwapVolumeParams {
    fn default() -> Self {
        Self {
            or_end_minute: 570,
            vol_mult: 1.2,
            vol_lookback: 12,
            option_sl_mult: 0.65,
            option_tp_mult: 1.80,
            trailing_trigger_r: 0.08,
            trailing_step_pct: 0.08,
            max_hold_minutes: 15,
            entry_start_minute: 570,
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

pub struct OrbVwapVolume {
    params: OrbVwapVolumeParams,
    bars_5m: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    or_high: Option<f64>,
    or_low: Option<f64>,
    active_trade: Option<ActiveTrade>,
    vix_ok: bool,
    current_date: Option<NaiveDate>,
    last_exit_time: Option<i64>,
}

impl OrbVwapVolume {
    pub fn new(params: OrbVwapVolumeParams) -> Self {
        Self {
            params,
            bars_5m: Vec::new(),
            bucket: None,
            bucket_start: None,
            or_high: None,
            or_low: None,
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
        self.or_high = None;
        self.or_low = None;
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

        // Track opening range from the first 15 minutes of 1m bars
        if minute < self.params.or_end_minute {
            if minute >= 555 {
                self.or_high = Some(self.or_high.map_or(bar.candle.high, |h| h.max(bar.candle.high)));
                self.or_low = Some(self.or_low.map_or(bar.candle.low, |l| l.min(bar.candle.low)));
            }
        }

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

        let (or_high, or_low) = match (self.or_high, self.or_low) {
            (Some(h), Some(l)) => (h, l),
            _ => return TradetronAction::Hold,
        };
        if self.bars_5m.len() < 3 {
            return TradetronAction::Hold;
        }

        let cur = self.bars_5m.last().unwrap();
        let session_vwap = vwap(&self.bars_5m).unwrap_or(cur.close);
        let prior = &self.bars_5m[..self.bars_5m.len() - 1];
        let vol_period = self.params.vol_lookback.min(prior.len()).max(1);
        let volumes: Vec<u64> = prior.iter().map(|b| b.volume).collect();
        let avg_vol = volume_sma(&volumes, vol_period).unwrap_or(0.0);
        let vol_ok = avg_vol > 0.0 && (cur.volume as f64) > self.params.vol_mult * avg_vol;
        if !vol_ok {
            return TradetronAction::Hold;
        }

        // Breakout of OR with VWAP confirmation
        if cur.close > or_high && cur.close > session_vwap {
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
        if cur.close < or_low && cur.close < session_vwap {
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
    fn opening_range_tracks_first_15_minutes() {
        let mut strat = OrbVwapVolume::new(OrbVwapVolumeParams::default());
        let date = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        strat.start_session(date, &[]);
        for m in 555..570 {
            let bar = make_bar(date, m, 100.0, 110.0, 95.0, 105.0);
            strat.on_bar(&bar, None);
        }
        assert_eq!(strat.or_high, Some(110.0));
        assert_eq!(strat.or_low, Some(95.0));
    }
}
