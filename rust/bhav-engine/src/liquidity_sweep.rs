//! Liquidity-sweep reversal, long-only, ported from
//! `Vraj4592/trading-strategy-research`'s `confirmed_sweep`.
//!
//! A bullish sweep wicks below the prior 15-bar low, closes back above it, and
//! closes above the 100-bar mean. A bearish sweep wicks above the prior 15-bar
//! high and closes back below it; in the source that only exits a long. Signals
//! run on 5-minute NIFTY futures bars and the app buys an ATM CE.

use chrono::Timelike;
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct LiquiditySweepParams {
    pub swing_lookback: usize,
    pub trend_lookback: usize,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub premium_stop: f64,
}

impl Default for LiquiditySweepParams {
    fn default() -> Self {
        Self {
            swing_lookback: 15,
            trend_lookback: 100,
            entry_start_minute: 555, // 09:15 IST
            entry_end_minute: 870,   // 14:30 IST
            premium_stop: 0.80,
        }
    }
}

pub struct LiquiditySweep {
    params: LiquiditySweepParams,
    bars: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
}

impl LiquiditySweep {
    pub fn new(params: LiquiditySweepParams) -> Self {
        Self {
            params,
            bars: Vec::new(),
            bucket: None,
            bucket_start: None,
        }
    }

    /// Drop the open bucket at the session boundary. The completed bar history
    /// survives so the 100-bar trend and 15-bar swing span sessions.
    pub fn start_session(&mut self) {
        self.bucket = None;
        self.bucket_start = None;
    }

    pub fn on_bar(
        &mut self,
        bar: &StrategyBar,
        position: Option<TradetronPositionView>,
    ) -> TradetronAction {
        let local = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute = local.time().num_seconds_from_midnight() / 60;
        let completed = self.aggregate(bar, minute);

        if let Some(position) = position {
            if position.entry_price > 0.0
                && position.mark_price.is_finite()
                && position.mark_price > 0.0
                && position.mark_price <= position.entry_price * self.params.premium_stop
            {
                return TradetronAction::Exit("sweep_premium_stop");
            }
            if completed && position.side == SignalSide::Long && self.bearish_sweep() {
                return TradetronAction::Exit("sweep_exit");
            }
            return TradetronAction::Hold;
        }

        if !completed
            || minute < self.params.entry_start_minute
            || minute > self.params.entry_end_minute
        {
            return TradetronAction::Hold;
        }
        if self.bullish_sweep() {
            return TradetronAction::EnterLong;
        }
        TradetronAction::Hold
    }

    /// Add a 1-minute bar to the current 5-minute bucket. Returns true when the
    /// previous bucket was completed and pushed.
    fn aggregate(&mut self, bar: &StrategyBar, minute: u32) -> bool {
        let bucket = minute / 5;
        match self.bucket_start {
            Some(start) if start == bucket => {
                if let Some(current) = self.bucket.as_mut() {
                    current.high = current.high.max(bar.candle.high);
                    current.low = current.low.min(bar.candle.low);
                    current.close = bar.candle.close;
                    current.volume += bar.candle.volume;
                }
                false
            }
            _ => {
                let completed = if let Some(previous) = self.bucket.take() {
                    self.bars.push(previous);
                    true
                } else {
                    false
                };
                self.bucket = Some(FiveMinuteBar {
                    high: bar.candle.high,
                    low: bar.candle.low,
                    close: bar.candle.close,
                    volume: bar.candle.volume,
                });
                self.bucket_start = Some(bucket);
                completed
            }
        }
    }

    /// Prior-15-bar low/high (current bar excluded) and the 100-bar close mean
    /// (current included), matching the source's shifted rolling windows.
    fn levels(&self) -> Option<(f64, f64, f64)> {
        let n = self.bars.len();
        let max_lookback = self.params.swing_lookback.max(self.params.trend_lookback);
        if self.params.swing_lookback == 0
            || self.params.trend_lookback == 0
            || n < max_lookback + 2
        {
            return None;
        }
        let trend = self.bars[n - self.params.trend_lookback..n]
            .iter()
            .map(|bar| bar.close)
            .sum::<f64>()
            / self.params.trend_lookback as f64;
        let start = n - 1 - self.params.swing_lookback;
        let swing_low = self.bars[start..n - 1]
            .iter()
            .map(|bar| bar.low)
            .fold(f64::INFINITY, f64::min);
        let swing_high = self.bars[start..n - 1]
            .iter()
            .map(|bar| bar.high)
            .fold(f64::NEG_INFINITY, f64::max);
        if !trend.is_finite() || !swing_low.is_finite() || !swing_high.is_finite() {
            return None;
        }
        Some((swing_low, swing_high, trend))
    }

    fn bullish_sweep(&self) -> bool {
        let Some((swing_low, _, trend)) = self.levels() else {
            return false;
        };
        let Some(current) = self.bars.last() else {
            return false;
        };
        current.low < swing_low && current.close > swing_low && current.close > trend
    }

    fn bearish_sweep(&self) -> bool {
        let Some((_, swing_high, _)) = self.levels() else {
            return false;
        };
        let Some(current) = self.bars.last() else {
            return false;
        };
        current.high > swing_high && current.close < swing_high
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bhav_data::market_data::Candle;
    use chrono::{NaiveDate, TimeZone, Utc};

    fn bar_at(minute: u32, high: f64, low: f64, close: f64, volume: u64) -> StrategyBar {
        let date = NaiveDate::from_ymd_opt(2026, 1, 6).unwrap();
        let local = date
            .and_hms_opt(minute / 60, minute % 60, 0)
            .expect("valid time");
        let timestamp = Kolkata
            .from_local_datetime(&local)
            .single()
            .unwrap()
            .with_timezone(&Utc);
        StrategyBar {
            instrument: "NFO_TESTFUT".into(),
            candle: Candle {
                timestamp_utc: timestamp,
                open: close,
                high,
                low,
                close,
                volume,
            },
            trading_date: date,
        }
    }

    fn five(high: f64, low: f64, close: f64, volume: u64) -> FiveMinuteBar {
        FiveMinuteBar {
            high,
            low,
            close,
            volume,
        }
    }

    fn flat_bars(count: usize, high: f64, low: f64, close: f64) -> Vec<FiveMinuteBar> {
        vec![five(high, low, close, 1000); count]
    }

    fn long_position(mark: f64) -> TradetronPositionView {
        TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: mark,
            entry_time: Utc.with_ymd_and_hms(2026, 1, 6, 4, 0, 0).unwrap(),
        }
    }

    fn with_history(bars: Vec<FiveMinuteBar>) -> LiquiditySweep {
        let mut signal = LiquiditySweep::new(LiquiditySweepParams::default());
        signal.bars = bars;
        signal
    }

    #[test]
    fn swing_levels_exclude_the_current_bar() {
        let mut bars = flat_bars(101, 101.0, 100.0, 100.5);
        bars.push(five(200.0, 50.0, 150.0, 1000));
        let signal = with_history(bars);
        let (swing_low, swing_high, _) = signal.levels().unwrap();
        assert_eq!(swing_low, 100.0);
        assert_eq!(swing_high, 101.0);
    }

    #[test]
    fn bullish_sweep_reclaims_the_swing_low_above_trend() {
        let mut bars = flat_bars(101, 101.0, 100.0, 100.5);
        bars.push(five(101.0, 99.0, 100.8, 1500));
        let signal = with_history(bars);
        assert!(signal.bullish_sweep());
    }

    #[test]
    fn bullish_sweep_below_trend_is_ignored() {
        let mut bars = flat_bars(101, 103.0, 100.0, 102.0);
        bars.push(five(103.0, 99.0, 101.5, 1500));
        let signal = with_history(bars);
        assert!(!signal.bullish_sweep());
    }

    #[test]
    fn bearish_sweep_wicks_above_the_swing_high_and_closes_back() {
        let mut bars = flat_bars(101, 100.0, 99.0, 99.5);
        bars.push(five(101.0, 99.0, 99.5, 1500));
        let signal = with_history(bars);
        assert!(signal.bearish_sweep());
    }

    #[test]
    fn flat_bearish_sweep_does_not_open_a_short() {
        let mut signal = with_history(flat_bars(101, 100.0, 99.0, 99.5));
        signal.bucket = Some(five(101.0, 99.0, 99.5, 1500));
        signal.bucket_start = Some(117);
        let action = signal.on_bar(&bar_at(590, 99.6, 99.4, 99.5, 500), None);
        assert_eq!(action, TradetronAction::Hold);
    }

    #[test]
    fn bullish_sweep_enters_long() {
        let mut signal = with_history(flat_bars(101, 101.0, 100.0, 100.5));
        signal.bucket = Some(five(101.0, 99.0, 100.8, 1500));
        signal.bucket_start = Some(117);
        let action = signal.on_bar(&bar_at(590, 100.9, 100.7, 100.85, 500), None);
        assert_eq!(action, TradetronAction::EnterLong);
    }

    #[test]
    fn bearish_sweep_exits_a_long_position() {
        let mut signal = with_history(flat_bars(101, 100.0, 99.0, 99.5));
        signal.bucket = Some(five(101.0, 99.0, 99.5, 1500));
        signal.bucket_start = Some(117);
        let action = signal.on_bar(&bar_at(590, 99.6, 99.4, 99.5, 500), Some(long_position(100.0)));
        assert_eq!(action, TradetronAction::Exit("sweep_exit"));
    }

    #[test]
    fn premium_backstop_fires_on_every_bar() {
        let mut signal = with_history(flat_bars(101, 101.0, 100.0, 100.5));
        let action = signal.on_bar(&bar_at(560, 100.6, 100.4, 100.5, 500), Some(long_position(79.0)));
        assert_eq!(action, TradetronAction::Exit("sweep_premium_stop"));
    }

    #[test]
    fn insufficient_history_holds() {
        let mut signal = with_history(flat_bars(50, 101.0, 100.0, 100.5));
        signal.bucket = Some(five(101.0, 99.0, 100.8, 1500));
        signal.bucket_start = Some(117);
        let action = signal.on_bar(&bar_at(590, 100.9, 100.7, 100.85, 500), None);
        assert_eq!(action, TradetronAction::Hold);
    }

    #[test]
    fn late_session_entries_are_blocked() {
        let mut signal = with_history(flat_bars(101, 101.0, 100.0, 100.5));
        signal.bucket = Some(five(101.0, 99.0, 100.8, 1500));
        signal.bucket_start = Some(177);
        let action = signal.on_bar(&bar_at(890, 100.9, 100.7, 100.85, 500), None);
        assert_eq!(action, TradetronAction::Hold);
    }
}
