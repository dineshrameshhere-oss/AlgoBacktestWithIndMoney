//! Smart Risk Liquidity Sweep + IFVG (Inversed Fair Value Gap) strategy.
//!
//! Bidirectional intraday strategy:
//! 1. Detect a liquidity sweep of a key high/low (5m swing high/low, or 15m swing + PDH/PDL).
//! 2. Wait for displacement to close through an opposing 3-candle Fair Value Gap (IFVG).
//! 3. Enter on retracement into the IFVG (ATM CE for bullish, ATM PE for bearish).
//! 4. Exit on sweep-wick SL, 1:2 RR underlying target, or -20% option premium backstop.

use chrono::Timelike;
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IfvgTimeframeMode {
    /// 5m swing high/low sweeps + 5m FVG/IFVG.
    Swing5m,
    /// HTF (15m swing high/low + prior-day high/low) sweeps + 1m FVG/IFVG.
    Htf1m,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct IfvgSweepParams {
    pub mode: IfvgTimeframeMode,
    pub swing_lookback: usize,
    pub sweep_window: usize,
    pub retest_window: usize,
    pub fvg_ttl_bars: usize,
    pub max_active_fvgs: usize,
    pub target_rr: f64,
    pub min_risk_pts: f64,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub premium_stop: f64,
}

impl IfvgSweepParams {
    pub fn swing_5m() -> Self {
        Self {
            mode: IfvgTimeframeMode::Swing5m,
            swing_lookback: 15,
            sweep_window: 6,
            retest_window: 6,
            fvg_ttl_bars: 50,
            max_active_fvgs: 20,
            target_rr: 2.0,
            min_risk_pts: 10.0,
            entry_start_minute: 555, // 09:15 IST
            entry_end_minute: 870,   // 14:30 IST
            premium_stop: 0.80,
        }
    }

    pub fn htf_1m() -> Self {
        Self {
            mode: IfvgTimeframeMode::Htf1m,
            swing_lookback: 15,
            sweep_window: 15,
            retest_window: 15,
            fvg_ttl_bars: 60,
            max_active_fvgs: 30,
            target_rr: 2.0,
            min_risk_pts: 10.0,
            entry_start_minute: 555, // 09:15 IST
            entry_end_minute: 870,   // 14:30 IST
            premium_stop: 0.80,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FvgKind {
    Bullish,
    Bearish,
}

#[derive(Clone, Copy, Debug)]
struct Fvg {
    kind: FvgKind,
    low: f64,
    high: f64,
    created_idx: usize,
}

#[derive(Clone, Copy, Debug)]
struct ActiveSweep {
    extreme: f64,
    expires_idx: usize,
}

#[derive(Clone, Copy, Debug)]
struct ActiveIfvg {
    low: f64,
    high: f64,
    stop_level: f64,
    expires_idx: usize,
}

struct BarAggregator {
    period_minutes: u32,
    bars: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
}

impl BarAggregator {
    fn new(period_minutes: u32) -> Self {
        Self {
            period_minutes,
            bars: Vec::new(),
            bucket: None,
            bucket_start: None,
        }
    }

    fn reset_open_bucket(&mut self) {
        self.bucket = None;
        self.bucket_start = None;
    }

    fn push_1m(&mut self, bar: &StrategyBar, minute: u32) -> Option<FiveMinuteBar> {
        let start = (minute / self.period_minutes) * self.period_minutes;
        let mut completed = None;
        if self.bucket_start != Some(start) {
            if let Some(prev) = self.bucket.take() {
                self.bars.push(prev);
                completed = Some(prev);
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

    fn prior_swing_high_low(&self, lookback: usize) -> Option<(f64, f64)> {
        if self.bars.len() <= lookback {
            return None;
        }
        let end = self.bars.len() - 1;
        let start = end - lookback;
        let mut hi = f64::NEG_INFINITY;
        let mut lo = f64::INFINITY;
        for b in &self.bars[start..end] {
            hi = hi.max(b.high);
            lo = lo.min(b.low);
        }
        Some((hi, lo))
    }
}

pub struct IfvgSweep {
    params: IfvgSweepParams,
    agg_5m: BarAggregator,
    agg_15m: BarAggregator,
    bars_1m: Vec<FiveMinuteBar>,
    bar_idx: usize,
    fvgs: Vec<Fvg>,
    active_bull_sweep: Option<ActiveSweep>,
    active_bear_sweep: Option<ActiveSweep>,
    active_bull_ifvg: Option<ActiveIfvg>,
    active_bear_ifvg: Option<ActiveIfvg>,
    trade_stop: Option<f64>,
    trade_target: Option<f64>,
    pdh: Option<f64>,
    pdl: Option<f64>,
    day_high: Option<f64>,
    day_low: Option<f64>,
}

impl IfvgSweep {
    pub fn new(params: IfvgSweepParams) -> Self {
        Self {
            params,
            agg_5m: BarAggregator::new(5),
            agg_15m: BarAggregator::new(15),
            bars_1m: Vec::new(),
            bar_idx: 0,
            fvgs: Vec::new(),
            active_bull_sweep: None,
            active_bear_sweep: None,
            active_bull_ifvg: None,
            active_bear_ifvg: None,
            trade_stop: None,
            trade_target: None,
            pdh: None,
            pdl: None,
            day_high: None,
            day_low: None,
        }
    }

    pub fn start_session(&mut self) {
        if let (Some(h), Some(l)) = (self.day_high.take(), self.day_low.take()) {
            self.pdh = Some(h);
            self.pdl = Some(l);
        }
        self.agg_5m.reset_open_bucket();
        self.agg_15m.reset_open_bucket();
        self.fvgs.clear();
        self.active_bull_sweep = None;
        self.active_bear_sweep = None;
        self.active_bull_ifvg = None;
        self.active_bear_ifvg = None;
        self.trade_stop = None;
        self.trade_target = None;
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

        let completed_entry_bar = match self.params.mode {
            IfvgTimeframeMode::Swing5m => self.agg_5m.push_1m(bar, minute),
            IfvgTimeframeMode::Htf1m => {
                let _ = self.agg_15m.push_1m(bar, minute);
                let b = FiveMinuteBar {
                    high: bar.candle.high,
                    low: bar.candle.low,
                    close: bar.candle.close,
                    volume: bar.candle.volume,
                };
                self.bars_1m.push(b);
                if self.bars_1m.len() > 256 {
                    self.bars_1m.drain(0..128);
                }
                Some(b)
            }
        };

        if let Some(pos) = position {
            if pos.entry_price > 0.0
                && pos.mark_price.is_finite()
                && pos.mark_price > 0.0
                && pos.mark_price <= pos.entry_price * self.params.premium_stop
            {
                self.clear_trade_levels();
                return TradetronAction::Exit("ifvg_premium_stop");
            }
            if let (Some(sl), Some(tp)) = (self.trade_stop, self.trade_target) {
                match pos.side {
                    SignalSide::Long => {
                        if bar.candle.close < sl {
                            self.clear_trade_levels();
                            return TradetronAction::Exit("ifvg_stop");
                        }
                        if bar.candle.close >= tp {
                            self.clear_trade_levels();
                            return TradetronAction::Exit("ifvg_target");
                        }
                    }
                    SignalSide::Short => {
                        if bar.candle.close > sl {
                            self.clear_trade_levels();
                            return TradetronAction::Exit("ifvg_stop");
                        }
                        if bar.candle.close <= tp {
                            self.clear_trade_levels();
                            return TradetronAction::Exit("ifvg_target");
                        }
                    }
                }
            }
            return TradetronAction::Hold;
        }

        let Some(entry_bar) = completed_entry_bar else {
            return TradetronAction::Hold;
        };

        self.bar_idx += 1;
        let idx = self.bar_idx;
        let ttl = self.params.fvg_ttl_bars;
        self.fvgs.retain(|f| idx.saturating_sub(f.created_idx) <= ttl);

        // 1. Check retracement into an already-formed IFVG first (before overwriting with new FVGs).
        if minute >= self.params.entry_start_minute && minute <= self.params.entry_end_minute {
            if let Some(ifvg) = self.active_bull_ifvg.filter(|g| idx <= g.expires_idx)
                && entry_bar.low <= ifvg.high
                && entry_bar.close >= ifvg.low
            {
                let risk = (entry_bar.close - ifvg.stop_level)
                    .abs()
                    .max(self.params.min_risk_pts);
                self.trade_stop = Some(ifvg.stop_level);
                self.trade_target = Some(entry_bar.close + self.params.target_rr * risk);
                self.active_bull_ifvg = None;
                return TradetronAction::EnterLong;
            }
            if let Some(ifvg) = self.active_bear_ifvg.filter(|g| idx <= g.expires_idx)
                && entry_bar.high >= ifvg.low
                && entry_bar.close <= ifvg.high
            {
                let risk = (ifvg.stop_level - entry_bar.close)
                    .abs()
                    .max(self.params.min_risk_pts);
                self.trade_stop = Some(ifvg.stop_level);
                self.trade_target = Some(entry_bar.close - self.params.target_rr * risk);
                self.active_bear_ifvg = None;
                return TradetronAction::EnterShort;
            }
        }

        // 2. Check IFVG inversion of existing FVGs when a sweep is active.
        if let Some(sweep) = self.active_bull_sweep.filter(|s| idx <= s.expires_idx)
            && let Some((pos, _)) = self
                .fvgs
                .iter()
                .enumerate()
                .filter(|(_, f)| f.kind == FvgKind::Bearish && entry_bar.close > f.high)
                .max_by(|(_, a), (_, b)| a.high.total_cmp(&b.high))
        {
            let fvg = self.fvgs.remove(pos);
            self.active_bull_ifvg = Some(ActiveIfvg {
                low: fvg.low,
                high: fvg.high,
                stop_level: sweep.extreme,
                expires_idx: idx + self.params.retest_window,
            });
            self.active_bull_sweep = None;
        }
        if let Some(sweep) = self.active_bear_sweep.filter(|s| idx <= s.expires_idx)
            && let Some((pos, _)) = self
                .fvgs
                .iter()
                .enumerate()
                .filter(|(_, f)| f.kind == FvgKind::Bullish && entry_bar.close < f.low)
                .min_by(|(_, a), (_, b)| a.low.total_cmp(&b.low))
        {
            let fvg = self.fvgs.remove(pos);
            self.active_bear_ifvg = Some(ActiveIfvg {
                low: fvg.low,
                high: fvg.high,
                stop_level: sweep.extreme,
                expires_idx: idx + self.params.retest_window,
            });
            self.active_bear_sweep = None;
        }

        // 3. Detect new liquidity sweeps.
        let (bull_sweep, bear_sweep) = self.detect_sweeps(&entry_bar);
        if bull_sweep {
            self.active_bull_sweep = Some(ActiveSweep {
                extreme: entry_bar.low,
                expires_idx: idx + self.params.sweep_window,
            });
        }
        if bear_sweep {
            self.active_bear_sweep = Some(ActiveSweep {
                extreme: entry_bar.high,
                expires_idx: idx + self.params.sweep_window,
            });
        }

        // 4. Record any new 3-candle FVG formed on the entry timeframe.
        let bars = match self.params.mode {
            IfvgTimeframeMode::Swing5m => &self.agg_5m.bars,
            IfvgTimeframeMode::Htf1m => &self.bars_1m,
        };
        if bars.len() >= 3 {
            let b0 = bars[bars.len() - 3];
            let b2 = bars[bars.len() - 1];
            if b2.low > b0.high {
                self.push_fvg(Fvg {
                    kind: FvgKind::Bullish,
                    low: b0.high,
                    high: b2.low,
                    created_idx: idx,
                });
            } else if b2.high < b0.low {
                self.push_fvg(Fvg {
                    kind: FvgKind::Bearish,
                    low: b2.high,
                    high: b0.low,
                    created_idx: idx,
                });
            }
        }

        TradetronAction::Hold
    }

    fn detect_sweeps(&self, entry_bar: &FiveMinuteBar) -> (bool, bool) {
        match self.params.mode {
            IfvgTimeframeMode::Swing5m => {
                let Some((hi, lo)) = self.agg_5m.prior_swing_high_low(self.params.swing_lookback) else {
                    return (false, false);
                };
                (
                    entry_bar.low < lo && entry_bar.close > lo,
                    entry_bar.high > hi && entry_bar.close < hi,
                )
            }
            IfvgTimeframeMode::Htf1m => {
                let htf = self.agg_15m.prior_swing_high_low(self.params.swing_lookback);
                let bull_pdl = self.pdl.is_some_and(|l| entry_bar.low < l && entry_bar.close > l);
                let bull_htf = htf.is_some_and(|(_, lo)| entry_bar.low < lo && entry_bar.close > lo);
                let bear_pdh = self.pdh.is_some_and(|h| entry_bar.high > h && entry_bar.close < h);
                let bear_htf = htf.is_some_and(|(hi, _)| entry_bar.high > hi && entry_bar.close < hi);
                (bull_pdl || bull_htf, bear_pdh || bear_htf)
            }
        }
    }

    fn push_fvg(&mut self, fvg: Fvg) {
        if self.fvgs.len() >= self.params.max_active_fvgs {
            self.fvgs.remove(0);
        }
        self.fvgs.push(fvg);
    }

    fn clear_trade_levels(&mut self) {
        self.trade_stop = None;
        self.trade_target = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bhav_data::market_data::Candle;
    use chrono::{DateTime, NaiveDate, TimeZone, Utc};

    fn make_bar(date: NaiveDate, hour: u32, min: u32, open: f64, high: f64, low: f64, close: f64) -> StrategyBar {
        let dt_ist = Kolkata
            .with_ymd_and_hms(date.year(), date.month(), date.day(), hour, min, 0)
            .unwrap();
        let ts_utc: DateTime<Utc> = dt_ist.with_timezone(&Utc);
        StrategyBar {
            trading_date: date,
            candle: Candle {
                timestamp_utc: ts_utc,
                open,
                high,
                low,
                close,
                volume: 1000,
            },
            instrument: "TEST".to_owned(),
        }
    }

    use chrono::Datelike;

    #[allow(clippy::too_many_arguments)]
    fn feed_5m_candle(
        strat: &mut IfvgSweep,
        date: NaiveDate,
        start_min_from_midnight: u32,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        position: Option<TradetronPositionView>,
    ) -> TradetronAction {
        let mut last = TradetronAction::Hold;
        for offset in 0..5 {
            let m = start_min_from_midnight + offset;
            let (o, h, l, c) = match offset {
                0 => (open, open.max(close), open.min(close), open),
                1 => (open, high, open.min(high), (open + high) * 0.5),
                2 => ((open + high) * 0.5, high.max(low), low, (low + close) * 0.5),
                _ => (close, close, close, close),
            };
            let bar = make_bar(date, m / 60, m % 60, o, h, l, c);
            let act = strat.on_bar(&bar, position);
            if act != TradetronAction::Hold {
                last = act;
            }
        }
        last
    }

    #[test]
    fn bullish_5m_sweep_ifvg_retrace_enters_long_and_exits_at_2r() {
        let mut strat = IfvgSweep::new(IfvgSweepParams::swing_5m());
        let date = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
        strat.start_session();

        let mut min = 9 * 60 + 15;
        // 14 baseline 5m bars with lows >= 24010, highs <= 24090
        for _ in 0..14 {
            assert_eq!(
                feed_5m_candle(&mut strat, date, min, 24050.0, 24090.0, 24010.0, 24050.0, None),
                TradetronAction::Hold
            );
            min += 5;
        }

        // Form a Bearish FVG: b0.low = 24060, b1 drops, b2.high = 24040 -> Bearish FVG [24040, 24060]
        feed_5m_candle(&mut strat, date, min, 24070.0, 24080.0, 24060.0, 24065.0, None);
        min += 5;
        feed_5m_candle(&mut strat, date, min, 24065.0, 24065.0, 24035.0, 24040.0, None);
        min += 5;
        feed_5m_candle(&mut strat, date, min, 24040.0, 24040.0, 24010.0, 24015.0, None);
        min += 5;

        // Bullish sweep: wicks below swing_low (24010) to 23980, closes above 24010 at 24020
        feed_5m_candle(&mut strat, date, min, 24015.0, 24025.0, 23980.0, 24020.0, None);
        min += 5;

        // Displacement bar: closes above Bearish FVG high (24060) at 24070 -> Bullish IFVG [24040, 24060]
        feed_5m_candle(&mut strat, date, min, 24020.0, 24075.0, 24020.0, 24070.0, None);
        min += 5;

        // Retrace into IFVG [24040, 24060]: low 24050 <= 24060, close 24055 >= 24040 -> EnterLong
        let act = feed_5m_candle(&mut strat, date, min, 24070.0, 24070.0, 24050.0, 24055.0, None);
        min += 5;
        // Trigger bar completes when the next 5m bucket opens; feed 1m bar to complete it if needed
        let act = if act == TradetronAction::Hold {
            strat.on_bar(&make_bar(date, min / 60, min % 60, 24055.0, 24060.0, 24055.0, 24058.0), None)
        } else {
            act
        };
        assert_eq!(act, TradetronAction::EnterLong);

        // Open position: risk = 24055 - 23980 = 75; 2R target = 24055 + 150 = 24205
        let pos = Some(TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 150.0,
            mark_price: 160.0,
            entry_time: Utc::now(),
        });
        let exit_act = feed_5m_candle(&mut strat, date, min + 5, 24060.0, 24220.0, 24060.0, 24215.0, pos);
        assert_eq!(exit_act, TradetronAction::Exit("ifvg_target"));
    }

    #[test]
    fn bearish_5m_sweep_ifvg_retrace_enters_short_and_stops_out() {
        let mut strat = IfvgSweep::new(IfvgSweepParams::swing_5m());
        let date = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
        strat.start_session();

        let mut min = 9 * 60 + 15;
        for _ in 0..14 {
            feed_5m_candle(&mut strat, date, min, 24050.0, 24090.0, 24010.0, 24050.0, None);
            min += 5;
        }

        // Form Bullish FVG: b0.high = 24040, b2.low = 24060 -> [24040, 24060]
        feed_5m_candle(&mut strat, date, min, 24030.0, 24040.0, 24020.0, 24035.0, None);
        min += 5;
        feed_5m_candle(&mut strat, date, min, 24035.0, 24065.0, 24035.0, 24060.0, None);
        min += 5;
        feed_5m_candle(&mut strat, date, min, 24060.0, 24085.0, 24060.0, 24080.0, None);
        min += 5;

        // Bearish sweep: wicks above 24090 to 24110, closes below 24090 at 24075
        feed_5m_candle(&mut strat, date, min, 24080.0, 24110.0, 24070.0, 24075.0, None);
        min += 5;

        // Displacement: closes below 24040 at 24030 -> Bearish IFVG [24040, 24060]
        feed_5m_candle(&mut strat, date, min, 24075.0, 24075.0, 24025.0, 24030.0, None);
        min += 5;

        // Retrace into [24040, 24060]: high 24050 >= 24040, close 24045 <= 24060 -> EnterShort
        let act = feed_5m_candle(&mut strat, date, min, 24030.0, 24050.0, 24030.0, 24045.0, None);
        min += 5;
        let act = if act == TradetronAction::Hold {
            strat.on_bar(&make_bar(date, min / 60, min % 60, 24045.0, 24045.0, 24040.0, 24042.0), None)
        } else {
            act
        };
        assert_eq!(act, TradetronAction::EnterShort);

        // Stop out above sweep_extreme (24110)
        let pos = Some(TradetronPositionView {
            side: SignalSide::Short,
            entry_price: 150.0,
            mark_price: 140.0,
            entry_time: Utc::now(),
        });
        let exit_act = feed_5m_candle(&mut strat, date, min + 5, 24045.0, 24120.0, 24045.0, 24115.0, pos);
        assert_eq!(exit_act, TradetronAction::Exit("ifvg_stop"));
    }

    #[test]
    fn htf_1m_mode_sweeps_pdl_and_enters_long() {
        let mut strat = IfvgSweep::new(IfvgSweepParams::htf_1m());
        let day1 = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
        let day2 = NaiveDate::from_ymd_opt(2025, 6, 3).unwrap();

        // Day 1 establishes PDL = 24000.0, PDH = 24200.0
        strat.start_session();
        strat.on_bar(&make_bar(day1, 9, 15, 24100.0, 24200.0, 24000.0, 24150.0), None);
        strat.on_bar(&make_bar(day1, 15, 29, 24150.0, 24160.0, 24050.0, 24100.0), None);

        // Day 2
        strat.start_session();
        // 1m Bearish FVG: [24020, 24030]
        strat.on_bar(&make_bar(day2, 9, 15, 24040.0, 24045.0, 24030.0, 24032.0), None);
        strat.on_bar(&make_bar(day2, 9, 16, 24032.0, 24032.0, 24015.0, 24018.0), None);
        strat.on_bar(&make_bar(day2, 9, 17, 24018.0, 24020.0, 24005.0, 24008.0), None);
        // Sweep PDL (24000): low 23990, close 24005
        strat.on_bar(&make_bar(day2, 9, 18, 24008.0, 24010.0, 23990.0, 24005.0), None);
        // Displacement closes above 24030 at 24035 -> Bullish IFVG [24020, 24030]
        strat.on_bar(&make_bar(day2, 9, 19, 24005.0, 24038.0, 24005.0, 24035.0), None);
        // Retrace into [24020, 24030] -> EnterLong
        let act = strat.on_bar(&make_bar(day2, 9, 20, 24035.0, 24035.0, 24022.0, 24025.0), None);
        assert_eq!(act, TradetronAction::EnterLong);
    }

    #[test]
    fn premium_backstop_exits_at_minus_20_pct() {
        let mut strat = IfvgSweep::new(IfvgSweepParams::swing_5m());
        let date = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
        strat.start_session();
        let pos = Some(TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 79.0,
            entry_time: Utc::now(),
        });
        let act = strat.on_bar(&make_bar(date, 10, 0, 24000.0, 24010.0, 23990.0, 24005.0), pos);
        assert_eq!(act, TradetronAction::Exit("ifvg_premium_stop"));
    }
}
