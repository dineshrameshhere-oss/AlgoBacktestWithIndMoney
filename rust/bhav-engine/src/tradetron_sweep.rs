//! Tradetron-buildable Liquidity Sweep & FVG strategies with option-premium exits,
//! VIX regime gate, and daily rupee loss cap.

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    indicators::vwap,
    strategy::{FiveMinuteBar, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TradetronSweepMode {
    /// Approach 1: 5m 15-bar swing sweep + VWAP + 85/135 option exits.
    SweepOpt,
    /// Approach 2: Strict fixed-offset (-3,-2,-1) 5m FVG after sweep/PDH/PDL + 85/130 option exits.
    FixedFvgOpt,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct TradetronSweepParams {
    pub mode: TradetronSweepMode,
    pub swing_lookback: usize,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub time_exit_minute: u32,
    pub option_sl_mult: f64,
    pub option_tp_mult: f64,
    pub daily_loss_cap: f64,
    pub vix_r0: f64,
    pub vix_hard: f64,
}

impl TradetronSweepParams {
    pub fn sweep_opt() -> Self {
        Self {
            mode: TradetronSweepMode::SweepOpt,
            swing_lookback: 15,
            entry_start_minute: 585, // 09:45 IST
            entry_end_minute: 870,   // 14:30 IST
            time_exit_minute: 910,   // 15:10 IST
            option_sl_mult: 0.85,    // -15%
            option_tp_mult: 1.35,    // +35%
            daily_loss_cap: -1500.0,
            vix_r0: 1.20,
            vix_hard: 22.0,
        }
    }

    pub fn fixed_fvg_opt() -> Self {
        Self {
            mode: TradetronSweepMode::FixedFvgOpt,
            swing_lookback: 15,
            entry_start_minute: 585,
            entry_end_minute: 870,
            time_exit_minute: 910,
            option_sl_mult: 0.85,    // -15%
            option_tp_mult: 1.30,    // +30%
            daily_loss_cap: -1500.0,
            vix_r0: 1.20,
            vix_hard: 22.0,
        }
    }
}

pub struct TradetronSweep {
    params: TradetronSweepParams,
    bars_5m: Vec<FiveMinuteBar>,
    session_bars_5m: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    pdh: Option<f64>,
    pdl: Option<f64>,
    day_high: Option<f64>,
    day_low: Option<f64>,
    vix_ok: bool,
    daily_pnl: f64,
    current_date: Option<NaiveDate>,
}

impl TradetronSweep {
    pub fn new(params: TradetronSweepParams) -> Self {
        Self {
            params,
            bars_5m: Vec::new(),
            session_bars_5m: Vec::new(),
            bucket: None,
            bucket_start: None,
            pdh: None,
            pdl: None,
            day_high: None,
            day_low: None,
            vix_ok: true,
            daily_pnl: 0.0,
            current_date: None,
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
        self.session_bars_5m.clear();
        self.vix_ok = check_vix_ok(vix_closes, self.params.vix_r0, self.params.vix_hard);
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

        if let Some(pos) = position {
            if pos.entry_price > 0.0 && pos.mark_price.is_finite() && pos.mark_price > 0.0 {
                if pos.mark_price <= pos.entry_price * self.params.option_sl_mult {
                    return TradetronAction::Exit("tt_opt_sl");
                }
                if pos.mark_price >= pos.entry_price * self.params.option_tp_mult {
                    return TradetronAction::Exit("tt_opt_tp");
                }
            }
            if minute >= self.params.time_exit_minute {
                return TradetronAction::Exit("tt_eod");
            }
            return TradetronAction::Hold;
        }

        if !completed
            || !self.vix_ok
            || self.daily_pnl <= self.params.daily_loss_cap
            || minute < self.params.entry_start_minute
            || minute > self.params.entry_end_minute
        {
            return TradetronAction::Hold;
        }

        let Some(session_vwap) = vwap(&self.session_bars_5m) else {
            return TradetronAction::Hold;
        };

        match self.params.mode {
            TradetronSweepMode::SweepOpt => self.eval_sweep_opt(session_vwap),
            TradetronSweepMode::FixedFvgOpt => self.eval_fixed_fvg_opt(session_vwap),
        }
    }

    fn aggregate_5m(&mut self, bar: &StrategyBar, minute: u32) -> bool {
        let start = (minute / 5) * 5;
        let mut completed = false;
        if self.bucket_start != Some(start) {
            if let Some(prev) = self.bucket.take() {
                self.bars_5m.push(prev);
                self.session_bars_5m.push(prev);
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

    fn prior_swing_hi_lo(&self, end_exclusive: usize) -> Option<(f64, f64)> {
        if end_exclusive < self.params.swing_lookback {
            return None;
        }
        let start = end_exclusive - self.params.swing_lookback;
        let mut hi = f64::NEG_INFINITY;
        let mut lo = f64::INFINITY;
        for b in &self.bars_5m[start..end_exclusive] {
            hi = hi.max(b.high);
            lo = lo.min(b.low);
        }
        Some((hi, lo))
    }

    fn eval_sweep_opt(&self, session_vwap: f64) -> TradetronAction {
        let n = self.bars_5m.len();
        if n <= self.params.swing_lookback {
            return TradetronAction::Hold;
        }
        let cur = self.bars_5m[n - 1];
        let Some((hi, lo)) = self.prior_swing_hi_lo(n - 1) else {
            return TradetronAction::Hold;
        };
        if cur.low < lo && cur.close > lo && cur.close > session_vwap {
            return TradetronAction::EnterLong;
        }
        if cur.high > hi && cur.close < hi && cur.close < session_vwap {
            return TradetronAction::EnterShort;
        }
        TradetronAction::Hold
    }

    fn eval_fixed_fvg_opt(&self, session_vwap: f64) -> TradetronAction {
        let n = self.bars_5m.len();
        if n < self.params.swing_lookback + 3 {
            return TradetronAction::Hold;
        }
        let b1 = self.bars_5m[n - 1];
        let b2 = self.bars_5m[n - 2];
        let b3 = self.bars_5m[n - 3];
        let Some((hi, lo)) = self.prior_swing_hi_lo(n - 3) else {
            return TradetronAction::Hold;
        };

        let swept_low = b2.low < lo || b3.low < lo || self.pdl.is_some_and(|p| b2.low < p || b3.low < p);
        let bull_fvg = b1.low > b3.high;
        if swept_low && bull_fvg && b1.close > session_vwap {
            return TradetronAction::EnterLong;
        }

        let swept_high = b2.high > hi || b3.high > hi || self.pdh.is_some_and(|p| b2.high > p || b3.high > p);
        let bear_fvg = b1.high < b3.low;
        if swept_high && bear_fvg && b1.close < session_vwap {
            return TradetronAction::EnterShort;
        }

        TradetronAction::Hold
    }
}

fn check_vix_ok(vix_closes: &[f64], vix_r0: f64, vix_hard: f64) -> bool {
    if vix_closes.is_empty() {
        return true;
    }
    let Some(&yesterday) = vix_closes.last() else {
        return false;
    };
    if !yesterday.is_finite() || yesterday <= 0.0 || yesterday > vix_hard {
        return false;
    }
    if vix_closes.len() >= 15 {
        let mean = vix_closes[vix_closes.len() - 15..].iter().sum::<f64>() / 15.0;
        if mean > 0.0 && (yesterday / mean) > vix_r0 {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::SignalSide;
    use bhav_data::market_data::Candle;
    use chrono::{DateTime, Datelike, TimeZone, Utc};

    fn make_bar(date: NaiveDate, min_from_midnight: u32, open: f64, high: f64, low: f64, close: f64) -> StrategyBar {
        let dt_ist = Kolkata
            .with_ymd_and_hms(date.year(), date.month(), date.day(), min_from_midnight / 60, min_from_midnight % 60, 0)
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

    fn feed_5m(strat: &mut TradetronSweep, date: NaiveDate, start_min: u32, h: f64, l: f64, c: f64, pos: Option<TradetronPositionView>) -> TradetronAction {
        let mut out = TradetronAction::Hold;
        for off in 0..5 {
            let act = strat.on_bar(&make_bar(date, start_min + off, c, h, l, c), pos);
            if act != TradetronAction::Hold {
                out = act;
            }
        }
        out
    }

    #[test]
    fn sweep_opt_enters_long_above_vwap_and_exits_at_option_tp() {
        let mut strat = TradetronSweep::new(TradetronSweepParams::sweep_opt());
        let date = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
        strat.start_session(date, &[14.0; 15]);

        let mut m = 9 * 60 + 15;
        for _ in 0..16 {
            feed_5m(&mut strat, date, m, 24080.0, 24020.0, 24040.0, None);
            m += 5;
        }
        // Sweep below 24020 to 24000, close at 24070 (> VWAP ~ 24045)
        feed_5m(&mut strat, date, m, 24075.0, 24000.0, 24070.0, None);
        m += 5;
        let act = strat.on_bar(&make_bar(date, m, 24070.0, 24072.0, 24068.0, 24070.0), None);
        assert_eq!(act, TradetronAction::EnterLong);

        // Option TP at +35%
        let pos = Some(TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 136.0,
            entry_time: Utc::now(),
        });
        assert_eq!(
            strat.on_bar(&make_bar(date, m + 1, 24070.0, 24072.0, 24068.0, 24070.0), pos),
            TradetronAction::Exit("tt_opt_tp")
        );
    }

    #[test]
    fn fixed_fvg_opt_enters_short_on_bearish_fvg_after_sweep() {
        let mut strat = TradetronSweep::new(TradetronSweepParams::fixed_fvg_opt());
        let date = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
        strat.start_session(date, &[14.0; 15]);

        let mut m = 9 * 60 + 15;
        for _ in 0..16 {
            feed_5m(&mut strat, date, m, 24080.0, 24020.0, 24050.0, None);
            m += 5;
        }
        // b3: low 24060
        feed_5m(&mut strat, date, m, 24075.0, 24060.0, 24070.0, None);
        m += 5;
        // b2: sweeps high > 24080 to 24100, reverses
        feed_5m(&mut strat, date, m, 24100.0, 24040.0, 24045.0, None);
        m += 5;
        // b1: high 24040 < b3.low (24060) -> Bearish FVG, close 24020 < VWAP
        feed_5m(&mut strat, date, m, 24040.0, 24015.0, 24020.0, None);
        m += 5;
        let act = strat.on_bar(&make_bar(date, m, 24020.0, 24022.0, 24018.0, 24020.0), None);
        assert_eq!(act, TradetronAction::EnterShort);
    }

    #[test]
    fn daily_loss_cap_blocks_subsequent_entries() {
        let mut strat = TradetronSweep::new(TradetronSweepParams::sweep_opt());
        let date = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
        strat.start_session(date, &[14.0; 15]);
        strat.record_closed_trade_pnl(-1600.0);

        let mut m = 9 * 60 + 15;
        for _ in 0..16 {
            feed_5m(&mut strat, date, m, 24080.0, 24020.0, 24040.0, None);
            m += 5;
        }
        feed_5m(&mut strat, date, m, 24075.0, 24000.0, 24070.0, None);
        m += 5;
        let act = strat.on_bar(&make_bar(date, m, 24070.0, 24072.0, 24068.0, 24070.0), None);
        assert_eq!(act, TradetronAction::Hold);
    }
}
