//! Nifty proxy v2: volume-price proxy of order flow (Tradetron-only design).
//!
//! Setup A fades a thrust bar after a retest; Setup B fades a failed break of the
//! prior-day range. Signals run on current-month futures 5-minute bars; the app
//! buys ATM options and supplies option marks for the premium backstop.

use chrono::Timelike;
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::{
    engine::StrategyBar,
    indicators::{atr, clv, volume_sma, vwap},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct ProxyV2Params {
    pub volume_mult: f64,
    pub thrust_range_atr: f64,
    pub thrust_clv: f64,
    pub retest_clv: f64,
    pub excursion_atr: f64,
    pub failure_clv: f64,
    pub trigger_clv: f64,
    pub atr_period: usize,
    pub volume_period: usize,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
    pub time_exit_minute: u32,
    pub stop_atr_buffer: f64,
    pub target_r: f64,
    pub breakeven_r: f64,
    pub premium_stop: f64,
    pub vix_r0: f64,
    pub vix_r1: f64,
    pub vix_r2: f64,
    pub vix_hard: f64,
    pub vix_jump: f64,
}

impl Default for ProxyV2Params {
    fn default() -> Self {
        Self {
            volume_mult: 1.5,
            thrust_range_atr: 1.0,
            thrust_clv: 0.6,
            retest_clv: 0.2,
            excursion_atr: 0.15,
            failure_clv: 0.2,
            trigger_clv: 0.3,
            atr_period: 14,
            volume_period: 20,
            entry_start_minute: 585, // 09:45 IST
            entry_end_minute: 870,   // 14:30 IST
            time_exit_minute: 910,   // 15:10 IST
            stop_atr_buffer: 0.25,
            target_r: 1.5,
            breakeven_r: 1.0,
            premium_stop: 0.85,
            vix_r0: 1.20,
            vix_r1: 0.97,
            vix_r2: 1.05,
            vix_hard: 22.0,
            vix_jump: 0.08,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VixRegime {
    R0,
    R1,
    R2,
    R3,
}

impl VixRegime {
    fn allows_setup_a(self) -> bool {
        matches!(self, VixRegime::R2 | VixRegime::R3)
    }

    fn allows_setup_b(self) -> bool {
        matches!(self, VixRegime::R1 | VixRegime::R2)
    }
}

/// `r = yesterday / mean(last 15 closes)`, plus the hard and jump guards.
pub fn classify_vix(vix_closes: &[f64], params: &ProxyV2Params) -> Option<VixRegime> {
    if vix_closes.len() < 15 {
        return None;
    }
    let yesterday = *vix_closes.last()?;
    let prior = vix_closes[vix_closes.len() - 2];
    if !yesterday.is_finite() || !prior.is_finite() || prior <= 0.0 {
        return None;
    }
    let mean = vix_closes[vix_closes.len() - 15..].iter().sum::<f64>() / 15.0;
    if !mean.is_finite() || mean <= 0.0 {
        return None;
    }
    let r = yesterday / mean;
    if r > params.vix_r0 || yesterday > params.vix_hard || yesterday > prior * (1.0 + params.vix_jump) {
        Some(VixRegime::R0)
    } else if r <= params.vix_r1 {
        Some(VixRegime::R1)
    } else if r <= params.vix_r2 {
        Some(VixRegime::R2)
    } else {
        Some(VixRegime::R3)
    }
}

#[derive(Clone, Copy, Debug)]
struct Excursion {
    /// `Short` fades a failed high break (PE); `Long` fades a failed low break (CE).
    side: SignalSide,
    start: usize,
    extreme: f64,
    first_delta: f64,
    evidence: u8,
    prev_volume: u64,
    prev_prev_volume: u64,
}

pub struct ProxyV2 {
    params: ProxyV2Params,
    bars: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    session_bars: Vec<FiveMinuteBar>,
    prior_high: Option<f64>,
    prior_low: Option<f64>,
    day_open: Option<f64>,
    day_open_inside: bool,
    regime: Option<VixRegime>,
    side: Option<SignalSide>,
    entry_futures: Option<f64>,
    stop: Option<f64>,
    target: Option<f64>,
    risk: Option<f64>,
    breakeven: bool,
    excursion: Option<Excursion>,
}

impl ProxyV2 {
    pub fn new(params: ProxyV2Params) -> Self {
        Self {
            params,
            bars: Vec::new(),
            bucket: None,
            bucket_start: None,
            session_bars: Vec::new(),
            prior_high: None,
            prior_low: None,
            day_open: None,
            day_open_inside: false,
            regime: None,
            side: None,
            entry_futures: None,
            stop: None,
            target: None,
            risk: None,
            breakeven: false,
            excursion: None,
        }
    }

    /// Begin a session. The continuous 5m series survives; session VWAP and levels reset.
    pub fn start_session(
        &mut self,
        prior_hlc: Option<(f64, f64, f64)>,
        vix_closes: &[f64],
        day_open: f64,
    ) {
        self.side = None;
        self.entry_futures = None;
        self.stop = None;
        self.target = None;
        self.risk = None;
        self.breakeven = false;
        self.excursion = None;
        self.bucket = None;
        self.bucket_start = None;
        self.session_bars.clear();
        self.day_open = Some(day_open).filter(|value| value.is_finite() && *value > 0.0);
        self.prior_high = prior_hlc.map(|(high, _, _)| high);
        self.prior_low = prior_hlc.map(|(_, low, _)| low);
        self.day_open_inside = match (prior_hlc, self.day_open) {
            (Some((high, low, _)), Some(open)) => open >= low && open <= high,
            _ => false,
        };
        self.regime = classify_vix(vix_closes, &self.params);
    }

    pub fn on_bar(
        &mut self,
        bar: &StrategyBar,
        position: Option<TradetronPositionView>,
    ) -> TradetronAction {
        let local = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute = local.time().num_seconds_from_midnight() / 60;
        let bucket = minute / 5;
        let mut completed = false;
        match self.bucket_start {
            Some(start) if start == bucket => {
                if let Some(current) = self.bucket.as_mut() {
                    current.high = current.high.max(bar.candle.high);
                    current.low = current.low.min(bar.candle.low);
                    current.close = bar.candle.close;
                    current.volume += bar.candle.volume;
                }
            }
            _ => {
                if let Some(previous) = self.bucket.take() {
                    self.push_completed(previous);
                    completed = true;
                }
                self.bucket = Some(FiveMinuteBar {
                    high: bar.candle.high,
                    low: bar.candle.low,
                    close: bar.candle.close,
                    volume: bar.candle.volume,
                });
                self.bucket_start = Some(bucket);
            }
        }

        if let Some(position) = position {
            if self.side.is_none() {
                self.side = Some(position.side);
            }
            if self.stop.is_none() || self.target.is_none() {
                self.reset_position();
                return TradetronAction::Exit("proxy_orphan");
            }
            return self.exit_action(bar, &position, completed, minute);
        }

        if !completed {
            return TradetronAction::Hold;
        }
        if self.side.is_some() {
            self.reset_position();
        }
        if minute < self.params.entry_start_minute || minute > self.params.entry_end_minute {
            return TradetronAction::Hold;
        }
        let Some(regime) = self.regime else {
            return TradetronAction::Hold;
        };
        if regime == VixRegime::R0 {
            return TradetronAction::Hold;
        }
        if regime.allows_setup_a() {
            if let Some(action) = self.setup_a(bar) {
                return action;
            }
        }
        if regime.allows_setup_b() {
            if let Some(action) = self.setup_b(bar) {
                return action;
            }
        }
        TradetronAction::Hold
    }

    fn push_completed(&mut self, bar: FiveMinuteBar) {
        self.bars.push(bar);
        self.session_bars.push(bar);
    }

    fn reset_position(&mut self) {
        self.side = None;
        self.entry_futures = None;
        self.stop = None;
        self.target = None;
        self.risk = None;
        self.breakeven = false;
    }

    fn arm(&mut self, side: SignalSide, entry: f64, stop: f64, target: f64, risk: f64) {
        self.side = Some(side);
        self.entry_futures = Some(entry);
        self.stop = Some(stop);
        self.target = Some(target);
        self.risk = Some(risk);
        self.breakeven = false;
        self.excursion = None;
    }

    fn exit_action(
        &mut self,
        bar: &StrategyBar,
        position: &TradetronPositionView,
        completed: bool,
        minute: u32,
    ) -> TradetronAction {
        let mark = position.mark_price;
        if mark.is_finite()
            && mark > 0.0
            && position.entry_price > 0.0
            && mark <= position.entry_price * self.params.premium_stop
        {
            self.reset_position();
            return TradetronAction::Exit("proxy_premium_stop");
        }
        if minute >= self.params.time_exit_minute {
            self.reset_position();
            return TradetronAction::Exit("proxy_time");
        }
        if !completed {
            return TradetronAction::Hold;
        }
        let close = self.bars.last().map_or(bar.candle.close, |bar| bar.close);
        let (Some(entry), Some(target), Some(risk)) =
            (self.entry_futures, self.target, self.risk)
        else {
            self.reset_position();
            return TradetronAction::Exit("proxy_orphan");
        };
        let side = self.side.unwrap_or(position.side);

        if !self.breakeven {
            let reached = match side {
                SignalSide::Long => close >= entry + risk * self.params.breakeven_r,
                SignalSide::Short => close <= entry - risk * self.params.breakeven_r,
            };
            if reached {
                self.breakeven = true;
                self.stop = Some(entry);
            }
        }
        let stop = self.stop.unwrap_or(entry);
        let stop_hit = match side {
            SignalSide::Long => close <= stop,
            SignalSide::Short => close >= stop,
        };
        if stop_hit {
            self.reset_position();
            return TradetronAction::Exit("proxy_stop");
        }
        let target_hit = match side {
            SignalSide::Long => close >= target,
            SignalSide::Short => close <= target,
        };
        if target_hit {
            self.reset_position();
            return TradetronAction::Exit("proxy_target");
        }
        TradetronAction::Hold
    }

    /// Setup A: a high-volume thrust bar, then a lower-volume retest that holds its midpoint.
    fn setup_a(&mut self, bar: &StrategyBar) -> Option<TradetronAction> {
        let n = self.bars.len();
        if n < self.params.volume_period.max(self.params.atr_period + 1) + 3 {
            return None;
        }
        let retest = *self.bars.last()?;
        let retest_clv = clv(retest.high, retest.low, retest.close)?;
        let session_vwap = vwap(&self.session_bars)?;
        let highs = self.bars.iter().map(|bar| bar.high).collect::<Vec<_>>();
        let lows = self.bars.iter().map(|bar| bar.low).collect::<Vec<_>>();
        let closes = self.bars.iter().map(|bar| bar.close).collect::<Vec<_>>();
        let volumes = self.bars.iter().map(|bar| bar.volume).collect::<Vec<_>>();

        for offset in [2usize, 3] {
            if n <= offset {
                continue;
            }
            let index = n - offset;
            let thrust = self.bars[index];
            let end = index + 1;
            let Some(thrust_atr) =
                atr(&highs[..end], &lows[..end], &closes[..end], self.params.atr_period)
            else {
                continue;
            };
            let Some(volume_avg) = volume_sma(&volumes[..end], self.params.volume_period) else {
                continue;
            };
            if (thrust.volume as f64) < volume_avg * self.params.volume_mult {
                continue;
            }
            if thrust.high - thrust.low < thrust_atr * self.params.thrust_range_atr {
                continue;
            }
            let Some(thrust_clv) = clv(thrust.high, thrust.low, thrust.close) else {
                continue;
            };
            let midpoint = (thrust.high + thrust.low) / 2.0;

            let long = thrust_clv >= self.params.thrust_clv
                && retest.low <= midpoint
                && retest.close > midpoint
                && retest_clv >= self.params.retest_clv
                && retest.volume < thrust.volume
                && retest.close > session_vwap;
            if long {
                let entry = bar.candle.close;
                let stop = thrust.low - thrust_atr * self.params.stop_atr_buffer;
                let risk = entry - stop;
                if risk > 0.0 {
                    let target = entry + risk * self.params.target_r;
                    self.arm(SignalSide::Long, entry, stop, target, risk);
                    return Some(TradetronAction::EnterLong);
                }
            }

            let short = thrust_clv <= -self.params.thrust_clv
                && retest.high >= midpoint
                && retest.close < midpoint
                && retest_clv <= -self.params.retest_clv
                && retest.volume < thrust.volume
                && retest.close < session_vwap;
            if short {
                let entry = bar.candle.close;
                let stop = thrust.high + thrust_atr * self.params.stop_atr_buffer;
                let risk = stop - entry;
                if risk > 0.0 {
                    let target = entry - risk * self.params.target_r;
                    self.arm(SignalSide::Short, entry, stop, target, risk);
                    return Some(TradetronAction::EnterShort);
                }
            }
        }
        None
    }

    /// Setup B: a failed break of the prior-day high/low, then a close back inside.
    fn setup_b(&mut self, bar: &StrategyBar) -> Option<TradetronAction> {
        let (Some(prior_high), Some(prior_low)) = (self.prior_high, self.prior_low) else {
            return None;
        };
        if !self.day_open_inside {
            return None;
        }
        let current = *self.bars.last()?;
        let n = self.bars.len();
        let Some(current_atr) = self.current_atr() else {
            return None;
        };
        let current_clv = clv(current.high, current.low, current.close)?;
        let current_delta = current_clv * current.volume as f64;

        if self.excursion.is_none() {
            let above = current.close > prior_high + current_atr * self.params.excursion_atr;
            let below = current.close < prior_low - current_atr * self.params.excursion_atr;
            if above != below {
                self.excursion = Some(Excursion {
                    side: if above {
                        SignalSide::Short
                    } else {
                        SignalSide::Long
                    },
                    start: n - 1,
                    extreme: if above { current.high } else { current.low },
                    first_delta: current_delta,
                    evidence: 0,
                    prev_volume: current.volume,
                    prev_prev_volume: 0,
                });
            }
            return None;
        }

        let mut excursion = self.excursion?;
        let bars_since = n - 1 - excursion.start;
        if bars_since > 0 && bars_since <= 4 {
            let new_extreme = match excursion.side {
                SignalSide::Short => current.high > excursion.extreme,
                SignalSide::Long => current.low < excursion.extreme,
            };
            let weaker_delta = match excursion.side {
                SignalSide::Short => current_delta < excursion.first_delta,
                SignalSide::Long => current_delta > excursion.first_delta,
            };
            if new_extreme && weaker_delta {
                excursion.evidence |= 1;
            }
            let opposite_clv = match excursion.side {
                SignalSide::Short => current_clv <= -self.params.failure_clv,
                SignalSide::Long => current_clv >= self.params.failure_clv,
            };
            if new_extreme && opposite_clv {
                excursion.evidence |= 2;
            }
            if excursion.prev_prev_volume > 0
                && excursion.prev_volume < excursion.prev_prev_volume
                && current.volume < excursion.prev_volume
            {
                excursion.evidence |= 4;
            }
        }
        match excursion.side {
            SignalSide::Short => excursion.extreme = excursion.extreme.max(current.high),
            SignalSide::Long => excursion.extreme = excursion.extreme.min(current.low),
        }
        excursion.prev_prev_volume = excursion.prev_volume;
        excursion.prev_volume = current.volume;

        let inside = match excursion.side {
            SignalSide::Short => current.close < prior_high,
            SignalSide::Long => current.close > prior_low,
        };
        let trigger = match excursion.side {
            SignalSide::Short => current_clv <= -self.params.trigger_clv,
            SignalSide::Long => current_clv >= self.params.trigger_clv,
        };
        if inside && trigger && excursion.evidence.count_ones() >= 2 {
            let entry = bar.candle.close;
            let stop = match excursion.side {
                SignalSide::Short => {
                    excursion.extreme + current_atr * self.params.stop_atr_buffer
                }
                SignalSide::Long => {
                    excursion.extreme - current_atr * self.params.stop_atr_buffer
                }
            };
            let risk = (entry - stop).abs();
            if risk > 0.0 {
                if let Some(session_vwap) = vwap(&self.session_bars) {
                    let target_ok = match excursion.side {
                        SignalSide::Short => {
                            session_vwap < entry && (entry - session_vwap) >= risk * 1.5
                        }
                        SignalSide::Long => {
                            session_vwap > entry && (session_vwap - entry) >= risk * 1.5
                        }
                    };
                    if target_ok {
                        let side = excursion.side;
                        self.arm(side, entry, stop, session_vwap, risk);
                        return Some(match side {
                            SignalSide::Long => TradetronAction::EnterLong,
                            SignalSide::Short => TradetronAction::EnterShort,
                        });
                    }
                }
            }
        }

        if bars_since > 8 {
            self.excursion = None;
        } else {
            self.excursion = Some(excursion);
        }
        None
    }

    fn current_atr(&self) -> Option<f64> {
        let highs = self.bars.iter().map(|bar| bar.high).collect::<Vec<_>>();
        let lows = self.bars.iter().map(|bar| bar.low).collect::<Vec<_>>();
        let closes = self.bars.iter().map(|bar| bar.close).collect::<Vec<_>>();
        atr(&highs, &lows, &closes, self.params.atr_period)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bhav_data::market_data::Candle;
    use chrono::{NaiveDate, TimeZone, Utc};

    fn bar_at(minute: u32, high: f64, low: f64, close: f64, volume: u64) -> StrategyBar {
        let date = NaiveDate::from_ymd_opt(2026, 1, 5).unwrap();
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

    fn flat_history() -> Vec<FiveMinuteBar> {
        vec![
            FiveMinuteBar {
                high: 100.0,
                low: 99.0,
                close: 100.0,
                volume: 1000,
            };
            25
        ]
    }

    fn vix_regime(r: f64) -> Vec<f64> {
        let mut closes = vec![10.0; 13];
        closes.push(10.0 * r);
        closes.push(10.0 * r);
        closes
    }

    #[test]
    fn clv_and_atr_are_sane() {
        assert!((clv(105.0, 99.0, 104.5).unwrap() - 5.0 / 6.0).abs() < 1e-9);
        assert!(clv(100.0, 100.0, 100.0).is_none());
        let atr = atr(&[101.0, 102.0], &[99.0, 100.0], &[100.0, 101.0], 1).unwrap();
        assert!((atr - 2.0).abs() < 1e-9);
    }

    #[test]
    fn vix_regimes_split_at_the_spec_boundaries() {
        let params = ProxyV2Params::default();
        assert_eq!(classify_vix(&vix_regime(0.95), &params), Some(VixRegime::R1));
        assert_eq!(classify_vix(&vix_regime(1.00), &params), Some(VixRegime::R2));
        assert_eq!(classify_vix(&vix_regime(1.10), &params), Some(VixRegime::R3));
        assert_eq!(classify_vix(&vix_regime(1.25), &params), Some(VixRegime::R0));
        let mut hard = vec![10.0; 14];
        hard.push(23.0);
        assert_eq!(classify_vix(&hard, &params), Some(VixRegime::R0));
        assert_eq!(classify_vix(&[10.0; 14], &params), None);
    }

    fn signal_for_setup_a() -> ProxyV2 {
        let mut signal = ProxyV2::new(ProxyV2Params::default());
        signal.start_session(Some((101.0, 99.0, 100.0)), &vix_regime(1.0), 100.0);
        signal.bars = flat_history();
        signal.session_bars = flat_history();
        signal.regime = Some(VixRegime::R2);
        signal
    }

    #[test]
    fn setup_a_enters_long_on_a_held_retest() {
        let mut signal = signal_for_setup_a();
        signal.bucket = Some(FiveMinuteBar {
            high: 103.0,
            low: 100.5,
            close: 102.5,
            volume: 1500,
        });
        signal.bucket_start = Some(117);
        // Thrust is inserted as the bar before the retest by the aggregator.
        let thrust = FiveMinuteBar {
            high: 105.0,
            low: 99.0,
            close: 104.5,
            volume: 3000,
        };
        signal.bars.push(thrust);
        signal.session_bars.push(thrust);
        let bar = bar_at(590, 102.7, 102.4, 102.6, 500);
        let action = signal.on_bar(&bar, None);
        assert_eq!(action, TradetronAction::EnterLong);
        assert!(signal.stop.unwrap() < signal.entry_futures.unwrap());
        assert!(signal.target.unwrap() > signal.entry_futures.unwrap());
    }

    #[test]
    fn setup_a_enters_short_on_a_held_retest() {
        let mut signal = signal_for_setup_a();
        signal.bucket = Some(FiveMinuteBar {
            high: 99.5,
            low: 97.0,
            close: 97.5,
            volume: 1500,
        });
        signal.bucket_start = Some(117);
        let thrust = FiveMinuteBar {
            high: 101.0,
            low: 95.0,
            close: 95.5,
            volume: 3000,
        };
        signal.bars.push(thrust);
        signal.session_bars.push(thrust);
        let bar = bar_at(590, 97.6, 97.3, 97.4, 500);
        let action = signal.on_bar(&bar, None);
        assert_eq!(action, TradetronAction::EnterShort);
        assert!(signal.stop.unwrap() > signal.entry_futures.unwrap());
        assert!(signal.target.unwrap() < signal.entry_futures.unwrap());
    }

    #[test]
    fn setup_b_fades_a_failed_high_break() {
        let mut signal = ProxyV2::new(ProxyV2Params::default());
        signal.start_session(Some((101.0, 90.0, 95.0)), &vix_regime(1.0), 100.0);
        signal.regime = Some(VixRegime::R2);
        signal.session_bars = vec![
            FiveMinuteBar {
                high: 96.5,
                low: 95.5,
                close: 96.0,
                volume: 1000,
            };
            25
        ];
        signal.bars = signal.session_bars.clone();
        let excursion = FiveMinuteBar {
            high: 102.0,
            low: 100.5,
            close: 101.5,
            volume: 2000,
        };
        signal.bars.push(excursion);
        signal.session_bars.push(excursion);
        assert_eq!(signal.setup_b(&bar_at(600, 102.0, 100.5, 101.5, 2000)), None);
        let failure = FiveMinuteBar {
            high: 102.5,
            low: 100.8,
            close: 101.2,
            volume: 1500,
        };
        signal.bars.push(failure);
        signal.session_bars.push(failure);
        assert_eq!(signal.setup_b(&bar_at(605, 102.5, 100.8, 101.2, 1500)), None);
        let trigger = FiveMinuteBar {
            high: 101.4,
            low: 100.5,
            close: 100.8,
            volume: 1200,
        };
        signal.bars.push(trigger);
        signal.session_bars.push(trigger);
        let action = signal.setup_b(&bar_at(610, 101.4, 100.5, 100.8, 1200));
        assert_eq!(action, Some(TradetronAction::EnterShort));
        assert!(signal.stop.unwrap() > 100.8);
        assert!(signal.target.unwrap() < 100.8);
    }

    #[test]
    fn exits_fire_on_stop_target_premium_and_time() {
        let params = ProxyV2Params::default();
        let mut signal = ProxyV2::new(params);
        signal.arm(SignalSide::Long, 100.0, 95.0, 110.0, 5.0);
        signal.bars.push(FiveMinuteBar {
            high: 100.0,
            low: 94.0,
            close: 94.5,
            volume: 1000,
        });
        let position = TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 100.0,
            entry_time: Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap(),
        };
        let bar = bar_at(600, 100.0, 94.0, 94.5, 1000);
        assert_eq!(
            signal.exit_action(&bar, &position, true, 600),
            TradetronAction::Exit("proxy_stop")
        );

        signal.arm(SignalSide::Long, 100.0, 95.0, 110.0, 5.0);
        signal.bars.clear();
        signal.bars.push(FiveMinuteBar {
            high: 111.0,
            low: 100.0,
            close: 110.5,
            volume: 1000,
        });
        let bar = bar_at(605, 111.0, 100.0, 110.5, 1000);
        assert_eq!(
            signal.exit_action(&bar, &position, true, 605),
            TradetronAction::Exit("proxy_target")
        );

        signal.arm(SignalSide::Long, 100.0, 95.0, 110.0, 5.0);
        let cheap = TradetronPositionView {
            mark_price: 84.0,
            ..position
        };
        assert_eq!(
            signal.exit_action(&bar, &cheap, false, 606),
            TradetronAction::Exit("proxy_premium_stop")
        );

        signal.arm(SignalSide::Long, 100.0, 95.0, 110.0, 5.0);
        assert_eq!(
            signal.exit_action(&bar, &position, false, 910),
            TradetronAction::Exit("proxy_time")
        );
    }

    #[test]
    fn breakeven_moves_the_stop_to_entry() {
        let mut signal = ProxyV2::new(ProxyV2Params::default());
        signal.arm(SignalSide::Long, 100.0, 95.0, 110.0, 5.0);
        signal.bars.push(FiveMinuteBar {
            high: 106.0,
            low: 99.0,
            close: 105.0,
            volume: 1000,
        });
        let position = TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 100.0,
            entry_time: Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap(),
        };
        let bar = bar_at(600, 106.0, 99.0, 105.0, 1000);
        assert_eq!(
            signal.exit_action(&bar, &position, true, 600),
            TradetronAction::Hold
        );
        assert!(signal.breakeven);
        assert_eq!(signal.stop, Some(100.0));
    }
}
