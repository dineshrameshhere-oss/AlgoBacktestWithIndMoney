//! Rust translation of `dd_nifty_pivot_bb_supertrend_rsi`'s indicator and signal rules.

use std::collections::BTreeMap;

use crate::{
    engine::StrategyBar,
    indicators::{
        adx, atr, bollinger, donchian, ema_last, keltner, rsi, supertrend_direction,
        supertrend_sma_direction, volume_sma, vwap,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalSide {
    Long,
    Short,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalAction {
    Hold,
    EnterLong,
    EnterShort,
    Close(&'static str),
}

/// Emits the bundled strategy's signal decisions. Prior-session pivot and VIX values are
/// supplied by the data/calendar layer; missing VIX history blocks signals as in the source.
#[derive(Default)]
pub struct NiftyPivotBollingerSupertrendRsi {
    r1: Option<f64>,
    s1: Option<f64>,
    vix_filter_passes: bool,
    side: Option<SignalSide>,
    bars: Vec<StrategyBar>,
}

impl NiftyPivotBollingerSupertrendRsi {
    /// Begin a session using prior completed session HLC and the preceding two VIX closes.
    pub fn start_session(
        &mut self,
        prior_hlc: Option<(f64, f64, f64)>,
        vix_closes: Option<(f64, f64)>,
    ) {
        self.side = None;
        self.bars.clear();
        if let Some((high, low, close)) =
            prior_hlc.filter(|(h, l, c)| h.is_finite() && l.is_finite() && c.is_finite() && h >= l)
        {
            let pivot = (high + low + close) / 3.0;
            self.r1 = Some(2.0 * pivot - low);
            self.s1 = Some(2.0 * pivot - high);
        } else {
            self.r1 = None;
            self.s1 = None;
        }
        self.vix_filter_passes = vix_closes
            .filter(|(previous, earlier)| {
                previous.is_finite() && earlier.is_finite() && *previous <= *earlier * 1.05
            })
            .is_some();
    }

    /// Confirm an entry only after the execution layer successfully fills it.
    pub fn confirm_entry(&mut self, side: SignalSide) {
        self.side = Some(side);
    }

    /// Clear internal direction after an external exit or rejected opposite-signal close.
    pub fn confirm_exit(&mut self) {
        self.side = None;
    }

    pub fn on_bar(&mut self, bar: &StrategyBar, has_open_positions: bool) -> SignalAction {
        self.bars.push(bar.clone());
        if self.r1.is_none() || self.s1.is_none() || !self.vix_filter_passes {
            return SignalAction::Hold;
        }
        let closes = self
            .bars
            .iter()
            .map(|row| row.candle.close)
            .collect::<Vec<_>>();
        if closes.len() < 21 {
            return SignalAction::Hold;
        }
        let highs = self
            .bars
            .iter()
            .map(|row| row.candle.high)
            .collect::<Vec<_>>();
        let lows = self
            .bars
            .iter()
            .map(|row| row.candle.low)
            .collect::<Vec<_>>();
        let Some((upper, lower)) = bollinger(&closes, 20, 1.5) else {
            return SignalAction::Hold;
        };
        let Some((previous_upper, previous_lower)) =
            bollinger(&closes[..closes.len() - 1], 20, 1.5)
        else {
            return SignalAction::Hold;
        };
        let Some(current_rsi) = rsi(&closes, 14) else {
            return SignalAction::Hold;
        };
        let Some(trend) = supertrend_direction(&highs, &lows, &closes, 7, 2.0) else {
            return SignalAction::Hold;
        };
        let previous_close = closes[closes.len() - 2];
        let close = *closes.last().expect("history has 21 bars");
        let long_signal = previous_close <= previous_upper
            && close > upper
            && previous_close <= self.r1.unwrap()
            && self.r1.unwrap() < close
            && trend > 0
            && current_rsi >= 65.0;
        let short_signal = previous_close >= previous_lower
            && close < lower
            && previous_close >= self.s1.unwrap()
            && self.s1.unwrap() > close
            && trend < 0
            && current_rsi <= 35.0;

        match (self.side, long_signal, short_signal, has_open_positions) {
            (Some(SignalSide::Long), _, true, _) => SignalAction::Close("opposite_short_signal"),
            (Some(SignalSide::Short), true, _, _) => SignalAction::Close("opposite_long_signal"),
            (None, true, _, false) => SignalAction::EnterLong,
            (None, _, true, false) => SignalAction::EnterShort,
            _ => SignalAction::Hold,
        }
    }
}

// ---------------------------------------------------------------------------
// "DD Nifty BB Futures Signal V1" (Tradetron 999569854)
// ---------------------------------------------------------------------------

use chrono::{DateTime, Timelike, Utc};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

/// Tunable rule set for the Tradetron BB/ST/RSI futures-signal strategy.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradetronBbFuturesParams {
    pub bb_period: usize,
    pub bb_deviation: f64,
    pub st_period: usize,
    pub st_multiplier: f64,
    pub st_kind: StKind,
    pub rsi_period: usize,
    pub rsi_long: f64,
    pub rsi_short: f64,
    pub vix_multiplier: f64,
    /// EMA trend filter period; 0 disables it.
    pub ema_period: usize,
    /// ATR period for the volatility floor; 0 disables it.
    pub atr_period: usize,
    /// Minimum ATR as a fraction of price (0.002 = 0.2%); 0 disables it.
    pub min_atr_pct: f64,
    /// Option premium stop as a fraction of entry (0.85 = -15%).
    pub stop_loss: f64,
    /// Option premium target as a fraction of entry (1.35 = +35%).
    pub target: f64,
    /// Premium gain that arms the trailing stop, and the gap it keeps below the peak
    /// (0.08 = activate at +8%, then lock breakeven and trail 8 points behind the peak).
    pub trailing_stop: f64,
    /// Granularity, in minutes, at which the trailing-stop peak is sampled. 0 = every 1-minute
    /// mark (tight); 5 = only on completed 5-minute signal bars, matching the deployed plan's
    /// Leg TSL evaluation cadence and its measured fills.
    pub trailing_peak_minutes: i64,
    pub max_hold_minutes: i64,
    pub reentry_cooldown_minutes: i64,
    /// ADX period; 0 disables the ADX filter.
    pub adx_period: usize,
    /// ADX threshold; entries require ADX >= threshold when adx_period > 0.
    pub adx_threshold: f64,
    /// Entry window start (minutes since midnight, default 570 = 09:30).
    pub entry_start_minute: i64,
    /// Entry window end (minutes since midnight, default 900 = 15:00).
    pub entry_end_minute: i64,
    /// Channel family: Bollinger (default), Keltner, Donchian, or VWAP.
    pub channel_kind: ChannelKind,
    /// ATR multiplier for Keltner Channels.
    pub keltner_multiplier: f64,
    /// Donchian period; used when channel_kind is Donchian.
    pub donchian_period: usize,
    /// Volume SMA period; used when volume_filter_mult > 0.
    pub volume_sma_period: usize,
    /// Volume filter multiplier: 0 disables; entries require volume > vol_sma * mult.
    pub volume_filter_mult: f64,
    /// Enable fake-breakout veto (0 disables, >0 enables).
    pub fake_breakout_veto: f64,
    /// Volume ratio below which the breakout is treated as unconfirmed.
    pub fake_breakout_vol_ratio: f64,
    /// Fraction of band width the close must clear to count as a real breakout.
    pub fake_breakout_close_frac: f64,
    /// Penetration-veto floor, in band widths: entries whose close sits between
    /// `penetration_veto_lo` and `penetration_veto_hi` band widths beyond the broken band are
    /// skipped. The murky middle is where late entries live. Set lo >= hi (or hi = 0) to disable.
    pub penetration_veto_lo: f64,
    /// Penetration-veto ceiling, in band widths (0.30 = 30% of the band width).
    pub penetration_veto_hi: f64,
    /// Enable the absorption fade book (0 disables, >0 enables).
    pub fade_enabled: f64,
    /// Run only the fade book (0 disables, >0 suppresses normal breakout entries).
    pub fade_only: f64,
    /// Fade requires last-bar volume > volume SMA × this.
    pub fade_volume_mult: f64,
    /// Fade stop distance in ATR.
    pub fade_atr_stop_mult: f64,
    /// Fade target distance in ATR.
    pub fade_atr_target_mult: f64,
    /// Fade time stop in minutes.
    pub fade_max_hold_minutes: i64,
    /// Hard option-premium backstop as a fraction of entry (0.80 = -20%).
    pub fade_premium_stop: f64,
    /// Volume/range agreement gate (0 disables, >0 enables): skip entries whose signal bar has a
    /// volume spike without a wide range, or a wide range without a volume spike.
    #[serde(default)]
    pub vol_range_agree: f64,
    /// Volume spike = last 5m volume / volume SMA above this.
    #[serde(default)]
    pub vol_range_volume_mult: f64,
    /// Wide range = signal bar high-low above this many ATRs.
    #[serde(default)]
    pub vol_range_atr_mult: f64,
    /// Stall exit: minutes after entry at which the one-shot check runs (0 disables).
    #[serde(default)]
    pub stall_minutes: i64,
    /// Stall exit fires when the option premium is below entry * this (0.90 = -10%).
    #[serde(default)]
    pub stall_floor: f64,
    /// VIX gate also passes when the prior VIX close is below this level (0 disables).
    #[serde(default)]
    pub vix_floor: f64,
}

/// Supertrend smoothing family. Tradetron's `ST SMA` is the base; `Atr` is a swap variant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StKind {
    #[default]
    Sma,
    Atr,
}

/// Channel family for breakout signals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelKind {
    #[default]
    Bollinger,
    Keltner,
    Donchian,
    Vwap,
}

impl Default for TradetronBbFuturesParams {
    fn default() -> Self {
        Self {
            bb_period: 20,
            bb_deviation: 2.0,
            st_period: 10,
            st_multiplier: 3.0,
            st_kind: StKind::Sma,
            rsi_period: 14,
            rsi_long: 70.0,
            rsi_short: 30.0,
            vix_multiplier: 1.05,
            ema_period: 0,
            atr_period: 14,
            min_atr_pct: 0.0,
            stop_loss: 0.85,
            target: 1.35,
            trailing_stop: 0.08,
            trailing_peak_minutes: 0,
            max_hold_minutes: 20,
            reentry_cooldown_minutes: 10,
            adx_period: 0,
            adx_threshold: 20.0,
            entry_start_minute: 570,
            entry_end_minute: 900,
            channel_kind: ChannelKind::Bollinger,
            keltner_multiplier: 1.5,
            donchian_period: 20,
            volume_sma_period: 20,
            volume_filter_mult: 0.0,
            fake_breakout_veto: 0.0,
            fake_breakout_vol_ratio: 0.7,
            fake_breakout_close_frac: 0.05,
            penetration_veto_lo: 0.0,
            penetration_veto_hi: 0.0,
            fade_enabled: 0.0,
            fade_only: 0.0,
            fade_volume_mult: 1.5,
            fade_atr_stop_mult: 1.0,
            fade_atr_target_mult: 1.5,
            fade_max_hold_minutes: 60,
            fade_premium_stop: 0.80,
            vol_range_agree: 0.0,
            vol_range_volume_mult: 2.0,
            vol_range_atr_mult: 1.5,
            stall_minutes: 0,
            stall_floor: 0.90,
            vix_floor: 0.0,
        }
    }
}

/// Snapshot of the open option position supplied to the signal engine each bar.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TradetronPositionView {
    pub side: SignalSide,
    pub entry_price: f64,
    pub mark_price: f64,
    pub entry_time: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradetronAction {
    Hold,
    EnterLong,
    EnterShort,
    Exit(&'static str),
}

#[derive(Clone, Copy, Debug)]
pub struct FiveMinuteBar {
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: u64,
}

/// Signal + option-exit rules from Tradetron's "DD Nifty BB Futures Signal V1".
/// One-minute bars are aggregated into five-minute bars; indicators are computed on the
/// continuous 5m series (prior sessions included), while pivots and the VIX gate reset daily.
pub struct TradetronBbFutures {
    params: TradetronBbFuturesParams,
    r1: Option<f64>,
    s1: Option<f64>,
    vix_ok: bool,
    blocked: bool,
    bars: Vec<FiveMinuteBar>,
    bucket: Option<FiveMinuteBar>,
    bucket_start: Option<u32>,
    st_direction: Option<i8>,
    side: Option<SignalSide>,
    peak: f64,
    /// True once the one-shot stall check has run for the open position.
    stall_checked: bool,
    /// Timestamp of the last trailing-peak sample, for the `trailing_peak_minutes` cadence.
    last_peak_sample: Option<DateTime<Utc>>,
    last_exit: Option<DateTime<Utc>>,
    fade_stop: Option<f64>,
    fade_target: Option<f64>,
    fade_futures_entry: Option<f64>,
    /// Indicator snapshot captured when `on_bar` returns a fresh entry signal.
    pending_tags: Option<BTreeMap<String, serde_json::Value>>,
    vix_last: Option<f64>,
    vix_mean15: Option<f64>,
    /// ATR% samples per completed 5m bar, for the vol-regime percentile tag.
    atr_history: Vec<f64>,
}

impl TradetronBbFutures {
    pub fn new(params: TradetronBbFuturesParams) -> Self {
        Self {
            params,
            r1: None,
            s1: None,
            vix_ok: false,
            blocked: false,
            bars: Vec::new(),
            bucket: None,
            bucket_start: None,
            st_direction: None,
            side: None,
            peak: 0.0,
            stall_checked: false,
            last_peak_sample: None,
            last_exit: None,
            fade_stop: None,
            fade_target: None,
            fade_futures_entry: None,
            pending_tags: None,
            vix_last: None,
            vix_mean15: None,
            atr_history: Vec::new(),
        }
    }

    /// Reset per-session state. The 5m indicator series is intentionally preserved so the
    /// first signals of a session use the previous session's candles, as Tradetron does.
    pub fn start_session(
        &mut self,
        prior_hlc: Option<(f64, f64, f64)>,
        vix_closes: &[f64],
        blocked: bool,
    ) {
        self.side = None;
        self.peak = 0.0;
        self.stall_checked = false;
        self.last_peak_sample = None;
        self.last_exit = None;
        self.blocked = blocked;
        self.bucket = None;
        self.bucket_start = None;
        self.st_direction = None;
        self.fade_stop = None;
        self.fade_target = None;
        self.fade_futures_entry = None;
        if let Some((high, low, close)) =
            prior_hlc.filter(|(h, l, c)| h.is_finite() && l.is_finite() && c.is_finite() && h >= l)
        {
            let pivot = (high + low + close) / 3.0;
            self.r1 = Some(2.0 * pivot - low);
            self.s1 = Some(2.0 * pivot - high);
        } else {
            self.r1 = None;
            self.s1 = None;
        }
        let ratio_ok = vix_closes.len() >= 15
            && vix_closes.iter().all(|close| close.is_finite())
            && vix_closes.last().is_some_and(|last| {
                let mean = vix_closes[vix_closes.len() - 15..].iter().sum::<f64>() / 15.0;
                *last <= mean * self.params.vix_multiplier
            });
        let floor_ok = self.params.vix_floor > 0.0
            && vix_closes
                .last()
                .is_some_and(|last| last.is_finite() && *last < self.params.vix_floor);
        self.vix_ok = ratio_ok || floor_ok;
        if vix_closes.len() >= 15 && vix_closes.iter().all(|close| close.is_finite()) {
            self.vix_last = vix_closes.last().copied();
            self.vix_mean15 =
                Some(vix_closes[vix_closes.len() - 15..].iter().sum::<f64>() / 15.0);
        } else {
            self.vix_last = None;
            self.vix_mean15 = None;
        }
    }

    /// Indicator snapshot for the entry `on_bar` just returned; empty when no entry fired.
    pub fn take_pending_tags(&mut self) -> BTreeMap<String, serde_json::Value> {
        self.pending_tags.take().unwrap_or_default()
    }

    fn atr_sample(&self) -> Option<f64> {
        if self.bars.len() < 15 {
            return None;
        }
        let closes = self.bars.iter().map(|bar| bar.close).collect::<Vec<_>>();
        let highs = self.bars.iter().map(|bar| bar.high).collect::<Vec<_>>();
        let lows = self.bars.iter().map(|bar| bar.low).collect::<Vec<_>>();
        let close = *closes.last()?;
        if !close.is_finite() || close <= 0.0 {
            return None;
        }
        atr(&highs, &lows, &closes, 14).map(|value| value / close)
    }

    pub fn on_bar(
        &mut self,
        bar: &StrategyBar,
        position: Option<TradetronPositionView>,
    ) -> TradetronAction {
        let local = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute = local.time().num_seconds_from_midnight() / 60;
        let bucket = minute / 5;
        self.pending_tags = None;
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
                    self.bars.push(previous);
                    if self.bars.len() > 300 {
                        self.bars.drain(..self.bars.len() - 300);
                    }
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
        if completed {
            self.st_direction = self.compute_supertrend();
            if let Some(sample) = self.atr_sample() {
                self.atr_history.push(sample);
                if self.atr_history.len() > 500 {
                    self.atr_history.drain(..self.atr_history.len() - 500);
                }
            }
        }

        if let Some(position) = position {
            if self.side.is_none() {
                self.side = Some(position.side);
                self.peak = position.entry_price;
                self.stall_checked = false;
            }
            // The trailing peak is sampled on the configured cadence: 0 = every 1-minute mark,
            // >0 = only on wall-clock minute boundaries that are multiples of that value. The
            // deployed plan's Leg TSL used 5, i.e. the option premium's 5-minute high-water
            // mark; sampling it every minute cuts winners ~9pp earlier.
            let utc_minute = bar.candle.timestamp_utc.num_seconds_from_midnight() as i64 / 60;
            let peak_due = self.params.trailing_peak_minutes <= 0
                || utc_minute % self.params.trailing_peak_minutes == 0;
            if peak_due && position.mark_price.is_finite() && position.mark_price > 0.0 {
                self.peak = self.peak.max(position.mark_price);
                self.last_peak_sample = Some(bar.candle.timestamp_utc);
            }
            if let Some(reason) = self.exit_reason(bar, &position) {
                self.side = None;
                self.peak = 0.0;
                self.last_peak_sample = None;
                self.last_exit = Some(bar.candle.timestamp_utc);
                return TradetronAction::Exit(reason);
            }
            // One-shot stall check: a trade still below the floor `stall_minutes` after entry is
            // cut instead of waiting out the time stop. SL, target and trailing take precedence.
            if self.params.stall_minutes > 0
                && !self.stall_checked
                && (bar.candle.timestamp_utc - position.entry_time).num_minutes()
                    >= self.params.stall_minutes
            {
                self.stall_checked = true;
                if position.mark_price.is_finite()
                    && position.mark_price > 0.0
                    && position.mark_price < position.entry_price * self.params.stall_floor
                {
                    self.side = None;
                    self.peak = 0.0;
                    self.last_peak_sample = None;
                    self.last_exit = Some(bar.candle.timestamp_utc);
                    return TradetronAction::Exit("stall_exit");
                }
            }
            return TradetronAction::Hold;
        }
        self.side = None;
        self.peak = 0.0;
        self.stall_checked = false;
        self.last_peak_sample = None;
        if completed {
            // A fade order that never filled must not leave levels behind.
            self.fade_stop = None;
            self.fade_target = None;
            self.fade_futures_entry = None;
        }

        if !completed
            || self.r1.is_none()
            || self.s1.is_none()
            || !self.vix_ok
            || self.blocked
            || (minute as i64) < self.params.entry_start_minute
            || (minute as i64) > self.params.entry_end_minute
        {
            return TradetronAction::Hold;
        }
        if self.last_exit.is_some_and(|exit| {
            (bar.candle.timestamp_utc - exit).num_minutes() < self.params.reentry_cooldown_minutes
        }) {
            return TradetronAction::Hold;
        }
        let minimum = self
            .params
            .bb_period
            .max(self.params.rsi_period + 1)
            .max(self.params.st_period + 1)
            .max(self.params.adx_period + 2)
            .max(
                if self.params.volume_filter_mult > 0.0 || self.params.fade_enabled > 0.0 {
                    self.params.volume_sma_period
                } else {
                    0
                },
            )
            .max(self.params.atr_period + 1)
            .max(self.params.donchian_period);
        if self.bars.len() < minimum {
            return TradetronAction::Hold;
        }
        let closes = self.bars.iter().map(|bar| bar.close).collect::<Vec<_>>();
        let highs = self.bars.iter().map(|bar| bar.high).collect::<Vec<_>>();
        let lows = self.bars.iter().map(|bar| bar.low).collect::<Vec<_>>();
        // Compute channel bands (Bollinger default).
        let (upper, lower) = match self.params.channel_kind {
            ChannelKind::Bollinger => {
                let Some((u, l)) =
                    bollinger(&closes, self.params.bb_period, self.params.bb_deviation)
                else {
                    return TradetronAction::Hold;
                };
                (u, l)
            }
            ChannelKind::Keltner => {
                let Some((u, l)) = keltner(
                    &highs,
                    &lows,
                    &closes,
                    self.params.bb_period,
                    self.params.keltner_multiplier,
                ) else {
                    return TradetronAction::Hold;
                };
                (u, l)
            }
            ChannelKind::Donchian => {
                let Some((u, l)) = donchian(&highs, &lows, self.params.donchian_period) else {
                    return TradetronAction::Hold;
                };
                (u, l)
            }
            ChannelKind::Vwap => {
                let Some(vw) = vwap(&self.bars) else {
                    return TradetronAction::Hold;
                };
                (vw, vw)
            }
        };
        if self.params.fade_enabled > 0.0 && self.params.fade_only > 0.0 {
            let volumes: Vec<u64> = self.bars.iter().map(|b| b.volume).collect();
            let Some(vol_avg) = volume_sma(&volumes, self.params.volume_sma_period) else {
                return TradetronAction::Hold;
            };
            let last_vol = *volumes.last().unwrap_or(&0) as f64;
            let last = self.bars.last().expect("minimum bars checked");
            let mid = (last.high + last.low) / 2.0;
            let vol_ok = last_vol > vol_avg * self.params.fade_volume_mult;
            // Failed upper pierce: high took the band, close fell back into the lower half.
            let fade_short = last.high > upper && last.close < upper && last.close < mid && vol_ok;
            // Failed lower pierce: low took the band, close recovered into the upper half.
            let fade_long = last.low < lower && last.close > lower && last.close > mid && vol_ok;
            if fade_short != fade_long {
                let Some(atr_pct) = self.atr_pct(&highs, &lows, &closes) else {
                    return TradetronAction::Hold;
                };
                let atr = atr_pct * last.close;
                self.fade_futures_entry = Some(last.close);
                if fade_short {
                    self.fade_stop =
                        Some(last.close + atr * self.params.fade_atr_stop_mult);
                    self.fade_target =
                        Some(last.close - atr * self.params.fade_atr_target_mult);
                    return TradetronAction::EnterShort;
                }
                self.fade_stop = Some(last.close - atr * self.params.fade_atr_stop_mult);
                self.fade_target = Some(last.close + atr * self.params.fade_atr_target_mult);
                return TradetronAction::EnterLong;
            }
            return TradetronAction::Hold;
        }
        let Some(rsi) = rsi(&closes, self.params.rsi_period) else {
            return TradetronAction::Hold;
        };
        let Some(trend) = self.direction(&highs, &lows, &closes) else {
            return TradetronAction::Hold;
        };
        // ADX filter when adx_period > 0.
        if self.params.adx_period > 0 {
            let Some(adx_val) = adx(&highs, &lows, &closes, self.params.adx_period) else {
                return TradetronAction::Hold;
            };
            if adx_val < self.params.adx_threshold {
                return TradetronAction::Hold;
            }
        }
        // Volume filter: entries require volume > vol_sma * mult when mult > 0.
        if self.params.volume_filter_mult > 0.0 {
            let volumes: Vec<u64> = self.bars.iter().map(|b| b.volume).collect();
            let Some(vol_avg) = volume_sma(&volumes, self.params.volume_sma_period) else {
                return TradetronAction::Hold;
            };
            let last_vol = *volumes.last().unwrap_or(&0) as f64;
            if last_vol <= vol_avg * self.params.volume_filter_mult {
                return TradetronAction::Hold;
            }
        }
        // Volume/range agreement gate: a volume spike without a wide bar (absorption) or a wide
        // bar without a volume spike (thin move) both lose; only agreement trades. Uses the same
        // volume ratio and ATR expressions as the `volume_ratio` / `atr_pct` entry tags.
        if self.params.vol_range_agree > 0.0 {
            let volumes: Vec<u64> = self.bars.iter().map(|b| b.volume).collect();
            let vol_avg = volume_sma(&volumes, self.params.volume_sma_period.max(1))
                .filter(|average| *average > 0.0);
            let last = self.bars.last().expect("minimum bars checked");
            let ratio = vol_avg.map_or(0.0, |average| *volumes.last().unwrap_or(&0) as f64 / average);
            if let Some(atr_value) = self.atr_sample().map(|fraction| fraction * last.close) {
                if atr_value > 0.0 {
                    let spike = ratio > self.params.vol_range_volume_mult;
                    let wide = (last.high - last.low) / atr_value > self.params.vol_range_atr_mult;
                    if spike != wide {
                        return TradetronAction::Hold;
                    }
                }
            }
        }
        let close = *closes.last().expect("minimum bars checked");
        // Fake-breakout veto: skip entry when a breakout bar shows low
        // volume, a new price extreme without volume confirmation, and a
        // close barely beyond the band.
        if self.params.fake_breakout_veto > 0.0 {
            let volumes: Vec<u64> = self.bars.iter().map(|b| b.volume).collect();
            let Some(vol_avg) = volume_sma(&volumes, self.params.volume_sma_period) else {
                return TradetronAction::Hold;
            };
            let last_vol = *volumes.last().unwrap_or(&0) as f64;
            let long_break = close > upper;
            let short_break = close < lower;
            if long_break || short_break {
                let low_vol = last_vol < vol_avg * self.params.fake_breakout_vol_ratio;
                let band_width = (upper - lower).abs().max(1e-9);
                let barely_beyond = if long_break {
                    (close - upper).abs() / band_width < self.params.fake_breakout_close_frac
                } else {
                    (lower - close).abs() / band_width < self.params.fake_breakout_close_frac
                };
                // New high / low check: the current high/low made a new extreme.
                let last_high = *highs.last().unwrap_or(&close);
                let last_low = *lows.last().unwrap_or(&close);
                let prev_high = highs[highs.len().saturating_sub(2)];
                let prev_low = lows[lows.len().saturating_sub(2)];
                let new_extreme = (long_break && last_high > prev_high)
                    || (short_break && last_low < prev_low);
                if low_vol && new_extreme && barely_beyond {
                    return TradetronAction::Hold;
                }
            }
        }
        let mut long = close > upper
            && close > self.r1.expect("checked")
            && trend > 0
            && rsi > self.params.rsi_long;
        let mut short = close < lower
            && close < self.s1.expect("checked")
            && trend < 0
            && rsi < self.params.rsi_short;
        if (long || short) && self.params.ema_period > 0 {
            let Some(ema) = ema_last(&closes, self.params.ema_period) else {
                return TradetronAction::Hold;
            };
            long &= close > ema;
            short &= close < ema;
        }
        if (long || short) && self.params.min_atr_pct > 0.0 {
            let Some(atr_pct) = self.atr_pct(&highs, &lows, &closes) else {
                return TradetronAction::Hold;
            };
            if atr_pct < self.params.min_atr_pct {
                return TradetronAction::Hold;
            }
        }
        if (long || short) && self.params.penetration_veto_hi > self.params.penetration_veto_lo {
            let band_width = (upper - lower).abs().max(1e-9);
            let penetration = if long {
                (close - upper) / band_width
            } else {
                (lower - close) / band_width
            };
            if penetration >= self.params.penetration_veto_lo
                && penetration <= self.params.penetration_veto_hi
            {
                return TradetronAction::Hold;
            }
        }
        if long {
            self.pending_tags = Some(self.entry_tags(
                &closes,
                &highs,
                &lows,
                upper,
                lower,
                close,
                rsi,
                trend,
                minute as i64,
                bar.candle.timestamp_utc,
                "channel_break_long",
            ));
            return TradetronAction::EnterLong;
        }
        if short {
            self.pending_tags = Some(self.entry_tags(
                &closes,
                &highs,
                &lows,
                upper,
                lower,
                close,
                rsi,
                trend,
                minute as i64,
                bar.candle.timestamp_utc,
                "channel_break_short",
            ));
            return TradetronAction::EnterShort;
        }
        TradetronAction::Hold
    }

    /// Everything the signal looked at on the entry bar, as trade tags so `trades.parquet`
    /// can be pivoted without replaying the cache.
    #[allow(clippy::too_many_arguments)]
    fn entry_tags(
        &self,
        closes: &[f64],
        highs: &[f64],
        lows: &[f64],
        upper: f64,
        lower: f64,
        close: f64,
        rsi_value: f64,
        trend: i8,
        minute: i64,
        timestamp: DateTime<Utc>,
        entry_reason: &str,
    ) -> BTreeMap<String, serde_json::Value> {
        let mut tags = BTreeMap::new();
        let mut put = |key: &str, value: serde_json::Value| {
            tags.insert(key.to_owned(), value);
        };
        let channel = match self.params.channel_kind {
            ChannelKind::Bollinger => "bollinger",
            ChannelKind::Keltner => "keltner",
            ChannelKind::Donchian => "donchian",
            ChannelKind::Vwap => "vwap",
        };
        let last = self.bars.last().copied();
        let volumes = self.bars.iter().map(|bar| bar.volume).collect::<Vec<_>>();
        let vol_avg = volume_sma(&volumes, self.params.volume_sma_period.max(1))
            .filter(|average| *average > 0.0);
        let last_volume = volumes.last().copied().unwrap_or(0) as f64;
        let atr_pct = self.atr_sample();
        let atr_avg = if self.atr_history.is_empty() {
            None
        } else {
            Some(self.atr_history.iter().sum::<f64>() / self.atr_history.len() as f64)
        };
        let atr_pctl = atr_pct.map(|value| {
            let below = self.atr_history.iter().filter(|sample| **sample < value).count();
            below as f64 / self.atr_history.len().max(1) as f64
        });
        let vwap_now = vwap(&self.bars);
        let adx_value = adx(highs, lows, closes, self.params.adx_period.max(1));
        let local = timestamp.with_timezone(&Kolkata);
        let dow = local.format("%u").to_string().parse::<i64>().unwrap_or(0);
        let band_width = (upper - lower).max(1e-9);
        put("signal_indicator", serde_json::json!(channel));
        put("timeframe", serde_json::json!("5minute"));
        if let Some(last) = last {
            put("signal_candle_high", serde_json::json!(last.high));            put("signal_candle_low", serde_json::json!(last.low));
            put("signal_candle_close", serde_json::json!(last.close));
            put("signal_candle_volume", serde_json::json!(last.volume));
        }
        put("entry_reason", serde_json::json!(entry_reason));
        put("vix", serde_json::json!(self.vix_last.unwrap_or(0.0)));
        put("vix_mean15", serde_json::json!(self.vix_mean15.unwrap_or(0.0)));
        put("channel_upper", serde_json::json!(upper));
        put("channel_lower", serde_json::json!(lower));
        put("channel_mid", serde_json::json!((upper + lower) / 2.0));
        put(
            "channel_pos",
            serde_json::json!((close - lower) / band_width),
        );
        put(
            "channel_width_pct",
            serde_json::json!(band_width / close * 100.0),
        );
        put("atr_pct", serde_json::json!(atr_pct.unwrap_or(0.0) * 100.0));
        put(
            "atr_vs_avg",
            serde_json::json!(match (atr_pct, atr_avg) {
                (Some(value), Some(average)) if average > 0.0 => value / average,
                _ => 0.0,
            }),
        );
        put("atr_pctl", serde_json::json!(atr_pctl.unwrap_or(0.0)));
        put(
            "vwap_dist_pct",
            serde_json::json!(vwap_now.map_or(0.0, |value| (close - value) / value * 100.0)),
        );
        put(
            "volume_ratio",
            serde_json::json!(vol_avg.map_or(0.0, |average| last_volume / average)),
        );
        put("rsi", serde_json::json!(rsi_value));
        put("st_dir", serde_json::json!(trend));
        put(
            "r1_dist_pct",
            serde_json::json!(self.r1.map_or(0.0, |value| (close - value) / close * 100.0)),
        );
        put(
            "s1_dist_pct",
            serde_json::json!(self.s1.map_or(0.0, |value| (close - value) / close * 100.0)),
        );
        put("adx", serde_json::json!(adx_value.unwrap_or(0.0)));
        put("minutes_from_open", serde_json::json!(minute - 555));
        put("dow", serde_json::json!(dow));
        put("bars_len", serde_json::json!(self.bars.len()));
        tags
    }

    fn direction(&self, highs: &[f64], lows: &[f64], closes: &[f64]) -> Option<i8> {
        match self.params.st_kind {
            StKind::Sma => supertrend_sma_direction(
                highs,
                lows,
                closes,
                self.params.st_period,
                self.params.st_multiplier,
            ),
            StKind::Atr => supertrend_direction(
                highs,
                lows,
                closes,
                self.params.st_period,
                self.params.st_multiplier,
            ),
        }
    }

    fn atr_pct(&self, highs: &[f64], lows: &[f64], closes: &[f64]) -> Option<f64> {
        let period = self.params.atr_period;
        if period == 0 || closes.len() < period + 1 {
            return None;
        }
        let close = *closes.last()?;
        if !close.is_finite() || close <= 0.0 {
            return None;
        }
        let sum = (closes.len() - period..closes.len())
            .map(|index| {
                (highs[index] - lows[index])
                    .max((highs[index] - closes[index - 1]).abs())
                    .max((lows[index] - closes[index - 1]).abs())
            })
            .sum::<f64>();
        Some(sum / period as f64 / close)
    }

    fn compute_supertrend(&self) -> Option<i8> {
        let closes = self.bars.iter().map(|bar| bar.close).collect::<Vec<_>>();
        let highs = self.bars.iter().map(|bar| bar.high).collect::<Vec<_>>();
        let lows = self.bars.iter().map(|bar| bar.low).collect::<Vec<_>>();
        self.direction(&highs, &lows, &closes)
    }

    fn exit_reason(
        &self,
        bar: &StrategyBar,
        position: &TradetronPositionView,
    ) -> Option<&'static str> {
        if let (Some(stop), Some(target)) = (self.fade_stop, self.fade_target) {
            let mark = bar.candle.close;
            let stop_hit = match position.side {
                SignalSide::Long => mark <= stop,
                SignalSide::Short => mark >= stop,
            };
            if stop_hit {
                return Some("fade_stop");
            }
            let target_hit = match position.side {
                SignalSide::Long => mark >= target,
                SignalSide::Short => mark <= target,
            };
            if target_hit {
                return Some("fade_target");
            }
            if position.mark_price.is_finite()
                && position.mark_price > 0.0
                && position.mark_price <= position.entry_price * self.params.fade_premium_stop
            {
                return Some("fade_premium_stop");
            }
            if (bar.candle.timestamp_utc - position.entry_time).num_minutes()
                >= self.params.fade_max_hold_minutes
            {
                return Some("fade_time_stop");
            }
            return None;
        }
        let st_flip = match (position.side, self.st_direction) {
            (SignalSide::Long, Some(direction)) => direction < 0,
            (SignalSide::Short, Some(direction)) => direction > 0,
            _ => false,
        };
        if st_flip {
            return Some("supertrend_flip");
        }
        if position.mark_price.is_finite() && position.mark_price > 0.0 {
            if position.mark_price <= position.entry_price * self.params.stop_loss {
                return Some("stop_loss");
            }
            if position.mark_price >= position.entry_price * self.params.target {
                return Some("target");
            }
            if self.params.trailing_stop > 0.0
                && position.entry_price > 0.0
                && self.peak / position.entry_price - 1.0 >= self.params.trailing_stop
            {
                // Tradetron Leg TSL (tsl-pct, activate 8, lock 0, step 1/1): the stop starts
                // at breakeven once armed, then rides this far behind the peak premium.
                let peak_gain = self.peak / position.entry_price - 1.0;
                let locked = (peak_gain - self.params.trailing_stop).max(0.0);
                if position.mark_price <= position.entry_price * (1.0 + locked) {
                    return Some("trailing_stop");
                }
            }
        }
        if (bar.candle.timestamp_utc - position.entry_time).num_minutes()
            >= self.params.max_hold_minutes
        {
            return Some("time_stop");
        }
        None
    }
}

#[cfg(test)]
mod tradetron_tests {
    use super::*;
    use chrono::TimeZone;

    fn strategy_bar(minute: u32, high: f64, low: f64, close: f64) -> StrategyBar {
        let timestamp = Utc.with_ymd_and_hms(2025, 8, 1, 3, 45, 0).unwrap()
            + chrono::Duration::minutes(minute as i64);
        StrategyBar {
            instrument: "NFO_TEST".into(),
            candle: bhav_data::market_data::Candle {
                timestamp_utc: timestamp,
                open: close,
                high,
                low,
                close,
                volume: 1,
            },
            trading_date: chrono::NaiveDate::from_ymd_opt(2025, 8, 1).unwrap(),
        }
    }

    fn vix_gate(floor: f64, closes: &[f64]) -> bool {
        let params = TradetronBbFuturesParams { vix_floor: floor, ..Default::default() };
        let mut signal = TradetronBbFutures::new(params);
        signal.start_session(None, closes, false);
        signal.vix_ok
    }

    #[test]
    fn vix_floor_passes_a_low_close_even_when_the_ratio_rule_fails() {
        let mut closes = vec![12.0; 14];
        closes.push(14.0); // 14 > 1.05 * mean(~12.13): ratio rule fails, 14 < 15
        assert!(!vix_gate(0.0, &closes));
        assert!(vix_gate(15.0, &closes));
    }

    #[test]
    fn vix_floor_does_not_override_a_high_close() {
        let mut closes = vec![16.0; 14];
        closes.push(20.0);
        assert!(!vix_gate(15.0, &closes));
        assert!(vix_gate(15.0, &[16.0; 15]), "ratio rule still passes on its own");
    }

    #[test]
    fn one_minute_bars_aggregate_into_five_minute_bars() {
        let mut signal = TradetronBbFutures::new(TradetronBbFuturesParams::default());
        signal.start_session(None, &[], false);
        for minute in 0..5 {
            signal.on_bar(&strategy_bar(minute, 101.0, 99.0, 100.0), None);
        }
        signal.on_bar(&strategy_bar(5, 103.0, 102.0, 102.5), None);
        assert_eq!(signal.bars.len(), 1);
        assert_eq!(signal.bars[0].high, 101.0);
        assert_eq!(signal.bars[0].low, 99.0);
        assert_eq!(signal.bars[0].close, 100.0);
    }

    #[test]
    fn breakout_bucket_enters_long_after_indicators_warm_up() {
        let mut signal = TradetronBbFutures::new(TradetronBbFuturesParams::default());
        signal.bars = vec![
            FiveMinuteBar {
                high: 100.0,
                low: 99.0,
                close: 100.0,
                volume: 1,
            };
            30
        ];
        signal.bucket = Some(FiveMinuteBar {
            high: 120.0,
            low: 119.0,
            close: 120.0,
            volume: 1000,
        });
        signal.bucket_start = Some(5);
        signal.r1 = Some(90.0);
        signal.s1 = Some(80.0);
        signal.vix_ok = true;
        let action = signal.on_bar(&strategy_bar(30, 121.0, 119.5, 120.5), None);
        assert_eq!(action, TradetronAction::EnterLong);
    }

    #[test]
    fn premium_exits_follow_tradetron_thresholds() {
        let mut signal = TradetronBbFutures::new(TradetronBbFuturesParams::default());
        signal.st_direction = Some(1);
        let bar = strategy_bar(10, 100.0, 100.0, 100.0);
        let position = |mark: f64| TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: mark,
            entry_time: bar.candle.timestamp_utc - chrono::Duration::minutes(1),
        };
        assert_eq!(signal.exit_reason(&bar, &position(84.9)), Some("stop_loss"));
        assert_eq!(signal.exit_reason(&bar, &position(135.1)), Some("target"));
        signal.peak = 110.0;
        assert_eq!(
            signal.exit_reason(&bar, &position(100.0)),
            Some("trailing_stop")
        );
        signal.peak = 105.0;
        assert_eq!(signal.exit_reason(&bar, &position(97.0)), None);
        signal.peak = 100.0;
        let timed = TradetronPositionView {
            entry_time: bar.candle.timestamp_utc - chrono::Duration::minutes(20),
            ..position(100.0)
        };
        assert_eq!(signal.exit_reason(&bar, &timed), Some("time_stop"));
    }

    fn breakout_fixture(params: TradetronBbFuturesParams) -> TradetronBbFutures {
        let mut signal = TradetronBbFutures::new(params);
        signal.bars = vec![
            FiveMinuteBar {
                high: 100.0,
                low: 99.0,
                close: 100.0,
                volume: 1,
            };
            30
        ];
        signal.bucket = Some(FiveMinuteBar {
            high: 120.0,
            low: 119.0,
            close: 120.0,
            volume: 1000,
        });
        signal.bucket_start = Some(5);
        signal.r1 = Some(90.0);
        signal.s1 = Some(80.0);
        signal.vix_ok = true;
        signal
    }

    #[test]
    fn vol_range_gate_is_off_by_default() {
        let mut signal = breakout_fixture(TradetronBbFuturesParams::default());
        let action = signal.on_bar(&strategy_bar(30, 121.0, 119.5, 120.5), None);
        assert_eq!(action, TradetronAction::EnterLong);
    }

    #[test]
    fn vol_range_gate_skips_volume_spike_on_a_narrow_bar() {
        // Fixture signal bar: volume ratio ~50x (spike) but range well under 1.5 ATR (narrow).
        let params = TradetronBbFuturesParams {
            vol_range_agree: 1.0,
            ..TradetronBbFuturesParams::default()
        };
        let mut signal = breakout_fixture(params);
        let action = signal.on_bar(&strategy_bar(30, 121.0, 119.5, 120.5), None);
        assert_eq!(action, TradetronAction::Hold);
    }

    #[test]
    fn vol_range_gate_skips_wide_bar_without_volume_spike() {
        let params = TradetronBbFuturesParams {
            vol_range_agree: 1.0,
            vol_range_volume_mult: 1000.0,
            vol_range_atr_mult: 0.1,
            ..TradetronBbFuturesParams::default()
        };
        let mut signal = breakout_fixture(params);
        let action = signal.on_bar(&strategy_bar(30, 121.0, 119.5, 120.5), None);
        assert_eq!(action, TradetronAction::Hold);
    }

    #[test]
    fn vol_range_gate_trades_when_volume_and_range_agree() {
        let params = TradetronBbFuturesParams {
            vol_range_agree: 1.0,
            vol_range_atr_mult: 0.1,
            ..TradetronBbFuturesParams::default()
        };
        let mut signal = breakout_fixture(params);
        let action = signal.on_bar(&strategy_bar(30, 121.0, 119.5, 120.5), None);
        assert_eq!(action, TradetronAction::EnterLong);
    }

    fn stall_step(
        signal: &mut TradetronBbFutures,
        minutes_since_entry: i64,
        mark: f64,
    ) -> TradetronAction {
        let bar = strategy_bar(10, 100.0, 100.0, 100.0);
        let position = TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: mark,
            entry_time: bar.candle.timestamp_utc - chrono::Duration::minutes(minutes_since_entry),
        };
        signal.on_bar(&bar, Some(position))
    }

    fn stall_params() -> TradetronBbFuturesParams {
        TradetronBbFuturesParams {
            stall_minutes: 5,
            stall_floor: 0.90,
            ..TradetronBbFuturesParams::default()
        }
    }

    #[test]
    fn stall_exit_waits_for_the_configured_minutes() {
        let mut signal = TradetronBbFutures::new(stall_params());
        assert_eq!(stall_step(&mut signal, 4, 89.0), TradetronAction::Hold);
    }

    #[test]
    fn stall_exit_cuts_a_trade_below_the_floor_at_the_configured_minute() {
        let mut signal = TradetronBbFutures::new(stall_params());
        assert_eq!(
            stall_step(&mut signal, 5, 89.0),
            TradetronAction::Exit("stall_exit")
        );
    }

    #[test]
    fn stall_exit_is_one_shot() {
        let mut signal = TradetronBbFutures::new(stall_params());
        assert_eq!(stall_step(&mut signal, 5, 95.0), TradetronAction::Hold);
        // Later drop below the floor (above the 15% stop) must not trigger the stall exit.
        assert_eq!(stall_step(&mut signal, 6, 88.0), TradetronAction::Hold);
    }

    #[test]
    fn stall_exit_is_off_by_default() {
        let mut signal = TradetronBbFutures::new(TradetronBbFuturesParams::default());
        assert_eq!(stall_step(&mut signal, 5, 89.0), TradetronAction::Hold);
    }

    #[test]
    fn stall_exit_yields_to_the_stop_loss() {
        let mut signal = TradetronBbFutures::new(stall_params());
        assert_eq!(
            stall_step(&mut signal, 5, 80.0),
            TradetronAction::Exit("stop_loss")
        );
    }

    fn fade_fixture(params: TradetronBbFuturesParams) -> TradetronBbFutures {
        let mut signal = TradetronBbFutures::new(params);
        signal.start_session(None, &[], false);
        signal.vix_ok = true;
        signal.r1 = Some(0.0);
        signal.s1 = Some(0.0);
        signal.bars = vec![
            FiveMinuteBar {
                high: 100.0,
                low: 99.0,
                close: 100.0,
                volume: 100,
            };
            30
        ];
        signal
    }

    fn fade_params() -> TradetronBbFuturesParams {
        TradetronBbFuturesParams {
            fade_enabled: 1.0,
            fade_only: 1.0,
            fade_volume_mult: 1.5,
            fade_atr_stop_mult: 1.0,
            fade_atr_target_mult: 1.5,
            fade_max_hold_minutes: 60,
            fade_premium_stop: 0.80,
            ..TradetronBbFuturesParams::default()
        }
    }

    #[test]
    fn fade_short_on_failed_upper_pierce() {
        let mut signal = fade_fixture(fade_params());
        signal.bucket = Some(FiveMinuteBar {
            high: 120.0,
            low: 99.0,
            close: 99.9,
            volume: 1000,
        });
        signal.bucket_start = Some(5);
        let action = signal.on_bar(&strategy_bar(30, 101.0, 99.5, 100.5), None);
        assert_eq!(action, TradetronAction::EnterShort);
        let stop = signal.fade_stop.expect("stop armed");
        let target = signal.fade_target.expect("target armed");
        assert!(stop > 99.9, "stop {stop} should be above the close");
        assert!(target < 99.9, "target {target} should be below the close");
    }

    #[test]
    fn fade_long_on_failed_lower_pierce() {
        let mut signal = fade_fixture(fade_params());
        signal.bucket = Some(FiveMinuteBar {
            high: 101.0,
            low: 80.0,
            close: 100.1,
            volume: 1000,
        });
        signal.bucket_start = Some(5);
        let action = signal.on_bar(&strategy_bar(30, 100.5, 99.5, 100.0), None);
        assert_eq!(action, TradetronAction::EnterLong);
        let stop = signal.fade_stop.expect("stop armed");
        let target = signal.fade_target.expect("target armed");
        assert!(stop < 100.1, "stop {stop} should be below the close");
        assert!(target > 100.1, "target {target} should be above the close");
    }

    #[test]
    fn fade_only_suppresses_base_breakout() {
        let mut signal = TradetronBbFutures::new(fade_params());
        signal.bars = vec![
            FiveMinuteBar {
                high: 100.0,
                low: 99.0,
                close: 100.0,
                volume: 1,
            };
            30
        ];
        signal.bucket = Some(FiveMinuteBar {
            high: 120.0,
            low: 119.0,
            close: 120.0,
            volume: 1000,
        });
        signal.bucket_start = Some(5);
        signal.r1 = Some(90.0);
        signal.s1 = Some(80.0);
        signal.vix_ok = true;
        let action = signal.on_bar(&strategy_bar(30, 121.0, 119.5, 120.5), None);
        assert_eq!(action, TradetronAction::Hold);
    }

    #[test]
    fn fade_short_exits_at_stop_and_target() {
        let mut signal = TradetronBbFutures::new(TradetronBbFuturesParams::default());
        signal.fade_stop = Some(102.0);
        signal.fade_target = Some(96.0);
        let stop_bar = strategy_bar(10, 100.0, 100.0, 103.0);
        let position = |mark: f64, side: SignalSide| TradetronPositionView {
            side,
            entry_price: 100.0,
            mark_price: mark,
            entry_time: stop_bar.candle.timestamp_utc - chrono::Duration::minutes(1),
        };
        assert_eq!(
            signal.exit_reason(&stop_bar, &position(100.0, SignalSide::Short)),
            Some("fade_stop")
        );
        let target_bar = strategy_bar(11, 100.0, 100.0, 95.0);
        assert_eq!(
            signal.exit_reason(&target_bar, &position(100.0, SignalSide::Short)),
            Some("fade_target")
        );
    }

    #[test]
    fn fade_exits_at_premium_and_time_stop() {
        let mut signal = TradetronBbFutures::new(TradetronBbFuturesParams::default());
        signal.fade_stop = Some(50.0);
        signal.fade_target = Some(200.0);
        let bar = strategy_bar(10, 100.0, 100.0, 100.0);
        let position = TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 79.0,
            entry_time: bar.candle.timestamp_utc - chrono::Duration::minutes(1),
        };
        assert_eq!(
            signal.exit_reason(&bar, &position),
            Some("fade_premium_stop")
        );
        let timed = TradetronPositionView {
            mark_price: 100.0,
            entry_time: bar.candle.timestamp_utc - chrono::Duration::minutes(61),
            ..position
        };
        assert_eq!(signal.exit_reason(&bar, &timed), Some("fade_time_stop"));
    }
}
