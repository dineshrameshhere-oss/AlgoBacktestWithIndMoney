//! Rust translation of `dd_nifty_pivot_bb_supertrend_rsi`'s indicator and signal rules.

use crate::{
    engine::StrategyBar,
    indicators::{bollinger, rsi, supertrend_direction},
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
