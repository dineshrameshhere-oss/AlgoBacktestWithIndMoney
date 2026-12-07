//! 24 viral non-OBV/non-BB fast scalping strategies with MTF (1m/3m/5m) aggregation,
//! sweep-first / CLV anti-baiter entry filters, and 1m close-confirmed + breakeven-lock exits.

use std::collections::BTreeMap;

use chrono::{NaiveDate, Timelike};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    engine::StrategyBar,
    indicators::{adx, atr, clv, ema_last, keltner, rsi, supertrend_direction, vwap},
    strategy::{FiveMinuteBar, SignalSide, TradetronAction, TradetronPositionView},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FastScalpKind {
    UtBot,
    SupertrendFast,
    PivotSt,
    TrinityAdxEma,
    Precision1m,
    Ema915,
    Ema5Toxic,
    Ema200Pa,
    MacdSma200,
    Ichimoku1m,
    WaveTrend,
    WilliamsMacd,
    StochRsi,
    CciStoch,
    KeltnerMacd,
    EvwmaVwap,
    TurtleSoup,
    MsbOb,
    Fvg1m,
    Sfs5Flow,
    DualMom,
    VwapClimax,
    Mtf5m1m,
    PaPressure,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct FastScalpParams {
    pub kind: FastScalpKind,
    pub tp_mult: f64,
    pub sl_mult: f64,
    pub catastrophe_sl_mult: f64,
    pub trail_arm_pct: f64,
    pub trail_lock_pct: f64,
    pub trail_step_pct: f64,
    pub max_hold_minutes: i64,
    pub cooldown_minutes: i64,
    pub max_entries_per_day: usize,
    pub entry_start_minute: u32,
    pub entry_end_minute: u32,
}

impl FastScalpParams {
    fn base(
        kind: FastScalpKind,
        tp_mult: f64,
        sl_mult: f64,
        max_hold_minutes: i64,
        cooldown_minutes: i64,
    ) -> Self {
        Self {
            kind,
            tp_mult,
            sl_mult,
            catastrophe_sl_mult: 0.965,
            trail_arm_pct: 0.01,
            trail_lock_pct: 0.0025,
            trail_step_pct: 0.005,
            max_hold_minutes,
            cooldown_minutes,
            max_entries_per_day: 12,
            entry_start_minute: 560, // 09:20 IST
            entry_end_minute: 910,   // 15:10 IST
        }
    }
}

pub fn fast_scalp_variants() -> Vec<(&'static str, FastScalpParams)> {
    use FastScalpKind as K;
    vec![
        ("fs_ut_bot", FastScalpParams::base(K::UtBot, 1.03, 0.985, 6, 3)),
        ("fs_supertrend_fast", FastScalpParams::base(K::SupertrendFast, 1.03, 0.985, 6, 3)),
        ("fs_pivot_st", FastScalpParams::base(K::PivotSt, 1.035, 0.985, 7, 4)),
        ("fs_trinity_adx_ema", FastScalpParams::base(K::TrinityAdxEma, 1.03, 0.985, 6, 3)),
        ("fs_precision_1m", FastScalpParams::base(K::Precision1m, 1.035, 0.98, 7, 4)),
        ("fs_ema_9_15", FastScalpParams::base(K::Ema915, 1.03, 0.985, 5, 3)),
        ("fs_ema5_toxic", FastScalpParams::base(K::Ema5Toxic, 1.025, 0.99, 5, 3)),
        ("fs_ema200_pa", FastScalpParams::base(K::Ema200Pa, 1.03, 0.985, 6, 3)),
        ("fs_macd_sma200", FastScalpParams::base(K::MacdSma200, 1.03, 0.985, 6, 4)),
        ("fs_ichimoku_1m", FastScalpParams::base(K::Ichimoku1m, 1.035, 0.985, 7, 4)),
        ("fs_wavetrend", FastScalpParams::base(K::WaveTrend, 1.03, 0.985, 6, 3)),
        ("fs_williams_macd", FastScalpParams::base(K::WilliamsMacd, 1.03, 0.985, 6, 4)),
        ("fs_stoch_rsi", FastScalpParams::base(K::StochRsi, 1.025, 0.99, 5, 3)),
        ("fs_cci_stoch", FastScalpParams::base(K::CciStoch, 1.035, 0.985, 7, 4)),
        ("fs_keltner_macd", FastScalpParams::base(K::KeltnerMacd, 1.03, 0.985, 6, 3)),
        ("fs_evwma_vwap", FastScalpParams::base(K::EvwmaVwap, 1.03, 0.985, 6, 3)),
        ("fs_turtle_soup", FastScalpParams::base(K::TurtleSoup, 1.035, 0.985, 6, 3)),
        ("fs_msb_ob", FastScalpParams::base(K::MsbOb, 1.04, 0.98, 8, 4)),
        ("fs_fvg_1m", FastScalpParams::base(K::Fvg1m, 1.03, 0.985, 6, 3)),
        ("fs_sfs5_flow", FastScalpParams::base(K::Sfs5Flow, 1.03, 0.985, 6, 3)),
        ("fs_dual_mom", FastScalpParams::base(K::DualMom, 1.03, 0.985, 5, 3)),
        ("fs_vwap_climax", FastScalpParams::base(K::VwapClimax, 1.035, 0.985, 6, 3)),
        ("fs_mtf_5m_1m", FastScalpParams::base(K::Mtf5m1m, 1.04, 0.98, 8, 4)),
        ("fs_pa_pressure", FastScalpParams::base(K::PaPressure, 1.025, 0.99, 5, 3)),
    ]
}

#[derive(Clone, Debug)]
pub struct FastScalpSignal {
    pub side: SignalSide,
    pub indicator: String,
    pub timeframe: String,
    pub signal_candle_open: f64,
    pub signal_candle_high: f64,
    pub signal_candle_low: f64,
    pub signal_candle_close: f64,
    pub signal_candle_volume: f64,
    pub entry_reason: String,
    pub baiter_filter: String,
    pub vix: f64,
}

impl FastScalpSignal {
    pub fn to_tags(&self) -> BTreeMap<String, Value> {
        let mut tags = BTreeMap::new();
        tags.insert("signal_indicator".to_owned(), json!(self.indicator));
        tags.insert("timeframe".to_owned(), json!(self.timeframe));
        tags.insert("signal_candle_open".to_owned(), json!(self.signal_candle_open));
        tags.insert("signal_candle_high".to_owned(), json!(self.signal_candle_high));
        tags.insert("signal_candle_low".to_owned(), json!(self.signal_candle_low));
        tags.insert("signal_candle_close".to_owned(), json!(self.signal_candle_close));
        tags.insert("signal_candle_volume".to_owned(), json!(self.signal_candle_volume));
        tags.insert("entry_reason".to_owned(), json!(self.entry_reason));
        tags.insert("baiter_filter".to_owned(), json!(self.baiter_filter));
        tags.insert("vix".to_owned(), json!(self.vix));
        tags
    }
}

#[derive(Clone, Copy, Debug)]
struct OhlcvBar {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: u64,
    minute_of_day: u32,
}

impl OhlcvBar {
    fn as_five_min(&self) -> FiveMinuteBar {
        FiveMinuteBar {
            high: self.high,
            low: self.low,
            close: self.close,
            volume: self.volume,
        }
    }
}

struct BarAggregator {
    period_minutes: u32,
    current_date: Option<NaiveDate>,
    bucket_id: Option<u32>,
    building: Option<OhlcvBar>,
    completed: Vec<OhlcvBar>,
}

impl BarAggregator {
    fn new(period_minutes: u32) -> Self {
        Self {
            period_minutes,
            current_date: None,
            bucket_id: None,
            building: None,
            completed: Vec::new(),
        }
    }

    fn reset_session(&mut self, date: NaiveDate) {
        if self.current_date != Some(date) {
            self.current_date = Some(date);
            self.bucket_id = None;
            self.building = None;
        }
    }

    /// Push a 1m bar; returns `true` when a completed `period_minutes` bar closes.
    fn push(&mut self, date: NaiveDate, minute_of_day: u32, bar: OhlcvBar) -> bool {
        self.reset_session(date);
        let id = minute_of_day / self.period_minutes;
        let mut closed = false;
        if let Some(prev_id) = self.bucket_id
            && prev_id != id
            && let Some(finished) = self.building.take()
        {
            self.completed.push(finished);
            if self.completed.len() > 400 {
                self.completed.drain(0..100);
            }
            closed = true;
        }
        self.bucket_id = Some(id);
        self.building = Some(match self.building {
            Some(mut cur) => {
                cur.high = cur.high.max(bar.high);
                cur.low = cur.low.min(bar.low);
                cur.close = bar.close;
                cur.volume = cur.volume.saturating_add(bar.volume);
                cur
            }
            None => bar,
        });
        closed
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveTrade {
    entry_premium: f64,
    sl_premium: f64,
    tp_premium: f64,
    peak_premium: f64,
    trailing_active: bool,
    entry_time: i64,
}

pub struct FastScalpEngine {
    params: FastScalpParams,
    bars_1m: Vec<OhlcvBar>,
    session_1m: Vec<FiveMinuteBar>,
    agg_3m: BarAggregator,
    agg_5m: BarAggregator,
    current_date: Option<NaiveDate>,
    active_trade: Option<ActiveTrade>,
    last_exit_time: Option<i64>,
    entries_today: usize,
    pending_signal: Option<FastScalpSignal>,
    vix: f64,
    ut_trail: Option<f64>,
    ut_dir: i8,
    prev_st_1m: Option<i8>,
    prev_st_3m: Option<i8>,
}

impl FastScalpEngine {
    pub fn new(params: FastScalpParams) -> Self {
        Self {
            params,
            bars_1m: Vec::new(),
            session_1m: Vec::new(),
            agg_3m: BarAggregator::new(3),
            agg_5m: BarAggregator::new(5),
            current_date: None,
            active_trade: None,
            last_exit_time: None,
            entries_today: 0,
            pending_signal: None,
            vix: 0.0,
            ut_trail: None,
            ut_dir: 0,
            prev_st_1m: None,
            prev_st_3m: None,
        }
    }

    pub fn start_session(&mut self, date: NaiveDate, prior_vix: Option<f64>) {
        if self.current_date != Some(date) {
            self.current_date = Some(date);
            self.session_1m.clear();
            self.entries_today = 0;
            self.last_exit_time = None;
            self.agg_3m.reset_session(date);
            self.agg_5m.reset_session(date);
            self.vix = prior_vix.unwrap_or(0.0);
        }
    }

    pub fn entries_today(&self) -> usize {
        self.entries_today
    }

    pub fn pending_signal(&self) -> Option<&FastScalpSignal> {
        self.pending_signal.as_ref()
    }

    pub fn confirm_entry(&mut self, entry_premium: f64, ts: i64) {
        self.active_trade = Some(ActiveTrade {
            entry_premium,
            sl_premium: entry_premium * self.params.sl_mult,
            tp_premium: entry_premium * self.params.tp_mult,
            peak_premium: entry_premium,
            trailing_active: false,
            entry_time: ts,
        });
    }

    pub fn refund_entry(&mut self) {
        self.entries_today = self.entries_today.saturating_sub(1);
        self.pending_signal = None;
    }

    pub fn confirm_exit(&mut self, ts: i64) {
        self.active_trade = None;
        self.last_exit_time = Some(ts);
        self.pending_signal = None;
    }

    pub fn on_bar(
        &mut self,
        bar: &StrategyBar,
        position: Option<&TradetronPositionView>,
    ) -> TradetronAction {
        let ts = bar.candle.timestamp_utc.timestamp();
        let ist = bar.candle.timestamp_utc.with_timezone(&Kolkata);
        let minute_of_day = ist.hour() * 60 + ist.minute();
        let ohlcv = OhlcvBar {
            open: bar.candle.open,
            high: bar.candle.high,
            low: bar.candle.low,
            close: bar.candle.close,
            volume: bar.candle.volume,
            minute_of_day,
        };
        self.bars_1m.push(ohlcv);
        if self.bars_1m.len() > 450 {
            self.bars_1m.drain(0..100);
        }
        self.session_1m.push(ohlcv.as_five_min());
        let closed_3m = self.agg_3m.push(bar.trading_date, minute_of_day, ohlcv);
        let closed_5m = self.agg_5m.push(bar.trading_date, minute_of_day, ohlcv);

        if let Some(pos) = position {
            if self.active_trade.is_none() {
                self.confirm_entry(pos.entry_price, pos.entry_time.timestamp());
            }
            if let Some(trade) = self.active_trade.as_mut() {
                let mark = pos.mark_price;
                if mark > trade.peak_premium {
                    trade.peak_premium = mark;
                }
                let gain = (mark - trade.entry_premium) / trade.entry_premium;
                if !trade.trailing_active && gain >= self.params.trail_arm_pct {
                    trade.trailing_active = true;
                    let lock = trade.entry_premium * (1.0 + self.params.trail_lock_pct);
                    if lock > trade.sl_premium {
                        trade.sl_premium = lock;
                    }
                }
                if trade.trailing_active {
                    let step_sl = trade.peak_premium * (1.0 - self.params.trail_step_pct);
                    if step_sl > trade.sl_premium {
                        trade.sl_premium = step_sl;
                    }
                }
                if mark >= trade.tp_premium {
                    return TradetronAction::Exit("tp_hit");
                }
                if mark <= trade.entry_premium * self.params.catastrophe_sl_mult {
                    return TradetronAction::Exit("catastrophe_sl");
                }
                if mark <= trade.sl_premium {
                    let reason = if trade.trailing_active { "trail_lock_sl" } else { "close_sl" };
                    return TradetronAction::Exit(reason);
                }
                if ts - trade.entry_time >= self.params.max_hold_minutes * 60 && gain < 0.005 {
                    return TradetronAction::Exit("time_stop");
                }
            }
            return TradetronAction::Hold;
        }

        if minute_of_day < self.params.entry_start_minute
            || minute_of_day > self.params.entry_end_minute
            || self.entries_today >= self.params.max_entries_per_day
        {
            return TradetronAction::Hold;
        }
        if let Some(last_exit) = self.last_exit_time
            && ts - last_exit < self.params.cooldown_minutes * 60
        {
            return TradetronAction::Hold;
        }

        if let Some(sig) = self.evaluate_signal(closed_3m, closed_5m) {
            self.entries_today += 1;
            let action = match sig.side {
                SignalSide::Long => TradetronAction::EnterLong,
                SignalSide::Short => TradetronAction::EnterShort,
            };
            self.pending_signal = Some(sig);
            return action;
        }
        TradetronAction::Hold
    }

    fn evaluate_signal(&mut self, closed_3m: bool, _closed_5m: bool) -> Option<FastScalpSignal> {
        let cur = *self.bars_1m.last()?;
        let n = self.bars_1m.len();
        if n < 30 {
            return None;
        }
        let closes: Vec<f64> = self.bars_1m.iter().map(|b| b.close).collect();
        let highs: Vec<f64> = self.bars_1m.iter().map(|b| b.high).collect();
        let lows: Vec<f64> = self.bars_1m.iter().map(|b| b.low).collect();
        let vols: Vec<u64> = self.bars_1m.iter().map(|b| b.volume).collect();
        let bar_clv = clv(cur.high, cur.low, cur.close).unwrap_or(0.0);
        let body = (cur.close - cur.open).abs();
        let range = (cur.high - cur.low).max(1e-9);
        let body_ratio = body / range;

        let make_sig = |side: SignalSide, ind: &str, tf: &str, c: OhlcvBar, reason: &str, bait: &str| {
            Some(FastScalpSignal {
                side,
                indicator: ind.to_owned(),
                timeframe: tf.to_owned(),
                signal_candle_open: c.open,
                signal_candle_high: c.high,
                signal_candle_low: c.low,
                signal_candle_close: c.close,
                signal_candle_volume: c.volume as f64,
                entry_reason: reason.to_owned(),
                baiter_filter: bait.to_owned(),
                vix: self.vix,
            })
        };

        use FastScalpKind as K;
        match self.params.kind {
            K::UtBot => {
                let cur_atr = atr(&highs, &lows, &closes, 10)?;
                let ema50 = ema_last(&closes, 50)?;
                let nloss = cur_atr * 1.0;
                let prev_trail = self.ut_trail.unwrap_or(cur.close - nloss);
                let prev_close = closes[n - 2];
                let new_trail = if cur.close > prev_trail && prev_close > prev_trail {
                    prev_trail.max(cur.close - nloss)
                } else if cur.close < prev_trail && prev_close < prev_trail {
                    prev_trail.min(cur.close + nloss)
                } else if cur.close > prev_trail {
                    cur.close - nloss
                } else {
                    cur.close + nloss
                };
                let new_dir = if cur.close > new_trail { 1 } else { -1 };
                let prev_dir = self.ut_dir;
                self.ut_trail = Some(new_trail);
                self.ut_dir = new_dir;
                if prev_dir == -1 && new_dir == 1 && cur.close > ema50 && bar_clv >= 0.45 {
                    return make_sig(SignalSide::Long, "ut_bot", "1m", cur, "ut_flip_up_ema50", "clv>=0.45");
                }
                if prev_dir == 1 && new_dir == -1 && cur.close < ema50 && bar_clv <= -0.45 {
                    return make_sig(SignalSide::Short, "ut_bot", "1m", cur, "ut_flip_dn_ema50", "clv<=-0.45");
                }
                None
            }
            K::SupertrendFast => {
                let st = supertrend_direction(&highs, &lows, &closes, 7, 1.5)?;
                let prev_st = self.prev_st_1m;
                self.prev_st_1m = Some(st);
                let ema21 = ema_last(&closes, 21)?;
                let prev_ema21 = ema_last(&closes[..n - 1], 21)?;
                if prev_st == Some(-1) && st == 1 && ema21 > prev_ema21 && sweep_reclaim_bull(&self.bars_1m, 6) {
                    return make_sig(SignalSide::Long, "supertrend_fast", "1m", cur, "st_7_1.5_flip_up", "sweep_reclaim");
                }
                if prev_st == Some(1) && st == -1 && ema21 < prev_ema21 && sweep_reclaim_bear(&self.bars_1m, 6) {
                    return make_sig(SignalSide::Short, "supertrend_fast", "1m", cur, "st_7_1.5_flip_dn", "sweep_reclaim");
                }
                None
            }
            K::PivotSt => {
                if !closed_3m || self.agg_3m.completed.len() < 15 {
                    return None;
                }
                let b3 = &self.agg_3m.completed;
                let h3: Vec<f64> = b3.iter().map(|b| b.high).collect();
                let l3: Vec<f64> = b3.iter().map(|b| b.low).collect();
                let c3: Vec<f64> = b3.iter().map(|b| b.close).collect();
                let st3 = supertrend_direction(&h3, &l3, &c3, 10, 2.0)?;
                let prev_st3 = self.prev_st_3m;
                self.prev_st_3m = Some(st3);
                let c_last = *b3.last()?;
                let c_clv = clv(c_last.high, c_last.low, c_last.close).unwrap_or(0.0);
                let c_body = (c_last.close - c_last.open).abs() / (c_last.high - c_last.low).max(1e-9);
                if prev_st3 == Some(-1) && st3 == 1 && c_clv >= 0.45 && c_body >= 0.4 {
                    return make_sig(SignalSide::Long, "pivot_st", "3m", c_last, "pivot_st_3m_up", "clv>=0.45+body>=0.4");
                }
                if prev_st3 == Some(1) && st3 == -1 && c_clv <= -0.45 && c_body >= 0.4 {
                    return make_sig(SignalSide::Short, "pivot_st", "3m", c_last, "pivot_st_3m_dn", "clv<=-0.45+body>=0.4");
                }
                None
            }
            K::TrinityAdxEma => {
                let adx_val = adx(&highs, &lows, &closes, 14)?;
                let e9 = ema_last(&closes, 9)?;
                let e21 = ema_last(&closes, 21)?;
                let pe9 = ema_last(&closes[..n - 1], 9)?;
                let pe21 = ema_last(&closes[..n - 1], 21)?;
                if adx_val > 20.0 && pe9 <= pe21 && e9 > e21 && bar_clv >= 0.45 {
                    return make_sig(SignalSide::Long, "trinity_adx_ema", "1m", cur, "adx>20_ema9x21_up", "clv>=0.45");
                }
                if adx_val > 20.0 && pe9 >= pe21 && e9 < e21 && bar_clv <= -0.45 {
                    return make_sig(SignalSide::Short, "trinity_adx_ema", "1m", cur, "adx>20_ema9x21_dn", "clv<=-0.45");
                }
                None
            }
            K::Precision1m => {
                let e9 = ema_last(&closes, 9)?;
                let e21 = ema_last(&closes, 21)?;
                let e50 = ema_last(&closes, 50)?;
                let vw = vwap(&self.session_1m)?;
                let adx_val = adx(&highs, &lows, &closes, 14)?;
                let r = rsi(&closes, 14)?;
                let vsma = volume_sma_u64(&vols, 20)?;
                let prev = self.bars_1m[n - 2];
                if e9 > e21 && e21 > e50 && cur.close > vw && adx_val > 18.0 && r > 52.0 && cur.volume as f64 >= 1.2 * vsma && cur.close > prev.high {
                    return make_sig(SignalSide::Long, "precision_1m", "1m", cur, "6factor_stack_up", "prev_high_break+relvol");
                }
                if e9 < e21 && e21 < e50 && cur.close < vw && adx_val > 18.0 && r < 48.0 && cur.volume as f64 >= 1.2 * vsma && cur.close < prev.low {
                    return make_sig(SignalSide::Short, "precision_1m", "1m", cur, "6factor_stack_dn", "prev_low_break+relvol");
                }
                None
            }
            K::Ema915 => {
                let e9 = ema_last(&closes, 9)?;
                let e15 = ema_last(&closes, 15)?;
                let prev = self.bars_1m[n - 2];
                if e9 > e15 && prev.low <= e9 && cur.close > e9 && cur.close > prev.high && bar_clv >= 0.4 {
                    return make_sig(SignalSide::Long, "ema_9_15", "1m", cur, "ema9_15_pb_reclaim_up", "sweep_reclaim");
                }
                if e9 < e15 && prev.high >= e9 && cur.close < e9 && cur.close < prev.low && bar_clv <= -0.4 {
                    return make_sig(SignalSide::Short, "ema_9_15", "1m", cur, "ema9_15_pb_reclaim_dn", "sweep_reclaim");
                }
                None
            }
            K::Ema5Toxic => {
                let e5 = ema_last(&closes[..n - 1], 5)?;
                let prev = self.bars_1m[n - 2];
                // Bearish alert: prev candle completely above 5 EMA -> short on prev.low break
                if prev.low > e5 && cur.close < prev.low && bar_clv <= -0.4 {
                    return make_sig(SignalSide::Short, "ema5_toxic", "1m", cur, "ema5_alert_low_break", "alert_candle_break");
                }
                // Bullish alert: prev candle completely below 5 EMA -> long on prev.high break
                if prev.high < e5 && cur.close > prev.high && bar_clv >= 0.4 {
                    return make_sig(SignalSide::Long, "ema5_toxic", "1m", cur, "ema5_alert_high_break", "alert_candle_break");
                }
                None
            }
            K::Ema200Pa => {
                if n < 205 {
                    return None;
                }
                let e200 = ema_last(&closes, 200)?;
                let e21 = ema_last(&closes, 21)?;
                let prev = self.bars_1m[n - 2];
                if cur.close > e200 && cur.low <= e21 && cur.close > e21 && cur.close > prev.high && bar_clv >= 0.5 {
                    return make_sig(SignalSide::Long, "ema200_pa", "1m", cur, "ema200_ema21_engulf_up", "wick_reclaim");
                }
                if cur.close < e200 && cur.high >= e21 && cur.close < e21 && cur.close < prev.low && bar_clv <= -0.5 {
                    return make_sig(SignalSide::Short, "ema200_pa", "1m", cur, "ema200_ema21_engulf_dn", "wick_reclaim");
                }
                None
            }
            K::MacdSma200 => {
                if n < 205 {
                    return None;
                }
                let sma200 = closes[n - 200..].iter().sum::<f64>() / 200.0;
                let (m, s) = macd_last(&closes, 12, 26, 9)?;
                let (pm, ps) = macd_last(&closes[..n - 1], 12, 26, 9)?;
                if cur.close > sma200 && pm <= ps && m > s && bar_clv >= 0.45 {
                    return make_sig(SignalSide::Long, "macd_sma200", "1m", cur, "macd_cross_up_sma200", "clv>=0.45");
                }
                if cur.close < sma200 && pm >= ps && m < s && bar_clv <= -0.45 {
                    return make_sig(SignalSide::Short, "macd_sma200", "1m", cur, "macd_cross_dn_sma200", "clv<=-0.45");
                }
                None
            }
            K::Ichimoku1m => {
                if n < 55 {
                    return None;
                }
                let tenkan = midpoint(&highs, &lows, n, 9);
                let kijun = midpoint(&highs, &lows, n, 26);
                let p_tenkan = midpoint(&highs, &lows, n - 1, 9);
                let p_kijun = midpoint(&highs, &lows, n - 1, 26);
                let span_a = (tenkan + kijun) * 0.5;
                let span_b = midpoint(&highs, &lows, n, 52);
                let kumo_top = span_a.max(span_b);
                let kumo_bot = span_a.min(span_b);
                if cur.close > kumo_top && p_tenkan <= p_kijun && tenkan > kijun && bar_clv >= 0.4 {
                    return make_sig(SignalSide::Long, "ichimoku_1m", "1m", cur, "tk_cross_above_kumo", "kumo+clv>=0.4");
                }
                if cur.close < kumo_bot && p_tenkan >= p_kijun && tenkan < kijun && bar_clv <= -0.4 {
                    return make_sig(SignalSide::Short, "ichimoku_1m", "1m", cur, "tk_cross_below_kumo", "kumo+clv<=-0.4");
                }
                None
            }
            K::WaveTrend => {
                let (wt1, wt2) = wavetrend_last(&self.bars_1m, 10, 21)?;
                let (pwt1, pwt2) = wavetrend_last(&self.bars_1m[..n - 1], 10, 21)?;
                if wt1 < -30.0 && pwt1 <= pwt2 && wt1 > wt2 && sweep_reclaim_bull(&self.bars_1m, 6) {
                    return make_sig(SignalSide::Long, "wavetrend", "1m", cur, "wt_os_cross_up", "sweep_reclaim");
                }
                if wt1 > 30.0 && pwt1 >= pwt2 && wt1 < wt2 && sweep_reclaim_bear(&self.bars_1m, 6) {
                    return make_sig(SignalSide::Short, "wavetrend", "1m", cur, "wt_ob_cross_dn", "sweep_reclaim");
                }
                None
            }
            K::WilliamsMacd => {
                if n < 145 {
                    return None;
                }
                let wr = williams_r(&highs, &lows, &closes, 140)?;
                let pwr = williams_r(&highs[..n - 1], &lows[..n - 1], &closes[..n - 1], 140)?;
                let (m, s) = macd_last(&closes, 24, 52, 9)?;
                let sma7 = closes[n - 7..].iter().sum::<f64>() / 7.0;
                if pwr <= -94.0 && wr > -94.0 && m > s && cur.close > sma7 && bar_clv >= 0.4 {
                    return make_sig(SignalSide::Long, "williams_macd", "1m", cur, "wr140_cross_-94_up", "clv>=0.4");
                }
                if pwr >= -6.0 && wr < -6.0 && m < s && cur.close < sma7 && bar_clv <= -0.4 {
                    return make_sig(SignalSide::Short, "williams_macd", "1m", cur, "wr140_cross_-6_dn", "clv<=-0.4");
                }
                None
            }
            K::StochRsi => {
                let ema50 = ema_last(&closes, 50)?;
                let (k, d) = stoch_k_d(&highs, &lows, &closes, 5, 3)?;
                let (pk, pd) = stoch_k_d(&highs[..n - 1], &lows[..n - 1], &closes[..n - 1], 5, 3)?;
                let r = rsi(&closes, 7)?;
                if cur.close > ema50 && k < 45.0 && pk <= pd && k > d && r > 45.0 && sweep_reclaim_bull(&self.bars_1m, 5) {
                    return make_sig(SignalSide::Long, "stoch_rsi", "1m", cur, "stoch_rsi7_pb_up", "sweep_reclaim");
                }
                if cur.close < ema50 && k > 55.0 && pk >= pd && k < d && r < 55.0 && sweep_reclaim_bear(&self.bars_1m, 5) {
                    return make_sig(SignalSide::Short, "stoch_rsi", "1m", cur, "stoch_rsi7_pb_dn", "sweep_reclaim");
                }
                None
            }
            K::CciStoch => {
                if !closed_3m || self.agg_3m.completed.len() < 20 {
                    return None;
                }
                let b3 = &self.agg_3m.completed;
                let h3: Vec<f64> = b3.iter().map(|b| b.high).collect();
                let l3: Vec<f64> = b3.iter().map(|b| b.low).collect();
                let c3: Vec<f64> = b3.iter().map(|b| b.close).collect();
                let cci = cci_last(&h3, &l3, &c3, 14)?;
                let pcci = cci_last(&h3[..h3.len() - 1], &l3[..l3.len() - 1], &c3[..c3.len() - 1], 14)?;
                let (k, d) = stoch_k_d(&h3, &l3, &c3, 5, 3)?;
                let c_last = *b3.last()?;
                let c_clv = clv(c_last.high, c_last.low, c_last.close).unwrap_or(0.0);
                if pcci <= 0.0 && cci > 0.0 && k > d && c_clv >= 0.45 {
                    return make_sig(SignalSide::Long, "cci_stoch", "3m", c_last, "cci_zero_up_stoch", "clv>=0.45");
                }
                if pcci >= 0.0 && cci < 0.0 && k < d && c_clv <= -0.45 {
                    return make_sig(SignalSide::Short, "cci_stoch", "3m", c_last, "cci_zero_dn_stoch", "clv<=-0.45");
                }
                None
            }
            K::KeltnerMacd => {
                let (kc_hi, kc_lo) = keltner(&highs, &lows, &closes, 20, 1.5)?;
                let e21 = ema_last(&closes, 21)?;
                let sma50 = closes[n - 50..].iter().sum::<f64>() / 50.0;
                let (m, s) = macd_last(&closes, 12, 26, 9)?;
                let (k, _) = stoch_k_d(&highs, &lows, &closes, 14, 3)?;
                if cur.close > kc_lo && cur.close < kc_hi && cur.close > e21 && cur.close > sma50 && m > s && k < 60.0 {
                    return make_sig(SignalSide::Long, "keltner_macd", "1m", cur, "inside_kc_ema_macd_up", "inside_kc_anti_chase");
                }
                if cur.close > kc_lo && cur.close < kc_hi && cur.close < e21 && cur.close < sma50 && m < s && k > 40.0 {
                    return make_sig(SignalSide::Short, "keltner_macd", "1m", cur, "inside_kc_ema_macd_dn", "inside_kc_anti_chase");
                }
                None
            }
            K::EvwmaVwap => {
                let vw = vwap(&self.session_1m)?;
                let evw = evwma_last(&closes, &vols, 20)?;
                let (m, s) = macd_last(&closes, 12, 26, 9)?;
                let prev_close = closes[n - 2];
                if cur.close > vw && prev_close <= vw && cur.close > evw && m > s && bar_clv >= 0.4 {
                    return make_sig(SignalSide::Long, "evwma_vwap", "1m", cur, "vwap_evwma_reclaim_up", "vwap_reclaim");
                }
                if cur.close < vw && prev_close >= vw && cur.close < evw && m < s && bar_clv <= -0.4 {
                    return make_sig(SignalSide::Short, "evwma_vwap", "1m", cur, "vwap_evwma_reclaim_dn", "vwap_reclaim");
                }
                None
            }
            K::TurtleSoup => {
                let look = 15;
                let prior_low = lows[n - 1 - look..n - 1].iter().copied().fold(f64::INFINITY, f64::min);
                let prior_high = highs[n - 1 - look..n - 1].iter().copied().fold(f64::NEG_INFINITY, f64::max);
                if cur.low < prior_low && cur.close > prior_low && bar_clv >= 0.45 {
                    return make_sig(SignalSide::Long, "turtle_soup", "1m", cur, "turtle_soup_low_reclaim", "native_sweep_first");
                }
                if cur.high > prior_high && cur.close < prior_high && bar_clv <= -0.45 {
                    return make_sig(SignalSide::Short, "turtle_soup", "1m", cur, "turtle_soup_high_reclaim", "native_sweep_first");
                }
                None
            }
            K::MsbOb => {
                if !closed_3m || self.agg_3m.completed.len() < 12 {
                    return None;
                }
                let b3 = &self.agg_3m.completed;
                let m = b3.len();
                let c_last = b3[m - 1];
                let swing_hi = b3[m - 8..m - 2].iter().map(|b| b.high).fold(f64::NEG_INFINITY, f64::max);
                let swing_lo = b3[m - 8..m - 2].iter().map(|b| b.low).fold(f64::INFINITY, f64::min);
                let prev3 = b3[m - 2];
                if prev3.close > swing_hi && c_last.low <= prev3.high && c_last.close > prev3.close {
                    return make_sig(SignalSide::Long, "msb_ob", "3m", c_last, "msb_3m_retest_up", "retest_reclaim");
                }
                if prev3.close < swing_lo && c_last.high >= prev3.low && c_last.close < prev3.close {
                    return make_sig(SignalSide::Short, "msb_ob", "3m", c_last, "msb_3m_retest_dn", "retest_reclaim");
                }
                None
            }
            K::Fvg1m => {
                let b0 = self.bars_1m[n - 4];
                let b2 = self.bars_1m[n - 2];
                // Bullish FVG formed by b0..b2, mitigated and reclaimed on cur
                if b2.low > b0.high && cur.low <= b2.low && cur.close > b2.low && bar_clv >= 0.4 {
                    return make_sig(SignalSide::Long, "fvg_1m", "1m", cur, "fvg_1m_mitigation_up", "mitigation_reclaim");
                }
                if b2.high < b0.low && cur.high >= b2.high && cur.close < b2.high && bar_clv <= -0.4 {
                    return make_sig(SignalSide::Short, "fvg_1m", "1m", cur, "fvg_1m_mitigation_dn", "mitigation_reclaim");
                }
                None
            }
            K::Sfs5Flow => {
                let e9 = ema_last(&closes, 9)?;
                let e21 = ema_last(&closes, 21)?;
                let vw = vwap(&self.session_1m)?;
                let vsma = volume_sma_u64(&vols, 20)?;
                let prev = self.bars_1m[n - 2];
                if e9 > e21 && cur.close > vw && cur.volume as f64 >= 1.2 * vsma && cur.close > prev.high && bar_clv >= 0.5 {
                    return make_sig(SignalSide::Long, "sfs5_flow", "1m", cur, "sfs5_5factor_up", "relvol+clv>=0.5");
                }
                if e9 < e21 && cur.close < vw && cur.volume as f64 >= 1.2 * vsma && cur.close < prev.low && bar_clv <= -0.5 {
                    return make_sig(SignalSide::Short, "sfs5_flow", "1m", cur, "sfs5_5factor_dn", "relvol+clv<=-0.5");
                }
                None
            }
            K::DualMom => {
                let roc3 = (cur.close - closes[n - 4]) / closes[n - 4];
                let roc10 = (cur.close - closes[n - 11]) / closes[n - 11];
                let cur_atr = atr(&highs, &lows, &closes, 14)?;
                if roc3 > 0.0008 && roc10 > 0.0012 && range >= 0.8 * cur_atr && bar_clv >= 0.5 {
                    return make_sig(SignalSide::Long, "dual_mom", "1m", cur, "dual_roc_burst_up", "clv>=0.5");
                }
                if roc3 < -0.0008 && roc10 < -0.0012 && range >= 0.8 * cur_atr && bar_clv <= -0.5 {
                    return make_sig(SignalSide::Short, "dual_mom", "1m", cur, "dual_roc_burst_dn", "clv<=-0.5");
                }
                None
            }
            K::VwapClimax => {
                let vw = vwap(&self.session_1m)?;
                let vsma = volume_sma_u64(&vols, 20)?;
                if cur.volume as f64 >= 1.8 * vsma && cur.low < vw && cur.close > vw && bar_clv >= 0.45 {
                    return make_sig(SignalSide::Long, "vwap_climax", "1m", cur, "vol_climax_vwap_reclaim_up", "native_sweep_first");
                }
                if cur.volume as f64 >= 1.8 * vsma && cur.high > vw && cur.close < vw && bar_clv <= -0.45 {
                    return make_sig(SignalSide::Short, "vwap_climax", "1m", cur, "vol_climax_vwap_reclaim_dn", "native_sweep_first");
                }
                None
            }
            K::Mtf5m1m => {
                if self.agg_5m.completed.len() < 30 {
                    return None;
                }
                let c5: Vec<f64> = self.agg_5m.completed.iter().map(|b| b.close).collect();
                let e20_5m = ema_last(&c5, 20)?;
                let (m5, s5) = macd_last(&c5, 12, 26, 9)?;
                let r1 = rsi(&closes, 7)?;
                let pr1 = rsi(&closes[..n - 1], 7)?;
                let c5_last = *c5.last()?;
                if c5_last > e20_5m && m5 > s5 && pr1 <= 40.0 && r1 > 40.0 && sweep_reclaim_bull(&self.bars_1m, 5) {
                    return make_sig(SignalSide::Long, "mtf_5m_1m", "5m->1m", cur, "5m_trend_1m_rsi_pb_up", "1m_sweep_reclaim");
                }
                if c5_last < e20_5m && m5 < s5 && pr1 >= 60.0 && r1 < 60.0 && sweep_reclaim_bear(&self.bars_1m, 5) {
                    return make_sig(SignalSide::Short, "mtf_5m_1m", "5m->1m", cur, "5m_trend_1m_rsi_pb_dn", "1m_sweep_reclaim");
                }
                None
            }
            K::PaPressure => {
                let b1 = self.bars_1m[n - 3];
                let b2 = self.bars_1m[n - 2];
                let bull3 = b1.close > b1.open && b2.close > b2.open && cur.close > cur.open;
                let bear3 = b1.close < b1.open && b2.close < b2.open && cur.close < cur.open;
                if bull3 && cur.close > b2.high && body_ratio >= 0.5 && bar_clv >= 0.55 {
                    return make_sig(SignalSide::Long, "pa_pressure", "1m", cur, "3bar_bull_pressure_break", "body>=0.5+clv>=0.55");
                }
                if bear3 && cur.close < b2.low && body_ratio >= 0.5 && bar_clv <= -0.55 {
                    return make_sig(SignalSide::Short, "pa_pressure", "1m", cur, "3bar_bear_pressure_break", "body>=0.5+clv<=-0.55");
                }
                None
            }
        }
    }
}

fn sweep_reclaim_bull(bars: &[OhlcvBar], lookback: usize) -> bool {
    if bars.len() < lookback + 2 {
        return false;
    }
    let cur = bars[bars.len() - 1];
    let prior_low = bars[bars.len() - 1 - lookback..bars.len() - 1]
        .iter()
        .map(|b| b.low)
        .fold(f64::INFINITY, f64::min);
    cur.low <= prior_low && cur.close > prior_low
        || clv(cur.high, cur.low, cur.close).unwrap_or(0.0) >= 0.45
}

fn sweep_reclaim_bear(bars: &[OhlcvBar], lookback: usize) -> bool {
    if bars.len() < lookback + 2 {
        return false;
    }
    let cur = bars[bars.len() - 1];
    let prior_high = bars[bars.len() - 1 - lookback..bars.len() - 1]
        .iter()
        .map(|b| b.high)
        .fold(f64::NEG_INFINITY, f64::max);
    cur.high >= prior_high && cur.close < prior_high
        || clv(cur.high, cur.low, cur.close).unwrap_or(0.0) <= -0.45
}

fn volume_sma_u64(vols: &[u64], period: usize) -> Option<f64> {
    if vols.len() < period || period == 0 {
        return None;
    }
    Some(vols[vols.len() - period..].iter().sum::<u64>() as f64 / period as f64)
}

fn macd_last(closes: &[f64], fast: usize, slow: usize, signal: usize) -> Option<(f64, f64)> {
    if closes.len() < slow + signal {
        return None;
    }
    let start = closes.len() - (slow + signal);
    let mut series = Vec::with_capacity(signal + 1);
    for i in (start + slow)..=closes.len() {
        let f = ema_last(&closes[..i], fast)?;
        let s = ema_last(&closes[..i], slow)?;
        series.push(f - s);
    }
    let sig = ema_last(&series, signal)?;
    Some((*series.last()?, sig))
}

fn midpoint(highs: &[f64], lows: &[f64], end: usize, period: usize) -> f64 {
    let start = end.saturating_sub(period);
    let hi = highs[start..end].iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let lo = lows[start..end].iter().copied().fold(f64::INFINITY, f64::min);
    (hi + lo) * 0.5
}

fn wavetrend_last(bars: &[OhlcvBar], n1: usize, n2: usize) -> Option<(f64, f64)> {
    if bars.len() < n1 + n2 + 5 {
        return None;
    }
    let hlc3: Vec<f64> = bars.iter().map(|b| (b.high + b.low + b.close) / 3.0).collect();
    let mut tci_series = Vec::new();
    for i in n1..=hlc3.len() {
        let esa = ema_last(&hlc3[..i], n1)?;
        let diffs: Vec<f64> = hlc3[..i].iter().map(|x| (x - esa).abs()).collect();
        let d = ema_last(&diffs, n1)?.max(1e-9);
        let ci = (hlc3[i - 1] - esa) / (0.015 * d);
        tci_series.push(ci);
    }
    if tci_series.len() < n2 + 4 {
        return None;
    }
    let mut wt1_series = Vec::new();
    for i in n2..=tci_series.len() {
        wt1_series.push(ema_last(&tci_series[..i], n2)?);
    }
    let wt1 = *wt1_series.last()?;
    let wt2 = wt1_series[wt1_series.len().saturating_sub(4)..].iter().sum::<f64>()
        / wt1_series.len().min(4) as f64;
    Some((wt1, wt2))
}

fn williams_r(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> Option<f64> {
    if closes.len() < period {
        return None;
    }
    let n = closes.len();
    let hi = highs[n - period..].iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let lo = lows[n - period..].iter().copied().fold(f64::INFINITY, f64::min);
    if (hi - lo).abs() < 1e-9 {
        return Some(-50.0);
    }
    Some(-100.0 * (hi - closes[n - 1]) / (hi - lo))
}

fn stoch_k_d(highs: &[f64], lows: &[f64], closes: &[f64], k_period: usize, d_period: usize) -> Option<(f64, f64)> {
    if closes.len() < k_period + d_period {
        return None;
    }
    let mut ks = Vec::with_capacity(d_period);
    for offset in (0..d_period).rev() {
        let end = closes.len() - offset;
        let hi = highs[end - k_period..end].iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let lo = lows[end - k_period..end].iter().copied().fold(f64::INFINITY, f64::min);
        let k = if (hi - lo).abs() < 1e-9 { 50.0 } else { 100.0 * (closes[end - 1] - lo) / (hi - lo) };
        ks.push(k);
    }
    let k = *ks.last()?;
    let d = ks.iter().sum::<f64>() / ks.len() as f64;
    Some((k, d))
}

fn cci_last(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> Option<f64> {
    if closes.len() < period {
        return None;
    }
    let n = closes.len();
    let tp: Vec<f64> = (n - period..n).map(|i| (highs[i] + lows[i] + closes[i]) / 3.0).collect();
    let mean = tp.iter().sum::<f64>() / period as f64;
    let mad = tp.iter().map(|v| (v - mean).abs()).sum::<f64>() / period as f64;
    if mad < 1e-9 {
        return Some(0.0);
    }
    Some((tp[period - 1] - mean) / (0.015 * mad))
}

fn evwma_last(closes: &[f64], vols: &[u64], period: usize) -> Option<f64> {
    if closes.len() < period || vols.len() < period {
        return None;
    }
    let n = closes.len();
    let total_vol: f64 = vols[n - period..].iter().sum::<u64>() as f64;
    if total_vol <= 0.0 {
        return ema_last(closes, period);
    }
    let mut evw = closes[n - period];
    for i in (n - period + 1)..n {
        let v = vols[i] as f64;
        let w = (v / total_vol).clamp(0.0, 1.0);
        evw = ((total_vol - v).max(0.0) * evw + v * closes[i]) / (total_vol.max(1e-9)) * (1.0 - w)
            + closes[i] * w;
    }
    Some(evw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bhav_data::market_data::Candle;
    use chrono::DateTime;

    fn make_bar(date: NaiveDate, minute_ist: u32, o: f64, h: f64, l: f64, c: f64) -> StrategyBar {
        let utc_min = minute_ist.saturating_sub(330);
        let ts = date.and_hms_opt(utc_min / 60, utc_min % 60, 0).expect("hms").and_utc();
        StrategyBar {
            instrument: "NSE_FO|NIFTY".to_owned(),
            trading_date: date,
            candle: Candle {
                timestamp_utc: ts,
                open: o,
                high: h,
                low: l,
                close: c,
                volume: 10_000,
            },
        }
    }

    #[test]
    fn fast_scalp_variants_has_24_non_obv_non_bb_strategies() {
        let variants = fast_scalp_variants();
        assert_eq!(variants.len(), 24);
        for (name, _) in &variants {
            assert!(!name.contains("obv") && !name.contains("bb"));
        }
    }

    #[test]
    fn mtf_aggregator_resets_on_new_trading_date() {
        let mut agg = BarAggregator::new(5);
        let d1 = NaiveDate::from_ymd_opt(2025, 4, 1).expect("d1");
        let d2 = NaiveDate::from_ymd_opt(2025, 4, 2).expect("d2");
        let b1 = OhlcvBar { open: 100.0, high: 105.0, low: 99.0, close: 102.0, volume: 10, minute_of_day: 929 };
        assert!(!agg.push(d1, 929, b1));
        let b2 = OhlcvBar { open: 200.0, high: 205.0, low: 199.0, close: 202.0, volume: 10, minute_of_day: 555 };
        assert!(!agg.push(d2, 555, b2));
        assert!(agg.completed.is_empty(), "day1 partial 5m bar must not leak into day2");
    }

    #[test]
    fn anti_baiter_exit_locks_breakeven_and_respects_close_sl() {
        let d = NaiveDate::from_ymd_opt(2025, 4, 1).expect("d");
        let mut eng = FastScalpEngine::new(FastScalpParams::base(FastScalpKind::UtBot, 1.03, 0.985, 6, 3));
        eng.start_session(d, Some(13.5));
        let dt0 = DateTime::from_timestamp(1_743_480_000, 0).expect("t0");
        eng.confirm_entry(100.0, dt0.timestamp());

        let pos_arm = TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 101.2,
            entry_time: dt0,
        };
        assert_eq!(eng.on_bar(&make_bar(d, 600, 100.0, 101.0, 99.0, 100.0), Some(&pos_arm)), TradetronAction::Hold);

        let pos_trail_stop = TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 100.2,
            entry_time: dt0,
        };
        assert_eq!(
            eng.on_bar(&make_bar(d, 601, 100.0, 101.0, 99.0, 100.0), Some(&pos_trail_stop)),
            TradetronAction::Exit("trail_lock_sl")
        );

        let mut eng2 = FastScalpEngine::new(FastScalpParams::base(FastScalpKind::UtBot, 1.03, 0.985, 6, 3));
        eng2.confirm_entry(100.0, dt0.timestamp());
        let pos_cat = TradetronPositionView {
            side: SignalSide::Long,
            entry_price: 100.0,
            mark_price: 96.4,
            entry_time: dt0,
        };
        assert_eq!(
            eng2.on_bar(&make_bar(d, 600, 100.0, 101.0, 99.0, 100.0), Some(&pos_cat)),
            TradetronAction::Exit("catastrophe_sl")
        );
    }
}
