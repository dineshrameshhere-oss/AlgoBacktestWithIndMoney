//! 20 Enhanced Strategy Variants - Tradetron-Native, Research-Backed
//! 
//! Each variant tests ONE structural hypothesis by replacing ONE indicator family
//! with a superior Tradetron-native alternative. All variants inherit the
//! 3-regime adaptive framework (Low/Normal/High vol via ATR% percentile).

use bhav_engine::enhanced_bb_pivot_st::EnhancedBbPivotStParams;
use bhav_engine::strategy::{TradetronBbFuturesParams, ChannelKind, StKind};

/// One `EnhancedBbPivotSt` preset: the module that produced the deployed
/// `BB_Pivot_ST_VIX_H15_SL65_TP180` headline, plus the signal-pivot variants.
#[derive(Clone, Copy)]
pub struct EnhancedPivotStVariant {
    pub name: &'static str,
    pub params: EnhancedBbPivotStParams,
}

/// Presets for the `EnhancedBbPivotSt` module (deployed baseline + signal-pivot variants).
///
/// `bb_h15_sl65_tp180` reproduces the deployed baseline's exact params, taken field-for-field
/// from `runs/bb_h15_sl65_tp180-1796426380/manifest.json`.
pub fn enhanced_pivot_st_variants() -> Vec<EnhancedPivotStVariant> {
    let base = EnhancedBbPivotStParams::default();
    let deployed = EnhancedBbPivotStParams {
        option_sl_mult: 0.65,
        option_tp_mult: 1.80,
        max_hold_minutes: 15,
        partial_exit_r: 999.0,
        ..base
    };
    vec![
        EnhancedPivotStVariant {
            name: "bb_h15_sl65_tp180",
            params: deployed,
        },
        // Attribution arm 1: drop the 10-minute dead-time cooldown only.
        EnhancedPivotStVariant {
            name: "bbpst_no_cooldown",
            params: EnhancedBbPivotStParams {
                reentry_cooldown_minutes: 0,
                ..deployed
            },
        },
        // Attribution arm 2: penetration guard only (keep the cooldown).
        EnhancedPivotStVariant {
            name: "bbpst_penetration_guard",
            params: EnhancedBbPivotStParams {
                penetration_veto_lo: 0.05,
                penetration_veto_hi: 0.10,
                ..deployed
            },
        },
        // Combined candidate.
        EnhancedPivotStVariant {
            name: "bbpst_penetration_guard_recycle",
            params: EnhancedBbPivotStParams {
                reentry_cooldown_minutes: 0,
                penetration_veto_lo: 0.05,
                penetration_veto_hi: 0.10,
                ..deployed
            },
        },
    ]
}

/// Generate all 20 enhanced variants for parallel backtesting
pub fn enhanced_bb_futures_variants() -> Vec<crate::VariantSpec> {
    let base = TradetronBbFuturesParams::default();
    let variant = |name: &str, params: TradetronBbFuturesParams| crate::VariantSpec {
        name: name.to_owned(),
        params,
    };

    vec![
        // ============================================================
        // VOLATILITY/CHANNEL FAMILY REPLACEMENTS (Variants 1-5)
        // ============================================================
        
        // V1: Keltner Channels - Primary BB replacement
        // Hypothesis: EMA center + ATR bands = less lag, vol-adaptive, fewer whipsaws
        variant(
            "v1_keltner_ema_atr",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                keltner_multiplier: 1.8,
                bb_period: 20,  // Used for ATR period in Keltner
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,  // VWAP volume confirm
                ..base
            },
        ),

        // V2: Keltner + ATR% Regime Adaptive
        // Hypothesis: Regime-adaptive params (Keltner mult, SL/TP, hold) via ATR% percentile
        variant(
            "v2_keltner_regime_adaptive",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                keltner_multiplier: 1.8,  // Base; regime logic in strategy
                bb_period: 20,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                adx_period: 14,
                adx_threshold: 25.0,  // Trend strength for high vol regime
                atr_period: 14,
                min_atr_pct: 0.0015,  // Vol floor
                ..base
            },
        ),

        // V3: Donchian Breakout for Trend Regime
        // Hypothesis: Pure price breakout in high vol; no vol assumption
        variant(
            "v3_donchian_trend_breakout",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Donchian,
                donchian_period: 20,
                bb_period: 20,
                stop_loss: 0.75,  // Wider SL for trend following
                target: 1.50,     // Wider TP for trend capture
                max_hold_minutes: 45,  // Longer hold for trends
                trailing_stop: 0.10,   // Wider trail
                fake_breakout_veto: 0.0,  // Donchian doesn't need fakeout veto
                volume_filter_mult: 1.5,  // Require vol confirmation
                adx_period: 14,
                adx_threshold: 25.0,  // Only trade in trending markets
                ..base
            },
        ),

        // V4: VWAP Bands for Range Regime (Mean Reversion)
        // Hypothesis: Session-anchored vol; mean reversion to VWAP in low vol
        variant(
            "v4_vwap_bands_mean_reversion",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Vwap,
                bb_period: 20,  // Not used for VWAP
                stop_loss: 0.85,  // Tight SL for mean reversion
                target: 1.25,     // Tight TP
                max_hold_minutes: 15,  // Quick reversion
                trailing_stop: 0.06,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.2,  // Volume at VWAP extremes
                rsi_long: 65.0,   // Lower threshold for mean reversion
                rsi_short: 35.0,
                ..base
            },
        ),

        // V5: Triple Channel Confluence (Keltner + Donchian + VWAP)
        // Hypothesis: Require 2 of 3 channel breakouts = -50% false signals
        variant(
            "v5_triple_channel_confluence",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,  // Primary
                keltner_multiplier: 1.8,
                bb_period: 20,
                donchian_period: 20,  // Secondary (checked in strategy logic)
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 25,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.2,
                adx_period: 14,
                adx_threshold: 20.0,
                ..base
            },
        ),

        // ============================================================
        // TREND FAMILY REPLACEMENTS (Variants 6-10)
        // ============================================================

        // V6: SuperTrend ATR (Wilder) + Adaptive Multiplier
        // Hypothesis: Wilder ATR reacts faster; adaptive mult by ATR percentile
        variant(
            "v6_st_atr_adaptive_mult",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,  // Base; adaptive in strategy
                st_kind: StKind::Atr,  // Wilder ATR variant
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V7: Dual SuperTrend (Fast + Slow) Alignment
        // Hypothesis: Fast ST(7,2) for timing + Slow ST(14,3) for direction = fewer false entries
        variant(
            "v7_dual_supertrend_alignment",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 14,  // Slow ST period
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                // Fast ST(7,2) logic in strategy code
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V8: Hull MA (via EMA Combo) Trend Filter
        // Hypothesis: HMA(20) ≈ 3×EMA(10) - 2×EMA(20); 3× less lag than SMA
        variant(
            "v8_hull_ma_trend_filter",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                ema_period: 10,  // For HMA: EMA(10) and EMA(20) in strategy
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V9: Camarilla Pivots + 15m SuperTrend Alignment
        // Hypothesis: Tighter intraday levels (R3/S3) + MTF trend filter = precision entries
        variant(
            "v9_camarilla_mtf_st",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                // Camarilla pivot logic in strategy (uses daily HLC)
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V10: EMA(9/21) Cross + 60m Trend Filter
        // Hypothesis: Classic intraday cross + session trend = robust, simple
        variant(
            "v10_ema_cross_mtf_trend",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                ema_period: 9,  // Fast EMA for cross
                // Slow EMA(21) + 60m EMA(50/200) in strategy
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // ============================================================
        // MOMENTUM FAMILY REPLACEMENTS (Variants 11-14)
        // ============================================================

        // V11: RSI(3) Pullback in Trend (Connors Style)
        // Hypothesis: Ultra-short RSI(3) for timing; only in ST direction
        variant(
            "v11_rsi3_pullback_trend",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 3,  // Connors RSI(3)
                rsi_long: 80.0,  // Overbought threshold
                rsi_short: 20.0, // Oversold threshold
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 15,  // Quick mean reversion
                trailing_stop: 0.06,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.2,
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V12: Asymmetric RSI(14) - NSE Optimized Thresholds
        // Hypothesis: NIFTY bullish skew → 65/35 better than 70/30
        variant(
            "v12_asymmetric_rsi_nse",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 65.0,  // Lower long threshold (bullish skew)
                rsi_short: 35.0, // Higher short threshold
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V13: Williams %R(14) - Leading Momentum
        // Hypothesis: No smoothing lag; faster reversals than RSI
        variant(
            "v13_williams_pct_r",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,  // Williams %R period
                rsi_long: 80.0,  // %R > -20 (overbought) → use 80 as proxy
                rsi_short: 20.0, // %R < -80 (oversold) → use 20 as proxy
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 15,
                trailing_stop: 0.06,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V14: MFI(14) Volume-Weighted Momentum
        // Hypothesis: Volume confirms momentum; better divergence signals
        variant(
            "v14_mfi_volume_momentum",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,  // MFI period
                rsi_long: 80.0,  // MFI > 80 overbought
                rsi_short: 20.0, // MFI < 20 oversold
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.2,  // MFI already volume-weighted; extra confirm
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // ============================================================
        // VOLUME/FLOW FAMILY REPLACEMENTS (Variants 15-17)
        // ============================================================

        // V15: VWAP + OBV Confirmation Stack
        // Hypothesis: VWAP for fair value + OBV for directional volume = high-conviction
        variant(
            "v15_vwap_obv_confirmation",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Vwap,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,  // VWAP volume confirm
                // OBV logic in strategy
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V16: A/D Absorption Detection Veto
        // Hypothesis: Wyckoff absorption (high vol + mid-range close) = reversal signal
        variant(
            "v16_ad_absorption_veto",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Bollinger,
                bb_period: 20,
                bb_deviation: 2.0,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                // Absorption detection: Vol > 1.5×SMA AND close in middle 40%
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // V17: VROC Surge + VWAP Position
        // Hypothesis: Volume Rate of Change > 50% on breakout = institutional entry
        variant(
            "v17_vroc_vwap_surge",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                keltner_multiplier: 1.8,
                bb_period: 20,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.5,  // VROC > 50% = Vol > 1.5×SMA(5)
                atr_period: 14,
                min_atr_pct: 0.0015,
                ..base
            },
        ),

        // ============================================================
        // REGIME/VOL FILTER REPLACEMENTS (Variants 18-20)
        // ============================================================

        // V18: ATR% Percentile 3-Regime Adaptive (Full Framework)
        // Hypothesis: Classify each bar Low/Normal/High vol; params per regime
        variant(
            "v18_atr_pctl_3regime_full",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,  // Best all-rounder
                keltner_multiplier: 1.8,
                bb_period: 20,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,   // Base; regime-adaptive in strategy
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                adx_period: 14,
                adx_threshold: 25.0,
                atr_period: 14,
                min_atr_pct: 0.0015,
                // Regime params (Low/Normal/High):
                // Low: Keltner(1.5), SL/TP 0.85/1.35, Hold 30m, RSI 80/20
                // Normal: Keltner(1.8), SL/TP 0.80/1.40, Hold 20m, RSI 70/30
                // High: Donchian(20), SL/TP 0.75/1.25, Hold 15m, %R -85/-15
                ..base
            },
        ),

        // V19: IV-RV Ratio Filter (VIX vs Realized Vol)
        // Hypothesis: Long options only when IV < RV (vol cheap); skip when IV > RV
        variant(
            "v19_iv_rv_ratio_filter",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                keltner_multiplier: 1.8,
                bb_period: 20,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 20,
                trailing_stop: 0.08,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.1,
                atr_period: 14,
                min_atr_pct: 0.0015,
                vix_multiplier: 0.8,  // IV/RV < 0.8 = cheap (enter); > 1.2 = rich (skip)
                ..base
            },
        ),

        // V20: Keltner Width Squeeze + Expansion Breakout
        // Hypothesis: Keltner width < 60% avg = squeeze → next breakout high conviction
        variant(
            "v20_keltner_squeeze_expansion",            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                keltner_multiplier: 1.8,
                bb_period: 20,
                st_period: 10,
                st_multiplier: 3.0,
                st_kind: StKind::Atr,
                rsi_period: 14,
                rsi_long: 70.0,
                rsi_short: 30.0,
                stop_loss: 0.80,
                target: 1.50,  // Wider TP for expansion moves
                max_hold_minutes: 30,
                trailing_stop: 0.10,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                volume_filter_mult: 1.5,  // Require vol surge on expansion
                atr_period: 14,
                min_atr_pct: 0.0015,
                // Squeeze detection: Keltner Width < 0.6×SMA(100)
                // Expansion entry: Breakout + Vol > 1.5×SMA(5)
                ..base
            },
        ),

        // ============================================================
        // V21: SIGNAL-PIVOT COMPOSITE (winner of the 2026-12 attribution study)
        // ============================================================
        // Two causal findings from SIGNAL_PIVOT_ANALYSIS.md drive this variant:
        //  1. Penetration guard. Measured on 2,243 signals, a 5m close that lands
        //     5-10% of a band width past the broken band is the only zone with
        //     negative expectancy (5-15% pooled: 47.6% WR); a close that barely
        //     clears (0-5%) or clearly blows through (>30%) both win. Skipping the
        //     murky slice raises PF from 1.70 to 1.83 on the same entries.
        //  2. No dead-time cooldown. 47% of all trades exit on the 15-minute time
        //     stop at ~0 expectancy but still block the single position slot for
        //     25 minutes (15 hold + 10 cooldown). Recycling immediately is worth
        //     ~+78pp of return on an unchanged signal.
        // Exits are the deployed BB_Pivot_ST_VIX_H15_SL65_TP180 geometry: the pivot
        // showed exit geometry, not entry side, explains the return spread
        // (target+trailing = +494k, stop_loss = -346k pooled).
        variant(
            "v21_penetration_guard_recycle",
            TradetronBbFuturesParams {
                stop_loss: 0.65,
                target: 1.80,
                max_hold_minutes: 15,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                penetration_veto_lo: 0.05,
                penetration_veto_hi: 0.10,
                reentry_cooldown_minutes: 0,
                ..base
            },
        ),
    ]
}
/// Loss-cluster rules layered on three BB-futures bases (the 2026-12-10 loss analysis):
/// p1 = skip entries where volume spike and wide range disagree, p2 = no entries from 14:45,
/// p3 = one-shot stall exit 5 minutes after entry when the premium is below -10%.
/// Thresholds are fixed from the analysis, not tuned on these backtests.
pub fn loss_rule_variants() -> Vec<crate::VariantSpec> {
    const BASES: [&str; 3] = [
        "v21_penetration_guard_recycle",
        "v4_vwap_bands_mean_reversion",
        "v5_triple_channel_confluence",
    ];
    const RULES: [(&str, bool, bool, bool); 4] = [
        ("p1", true, false, false),
        ("p2", false, true, false),
        ("p3", false, false, true),
        ("p123", true, true, true),
    ];
    let all = enhanced_bb_futures_variants();
    let mut out = Vec::new();
    for base_name in BASES {
        let Some(base) = all.iter().find(|spec| spec.name == base_name) else {
            continue;
        };
        for (suffix, p1, p2, p3) in RULES {
            let mut params = base.params;
            if p1 {
                params.vol_range_agree = 1.0;
            }
            if p2 {
                params.entry_end_minute = 884;
            }
            if p3 {
                params.stall_minutes = 5;
                params.stall_floor = 0.90;
            }
            out.push(crate::VariantSpec {
                name: format!("{base_name}_{suffix}"),
                params,
            });
        }
    }
    out
}

/// The four shipped loss-rule presets with the VIX gate widened: also pass when the prior
/// VIX close is below 15 (OR with the existing close <= 1.05 x 15-day mean).
pub fn vix_floor_variants() -> Vec<crate::VariantSpec> {
    const SHIPPED: [&str; 4] = [
        "v21_penetration_guard_recycle_p2",
        "v4_vwap_bands_mean_reversion_p2",
        "v5_triple_channel_confluence_p2",
        "v5_triple_channel_confluence_p123",
    ];
    loss_rule_variants()
        .into_iter()
        .filter(|spec| SHIPPED.contains(&spec.name.as_str()))
        .map(|mut spec| {
            spec.name.push_str("_vix15");
            spec.params.vix_floor = 15.0;
            spec
        })
        .collect()
}

#[cfg(test)]
mod vix_floor_tests {
    use super::*;

    #[test]
    fn builds_four_presets_with_the_floor_only_on_them() {
        let specs = vix_floor_variants();
        assert_eq!(specs.len(), 4);
        assert!(specs.iter().all(|s| s.name.ends_with("_vix15") && s.params.vix_floor == 15.0));
        assert!(loss_rule_variants().iter().all(|s| s.params.vix_floor == 0.0));
    }
}

#[cfg(test)]
mod loss_rule_tests {
    use super::*;

    #[test]
    fn builds_twelve_presets_with_the_expected_rules() {
        let specs = loss_rule_variants();
        assert_eq!(specs.len(), 12);
        let find = |name: &str| specs.iter().find(|s| s.name == name).unwrap().params;
        let p1 = find("v21_penetration_guard_recycle_p1");
        assert!(p1.vol_range_agree > 0.0 && p1.stall_minutes == 0 && p1.entry_end_minute == 900);
        let p2 = find("v4_vwap_bands_mean_reversion_p2");
        assert!(p2.entry_end_minute == 884 && p2.vol_range_agree == 0.0 && p2.stall_minutes == 0);
        let all3 = find("v5_triple_channel_confluence_p123");
        assert!(all3.vol_range_agree > 0.0 && all3.entry_end_minute == 884);
        assert!(all3.stall_minutes == 5 && (all3.stall_floor - 0.90).abs() < 1e-12);
    }

    #[test]
    fn base_presets_stay_unchanged() {
        let all = enhanced_bb_futures_variants();
        let base = all.iter().find(|s| s.name == "v21_penetration_guard_recycle").unwrap();
        assert_eq!(base.params.vol_range_agree, 0.0);
        assert_eq!(base.params.stall_minutes, 0);
        assert_eq!(base.params.entry_end_minute, 900);
    }
}
