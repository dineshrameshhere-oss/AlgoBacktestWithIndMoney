//! 20 hypothesis-driven BB research variants (see docs/bb-variants-20/variants.md).
//! Each iterates on the deployed baseline `bb_h15_sl65_tp180`; the guard family comes first and
//! its strict control (`bbv03_g_slot`) is the base every signal variant extends.

use bhav_engine::{
    bb_research::ResearchParams, enhanced_bb_pivot_st::EnhancedBbPivotStParams, streak_guard::GuardParams,
};

use crate::enhanced_variants::EnhancedPivotStVariant;

fn baseline() -> EnhancedBbPivotStParams {
    EnhancedBbPivotStParams {
        option_sl_mult: 0.65,
        option_tp_mult: 1.80,
        max_hold_minutes: 15,
        partial_exit_r: 999.0,
        ..EnhancedBbPivotStParams::default()
    }
}

fn with(research: ResearchParams) -> EnhancedBbPivotStParams {
    EnhancedBbPivotStParams { research, ..baseline() }
}

const STRICT_DAY: GuardParams = GuardParams {
    day_loss_cap: 1,
    skip_sessions_after_loss_day: 0,
    slot_blacklist_sessions: 0,
    loss_cooldown_base_min: 0,
    side_lockout: false,
};

fn skip_day() -> GuardParams {
    GuardParams { skip_sessions_after_loss_day: 1, ..STRICT_DAY }
}

/// Strict control guard: GD1 (1 loss/day), GD2 (skip next session), GD3 (5-session slot blacklist).
fn control_guard() -> GuardParams {
    GuardParams { slot_blacklist_sessions: 5, ..skip_day() }
}

fn on_control(edit: impl FnOnce(&mut ResearchParams)) -> EnhancedBbPivotStParams {
    let mut research = ResearchParams { guard: control_guard(), ..ResearchParams::default() };
    edit(&mut research);
    with(research)
}

pub fn bb_research_variants() -> Vec<EnhancedPivotStVariant> {
    let v = |name: &'static str, params| EnhancedPivotStVariant { name, params };
    vec![
        v("bbv01_g_dayloss1", with(ResearchParams { guard: STRICT_DAY, ..ResearchParams::default() })),
        v("bbv02_g_skipday", with(ResearchParams { guard: skip_day(), ..ResearchParams::default() })),
        v("bbv03_g_slot", on_control(|_| {})),
        v(
            "bbv04_g_escalate",
            with(ResearchParams {
                guard: GuardParams { day_loss_cap: 2, loss_cooldown_base_min: 10, ..GuardParams::default() },
                ..ResearchParams::default()
            }),
        ),
        v(
            "bbv05_g_sidelock",
            with(ResearchParams {
                guard: GuardParams { day_loss_cap: 2, skip_sessions_after_loss_day: 1, side_lockout: true, ..GuardParams::default() },
                ..ResearchParams::default()
            }),
        ),
        v("bbv06_keltner", on_control(|r| r.channel = 1)),
        v("bbv07_donchian", on_control(|r| r.channel = 2)),
        v("bbv08_bbw_expand", on_control(|r| r.bbw_expand = true)),
        v("bbv09_atr_stretch", on_control(|r| r.atr_stretch_max = 0.5)),
        v("bbv10_hma_gate", on_control(|r| r.trend = 1)),
        v("bbv11_kama_gate", on_control(|r| r.trend = 2)),
        v("bbv12_chop_gate", on_control(|r| r.chop_max = 50.0)),
        v("bbv13_zlema_st", on_control(|r| r.trend = 3)),
        v("bbv14_stochrsi", on_control(|r| r.momentum = 1)),
        v("bbv15_willr", on_control(|r| r.momentum = 2)),
        v("bbv16_rsi_band", on_control(|r| r.momentum = 3)),
        v("bbv17_mfi", on_control(|r| r.vol_confirm = 1)),
        v("bbv18_cmf", on_control(|r| r.vol_confirm = 2)),
        v("bbv19_vwap", on_control(|r| r.vol_confirm = 3)),
        v(
            "bbv20_composite",
            on_control(|r| {
                r.chop_max = 50.0;
                r.vol_confirm = 1;
                r.atr_stretch_max = 0.5;
            }),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn exactly_twenty_uniquely_named_variants() {
        let variants = bb_research_variants();
        assert_eq!(variants.len(), 20);
        let names: BTreeSet<_> = variants.iter().map(|v| v.name).collect();
        assert_eq!(names.len(), 20);
        assert!(names.iter().all(|n| n.starts_with("bbv")));
    }

    #[test]
    fn every_variant_carries_a_streak_guard() {
        for variant in bb_research_variants() {
            assert_ne!(variant.params.research.guard, GuardParams::default(), "{}", variant.name);
        }
    }

    #[test]
    fn no_two_variants_share_identical_params() {
        let json: Vec<String> = bb_research_variants()
            .iter()
            .map(|v| serde_json::to_string(&v.params).unwrap())
            .collect();
        let unique: BTreeSet<_> = json.iter().collect();
        assert_eq!(unique.len(), 20);
    }

    #[test]
    fn signal_variants_differ_from_the_guard_control_by_exactly_one_family_switch() {
        let control = bb_research_variants()[2].params.research;
        let hma = bb_research_variants().into_iter().find(|v| v.name == "bbv10_hma_gate").unwrap().params.research;
        assert_eq!(hma, ResearchParams { trend: 1, ..control });
        assert!(hma.active() && !control.active());
    }

    #[test]
    fn exit_geometry_matches_the_baseline_preset() {
        let p = bb_research_variants()[0].params;
        assert_eq!((p.option_sl_mult, p.option_tp_mult, p.max_hold_minutes), (0.65, 1.80, 15));
    }
}
