use std::collections::BTreeMap;

use bhav_engine::portfolio::{CostModel, IndianCostModel, OppositeSideError, Portfolio};
use chrono::{TimeZone, Utc};

fn at() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2025, 8, 1, 4, 0, 0).unwrap()
}

fn no_slippage() -> IndianCostModel {
    IndianCostModel {
        slippage_ticks: 0.0,
        ..Default::default()
    }
}

#[test]
fn repeated_same_side_entries_blend_price_by_quantity() {
    let mut p = Portfolio::new(100_000.0, no_slippage());
    p.open("K", "S", 65, 100.0, at(), false, None, None)
        .unwrap();
    p.open("K", "S", 65, 110.0, at(), false, None, None)
        .unwrap();
    let pos = &p.positions["K"];
    assert_eq!(pos.qty, 130);
    assert!((pos.avg_price - 105.0).abs() < 1e-12);
    let trade = p.close("K", 120.0, at(), "manual", false, None).unwrap();
    assert!((trade.pnl_gross - 1_950.0).abs() < 1e-12);
}

#[test]
fn opposite_side_entry_is_rejected() {
    let mut p = Portfolio::new(100_000.0, no_slippage());
    p.open("K", "S", 65, 100.0, at(), false, None, None)
        .unwrap();
    let cash_before = p.cash;
    let costs_before = p.total_costs();
    assert!(matches!(
        p.open("K", "S", -65, 100.0, at(), false, None, None),
        Err(OppositeSideError { .. })
    ));
    assert_eq!(p.cash, cash_before);
    assert_eq!(p.total_costs(), costs_before);
}

#[test]
fn tranche_close_keeps_average_price_and_entry_time() {
    let mut p = Portfolio::new(1_000_000.0, no_slippage());
    p.open(
        "K",
        "S",
        130,
        100.0,
        at(),
        true,
        Some(25_000),
        Some("CE".into()),
    )
    .unwrap();
    let trade = p
        .close("K", 120.0, at(), "scale_out", false, Some(65))
        .unwrap();
    assert_eq!(trade.qty, 65);
    assert!((trade.pnl_gross - 1_300.0).abs() < 1e-12);
    assert_eq!(p.positions["K"].qty, 65);
    assert_eq!(p.positions["K"].entry_time, at());
}

#[test]
fn short_position_uses_buy_slippage_to_close() {
    let mut p = Portfolio::new(100_000.0, IndianCostModel::default());
    let pos = p
        .open("K", "S", -65, 100.0, at(), false, None, None)
        .unwrap();
    assert!((pos.avg_price - 99.95).abs() < 1e-12);
    let trade = p.close("K", 100.0, at(), "manual", false, None).unwrap();
    assert!((trade.exit_price - 100.05).abs() < 1e-12);
    assert!(trade.pnl_gross < 0.0);
}

#[test]
fn mark_uses_stale_entry_price_when_current_mark_is_missing() {
    let mut p = Portfolio::new(100_000.0, no_slippage());
    p.open("K", "S", 65, 100.0, at(), false, None, None)
        .unwrap();
    let equity = p.mark(at(), &Default::default());
    assert!((equity - (100_000.0 - p.total_costs())).abs() < 1e-12);
    assert_eq!(p.exposure_curve, [true]);
}

#[test]
fn marking_the_same_timestamp_replaces_the_provisional_mark() {
    let mut p = Portfolio::new(100_000.0, no_slippage());
    p.open("K", "S", 65, 100.0, at(), false, None, None)
        .unwrap();
    p.mark(at(), &Default::default());
    let updated = p.mark(at(), &BTreeMap::from([("K".to_owned(), 110.0)]));
    assert_eq!(p.equity_curve.len(), 1);
    assert_eq!(p.equity_curve[0], (at(), updated));
    assert_eq!(updated, p.cash + 110.0 * 65.0);
}

#[test]
fn indian_costs_apply_buy_stamp_sell_stt_and_gst() {
    let model = IndianCostModel::default();
    let buy = model.costs(100.0, 10, true, false);
    let sell = model.costs(100.0, 10, false, false);
    assert!(buy.stamp > 0.0 && buy.stt == 0.0);
    assert!(sell.stt > 0.0 && sell.stamp == 0.0);
    assert!(buy.gst > 0.0 && sell.gst > 0.0);
    assert!(model.costs(100.0, 10, false, true).stt > sell.stt);
}
