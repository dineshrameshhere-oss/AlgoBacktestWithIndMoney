use bhav_engine::{
    metrics::compute_metrics,
    portfolio::{IndianCostModel, Portfolio},
};
use chrono::{TimeZone, Utc};

fn at(day: u32) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2025, 8, day, 4, 15, 0).unwrap()
}

fn no_costs() -> IndianCostModel {
    IndianCostModel {
        slippage_ticks: 0.0,
        brokerage_per_order: 0.0,
        exchange_txn_rate: 0.0,
        sebi_rate: 0.0,
        stamp_rate_buy: 0.0,
        stt_sell_rate: 0.0,
        stt_exercised_rate: 0.0,
        gst_rate: 0.0,
        ..Default::default()
    }
}

#[test]
fn report_matches_trade_equity_and_no_loss_edge_cases() {
    let mut portfolio = Portfolio::new(1_000.0, no_costs());
    portfolio.mark(at(1), &Default::default());
    portfolio
        .open("NSE_TEST", "TEST", 10, 100.0, at(2), false, None, None)
        .unwrap();
    portfolio.mark(at(2), &Default::default());
    portfolio
        .close("NSE_TEST", 110.0, at(3), "target", false, None)
        .unwrap();
    portfolio.mark(at(3), &Default::default());

    let report = compute_metrics(&portfolio);
    assert_eq!(report.starting_capital, 1_000.0);
    assert_eq!(report.ending_equity, 1_100.0);
    assert!((report.total_return_pct - 10.0).abs() < 1e-12);
    assert_eq!(report.total_trades, 1);
    assert_eq!(report.winning_trades, 1);
    assert_eq!(report.losing_trades, 0);
    assert_eq!(report.sortino, None);
    assert_eq!(report.profit_factor, None);
    assert_eq!(report.expectancy, 100.0);
    assert!((report.exposure_time_pct - 100.0 / 3.0).abs() < 1e-12);
}
