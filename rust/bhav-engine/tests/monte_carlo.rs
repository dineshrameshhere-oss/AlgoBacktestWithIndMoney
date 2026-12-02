use bhav_engine::{
    metrics::run_monte_carlo,
    portfolio::{IndianCostModel, Portfolio},
};
use chrono::{TimeZone, Utc};

#[test]
fn monte_carlo_is_seeded_and_matches_report_edge_cases() {
    let mut portfolio = Portfolio::new(100_000.0, IndianCostModel::default());
    let start = Utc.with_ymd_and_hms(2025, 8, 1, 4, 15, 0).unwrap();
    for pnl in [100.0, -50.0, 25.0, -10.0, 80.0] {
        portfolio
            .open("K", "S", 1, 100.0, start, false, None, None)
            .unwrap();
        portfolio
            .close("K", 100.0 + pnl, start, "test", false, None)
            .unwrap();
    }
    let first = run_monte_carlo(&portfolio, 200, 42, 0.5).unwrap();
    let second = run_monte_carlo(&portfolio, 200, 42, 0.5).unwrap();
    assert_eq!(first, second);
    assert_eq!(first.n_sims, 200);
    assert_eq!(first.n_trades, 5);
    assert!((0.0..=100.0).contains(&first.prob_profit));
    assert!((0.0..=100.0).contains(&first.risk_of_ruin_pct));
    assert!(run_monte_carlo(&portfolio, 0, 42, 0.5).is_none());
}
