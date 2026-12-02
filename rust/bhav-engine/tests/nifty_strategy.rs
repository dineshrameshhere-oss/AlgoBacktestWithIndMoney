use bhav_data::market_data::Candle;
use bhav_engine::{
    engine::StrategyBar,
    strategy::{NiftyPivotBollingerSupertrendRsi, SignalAction},
};
use chrono::{NaiveDate, TimeZone, Utc};

fn bar(index: usize, price: f64) -> StrategyBar {
    StrategyBar {
        instrument: "NSE_26000".into(),
        candle: Candle {
            timestamp_utc: Utc
                .with_ymd_and_hms(2025, 8, 1, 4, 15 + index as u32, 0)
                .unwrap(),
            open: price,
            high: price + 0.5,
            low: price - 0.5,
            close: price,
            volume: 1,
        },
        trading_date: NaiveDate::from_ymd_opt(2025, 8, 1).unwrap(),
    }
}

#[test]
fn bundled_strategy_emits_long_breakout_after_indicator_warmup() {
    let mut strategy = NiftyPivotBollingerSupertrendRsi::default();
    strategy.start_session(Some((101.0, 99.0, 100.0)), Some((20.0, 20.0)));
    for i in 0..20 {
        assert_eq!(strategy.on_bar(&bar(i, 100.0), false), SignalAction::Hold);
    }
    assert_eq!(
        strategy.on_bar(&bar(20, 105.0), false),
        SignalAction::EnterLong
    );
}

#[test]
fn missing_or_failing_vix_coverage_disables_entries() {
    let mut strategy = NiftyPivotBollingerSupertrendRsi::default();
    strategy.start_session(Some((101.0, 99.0, 100.0)), None);
    for i in 0..22 {
        assert_eq!(
            strategy.on_bar(&bar(i, 100.0 + i as f64), false),
            SignalAction::Hold
        );
    }
}
