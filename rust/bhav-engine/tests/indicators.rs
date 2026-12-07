use bhav_engine::indicators::{bollinger, donchian, rsi, supertrend_direction};

#[test]
fn donchian_breakout_levels_exclude_the_signal_bar() {
    assert_eq!(
        donchian(&[2.0, 3.0, 4.0], &[0.0, 1.0, 2.0], 2),
        Some((3.0, 0.0))
    );
    assert_eq!(donchian(&[2.0, 3.0], &[0.0, 1.0], 2), None);
}

#[test]
fn bollinger_uses_population_standard_deviation() {
    let (upper, lower) = bollinger(&[1.0, 2.0, 3.0], 3, 1.0).unwrap();
    assert!((upper - (2.0 + (2.0_f64 / 3.0).sqrt())).abs() < 1e-12);
    assert!((lower - (2.0 - (2.0_f64 / 3.0).sqrt())).abs() < 1e-12);
    assert!(bollinger(&[1.0, 2.0], 3, 1.0).is_none());
}

#[test]
fn rsi_returns_wilder_smoothed_value_and_handles_no_losses() {
    assert_eq!(
        rsi(&(0..=14).map(f64::from).collect::<Vec<_>>(), 14),
        Some(100.0)
    );
    let mixed = (0..=15)
        .map(|v| if v % 2 == 0 { 2.0 } else { 1.0 })
        .collect::<Vec<_>>();
    let value = rsi(&mixed, 14).unwrap();
    assert!((0.0..100.0).contains(&value));
}

#[test]
fn supertrend_requires_warmup_and_produces_a_direction() {
    let highs = vec![11.0; 9];
    let lows = vec![9.0; 9];
    let closes = vec![10.0, 10.1, 9.9, 10.2, 10.1, 10.3, 10.2, 10.5, 10.4];
    assert_eq!(
        supertrend_direction(&highs[..7], &lows[..7], &closes[..7], 7, 2.0),
        None
    );
    assert!(matches!(
        supertrend_direction(&highs, &lows, &closes, 7, 2.0),
        Some(-1 | 1)
    ));
}
