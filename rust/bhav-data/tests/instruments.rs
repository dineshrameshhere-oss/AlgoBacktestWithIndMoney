use bhav_data::instruments::{OptionContract, atm_strike, resolve_option};
use chrono::NaiveDate;

fn date(value: &str) -> NaiveDate {
    NaiveDate::parse_from_str(value, "%Y-%m-%d").unwrap()
}

#[test]
fn atm_strike_matches_python_round_ties_to_even() {
    assert_eq!(atm_strike(125.0, 50), Some(100));
    assert_eq!(atm_strike(175.0, 50), Some(200));
    assert_eq!(atm_strike(f64::NAN, 50), None);
}

#[test]
fn option_resolution_prefers_exact_then_uses_fallback_offsets_in_order() {
    let expiry = date("2025-03-27");
    let contracts = vec![
        OptionContract {
            identifier: "UP".into(),
            strike: 25_050,
            option_type: "CE".into(),
            expiry,
            live: false,
        },
        OptionContract {
            identifier: "DOWN".into(),
            strike: 24_950,
            option_type: "CE".into(),
            expiry,
            live: false,
        },
    ];
    let resolved = resolve_option(&contracts, expiry, 25_000, "CE", 50, &[1, -1, 2, -2]).unwrap();
    assert_eq!(resolved.contract.identifier, "UP");
    assert!(resolved.adjusted);
    assert!(
        !resolve_option(&contracts, expiry, 25_050, "CE", 50, &[1, -1])
            .unwrap()
            .adjusted
    );
    assert!(resolve_option(&contracts, expiry, 25_000, "PE", 50, &[1, -1]).is_none());
}
