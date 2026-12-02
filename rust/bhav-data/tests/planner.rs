use bhav_data::planner::{DateRangeError, plan_request_windows};
use bhav_data::provider::{IdentifierKind, batch_identifiers};
use chrono::NaiveDate;

fn d(value: &str) -> NaiveDate {
    NaiveDate::parse_from_str(value, "%Y-%m-%d").unwrap()
}

#[test]
fn one_minute_windows_are_seven_days_half_open_without_gaps() {
    let windows = plan_request_windows(d("2025-01-01"), d("2025-01-15"), "1minute").unwrap();
    assert_eq!(windows.len(), 3);
    assert_eq!(windows[0].start, d("2025-01-01"));
    assert_eq!(windows[0].end_exclusive, d("2025-01-08"));
    assert_eq!(windows[1].start, windows[0].end_exclusive);
    assert_eq!(windows[1].end_exclusive, d("2025-01-15"));
    assert_eq!(windows[2].start, windows[1].end_exclusive);
    assert_eq!(windows[2].end_exclusive, d("2025-01-16"));
}

#[test]
fn one_hour_windows_allow_fifteen_inclusive_dates() {
    let windows = plan_request_windows(d("2025-02-01"), d("2025-02-16"), "60minute").unwrap();
    assert_eq!(windows.len(), 2);
    assert_eq!(windows[0].end_exclusive, d("2025-02-16"));
    assert_eq!(windows[1].start, d("2025-02-16"));
    assert_eq!(windows[1].end_exclusive, d("2025-02-17"));
}

#[test]
fn daily_windows_split_leap_year_without_exceeding_one_year() {
    let windows = plan_request_windows(d("2024-01-01"), d("2024-12-31"), "1day").unwrap();
    assert_eq!(windows.len(), 2);
    assert_eq!(windows[0].end_exclusive, d("2024-12-31"));
    assert_eq!(windows[1].start, d("2024-12-31"));
    assert_eq!(windows[1].end_exclusive, d("2025-01-01"));
}

#[test]
fn provider_interval_names_match_the_documented_values() {
    assert_eq!(
        plan_request_windows(d("2025-01-01"), d("2025-01-01"), "4minute")
            .unwrap()
            .len(),
        1
    );
    for interval in ["1day", "1week", "1month"] {
        assert_eq!(
            plan_request_windows(d("2025-01-01"), d("2025-01-01"), interval)
                .unwrap()
                .len(),
            1
        );
    }
    assert!(matches!(
        plan_request_windows(d("2025-01-01"), d("2025-01-01"), "day"),
        Err(DateRangeError::UnsupportedInterval(_))
    ));
}

#[test]
fn reversed_dates_and_unsupported_intervals_are_reported() {
    assert_eq!(
        plan_request_windows(d("2025-01-02"), d("2025-01-01"), "1minute").unwrap_err(),
        DateRangeError::ReversedRange
    );
    assert_eq!(
        plan_request_windows(d("2025-01-01"), d("2025-01-01"), "5seconds").unwrap_err(),
        DateRangeError::UnsupportedInterval("5seconds".to_owned())
    );
}

#[test]
fn request_bounds_are_ist_midnights_in_epoch_milliseconds() {
    let window = plan_request_windows(d("2025-01-01"), d("2025-01-01"), "1minute").unwrap()[0];
    assert_eq!(
        window.epoch_millisecond_bounds().unwrap(),
        (1_735_669_800_000, 1_735_756_200_000)
    );
}

#[test]
fn provider_identifier_batches_obey_endpoint_caps_and_keep_order() {
    let live: Vec<String> = (0..6).map(|i| format!("NSE_{i}")).collect();
    let live_batches = batch_identifiers(&live, IdentifierKind::LiveScripCode);
    assert_eq!(live_batches.len(), 2);
    assert_eq!(live_batches[0], live[..5]);
    assert_eq!(live_batches[1], live[5..]);

    let expired: Vec<String> = (0..51).map(|i| format!("NIFTY26AUG25{i}CE")).collect();
    let expired_batches = batch_identifiers(&expired, IdentifierKind::ExpiredTradingSymbol);
    assert_eq!(expired_batches.len(), 2);
    assert_eq!(expired_batches[0].len(), 50);
    assert_eq!(expired_batches[1], expired[50..]);
}

#[test]
fn duplicate_identifiers_are_deduplicated_without_reordering() {
    let values = vec!["NSE_1".to_owned(), "NSE_2".to_owned(), "NSE_1".to_owned()];
    assert_eq!(
        batch_identifiers(&values, IdentifierKind::LiveScripCode),
        vec![vec!["NSE_1".to_owned(), "NSE_2".to_owned()]]
    );
}
