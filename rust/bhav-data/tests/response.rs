use chrono::NaiveDate;
use serde_json::json;

use bhav_data::{market_data::parse_candle_response, planner::plan_request_windows};

fn window() -> bhav_data::planner::RequestWindow {
    let date = NaiveDate::parse_from_str("2025-01-01", "%Y-%m-%d").unwrap();
    plan_request_windows(date, date, "1minute").unwrap()[0]
}

#[test]
fn candles_are_sorted_deduplicated_and_converted_from_epoch_seconds() {
    let body = json!({
        "success": true,
        "data": {
            "NSE_1": {"candles": [
                {"ts": 1735703160, "o": 101.0, "h": 103.0, "l": 100.0, "c": 102.0, "v": 12},
                {"ts": 1735703100, "o": 99.0, "h": 102.0, "l": 98.0, "c": 101.0, "v": 10},
                {"ts": 1735703100, "o": 99.0, "h": 103.0, "l": 98.0, "c": 102.0, "v": 11}
            ]}
        }
    });
    let parsed = parse_candle_response(&body, &["NSE_1".to_owned()], window(), "1minute").unwrap();
    let candles = &parsed.candles["NSE_1"];
    assert_eq!(candles.len(), 2);
    assert_eq!(candles[0].timestamp_utc.timestamp(), 1_735_703_100);
    assert_eq!(candles[0].close, 102.0);
    assert_eq!(candles[0].volume, 11);
    assert_eq!(parsed.omitted_keys, Vec::<String>::new());
}

#[test]
fn omitted_requested_keys_are_reported_as_uncovered_not_assumed_empty() {
    let body = json!({"success": true, "data": {"NSE_1": {"candles": []}}});
    let parsed = parse_candle_response(
        &body,
        &["NSE_1".to_owned(), "NSE_2".to_owned()],
        window(),
        "1minute",
    )
    .unwrap();
    assert_eq!(parsed.omitted_keys, vec!["NSE_2"]);
    assert_eq!(parsed.candles["NSE_2"].len(), 0);
}

#[test]
fn failed_responses_unrequested_keys_and_out_of_window_candles_are_rejected() {
    let ids = ["NSE_1".to_owned()];
    assert!(
        parse_candle_response(
            &json!({"success": false, "data": {}}),
            &ids,
            window(),
            "1minute"
        )
        .is_err()
    );
    assert!(
        parse_candle_response(
            &json!({"success": true, "data": {"OTHER": {"candles": []}}}),
            &ids,
            window(),
            "1minute"
        )
        .is_err()
    );
    assert!(
        parse_candle_response(
            &json!({"success": true, "data": {"NSE_1": {"candles": [
                {"ts": 1735789500, "o": 99.0, "h": 103.0, "l": 98.0, "c": 102.0, "v": 11}
            ]}}}),
            &ids,
            window(),
            "60minute"
        )
        .is_err()
    );
}
