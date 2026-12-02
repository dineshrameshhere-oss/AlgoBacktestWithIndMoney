use bhav_data::futures::{FuturesContract, FuturesRoll, FuturesRollError};
use chrono::NaiveDate;

fn date(value: &str) -> NaiveDate {
    NaiveDate::parse_from_str(value, "%Y-%m-%d").unwrap()
}

#[test]
fn front_month_keeps_expiry_day_and_rolls_the_following_day() {
    let roll = FuturesRoll::new(vec![
        FuturesContract {
            expiry: date("2025-04-24"),
            identifier: "APR".into(),
        },
        FuturesContract {
            expiry: date("2025-03-27"),
            identifier: "MAR".into(),
        },
    ]);
    assert_eq!(roll.front_month(date("2025-03-27")), Some("MAR"));
    assert_eq!(roll.front_month(date("2025-03-28")), Some("APR"));
    assert_eq!(
        roll.segments(date("2025-03-26"), date("2025-03-28"))
            .unwrap(),
        vec![
            bhav_data::futures::FuturesWindow {
                start: date("2025-03-26"),
                end_inclusive: date("2025-03-27"),
                identifier: "MAR".into()
            },
            bhav_data::futures::FuturesWindow {
                start: date("2025-03-28"),
                end_inclusive: date("2025-03-28"),
                identifier: "APR".into()
            },
        ]
    );
}

#[test]
fn roll_fails_instead_of_silently_truncating_an_uncovered_range() {
    let roll = FuturesRoll::new(vec![FuturesContract {
        expiry: date("2025-03-27"),
        identifier: "MAR".into(),
    }]);
    assert_eq!(
        roll.segments(date("2025-03-26"), date("2025-03-28")),
        Err(FuturesRollError::NoCoverage {
            start: date("2025-03-26"),
            end: date("2025-03-28")
        })
    );
}
