use chrono::{Days, NaiveDate, NaiveTime};
use chrono_tz::Asia::Kolkata;
use thiserror::Error;

/// A provider request window using an inclusive start and exclusive end date.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestWindow {
    pub start: NaiveDate,
    pub end_exclusive: NaiveDate,
}

impl RequestWindow {
    /// Return inclusive-start/exclusive-end UNIX epoch milliseconds at IST midnight.
    pub fn epoch_millisecond_bounds(self) -> Result<(i64, i64), DateRangeError> {
        let start = self
            .start
            .and_time(NaiveTime::MIN)
            .and_local_timezone(Kolkata)
            .single()
            .ok_or(DateRangeError::DateOverflow)?;
        let end = self
            .end_exclusive
            .and_time(NaiveTime::MIN)
            .and_local_timezone(Kolkata)
            .single()
            .ok_or(DateRangeError::DateOverflow)?;
        Ok((start.timestamp_millis(), end.timestamp_millis()))
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DateRangeError {
    #[error("start date is after end date")]
    ReversedRange,
    #[error("unsupported INDstocks interval: {0}")]
    UnsupportedInterval(String),
    #[error("date range exceeds the supported calendar")]
    DateOverflow,
}

/// Split inclusive user dates into contiguous provider windows that respect
/// INDstocks' maximum request span for the selected interval.
pub fn plan_request_windows(
    start_inclusive: NaiveDate,
    end_inclusive: NaiveDate,
    interval: &str,
) -> Result<Vec<RequestWindow>, DateRangeError> {
    if start_inclusive > end_inclusive {
        return Err(DateRangeError::ReversedRange);
    }

    let max_days = max_request_days(interval)?;
    let request_end = end_inclusive
        .checked_add_days(Days::new(1))
        .ok_or(DateRangeError::DateOverflow)?;
    let mut windows = Vec::new();
    let mut cursor = start_inclusive;

    while cursor < request_end {
        let candidate_end = cursor
            .checked_add_days(Days::new(max_days))
            .ok_or(DateRangeError::DateOverflow)?;
        let end_exclusive = candidate_end.min(request_end);
        windows.push(RequestWindow {
            start: cursor,
            end_exclusive,
        });
        cursor = end_exclusive;
    }

    Ok(windows)
}

pub fn max_request_days(interval: &str) -> Result<u64, DateRangeError> {
    match interval {
        "1minute" | "2minute" | "3minute" | "4minute" | "5minute" | "10minute" | "15minute"
        | "30minute" => Ok(7),
        "60minute" | "120minute" | "180minute" | "240minute" => Ok(15),
        "1day" | "1week" | "1month" => Ok(365),
        other => Err(DateRangeError::UnsupportedInterval(other.to_owned())),
    }
}
