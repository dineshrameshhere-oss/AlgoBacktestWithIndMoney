use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::planner::RequestWindow;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Candle {
    pub timestamp_utc: DateTime<Utc>,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParsedCandleResponse {
    /// Contains all requested identifiers; a catalogue-valid omitted key has an empty vector.
    pub candles: BTreeMap<String, Vec<Candle>>,
    /// The response omitted these requested keys. Callers decide whether that is valid empty
    /// option data or missing signal coverage.
    pub omitted_keys: Vec<String>,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum CandleResponseError {
    #[error("INDstocks response did not report success")]
    FailedResponse,
    #[error("INDstocks response has invalid or missing field: {0}")]
    InvalidField(&'static str),
    #[error("INDstocks response included an unrequested key: {0}")]
    UnexpectedKey(String),
    #[error("candle timestamp is outside the requested half-open window")]
    TimestampOutOfWindow,
    #[error("candle values are invalid")]
    InvalidCandle,
    #[error("unsupported INDstocks interval: {0}")]
    UnsupportedInterval(String),
}

/// Parse the INDstocks response, validate its requested keys and date bounds, and return candles
/// sorted by time with duplicate timestamps resolved by keeping the last returned candle.
pub fn parse_candle_response(
    body: &Value,
    requested_ids: &[String],
    window: RequestWindow,
    interval: &str,
) -> Result<ParsedCandleResponse, CandleResponseError> {
    interval_seconds(interval)?;
    if body.get("success").and_then(Value::as_bool) != Some(true) {
        return Err(CandleResponseError::FailedResponse);
    }

    let response_data = body
        .get("data")
        .and_then(Value::as_object)
        .ok_or(CandleResponseError::InvalidField("data"))?;
    let requested: BTreeSet<&str> = requested_ids.iter().map(String::as_str).collect();
    let mut candles_by_id = BTreeMap::<String, BTreeMap<i64, Candle>>::new();

    for id in requested_ids {
        candles_by_id.entry(id.clone()).or_default();
    }

    for (id, instrument_data) in response_data {
        if !requested.contains(id.as_str()) {
            return Err(CandleResponseError::UnexpectedKey(id.clone()));
        }
        let rows = candles_by_id.entry(id.clone()).or_default();
        let Some(raw_candles) = instrument_data.get("candles") else {
            return Err(CandleResponseError::InvalidField("candles"));
        };
        if raw_candles.is_null() {
            continue;
        }
        let raw_candles = raw_candles
            .as_array()
            .ok_or(CandleResponseError::InvalidField("candles"))?;
        for raw in raw_candles {
            let candle = parse_candle(raw)?;
            let timestamp_seconds = candle.timestamp_utc.timestamp();
            let timestamp_millis = candle.timestamp_utc.timestamp_millis();
            let (start_millis, end_millis) = window
                .epoch_millisecond_bounds()
                .map_err(|_| CandleResponseError::InvalidField("date window"))?;
            if timestamp_millis < start_millis || timestamp_millis >= end_millis {
                return Err(CandleResponseError::TimestampOutOfWindow);
            }
            rows.insert(timestamp_seconds, candle);
        }
    }

    let omitted_keys = requested_ids
        .iter()
        .filter(|id| !response_data.contains_key(id.as_str()))
        .cloned()
        .collect();
    let candles = candles_by_id
        .into_iter()
        .map(|(id, candles)| (id, candles.into_values().collect()))
        .collect();

    Ok(ParsedCandleResponse {
        candles,
        omitted_keys,
    })
}

fn parse_candle(raw: &Value) -> Result<Candle, CandleResponseError> {
    let timestamp = raw
        .get("ts")
        .and_then(Value::as_i64)
        .and_then(|seconds| DateTime::<Utc>::from_timestamp(seconds, 0))
        .ok_or(CandleResponseError::InvalidField("ts"))?;
    let number = |key| {
        raw.get(key)
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .ok_or(CandleResponseError::InvalidField(key))
    };
    let open = number("o")?;
    let high = number("h")?;
    let low = number("l")?;
    let close = number("c")?;
    let volume = raw
        .get("v")
        .and_then(Value::as_u64)
        .ok_or(CandleResponseError::InvalidField("v"))?;
    if high < low || high < open || high < close || low > open || low > close {
        return Err(CandleResponseError::InvalidCandle);
    }
    Ok(Candle {
        timestamp_utc: timestamp,
        open,
        high,
        low,
        close,
        volume,
    })
}

fn interval_seconds(interval: &str) -> Result<i64, CandleResponseError> {
    let minutes = match interval {
        "1minute" => 1,
        "2minute" => 2,
        "3minute" => 3,
        "4minute" => 4,
        "5minute" => 5,
        "10minute" => 10,
        "15minute" => 15,
        "30minute" => 30,
        "60minute" => 60,
        "120minute" => 120,
        "180minute" => 180,
        "240minute" => 240,
        "1day" => 1_440,
        "1week" => 10_080,
        "1month" => 43_200,
        other => return Err(CandleResponseError::UnsupportedInterval(other.to_owned())),
    };
    Ok(minutes * 60)
}
