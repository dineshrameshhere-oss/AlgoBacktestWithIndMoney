use std::{collections::BTreeMap, sync::Arc, time::Duration};

use futures_core::Stream;
use futures_util::StreamExt;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::OnceCell;

use crate::{
    futures::{FuturesContract, FuturesRoll, FuturesRollError},
    instrument::underlying_by_key,
    instruments::OptionContract,
    market_data::{CandleResponseError, ParsedCandleResponse, parse_candle_response},
    planner::{DateRangeError, RequestWindow, max_request_days, plan_request_windows},
    provider::{IdentifierKind, batch_identifiers},
    rate_limit::RequestRateLimiter,
};

const BASE_URL: &str = "https://api.indstocks.com";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_ATTEMPTS: usize = 3;

#[derive(Clone, Debug, PartialEq)]
pub struct CandleBatch {
    pub window: RequestWindow,
    pub interval: String,
    pub requested_ids: Vec<String>,
    pub data: ParsedCandleResponse,
}

#[derive(Debug, Error)]
pub enum IndstocksError {
    #[error("Missing INDSTOCKS_TOKEN access token")]
    MissingToken,
    #[error("INDstocks token cannot be used as an HTTP authorization header")]
    InvalidToken,
    #[error("INDstocks rejected request to {endpoint} (HTTP {status})")]
    RejectedRequest { endpoint: String, status: u16 },
    #[error("INDstocks request failed with HTTP status {0}")]
    HttpStatus(u16),
    #[error("INDstocks request failed after {attempts} attempts: {reason}")]
    RetriesExhausted { attempts: usize, reason: String },
    #[error("INDstocks request has {actual} identifiers; endpoint maximum is {max}")]
    TooManyIdentifiers { actual: usize, max: usize },
    #[error("INDstocks returned invalid JSON")]
    InvalidJson,
    #[error("INDstocks index master is invalid or unavailable")]
    InvalidIndexMaster,
    #[error("INDstocks index master has no entry for {0}")]
    MissingIndex(String),
    #[error("unsupported index key for INDstocks: {0}")]
    UnsupportedIndexKey(String),
    #[error("unsupported INDstocks underlying: {0}")]
    UnsupportedUnderlying(String),
    #[error("INDstocks futures catalogue is invalid or unavailable")]
    InvalidFuturesCatalogue,
    #[error("INDstocks option catalogue is invalid or unavailable")]
    InvalidOptionCatalogue,
    #[error("INDstocks omitted requested instrument {0}")]
    MissingResponseKey(String),
    #[error("INDstocks batch could not be committed to the local cache: {0}")]
    Cache(String),
    #[error("INDstocks batch arrived out of chronological order")]
    OutOfOrderBatch,
    #[error(transparent)]
    DateRange(#[from] DateRangeError),
    #[error(transparent)]
    FuturesRoll(#[from] FuturesRollError),
    #[error(transparent)]
    Response(#[from] CandleResponseError),
}

#[derive(Clone)]
pub struct IndstocksClient {
    http: reqwest::Client,
    base_url: String,
    limiter: RequestRateLimiter,
    index_codes: Arc<OnceCell<BTreeMap<String, String>>>,
}

impl IndstocksClient {
    pub fn new(token: &str) -> Result<Self, IndstocksError> {
        Self::with_endpoint(token, BASE_URL.to_owned(), RequestRateLimiter::default())
    }

    fn with_endpoint(
        token: &str,
        base_url: String,
        limiter: RequestRateLimiter,
    ) -> Result<Self, IndstocksError> {
        if token.trim().is_empty() || token == "PASTE_YOUR_TOKEN_HERE" {
            return Err(IndstocksError::MissingToken);
        }
        let value = HeaderValue::from_str(token).map_err(|_| IndstocksError::InvalidToken)?;
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, value);
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|_| IndstocksError::InvalidToken)?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            limiter,
            index_codes: Arc::new(OnceCell::new()),
        })
    }

    /// Resolve the INDstocks live security ID for an index, returning its live scrip code.
    pub async fn index_code(
        &self,
        exchange: &str,
        index_name: &str,
    ) -> Result<String, IndstocksError> {
        let master = self
            .index_codes
            .get_or_try_init(|| async {
                let text = self
                    .get_text(
                        "/market/instruments",
                        &[("source".to_owned(), "index".to_owned())],
                    )
                    .await?;
                crate::instrument::parse_index_master(&text)
                    .map_err(|_| IndstocksError::InvalidIndexMaster)
            })
            .await?;
        let lookup = format!(
            "{}:{}",
            exchange.trim().to_ascii_uppercase(),
            index_name.trim().to_ascii_uppercase()
        );
        let id = master
            .get(&lookup)
            .ok_or_else(|| IndstocksError::MissingIndex(index_name.to_owned()))?;
        let segment = match exchange.trim().to_ascii_uppercase().as_str() {
            "NSE" => "NIDX",
            "BSE" => "BIDX",
            other => return Err(IndstocksError::UnsupportedIndexKey(other.to_owned())),
        };
        Ok(format!("{segment}_{id}"))
    }

    /// Resolve expired and currently trading futures contracts through the INDstocks catalogue.
    pub async fn futures_roll(
        &self,
        underlying_key: &str,
        start: chrono::NaiveDate,
        end: chrono::NaiveDate,
    ) -> Result<FuturesRoll, IndstocksError> {
        let spec = underlying_by_key(underlying_key)
            .ok_or_else(|| IndstocksError::UnsupportedUnderlying(underlying_key.to_owned()))?;
        let today = chrono::Utc::now()
            .with_timezone(&chrono_tz::Asia::Kolkata)
            .date_naive();
        // Extend past the run end so the front-month contract expiring after `end` is known.
        let expired_to = end
            .checked_add_days(chrono::Days::new(45))
            .unwrap_or(end)
            .min(today);
        let mut contracts = Vec::new();

        if start <= expired_to {
            for window in plan_request_windows(start, expired_to, "1day")? {
                let range_end = window
                    .end_exclusive
                    .pred_opt()
                    .ok_or(DateRangeError::DateOverflow)?;
                let body = self
                    .get_json(
                        "/market/instruments/expired/expiries",
                        &[
                            ("underlying".into(), spec.futures_name.into()),
                            ("segment".into(), "DERIVATIVE".into()),
                            ("expiry_from".into(), window.start.to_string()),
                            ("expiry_to".into(), range_end.to_string()),
                        ],
                    )
                    .await?;
                let values = body
                    .get("data")
                    .and_then(Value::as_array)
                    .ok_or(IndstocksError::InvalidFuturesCatalogue)?;
                for value in values {
                    let expiry = value
                        .as_str()
                        .and_then(|raw| chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok())
                        .ok_or(IndstocksError::InvalidFuturesCatalogue)?;
                    let rows = self
                        .get_json(
                            "/market/instruments/expired/contracts",
                            &[
                                ("underlying".into(), spec.futures_name.into()),
                                ("segment".into(), "DERIVATIVE".into()),
                                ("expiry".into(), expiry.to_string()),
                                ("instrument_type".into(), "FUTIDX".into()),
                            ],
                        )
                        .await?;
                    let rows = rows
                        .get("data")
                        .and_then(Value::as_array)
                        .ok_or(IndstocksError::InvalidFuturesCatalogue)?;
                    for row in rows {
                        if let Some(symbol) = row.get("trading_symbol").and_then(Value::as_str)
                            && symbol.ends_with("FUT")
                        {
                            contracts.push(FuturesContract {
                                expiry,
                                identifier: symbol.to_owned(),
                            });
                        }
                    }
                }
            }
        }

        let prefix = if spec.exchange == "BSE" { "BFO" } else { "NFO" };
        let mut page = 1_u64;
        loop {
            let body = self
                .get_json(
                    "/market/instruments/search",
                    &[
                        ("underlying".into(), spec.futures_name.into()),
                        ("segment".into(), "DERIVATIVE".into()),
                        ("instrument_type".into(), "FUTIDX".into()),
                        ("page".into(), page.to_string()),
                        ("page_size".into(), "100".into()),
                    ],
                )
                .await?;
            let data = body
                .get("data")
                .ok_or(IndstocksError::InvalidFuturesCatalogue)?;
            let rows = data
                .get("instruments")
                .and_then(Value::as_array)
                .ok_or(IndstocksError::InvalidFuturesCatalogue)?;
            let count = data
                .get("count")
                .and_then(Value::as_u64)
                .unwrap_or(rows.len() as u64);
            for row in rows {
                let id = row.get("security_id").and_then(|value| {
                    value
                        .as_str()
                        .map(str::to_owned)
                        .or_else(|| value.as_i64().map(|id| id.to_string()))
                });
                let expiry = row
                    .get("expiry")
                    .and_then(Value::as_str)
                    .and_then(|raw| chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok());
                if let (Some(id), Some(expiry)) = (id, expiry) {
                    contracts.push(FuturesContract {
                        expiry,
                        identifier: format!("{prefix}_{id}"),
                    });
                }
            }
            if rows.is_empty() || (page * 100) >= count {
                break;
            }
            page += 1;
        }
        Ok(FuturesRoll::new(contracts))
    }

    /// Load expired plus upcoming option expiries, splitting expired-API requests to one year.
    pub async fn option_expiries(
        &self,
        underlying_key: &str,
        start: chrono::NaiveDate,
        end: chrono::NaiveDate,
    ) -> Result<Vec<chrono::NaiveDate>, IndstocksError> {
        let spec = underlying_by_key(underlying_key)
            .ok_or_else(|| IndstocksError::UnsupportedUnderlying(underlying_key.to_owned()))?;
        if start > end {
            return Err(DateRangeError::ReversedRange.into());
        }
        let today = chrono::Utc::now()
            .with_timezone(&chrono_tz::Asia::Kolkata)
            .date_naive();
        let mut expiries = Vec::new();
        if start <= end.min(today) {
            for window in plan_request_windows(start, end.min(today), "1day")? {
                let window_end = window
                    .end_exclusive
                    .pred_opt()
                    .ok_or(DateRangeError::DateOverflow)?;
                let body = self
                    .get_json(
                        "/market/instruments/expired/expiries",
                        &[
                            ("underlying".into(), spec.futures_name.into()),
                            ("segment".into(), "DERIVATIVE".into()),
                            ("expiry_from".into(), window.start.to_string()),
                            ("expiry_to".into(), window_end.to_string()),
                        ],
                    )
                    .await?;
                let data = body
                    .get("data")
                    .and_then(Value::as_array)
                    .ok_or(IndstocksError::InvalidOptionCatalogue)?;
                expiries.extend(
                    data.iter()
                        .map(|value| {
                            value
                                .as_str()
                                .and_then(|value| {
                                    chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()
                                })
                                .ok_or(IndstocksError::InvalidOptionCatalogue)
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                );
            }
        }
        if start <= today && end >= today {
            let body = self
                .get_json(
                    "/market/instruments/expiries",
                    &[
                        ("underlying".into(), spec.futures_name.into()),
                        ("segment".into(), "DERIVATIVE".into()),
                    ],
                )
                .await?;
            let data = body
                .get("data")
                .and_then(Value::as_array)
                .ok_or(IndstocksError::InvalidOptionCatalogue)?;
            expiries.extend(
                data.iter()
                    .map(|value| {
                        value
                            .as_str()
                            .and_then(|value| {
                                chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()
                            })
                            .ok_or(IndstocksError::InvalidOptionCatalogue)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        expiries.retain(|expiry| *expiry >= start && *expiry <= end);
        expiries.sort();
        expiries.dedup();
        Ok(expiries)
    }

    /// Resolve the complete option chain for one expiry from live or expired contract APIs.
    pub async fn option_chain(
        &self,
        underlying_key: &str,
        expiry: chrono::NaiveDate,
    ) -> Result<Vec<OptionContract>, IndstocksError> {
        let spec = underlying_by_key(underlying_key)
            .ok_or_else(|| IndstocksError::UnsupportedUnderlying(underlying_key.to_owned()))?;
        let today = chrono::Utc::now()
            .with_timezone(&chrono_tz::Asia::Kolkata)
            .date_naive();
        let live = expiry >= today;
        let mut contracts = Vec::new();
        if live {
            let mut page = 1_u64;
            loop {
                let body = self
                    .get_json(
                        "/market/instruments/search",
                        &[
                            ("underlying".into(), spec.futures_name.into()),
                            ("segment".into(), "DERIVATIVE".into()),
                            ("instrument_type".into(), "OPTIDX".into()),
                            ("expiry".into(), expiry.to_string()),
                            ("page".into(), page.to_string()),
                            ("page_size".into(), "100".into()),
                        ],
                    )
                    .await?;
                let data = body
                    .get("data")
                    .ok_or(IndstocksError::InvalidOptionCatalogue)?;
                let rows = data
                    .get("instruments")
                    .and_then(Value::as_array)
                    .ok_or(IndstocksError::InvalidOptionCatalogue)?;
                let count = data
                    .get("count")
                    .and_then(Value::as_u64)
                    .unwrap_or(rows.len() as u64);
                contracts.extend(parse_option_contracts(
                    rows,
                    expiry,
                    true,
                    if spec.exchange == "BSE" { "BFO" } else { "NFO" },
                )?);
                if rows.is_empty() || page * 100 >= count {
                    break;
                }
                page += 1;
            }
        } else {
            // Try search endpoint first (may have different permissions than expired/contracts)
            let mut page = 1_u64;
            loop {
                let body = self
                    .get_json(
                        "/market/instruments/search",
                        &[
                            ("underlying".into(), spec.futures_name.into()),
                            ("segment".into(), "DERIVATIVE".into()),
                            ("instrument_type".into(), "OPTIDX".into()),
                            ("expiry".into(), expiry.to_string()),
                            ("page".into(), page.to_string()),
                            ("page_size".into(), "100".into()),
                        ],
                    )
                    .await;
                match body {
                    Ok(body) => {
                        let data = body
                            .get("data")
                            .ok_or(IndstocksError::InvalidOptionCatalogue)?;
                        let rows = data
                            .get("instruments")
                            .and_then(Value::as_array)
                            .ok_or(IndstocksError::InvalidOptionCatalogue)?;
                        let count = data
                            .get("count")
                            .and_then(Value::as_u64)
                            .unwrap_or(rows.len() as u64);
                        contracts.extend(parse_option_contracts(
                            rows,
                            expiry,
                            false,
                            if spec.exchange == "BSE" { "BFO" } else { "NFO" },
                        )?);
                        if rows.is_empty() || page * 100 >= count {
                            break;
                        }
                        page += 1;
                    }
                    Err(_) => {
                        // Fall back to expired/contracts endpoint
                        let body = self
                            .get_json(
                                "/market/instruments/expired/contracts",
                                &[
                                    ("underlying".into(), spec.futures_name.into()),
                                    ("segment".into(), "DERIVATIVE".into()),
                                    ("expiry".into(), expiry.to_string()),
                                    ("instrument_type".into(), "OPTIDX".into()),
                                ],
                            )
                            .await?;
                        let rows = body
                            .get("data")
                            .and_then(Value::as_array)
                            .ok_or(IndstocksError::InvalidOptionCatalogue)?;
                        contracts.extend(parse_option_contracts(
                            rows,
                            expiry,
                            false,
                            if spec.exchange == "BSE" { "BFO" } else { "NFO" },
                        )?);
                        break;
                    }
                }
            }
        }
        Ok(contracts)
    }

    /// Stream the front-month futures signal series, switching contracts on the day after expiry.
    pub async fn stream_futures_range<'a>(
        &'a self,
        underlying_key: &str,
        interval: &str,
        start: chrono::NaiveDate,
        end: chrono::NaiveDate,
    ) -> Result<impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send + 'a, IndstocksError>
    {
        max_request_days(interval)?;
        let spec = underlying_by_key(underlying_key)
            .ok_or_else(|| IndstocksError::UnsupportedUnderlying(underlying_key.to_owned()))?;
        let roll = self.futures_roll(underlying_key, start, end).await?;
        let windows = roll.segments(start, end)?;
        let segment = if spec.exchange == "BSE" { "BFO" } else { "NFO" };
        let interval = interval.to_owned();
        Ok(async_stream::try_stream! {
            for window in windows {
                if window.identifier.starts_with("NFO_") || window.identifier.starts_with("BFO_") {
                    let batches = self.stream_live_range(std::slice::from_ref(&window.identifier), &interval, window.start, window.end_inclusive)?;
                    futures_util::pin_mut!(batches);
                    while let Some(batch) = batches.next().await {
                        yield batch?;
                    }
                } else {
                    let batches = self.stream_expired_range(std::slice::from_ref(&window.identifier), segment, &interval, window.start, window.end_inclusive)?;
                    futures_util::pin_mut!(batches);
                    while let Some(batch) = batches.next().await {
                        yield batch?;
                    }
                }
            }
        })
    }

    /// Lazily fetch a range by supported provider date windows and live-code batches.
    /// Each validated batch is yielded before the next request starts.
    pub fn stream_live_range<'a>(
        &'a self,
        ids: &[String],
        interval: &str,
        start_inclusive: chrono::NaiveDate,
        end_inclusive: chrono::NaiveDate,
    ) -> Result<
        impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send + use<'a>,
        IndstocksError,
    > {
        max_request_days(interval)?;
        let windows = plan_request_windows(start_inclusive, end_inclusive, interval)?;
        let batches = batch_identifiers(ids, IdentifierKind::LiveScripCode);
        let interval = interval.to_owned();
        Ok(async_stream::try_stream! {
            for window in windows {
                for requested_ids in &batches {
                    let data = self.fetch_live_batch(requested_ids, &interval, window).await?;
                    yield CandleBatch {
                        window,
                        interval: interval.clone(),
                        requested_ids: requested_ids.clone(),
                        data,
                    };
                }
            }
        })
    }

    /// Resolve a supported underlying through the INDstocks index master and stream its candles.
    pub async fn stream_index_range<'a>(
        &'a self,
        underlying_key: &str,
        interval: &str,
        start_inclusive: chrono::NaiveDate,
        end_inclusive: chrono::NaiveDate,
    ) -> Result<
        impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send + use<'a>,
        IndstocksError,
    > {
        let (exchange, index_name) = crate::instrument::index_alias(underlying_key)
            .ok_or_else(|| IndstocksError::UnsupportedIndexKey(underlying_key.to_owned()))?;
        let id = self.index_code(exchange, index_name).await?;
        self.stream_live_range(&[id], interval, start_inclusive, end_inclusive)
    }

    /// Lazily fetch an expired-contract range using the separate 50-symbol endpoint cap.
    pub fn stream_expired_range<'a>(
        &'a self,
        symbols: &[String],
        segment: &str,
        interval: &str,
        start_inclusive: chrono::NaiveDate,
        end_inclusive: chrono::NaiveDate,
    ) -> Result<impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send + 'a, IndstocksError>
    {
        max_request_days(interval)?;
        if !matches!(segment, "NFO" | "BFO") {
            return Err(IndstocksError::HttpStatus(400));
        }
        let windows = plan_request_windows(start_inclusive, end_inclusive, interval)?;
        let batches = batch_identifiers(symbols, IdentifierKind::ExpiredTradingSymbol);
        let interval = interval.to_owned();
        let segment = segment.to_owned();
        Ok(async_stream::try_stream! {
            for window in windows {
                for requested_ids in &batches {
                    let data = self
                        .fetch_expired_batch(requested_ids, &segment, &interval, window)
                        .await?;
                    yield CandleBatch {
                        window,
                        interval: interval.clone(),
                        requested_ids: requested_ids.clone(),
                        data,
                    };
                }
            }
        })
    }

    async fn fetch_live_batch(
        &self,
        ids: &[String],
        interval: &str,
        window: RequestWindow,
    ) -> Result<ParsedCandleResponse, IndstocksError> {
        self.ensure_batch_size(ids, IdentifierKind::LiveScripCode)?;
        let (start_time, end_time) = window.epoch_millisecond_bounds()?;
        let params = vec![
            ("scrip-codes".to_owned(), ids.join(",")),
            ("start_time".to_owned(), start_time.to_string()),
            ("end_time".to_owned(), end_time.to_string()),
        ];
        let body = self
            .get_json(&format!("/market/historical/{interval}"), &params)
            .await?;
        Ok(parse_candle_response(&body, ids, window, interval)?)
    }

    async fn fetch_expired_batch(
        &self,
        symbols: &[String],
        segment: &str,
        interval: &str,
        window: RequestWindow,
    ) -> Result<ParsedCandleResponse, IndstocksError> {
        self.ensure_batch_size(symbols, IdentifierKind::ExpiredTradingSymbol)?;
        let (start_time, end_time) = window.epoch_millisecond_bounds()?;
        let params = vec![
            ("trading-symbols".to_owned(), symbols.join(",")),
            ("segment".to_owned(), segment.to_owned()),
            ("start_time".to_owned(), start_time.to_string()),
            ("end_time".to_owned(), end_time.to_string()),
        ];
        let body = self
            .get_json(&format!("/market/historical/expired/{interval}"), &params)
            .await?;
        Ok(parse_candle_response(&body, symbols, window, interval)?)
    }

    async fn get_json(
        &self,
        path: &str,
        params: &[(String, String)],
    ) -> Result<Value, IndstocksError> {
        for attempt in 0..MAX_ATTEMPTS {
            self.limiter.wait_turn().await;
            let response = self
                .http
                .get(format!("{}{path}", self.base_url))
                .query(params)
                .send()
                .await;
            let response = match response {
                Ok(response) => response,
                Err(error) if attempt + 1 < MAX_ATTEMPTS => {
                    let _ = error;
                    tokio::time::sleep(Duration::from_millis(250 * (1 << attempt))).await;
                    continue;
                }
                Err(_) => {
                    return Err(IndstocksError::RetriesExhausted {
                        attempts: MAX_ATTEMPTS,
                        reason: "transport error or timeout".to_owned(),
                    });
                }
            };

            let status = response.status();
            if status == reqwest::StatusCode::UNAUTHORIZED
                || status == reqwest::StatusCode::FORBIDDEN
            {
                return Err(IndstocksError::RejectedRequest {
                    endpoint: path.to_owned(),
                    status: status.as_u16(),
                });
            }
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                if attempt + 1 < MAX_ATTEMPTS {
                    let retry_after = response
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(2 * (1 << attempt));
                    let delay = Duration::from_secs(retry_after);
                    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                        self.limiter.defer_for(delay).await;
                    }
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(IndstocksError::RetriesExhausted {
                    attempts: MAX_ATTEMPTS,
                    reason: format!("HTTP {}", status.as_u16()),
                });
            }
            if !status.is_success() {
                return Err(IndstocksError::HttpStatus(status.as_u16()));
            }
            return response
                .json()
                .await
                .map_err(|_| IndstocksError::InvalidJson);
        }
        unreachable!("bounded retry loop returns on every branch")
    }

    async fn get_text(
        &self,
        path: &str,
        params: &[(String, String)],
    ) -> Result<String, IndstocksError> {
        for attempt in 0..MAX_ATTEMPTS {
            self.limiter.wait_turn().await;
            let response = self
                .http
                .get(format!("{}{path}", self.base_url))
                .query(params)
                .send()
                .await;
            let response = match response {
                Ok(response) => response,
                Err(_) if attempt + 1 < MAX_ATTEMPTS => {
                    tokio::time::sleep(Duration::from_millis(250 * (1 << attempt))).await;
                    continue;
                }
                Err(_) => {
                    return Err(IndstocksError::RetriesExhausted {
                        attempts: MAX_ATTEMPTS,
                        reason: "transport error or timeout".to_owned(),
                    });
                }
            };
            let status = response.status();
            if status == reqwest::StatusCode::UNAUTHORIZED
                || status == reqwest::StatusCode::FORBIDDEN
            {
                return Err(IndstocksError::RejectedRequest {
                    endpoint: path.to_owned(),
                    status: status.as_u16(),
                });
            }
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                if attempt + 1 < MAX_ATTEMPTS {
                    let retry_after = response
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(2 * (1 << attempt));
                    let delay = Duration::from_secs(retry_after);
                    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                        self.limiter.defer_for(delay).await;
                    }
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(IndstocksError::RetriesExhausted {
                    attempts: MAX_ATTEMPTS,
                    reason: format!("HTTP {}", status.as_u16()),
                });
            }
            if !status.is_success() {
                return Err(IndstocksError::HttpStatus(status.as_u16()));
            }
            return response
                .text()
                .await
                .map_err(|_| IndstocksError::InvalidIndexMaster);
        }
        unreachable!("bounded retry loop returns on every branch")
    }

    fn ensure_batch_size(
        &self,
        ids: &[String],
        kind: IdentifierKind,
    ) -> Result<(), IndstocksError> {
        let max = kind.max_per_request();
        if ids.len() > max {
            return Err(IndstocksError::TooManyIdentifiers {
                actual: ids.len(),
                max,
            });
        }
        Ok(())
    }
}

fn parse_option_contracts(
    rows: &[Value],
    expiry: chrono::NaiveDate,
    live: bool,
    prefix: &str,
) -> Result<Vec<OptionContract>, IndstocksError> {
    let mut contracts = Vec::with_capacity(rows.len());
    for row in rows {
        let strike_value = row
            .get("strike_price")
            .ok_or(IndstocksError::InvalidOptionCatalogue)?;
        let strike = strike_value
            .as_f64()
            .or_else(|| {
                strike_value
                    .as_str()
                    .and_then(|value| value.parse::<f64>().ok())
            })
            .filter(|value| value.is_finite() && value.fract() == 0.0)
            .map(|value| value as i64)
            .ok_or(IndstocksError::InvalidOptionCatalogue)?;
        let option_type = row
            .get("option_type")
            .and_then(Value::as_str)
            .filter(|kind| matches!(*kind, "CE" | "PE"))
            .ok_or(IndstocksError::InvalidOptionCatalogue)?;
        let identifier = if live {
            let raw_id = row
                .get("security_id")
                .ok_or(IndstocksError::InvalidOptionCatalogue)?;
            let id = raw_id
                .as_str()
                .map(str::to_owned)
                .or_else(|| raw_id.as_i64().map(|id| id.to_string()))
                .ok_or(IndstocksError::InvalidOptionCatalogue)?;
            format!("{prefix}_{id}")
        } else {
            row.get("trading_symbol")
                .and_then(Value::as_str)
                .filter(|symbol| !symbol.is_empty())
                .ok_or(IndstocksError::InvalidOptionCatalogue)?
                .to_owned()
        };
        contracts.push(OptionContract {
            identifier,
            strike,
            option_type: option_type.to_owned(),
            expiry,
            live,
        });
    }
    contracts.sort_by(|a, b| {
        a.strike
            .cmp(&b.strike)
            .then_with(|| a.option_type.cmp(&b.option_type))
            .then_with(|| a.identifier.cmp(&b.identifier))
    });
    contracts.dedup_by(|a, b| {
        a.strike == b.strike && a.option_type == b.option_type && a.expiry == b.expiry
    });
    Ok(contracts)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use axum::{
        Json, Router,
        extract::{Path, Query, State},
        routing::get,
    };
    use chrono::NaiveDate;
    use futures_util::StreamExt;
    use serde_json::{Map, Value, json};
    use tokio::net::TcpListener;

    use crate::{client::IndstocksClient, rate_limit::RequestRateLimiter};

    type HistoryRequests = Arc<Mutex<Vec<HashMap<String, String>>>>;

    async fn history(
        State(requests): State<HistoryRequests>,
        Path(_interval): Path<String>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        requests.lock().unwrap().push(query.clone());
        let ids = query["scrip-codes"].split(',');
        let data = ids
            .map(|id| (id.to_owned(), json!({"candles": []})))
            .collect::<Map<_, _>>();
        Json(json!({"success": true, "data": data}))
    }

    fn date(value: &str) -> NaiveDate {
        NaiveDate::parse_from_str(value, "%Y-%m-%d").unwrap()
    }

    #[tokio::test]
    async fn live_range_stream_splits_both_dates_and_identifiers_before_fetching() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route("/market/historical/{interval}", get(history))
            .with_state(requests.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = IndstocksClient::with_endpoint(
            "test-token",
            format!("http://{address}"),
            RequestRateLimiter::with_spacing(Duration::ZERO),
        )
        .unwrap();
        let ids = (0..6).map(|i| format!("NSE_{i}")).collect::<Vec<_>>();
        let stream = client
            .stream_live_range(&ids, "1minute", date("2025-01-01"), date("2025-01-15"))
            .unwrap();
        futures_util::pin_mut!(stream);
        let mut chunks = Vec::new();
        while let Some(chunk) = stream.next().await {
            chunks.push(chunk.unwrap());
        }
        server.abort();

        assert_eq!(chunks.len(), 6);
        assert_eq!(chunks[0].window.start, date("2025-01-01"));
        assert_eq!(chunks[0].window.end_exclusive, date("2025-01-08"));
        assert_eq!(chunks[2].window.start, date("2025-01-08"));
        assert_eq!(chunks[4].window.start, date("2025-01-15"));
        assert_eq!(chunks[5].window.end_exclusive, date("2025-01-16"));
        assert_eq!(chunks[0].requested_ids.len(), 5);
        assert_eq!(chunks[1].requested_ids, vec!["NSE_5"]);

        let observed = requests.lock().unwrap();
        assert_eq!(observed.len(), 6);
        assert_eq!(observed[0]["start_time"], "1735669800000");
        assert_eq!(observed[0]["end_time"], "1736274600000");
        assert_eq!(observed[1]["scrip-codes"], "NSE_5");
    }

    async fn index_master() -> &'static str {
        "exchange,name,security_id\nNSE,NIFTY 50,13\nBSE,SENSEX,1\n"
    }

    #[tokio::test]
    async fn index_code_lookup_fetches_and_caches_the_indstocks_master() {
        let app = Router::new().route("/market/instruments", get(index_master));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = IndstocksClient::with_endpoint(
            "test-token",
            format!("http://{address}"),
            RequestRateLimiter::with_spacing(Duration::ZERO),
        )
        .unwrap();

        assert_eq!(
            client.index_code("NSE", "NIFTY 50").await.unwrap(),
            "NIDX_13"
        );
        assert_eq!(client.index_code("BSE", "SENSEX").await.unwrap(), "BIDX_1");
        server.abort();
    }

    #[tokio::test]
    async fn index_range_resolves_security_code_then_streams_historical_candles() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route("/market/instruments", get(index_master))
            .route("/market/historical/{interval}", get(history))
            .with_state(requests.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = IndstocksClient::with_endpoint(
            "test-token",
            format!("http://{address}"),
            RequestRateLimiter::with_spacing(Duration::ZERO),
        )
        .unwrap();

        let stream = client
            .stream_index_range(
                "NSE_INDEX|Nifty 50",
                "1minute",
                date("2025-01-01"),
                date("2025-01-01"),
            )
            .await
            .unwrap();
        futures_util::pin_mut!(stream);
        assert!(stream.next().await.unwrap().is_ok());
        assert!(stream.next().await.is_none());
        server.abort();
        assert_eq!(requests.lock().unwrap()[0]["scrip-codes"], "NIDX_13");
    }

    #[tokio::test]
    async fn five_year_index_fetch_uses_indmoney_master_and_contiguous_seven_day_batches() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route("/market/instruments", get(index_master))
            .route("/market/historical/{interval}", get(history))
            .with_state(requests.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = IndstocksClient::with_endpoint(
            "test-token",
            format!("http://{address}"),
            RequestRateLimiter::with_spacing(Duration::ZERO),
        )
        .unwrap();
        let start = date("2021-12-03");
        let end = date("2026-12-02");
        let expected = crate::planner::plan_request_windows(start, end, "1minute").unwrap();
        let mut batches = Box::pin(
            client
                .stream_index_range("NSE_INDEX|Nifty 50", "1minute", start, end)
                .await
                .unwrap(),
        );
        let mut actual = Vec::new();
        while let Some(batch) = batches.next().await {
            actual.push(batch.unwrap());
        }
        server.abort();

        assert_eq!(actual.len(), expected.len());
        for (batch, window) in actual.iter().zip(expected) {
            assert_eq!(batch.window, window);
            assert_eq!(batch.requested_ids, ["NIDX_13"]);
            assert!(
                window
                    .end_exclusive
                    .signed_duration_since(window.start)
                    .num_days()
                    <= 7
            );
        }
        let observed = requests.lock().unwrap();
        assert_eq!(observed.len(), actual.len());
        assert!(
            observed
                .iter()
                .all(|request| request["scrip-codes"] == "NIDX_13")
        );
    }

    type CatalogRequests = Arc<Mutex<Vec<(String, HashMap<String, String>)>>>;

    async fn expired_expiries(
        State(requests): State<CatalogRequests>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        requests
            .lock()
            .unwrap()
            .push(("expired-expiries".into(), query));
        Json(json!({"status":"success","data":["2025-03-27"]}))
    }

    async fn expired_contracts(
        State(requests): State<CatalogRequests>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        requests
            .lock()
            .unwrap()
            .push(("expired-contracts".into(), query));
        Json(json!({"status":"success","data":[{"trading_symbol":"NIFTY25MAR27FUT"}]}))
    }

    async fn live_futures(
        State(requests): State<CatalogRequests>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        requests
            .lock()
            .unwrap()
            .push(("live-futures".into(), query));
        Json(
            json!({"status":"success","data":{"count":1,"instruments":[{"security_id":"58072","expiry":"2025-04-24"}]}}),
        )
    }

    async fn live_history(
        State(requests): State<CatalogRequests>,
        Path(_interval): Path<String>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        requests
            .lock()
            .unwrap()
            .push(("live-history".into(), query.clone()));
        let data = query["scrip-codes"]
            .split(',')
            .map(|id| (id.to_owned(), json!({"candles":[]})))
            .collect::<Map<_, _>>();
        Json(json!({"success":true,"data":data}))
    }

    async fn expired_history(
        State(requests): State<CatalogRequests>,
        Path(_interval): Path<String>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        requests
            .lock()
            .unwrap()
            .push(("expired-history".into(), query.clone()));
        let data = query["trading-symbols"]
            .split(',')
            .map(|id| (id.to_owned(), json!({"candles":[]})))
            .collect::<Map<_, _>>();
        Json(json!({"success":true,"data":data}))
    }

    #[tokio::test]
    async fn futures_range_resolves_expired_and_live_contracts_and_switches_after_expiry() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route(
                "/market/instruments/expired/expiries",
                get(expired_expiries),
            )
            .route(
                "/market/instruments/expired/contracts",
                get(expired_contracts),
            )
            .route("/market/instruments/search", get(live_futures))
            .route("/market/historical/{interval}", get(live_history))
            .route(
                "/market/historical/expired/{interval}",
                get(expired_history),
            )
            .with_state(requests.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = IndstocksClient::with_endpoint(
            "test-token",
            format!("http://{address}"),
            RequestRateLimiter::with_spacing(Duration::ZERO),
        )
        .unwrap();

        let stream = client
            .stream_futures_range(
                "NSE_INDEX|Nifty 50",
                "1minute",
                date("2025-03-25"),
                date("2025-03-29"),
            )
            .await
            .unwrap();
        futures_util::pin_mut!(stream);
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        server.abort();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].requested_ids, ["NIFTY25MAR27FUT"]);
        assert_eq!(batches[0].window.start, date("2025-03-25"));
        assert_eq!(batches[0].window.end_exclusive, date("2025-03-28"));
        assert_eq!(batches[1].requested_ids, ["NFO_58072"]);
        assert_eq!(batches[1].window.start, date("2025-03-28"));
        assert_eq!(batches[1].window.end_exclusive, date("2025-03-30"));
        let requests = requests.lock().unwrap();
        assert!(
            requests
                .iter()
                .any(|(route, query)| route == "expired-history" && query["segment"] == "NFO")
        );
        assert!(
            requests.iter().any(
                |(route, query)| route == "live-history" && query["scrip-codes"] == "NFO_58072"
            )
        );
    }

    async fn expired_option_rows() -> Json<Value> {
        Json(
            json!({"status":"success","data":[{"trading_symbol":"NIFTY25MAR2725000CE","strike_price":"25000.0","option_type":"CE"}]}),
        )
    }

    async fn live_option_rows() -> Json<Value> {
        Json(
            json!({"status":"success","data":{"count":1,"instruments":[{"security_id":"99","strike_price":25000,"option_type":"CE"}]}}),
        )
    }

    async fn expired_expiry_rows(State(today): State<NaiveDate>) -> Json<Value> {
        Json(json!({"status":"success","data":[(today - chrono::Days::new(7)).to_string()]}))
    }

    async fn live_expiry_rows(State(today): State<NaiveDate>) -> Json<Value> {
        Json(json!({"status":"success","data":[(today + chrono::Days::new(7)).to_string()]}))
    }

    #[tokio::test]
    async fn option_expiry_and_chain_apis_distinguish_live_from_expired_contracts() {
        let today = chrono::Utc::now()
            .with_timezone(&chrono_tz::Asia::Kolkata)
            .date_naive();
        let app = Router::new()
            .route(
                "/market/instruments/expired/expiries",
                get(expired_expiry_rows),
            )
            .route("/market/instruments/expiries", get(live_expiry_rows))
            .route(
                "/market/instruments/expired/contracts",
                get(expired_option_rows),
            )
            .route("/market/instruments/search", get(live_option_rows))
            .with_state(today);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = IndstocksClient::with_endpoint(
            "test-token",
            format!("http://{address}"),
            RequestRateLimiter::with_spacing(Duration::ZERO),
        )
        .unwrap();

        let expiries = client
            .option_expiries(
                "NSE_INDEX|Nifty 50",
                today - chrono::Days::new(14),
                today + chrono::Days::new(14),
            )
            .await
            .unwrap();
        assert_eq!(
            expiries,
            [today - chrono::Days::new(7), today + chrono::Days::new(7)]
        );

        let expired = client
            .option_chain("NSE_INDEX|Nifty 50", date("2025-03-27"))
            .await
            .unwrap();
        assert_eq!(expired[0].identifier, "NIFTY25MAR2725000CE");
        assert!(!expired[0].live);
        let live_expiry = today + chrono::Days::new(7);
        let live = client
            .option_chain("NSE_INDEX|Nifty 50", live_expiry)
            .await
            .unwrap();
        assert_eq!(live[0].identifier, "NFO_99");
        assert!(live[0].live);
        server.abort();
    }
}
