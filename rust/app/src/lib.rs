use std::{collections::BTreeMap, path::PathBuf, pin::Pin, sync::Arc};

use axum::{
    Form, Json, Router,
    extract::{Path, State},
    http::{
        Request, StatusCode,
        header::{HOST, ORIGIN},
    },
    middleware::{self, Next},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
};
use bhav_data::{
    client::{CandleBatch, IndstocksClient, IndstocksError},
    delta_cache::DeltaCandleCache,
    instrument::underlying_by_key,
    instruments::{InstrumentResolver, OptionContract},
    planner::{DateRangeError, RequestWindow, plan_request_windows},
};
use bhav_engine::{
    engine::{
        BacktestConfig, BacktestEvent, OptionExecutionFuture, OptionExecutor, OptionFill,
        OptionIntent, OptionMarksFuture, OptionOrderResult, Strategy, StrategyContext,
        run_streaming, run_streaming_with_options,
    },
    metrics::{DEFAULT_MONTE_CARLO_SEED, compute_metrics, run_monte_carlo},
    portfolio::IndianCostModel,
    strategy::{NiftyPivotBollingerSupertrendRsi, SignalAction, SignalSide},
};
use chrono::{DateTime, Utc};
use chrono::{Days, NaiveDate};
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::RwLock;

const MAX_ACTIVE_RUNS: usize = 2;
const NIFTY_OPTIONS_STRATEGY: &str = "dd_nifty_pivot_bb_supertrend_rsi";
type BacktestEventStream<'a> = Pin<
    Box<
        dyn Stream<
                Item = Result<
                    BacktestEvent,
                    bhav_engine::engine::BacktestError<std::convert::Infallible>,
                >,
            > + Send
            + 'a,
    >,
>;

#[derive(Clone, Default)]
pub struct AppState {
    inner: Arc<RwLock<AppInner>>,
}

impl AppState {
    pub async fn from_env() -> Self {
        let state = Self::default();
        if let Ok(token) = std::env::var("INDSTOCKS_TOKEN")
            && !token.trim().is_empty()
        {
            state
                .inner
                .write()
                .await
                .credentials
                .insert("indstocks".into(), token);
        }
        let status_dir = default_runs_dir().join(".status");
        if let Ok(mut entries) = tokio::fs::read_dir(&status_dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let Ok(bytes) = tokio::fs::read(entry.path()).await else {
                    continue;
                };
                let Ok(mut run) = serde_json::from_slice::<RunStatus>(&bytes) else {
                    continue;
                };
                if matches!(run.status.as_str(), "queued" | "running") {
                    run.status = "failed".into();
                    run.error = Some("server restarted while the backtest was running".into());
                    persist_run_status(&run).await;
                }
                state.inner.write().await.runs.insert(run.id.clone(), run);
            }
        }
        state
    }
}

#[derive(Default)]
struct AppInner {
    credentials: BTreeMap<String, String>,
    runs: BTreeMap<String, RunStatus>,
    abort_handles: BTreeMap<String, tokio::task::AbortHandle>,
}

#[derive(Deserialize)]
struct CredentialInput {
    token: String,
}

#[derive(Deserialize)]
struct CredentialForm {
    token: String,
}

#[derive(Serialize)]
struct CredentialStatus {
    provider: String,
    configured: bool,
}

#[derive(Serialize)]
struct CredentialStatusList {
    providers: Vec<CredentialStatus>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunStatus {
    pub id: String,
    pub strategy: String,
    pub status: String,
    pub start_date: String,
    pub end_date: String,
    pub completed_batches: u64,
    pub processed_candles: u64,
    pub through_utc: Option<String>,
    pub error: Option<String>,
    pub result_path: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RunRequest {
    pub strategy: String,
    pub start_date: String,
    pub end_date: String,
    pub underlying: String,
    pub starting_capital: f64,
}

#[derive(Deserialize)]
struct RunForm {
    strategy: String,
    start_date: String,
    end_date: String,
    underlying: String,
    starting_capital: f64,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/settings/indstocks", post(save_form_token))
        .route("/runs", post(start_form_run))
        .route("/runs/{run_id}", get(run_page))
        .route("/api/health", get(health))
        .route("/api/settings/credentials", get(credential_status))
        .route(
            "/api/settings/credentials/{provider}",
            post(save_token).delete(clear_token),
        )
        .route("/api/runs", get(list_runs).post(create_run))
        .route("/api/runs/{run_id}", get(get_run).delete(cancel_run))
        .route("/api/runs/{run_id}/results", get(get_results))
        .route(
            "/api/runs/{run_id}/artifacts/{artifact}",
            get(download_artifact),
        )
        .layer(middleware::from_fn(reject_cross_origin))
        .with_state(state)
}

async fn reject_cross_origin(request: Request<axum::body::Body>, next: Next) -> Response {
    if let Some(origin) = request.headers().get(ORIGIN) {
        let origin = origin.to_str().unwrap_or_default();
        let host = request
            .headers()
            .get(HOST)
            .and_then(|value| value.to_str().ok());
        let origin_host = origin
            .strip_prefix("http://")
            .or_else(|| origin.strip_prefix("https://"))
            .map(|value| value.trim_end_matches('/'));
        if origin_host.is_none() || host != origin_host {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    next.run(request).await
}

async fn index(State(state): State<AppState>) -> Html<String> {
    let inner = state.inner.read().await;
    let configured = inner.credentials.contains_key("indstocks");
    let status = if configured {
        "Configured in memory"
    } else {
        "Not configured"
    };
    let recent = inner
        .runs
        .values()
        .rev()
        .take(20)
        .map(|run| {
            format!(
                "<li><a href=\"/runs/{}\">{} · {}</a></li>",
                run.id, run.id, run.status
            )
        })
        .collect::<String>();
    Html(format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>Bhav Rust</title></head><body><main><h1>Bhav Backtester</h1><p>INDstocks API token: <strong>{status}</strong></p><form method=\"post\" action=\"/settings/indstocks\"><label for=\"token\">INDstocks API token</label><input id=\"token\" name=\"token\" type=\"password\" autocomplete=\"new-password\" required><button type=\"submit\">Save for this session</button></form><p>Credentials stay in server memory and are never returned by the API.</p><h2>Start a streamed backtest</h2><form method=\"post\" action=\"/runs\"><label>Strategy <select name=\"strategy\"><option value=\"sample_long_futures\">Sample long futures</option><option value=\"dd_nifty_pivot_bb_supertrend_rsi\">NIFTY Pivot / Bollinger / Supertrend / RSI options</option></select></label><label>Start date <input name=\"start_date\" type=\"date\" required></label><label>End date <input name=\"end_date\" type=\"date\" required></label><label>Underlying <select name=\"underlying\"><option value=\"NSE_INDEX|Nifty 50\">NIFTY 50</option></select></label><label>Starting capital <input name=\"starting_capital\" type=\"number\" min=\"1\" value=\"500000\" required></label><button type=\"submit\">Start backtest</button></form><p>The NIFTY options strategy uses rolled NIFTY futures for signals, India VIX for its filter, and NIFTY 50 index options for CE/PE fills.</p><h2>Recent runs</h2><ul>{recent}</ul></main></body></html>"
    ))
}

async fn save_form_token(
    State(state): State<AppState>,
    Form(input): Form<CredentialForm>,
) -> impl IntoResponse {
    if store_token(&state, "indstocks", input.token).await.is_err() {
        return (StatusCode::BAD_REQUEST, "A non-empty token is required").into_response();
    }
    Redirect::to("/").into_response()
}

async fn start_form_run(
    State(state): State<AppState>,
    Form(form): Form<RunForm>,
) -> impl IntoResponse {
    let request = RunRequest {
        strategy: form.strategy,
        start_date: form.start_date,
        end_date: form.end_date,
        underlying: form.underlying,
        starting_capital: form.starting_capital,
    };
    match begin_run(state, request).await {
        Ok(id) => Redirect::to(&format!("/runs/{id}")).into_response(),
        Err((status, message)) => (
            status,
            Html(format!("<p>{message}</p><p><a href=\"/\">Back</a></p>")),
        )
            .into_response(),
    }
}

async fn run_page(State(state): State<AppState>, Path(run_id): Path<String>) -> impl IntoResponse {
    match state.inner.read().await.runs.get(&run_id).cloned() {
        Some(run) => {
            let refresh = if matches!(run.status.as_str(), "queued" | "running") {
                "<meta http-equiv=\"refresh\" content=\"2\">"
            } else {
                ""
            };
            let results = if run.status == "completed" {
                format!(
                    "<p><a href=\"/api/runs/{}/results\">View results JSON</a></p>",
                    run.id
                )
            } else {
                String::new()
            };
            let through = run.through_utc.as_deref().unwrap_or("pending");
            Html(format!("<!doctype html><html><head>{refresh}<title>Bhav run</title></head><body><main><h1>Backtest {}</h1><p>Status: {}</p><p>Strategy: {}</p><p>Dates: {} to {}</p><p>Fetched and replayed {} candles in {} batches.</p><p>Through: {}</p><p>Error: {}</p><p>Result: {}</p>{results}<a href=\"/\">Back</a></main></body></html>", escape_html(&run.id), escape_html(&run.status), escape_html(&run.strategy), escape_html(&run.start_date), escape_html(&run.end_date), run.processed_candles, run.completed_batches, escape_html(through), escape_html(run.error.as_deref().unwrap_or("none")), escape_html(run.result_path.as_deref().unwrap_or("pending")))).into_response()
        }
        None => (StatusCode::NOT_FOUND, "run not found").into_response(),
    }
}

async fn health() -> Json<serde_json::Value> {
    Json(json!({"status":"ok","app":"bhav-rust"}))
}

async fn credential_status(State(state): State<AppState>) -> Json<CredentialStatusList> {
    let inner = state.inner.read().await;
    Json(CredentialStatusList {
        providers: ["indstocks", "upstox"]
            .into_iter()
            .map(|provider| CredentialStatus {
                provider: provider.to_owned(),
                configured: inner.credentials.contains_key(provider),
            })
            .collect(),
    })
}

async fn save_token(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    Json(input): Json<CredentialInput>,
) -> impl IntoResponse {
    if !matches!(provider.as_str(), "indstocks" | "upstox") {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"unknown provider"})),
        )
            .into_response();
    }
    if store_token(&state, &provider, input.token).await.is_err() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"a non-empty token is required"})),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(json!({"provider":provider,"configured":true})),
    )
        .into_response()
}

async fn clear_token(
    State(state): State<AppState>,
    Path(provider): Path<String>,
) -> impl IntoResponse {
    if !matches!(provider.as_str(), "indstocks" | "upstox") {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"unknown provider"})),
        )
            .into_response();
    }
    state.inner.write().await.credentials.remove(&provider);
    (
        StatusCode::OK,
        Json(json!({"provider":provider,"configured":false})),
    )
        .into_response()
}

async fn create_run(
    State(state): State<AppState>,
    Json(request): Json<RunRequest>,
) -> impl IntoResponse {
    match begin_run(state, request).await {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(json!({"id":id,"status":"queued"})),
        )
            .into_response(),
        Err((status, message)) => (status, Json(json!({"error":message}))).into_response(),
    }
}

async fn list_runs(State(state): State<AppState>) -> Json<Vec<RunStatus>> {
    Json(state.inner.read().await.runs.values().cloned().collect())
}

async fn get_run(State(state): State<AppState>, Path(run_id): Path<String>) -> impl IntoResponse {
    match state.inner.read().await.runs.get(&run_id).cloned() {
        Some(run) => (StatusCode::OK, Json(run)).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"run not found"})),
        )
            .into_response(),
    }
}

async fn get_results(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> impl IntoResponse {
    let Some(run) = state.inner.read().await.runs.get(&run_id).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"run not found"})),
        )
            .into_response();
    };
    if run.status != "completed" {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error":"run is not complete"})),
        )
            .into_response();
    }
    match bhav_output::ResultWriter::new(default_runs_dir()).read(&run_id) {
        Ok(artifacts) => {
            let trades = artifacts.trades.iter().map(|trade| json!({
                "symbol":trade.symbol,"instrument_key":trade.instrument_key,
                "entry_time":trade.entry_time,"exit_time":trade.exit_time,"qty":trade.qty,
                "entry_price":trade.entry_price,"exit_price":trade.exit_price,
                "pnl_gross":trade.pnl_gross,"costs":trade.costs,"pnl_net":trade.pnl_net,"reason":trade.reason
            })).collect::<Vec<_>>();
            let equity = artifacts
                .equity_curve
                .iter()
                .map(|(timestamp, value)| json!({"t":timestamp,"equity":value}))
                .collect::<Vec<_>>();
            (StatusCode::OK, Json(json!({"id":run_id,"manifest":artifacts.manifest,"metrics":artifacts.metrics,"montecarlo":artifacts.montecarlo,"equity_curve":equity,"trades":trades}))).into_response()
        }
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":"run result failed integrity validation"})),
        )
            .into_response(),
    }
}

async fn download_artifact(
    State(state): State<AppState>,
    Path((run_id, artifact)): Path<(String, String)>,
) -> impl IntoResponse {
    if !state.inner.read().await.runs.contains_key(&run_id) {
        return (StatusCode::NOT_FOUND, "run not found").into_response();
    }
    let allowed = [
        "manifest.json",
        "metrics.json",
        "montecarlo.json",
        "trades.parquet",
        "equity_curve.parquet",
    ];
    if !allowed.contains(&artifact.as_str()) {
        return (StatusCode::NOT_FOUND, "artifact not found").into_response();
    }
    match tokio::fs::read(default_runs_dir().join(&run_id).join(&artifact)).await {
        Ok(bytes) => (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
            bytes,
        )
            .into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "artifact not found").into_response(),
    }
}

async fn cancel_run(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> impl IntoResponse {
    let status = {
        let mut inner = state.inner.write().await;
        let Some(current) = inner.runs.get(&run_id) else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"run not found"})),
            )
                .into_response();
        };
        if !matches!(current.status.as_str(), "queued" | "running") {
            return (
                StatusCode::CONFLICT,
                Json(json!({"error":"run is already finished"})),
            )
                .into_response();
        }
        if let Some(handle) = inner.abort_handles.remove(&run_id) {
            handle.abort();
        }
        let Some(current) = inner.runs.get_mut(&run_id) else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"run not found"})),
            )
                .into_response();
        };
        current.status = "cancelled".into();
        current.clone()
    };
    persist_run_status(&status).await;
    (StatusCode::OK, Json(status)).into_response()
}

async fn begin_run(
    state: AppState,
    request: RunRequest,
) -> Result<String, (StatusCode, &'static str)> {
    if !matches!(
        request.strategy.as_str(),
        "sample_long_futures" | NIFTY_OPTIONS_STRATEGY
    ) {
        return Err((
            StatusCode::BAD_REQUEST,
            "strategy must be sample_long_futures or dd_nifty_pivot_bb_supertrend_rsi",
        ));
    }
    if request.strategy == NIFTY_OPTIONS_STRATEGY && request.underlying != "NSE_INDEX|Nifty 50" {
        return Err((
            StatusCode::BAD_REQUEST,
            "the translated options strategy currently supports NIFTY 50 only",
        ));
    }
    let start = NaiveDate::parse_from_str(&request.start_date, "%Y-%m-%d")
        .map_err(|_| (StatusCode::BAD_REQUEST, "start_date must be YYYY-MM-DD"))?;
    let end = NaiveDate::parse_from_str(&request.end_date, "%Y-%m-%d")
        .map_err(|_| (StatusCode::BAD_REQUEST, "end_date must be YYYY-MM-DD"))?;
    if start > end {
        return Err((
            StatusCode::BAD_REQUEST,
            "start_date must be on or before end_date",
        ));
    }
    if !request.starting_capital.is_finite() || request.starting_capital <= 0.0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "starting_capital must be positive and finite",
        ));
    }
    let Some(underlying) = underlying_by_key(&request.underlying) else {
        return Err((StatusCode::BAD_REQUEST, "unsupported underlying"));
    };
    let (token, run_id, status) = {
        let mut inner = state.inner.write().await;
        let active_runs = inner
            .runs
            .values()
            .filter(|run| matches!(run.status.as_str(), "queued" | "running"))
            .count();
        if active_runs >= MAX_ACTIVE_RUNS {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                "the maximum of two active runs has been reached",
            ));
        }
        let token = inner.credentials.get("indstocks").cloned().ok_or((
            StatusCode::CONFLICT,
            "INDstocks credential is not configured",
        ))?;
        let run_id = uuid::Uuid::new_v4().to_string();
        let status = RunStatus {
            id: run_id.clone(),
            strategy: request.strategy.clone(),
            status: "queued".into(),
            start_date: request.start_date.clone(),
            end_date: request.end_date.clone(),
            completed_batches: 0,
            processed_candles: 0,
            through_utc: None,
            error: None,
            result_path: None,
        };
        inner.runs.insert(run_id.clone(), status.clone());
        (token, run_id, status)
    };
    persist_run_status(&status).await;
    let lot_size = underlying.lot_size as i64;
    let task_state = state.clone();
    let task_id = run_id.clone();
    let (start_task, wait_for_registration) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        if wait_for_registration.await.is_ok() {
            execute_run(task_state, task_id, token, request, start, end, lot_size).await;
        }
    });
    state
        .inner
        .write()
        .await
        .abort_handles
        .insert(run_id.clone(), handle.abort_handle());
    let _ = start_task.send(());
    Ok(run_id)
}

async fn execute_run(
    state: AppState,
    run_id: String,
    token: String,
    request: RunRequest,
    start: NaiveDate,
    end: NaiveDate,
    lot_size: i64,
) {
    update_run(&state, &run_id, |run| run.status = "running".into()).await;
    let result = async {
        let client = IndstocksClient::new(&token).map_err(|error| error.to_string())?;
        let cache = DeltaCandleCache::new("cache/indstocks");
        let config = BacktestConfig {
            starting_capital: request.starting_capital,
            cost_model: IndianCostModel::default(),
            ..BacktestConfig::default()
        };
        let (events, execution): (BacktestEventStream<'_>, &'static str) =
            if request.strategy == "sample_long_futures" {
            let batches = cached_futures_range(
                &client,
                cache.clone(),
                &request.underlying,
                "1minute",
                start,
                end,
            )
            .await
            .map_err(|error| error.to_string())?;
            (
                Box::pin(run_streaming(
                    batches,
                    SampleLongFutures { lot_size, entered: false },
                    config,
                )),
                "front-month-futures",
            )
            } else {
            let history_start = start
                .checked_sub_days(Days::new(15))
                .unwrap_or(start);
            let prior_sessions = daily_futures_hlc_by_date(
                &client,
                cache.clone(),
                &request.underlying,
                history_start,
                end,
            )
            .await?;
            let vix_sessions = daily_close_by_date(
                &client,
                cache.clone(),
                "INDIA VIX",
                history_start,
                end,
            )
            .await?;
            let batches = cached_futures_range(
                &client,
                cache.clone(),
                &request.underlying,
                "1minute",
                start,
                end,
            )
            .await
            .map_err(|error| error.to_string())?;
            let executor = IndstocksOptionExecutor::new(
                client.clone(),
                cache,
                &request.underlying,
            )?;
            (
                Box::pin(run_streaming_with_options(
                    batches,
                    NiftyOptionsStrategy {
                        signal: NiftyPivotBollingerSupertrendRsi::default(),
                        underlying_key: request.underlying.clone(),
                        lot_size,
                        prior_sessions,
                        vix_sessions,
                    },
                    config,
                    executor,
                )),
                "front-month-futures-signals/nifty-index-options",
            )
            };
        let mut events = events;
        let mut completed = None;
        while let Some(event) = events.next().await {
            match event.map_err(|error| error.to_string())? {
                BacktestEvent::Progress(progress) => update_run(&state, &run_id, |run| {
                    run.completed_batches = progress.completed_batches;
                    run.processed_candles = progress.processed_candles;
                    run.through_utc = progress.through_utc.map(|timestamp| timestamp.to_rfc3339());
                }).await,
                BacktestEvent::Completed(result) => completed = Some(result),
            }
        }
        let result = completed.ok_or_else(|| "backtest ended without a completed result".to_owned())?;
        let metrics = compute_metrics(&result.portfolio);
        let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
        let writer = bhav_output::ResultWriter::new(default_runs_dir());
        let result_path = writer.write_full(
            &run_id, &result.portfolio, &metrics, &request.strategy,
            json!({"start_date":request.start_date,"end_date":request.end_date,"underlying":request.underlying,"interval":"1minute","starting_capital":request.starting_capital,"execution":execution}),
            monte_carlo.as_ref(),
        ).map_err(|error| error.to_string())?;
        Ok::<_, String>(result_path)
    }.await;
    match result {
        Ok(path) => {
            update_run(&state, &run_id, |run| {
                run.status = "completed".into();
                run.result_path = Some(path.display().to_string());
            })
            .await
        }
        Err(error) => {
            update_run(&state, &run_id, |run| {
                run.status = "failed".into();
                run.error = Some(error);
            })
            .await
        }
    }
}

async fn cached_futures_range<'a>(
    client: &'a IndstocksClient,
    cache: DeltaCandleCache,
    underlying_key: &str,
    interval: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send + 'a, IndstocksError> {
    let spec = underlying_by_key(underlying_key)
        .ok_or_else(|| IndstocksError::UnsupportedUnderlying(underlying_key.to_owned()))?;
    let expired_segment = if spec.exchange == "BSE" { "BFO" } else { "NFO" }.to_owned();
    let roll = client.futures_roll(underlying_key, start, end).await?;
    let segments = roll.segments(start, end)?;
    let interval = interval.to_owned();
    Ok(async_stream::try_stream! {
        for segment in segments {
            let windows = plan_request_windows(segment.start, segment.end_inclusive, &interval)?;
            for window in windows {
                let end_inclusive = window.end_exclusive.pred_opt().ok_or(DateRangeError::DateOverflow)?;
                let cached = cache.load_range(&segment.identifier, &interval, window.start, end_inclusive)
                    .await
                    .map_err(|error| IndstocksError::Cache(error.to_string()))?;
                if coverage_is_complete(&cached.coverage, window) {
                    let mut candles = cached.candles;
                    candles.sort_by_key(|candle| candle.timestamp_utc);
                    let data = bhav_data::market_data::ParsedCandleResponse {
                        candles: BTreeMap::from([(segment.identifier.clone(), candles)]),
                        omitted_keys: Vec::new(),
                    };
                    yield CandleBatch {
                        window,
                        interval: interval.clone(),
                        requested_ids: vec![segment.identifier.clone()],
                        data,
                    };
                    continue;
                }

                let ids = vec![segment.identifier.clone()];
                let fetched: Pin<Box<dyn Stream<Item = Result<CandleBatch, IndstocksError>> + Send + '_>> =
                    if segment.identifier.starts_with("NFO_") || segment.identifier.starts_with("BFO_") {
                    Box::pin(client.stream_live_range(&ids, &interval, window.start, end_inclusive)?)
                } else {
                    Box::pin(client.stream_expired_range(&ids, &expired_segment, &interval, window.start, end_inclusive)?)
                };
                let forwarded = cache_then_forward(fetched, cache.clone());
                futures_util::pin_mut!(forwarded);
                while let Some(batch) = forwarded.next().await {
                    yield batch?;
                }
            }
        }
    })
}

async fn cached_index_range<'a>(
    client: &'a IndstocksClient,
    cache: DeltaCandleCache,
    index_key: &str,
    interval: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send + 'a, IndstocksError> {
    let (exchange, index_name) = bhav_data::instrument::index_alias(index_key)
        .ok_or_else(|| IndstocksError::UnsupportedIndexKey(index_key.to_owned()))?;
    let id = client.index_code(exchange, index_name).await?;
    let ids = vec![id.clone()];
    let interval = interval.to_owned();
    Ok(async_stream::try_stream! {
        for window in plan_request_windows(start, end, &interval)? {
            let end_inclusive = window.end_exclusive.pred_opt().ok_or(DateRangeError::DateOverflow)?;
            let cached = cache.load_range(&id, &interval, window.start, end_inclusive)
                .await
                .map_err(|error| IndstocksError::Cache(error.to_string()))?;
            if coverage_is_complete(&cached.coverage, window) {
                let mut candles = cached.candles;
                candles.sort_by_key(|candle| candle.timestamp_utc);
                yield CandleBatch {
                    window,
                    interval: interval.clone(),
                    requested_ids: ids.clone(),
                    data: bhav_data::market_data::ParsedCandleResponse {
                        candles: BTreeMap::from([(id.clone(), candles)]),
                        omitted_keys: Vec::new(),
                    },
                };
                continue;
            }
            let fetched = client.stream_live_range(&ids, &interval, window.start, end_inclusive)?;
            let forwarded = cache_then_forward(fetched, cache.clone());
            futures_util::pin_mut!(forwarded);
            while let Some(batch) = forwarded.next().await {
                yield batch?;
            }
        }
    })
}

async fn daily_close_by_date(
    client: &IndstocksClient,
    cache: DeltaCandleCache,
    index_key: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<BTreeMap<NaiveDate, f64>, String> {
    let stream = cached_index_range(client, cache, index_key, "1day", start, end)
        .await
        .map_err(|error| error.to_string())?;
    futures_util::pin_mut!(stream);
    let mut closes = BTreeMap::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|error| error.to_string())?;
        for candle in batch.data.candles.values().flatten() {
            let date = candle
                .timestamp_utc
                .with_timezone(&chrono_tz::Asia::Kolkata)
                .date_naive();
            closes.insert(date, candle.close);
        }
    }
    Ok(closes)
}

async fn daily_futures_hlc_by_date(
    client: &IndstocksClient,
    cache: DeltaCandleCache,
    underlying_key: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<BTreeMap<NaiveDate, (f64, f64, f64)>, String> {
    let stream = cached_futures_range(client, cache, underlying_key, "1day", start, end)
        .await
        .map_err(|error| error.to_string())?;
    futures_util::pin_mut!(stream);
    let mut rows = BTreeMap::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|error| error.to_string())?;
        for candle in batch.data.candles.values().flatten() {
            let date = candle
                .timestamp_utc
                .with_timezone(&chrono_tz::Asia::Kolkata)
                .date_naive();
            rows.insert(date, (candle.high, candle.low, candle.close));
        }
    }
    Ok(rows)
}

fn coverage_is_complete(
    coverage: &BTreeMap<NaiveDate, bhav_data::delta_cache::CoverageState>,
    window: RequestWindow,
) -> bool {
    let mut day = window.start;
    while day < window.end_exclusive {
        if !coverage.contains_key(&day) {
            return false;
        }
        let Some(next_day) = day.checked_add_days(Days::new(1)) else {
            return false;
        };
        day = next_day;
    }
    true
}

async fn update_run(state: &AppState, run_id: &str, update: impl FnOnce(&mut RunStatus)) {
    let status = {
        let mut inner = state.inner.write().await;
        if let Some(run) = inner.runs.get_mut(run_id) {
            update(run);
            Some(run.clone())
        } else {
            None
        }
    };
    if let Some(status) = status {
        persist_run_status(&status).await;
        if matches!(status.status.as_str(), "completed" | "failed") {
            state.inner.write().await.abort_handles.remove(run_id);
        }
    }
}

fn cache_then_forward<S>(
    source: S,
    cache: DeltaCandleCache,
) -> impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send
where
    S: Stream<Item = Result<CandleBatch, IndstocksError>> + Send,
{
    async_stream::try_stream! {
        futures_util::pin_mut!(source);
        while let Some(batch) = source.next().await {
            let batch = batch?;
            cache.append_batch(&batch).await.map_err(|error| {
                IndstocksError::Cache(error.to_string())
            })?;
            yield batch;
        }
    }
}

/// Resolve an option's historical quote through the daily cache, fetching and committing the
/// catalogue-validated contract window on a miss. A fill can only use a candle at or before the
/// signal instant; later candles are never used to fill an earlier signal.
pub async fn cached_option_quote(
    client: &IndstocksClient,
    cache: &DeltaCandleCache,
    contract: &OptionContract,
    interval: &str,
    as_of: DateTime<Utc>,
) -> Result<Option<bhav_data::market_data::Candle>, IndstocksError> {
    let trading_date = as_of.with_timezone(&chrono_tz::Asia::Kolkata).date_naive();
    let candles = cached_option_candles(client, cache, contract, interval, trading_date).await?;
    Ok(latest_candle_at_or_before(candles, as_of))
}

pub async fn cached_option_candles(
    client: &IndstocksClient,
    cache: &DeltaCandleCache,
    contract: &OptionContract,
    interval: &str,
    trading_date: NaiveDate,
) -> Result<Vec<bhav_data::market_data::Candle>, IndstocksError> {
    let cached = cache
        .load_range(&contract.identifier, interval, trading_date, trading_date)
        .await
        .map_err(|error| IndstocksError::Cache(error.to_string()))?;
    if !cached.coverage.contains_key(&trading_date) {
        let ids = vec![contract.identifier.clone()];
        let fetched: Pin<Box<dyn Stream<Item = Result<CandleBatch, IndstocksError>> + Send + '_>> =
            if contract.live {
                Box::pin(client.stream_live_range(&ids, interval, trading_date, trading_date)?)
            } else {
                let segment = if contract.identifier.starts_with("BFO") {
                    "BFO"
                } else {
                    "NFO"
                };
                Box::pin(client.stream_expired_range(
                    &ids,
                    segment,
                    interval,
                    trading_date,
                    trading_date,
                )?)
            };
        futures_util::pin_mut!(fetched);
        let mut received_batch = false;
        while let Some(batch) = fetched.next().await {
            received_batch = true;
            let mut batch = batch?;
            // The identifier came from INDstocks' option catalogue, so an omitted option key is
            // a valid empty-data window. All other omissions remain errors.
            if let Some(unexpected) = batch
                .data
                .omitted_keys
                .iter()
                .find(|id| *id != &contract.identifier)
            {
                return Err(IndstocksError::MissingResponseKey(unexpected.clone()));
            }
            batch.data.omitted_keys.clear();
            batch
                .data
                .candles
                .entry(contract.identifier.clone())
                .or_default();
            if batch.requested_ids != ids {
                return Err(IndstocksError::MissingResponseKey(
                    contract.identifier.clone(),
                ));
            }
            cache
                .append_batch(&batch)
                .await
                .map_err(|error| IndstocksError::Cache(error.to_string()))?;
        }
        if !received_batch {
            return Err(IndstocksError::MissingResponseKey(
                contract.identifier.clone(),
            ));
        }
    }
    let cached = cache
        .load_range(&contract.identifier, interval, trading_date, trading_date)
        .await
        .map_err(|error| IndstocksError::Cache(error.to_string()))?;
    Ok(cached.candles)
}

fn latest_candle_at_or_before(
    candles: Vec<bhav_data::market_data::Candle>,
    as_of: DateTime<Utc>,
) -> Option<bhav_data::market_data::Candle> {
    candles
        .into_iter()
        .filter(|candle| candle.timestamp_utc <= as_of)
        .max_by_key(|candle| candle.timestamp_utc)
}

async fn persist_run_status(status: &RunStatus) {
    let directory = default_runs_dir().join(".status");
    if tokio::fs::create_dir_all(&directory).await.is_err() {
        return;
    }
    let Ok(bytes) = serde_json::to_vec(status) else {
        return;
    };
    let temporary = directory.join(format!("{}.tmp", status.id));
    let destination = directory.join(format!("{}.json", status.id));
    if tokio::fs::write(&temporary, bytes).await.is_ok() {
        let _ = tokio::fs::remove_file(&destination).await;
        let _ = tokio::fs::rename(temporary, destination).await;
    }
}

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

struct SampleLongFutures {
    lot_size: i64,
    entered: bool,
}

struct NiftyOptionsStrategy {
    signal: NiftyPivotBollingerSupertrendRsi,
    underlying_key: String,
    lot_size: i64,
    prior_sessions: BTreeMap<NaiveDate, (f64, f64, f64)>,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for NiftyOptionsStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let prior_hlc = self
            .prior_sessions
            .range(..ctx.bar.trading_date)
            .next_back()
            .map(|(_, value)| *value);
        let mut prior_vix = self
            .vix_sessions
            .range(..ctx.bar.trading_date)
            .rev()
            .map(|(_, close)| *close);
        let vix_closes = prior_vix.next().zip(prior_vix.next());
        self.signal.start_session(prior_hlc, vix_closes);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let action = self
            .signal
            .on_bar(ctx.bar, !ctx.portfolio.positions.is_empty());
        match action {
            SignalAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            SignalAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            SignalAction::Close(reason) => ctx.close_all(reason),
            SignalAction::Hold => {}
        }
        Ok(())
    }

    fn on_option_order(&mut self, result: OptionOrderResult) {
        if let OptionOrderResult::Filled { intent } = result {
            match intent {
                OptionIntent::BuyAtm { option_type, .. } => {
                    self.signal.confirm_entry(if option_type == "CE" {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    })
                }
                OptionIntent::Close { .. } => self.signal.confirm_exit(),
            }
        }
    }
}

impl Strategy for SampleLongFutures {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        self.entered = false;
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        if ctx.allow_new_orders && !self.entered && ctx.order(self.lot_size).is_ok() {
            self.entered = true;
        }
        Ok(())
    }
}

pub struct IndstocksOptionExecutor {
    client: IndstocksClient,
    cache: DeltaCandleCache,
    resolver: InstrumentResolver,
    underlying_key: String,
    day_candles: BTreeMap<(String, NaiveDate), Vec<bhav_data::market_data::Candle>>,
}

impl IndstocksOptionExecutor {
    pub fn new(
        client: IndstocksClient,
        cache: DeltaCandleCache,
        underlying_key: &str,
    ) -> Result<Self, String> {
        let resolver = InstrumentResolver::new(client.clone(), underlying_key)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            client,
            cache,
            resolver,
            underlying_key: underlying_key.to_owned(),
            day_candles: BTreeMap::new(),
        })
    }

    async fn candles_for(
        &mut self,
        contract: &OptionContract,
        day: NaiveDate,
    ) -> Result<&[bhav_data::market_data::Candle], String> {
        let key = (contract.identifier.clone(), day);
        if !self.day_candles.contains_key(&key) {
            let candles =
                cached_option_candles(&self.client, &self.cache, contract, "1minute", day)
                    .await
                    .map_err(|error| error.to_string())?;
            self.day_candles.insert(key.clone(), candles);
        }
        Ok(self.day_candles.get(&key).map_or(&[], Vec::as_slice))
    }
}

impl OptionExecutor for IndstocksOptionExecutor {
    fn execute<'a>(
        &'a mut self,
        intent: OptionIntent,
        bar: &'a bhav_engine::engine::StrategyBar,
    ) -> OptionExecutionFuture<'a> {
        Box::pin(async move {
            let contract = match intent {
                OptionIntent::BuyAtm {
                    underlying_key,
                    option_type,
                    strike_offset,
                    reference_price,
                    ..
                } => {
                    if underlying_key != self.underlying_key {
                        return Err(
                            "option intent underlying differs from the run underlying".into()
                        );
                    }
                    let expiry = self
                        .resolver
                        .nearest_expiry(bar.trading_date)
                        .await
                        .map_err(|error| error.to_string())?;
                    let atm = self
                        .resolver
                        .atm_strike(reference_price)
                        .ok_or_else(|| "cannot calculate ATM option strike".to_owned())?;
                    let strike = atm
                        .checked_add(strike_offset * self.resolver.atm_step())
                        .ok_or_else(|| "option strike overflow".to_owned())?;
                    let resolved = self
                        .resolver
                        .resolve(expiry, strike, &option_type)
                        .await
                        .map_err(|error| error.to_string())?;
                    let Some(resolved) = resolved else {
                        return Ok(None);
                    };
                    resolved.contract
                }
                OptionIntent::Close { instrument_key, .. } => OptionContract {
                    live: instrument_key.starts_with("NFO_") || instrument_key.starts_with("BFO_"),
                    identifier: instrument_key,
                    strike: 0,
                    option_type: String::new(),
                    expiry: bar.trading_date,
                },
            };
            let candles = self.candles_for(&contract, bar.trading_date).await?;
            let Some(candle) = candles
                .iter()
                .filter(|candle| candle.timestamp_utc <= bar.candle.timestamp_utc)
                .max_by_key(|candle| candle.timestamp_utc)
            else {
                return Ok(None);
            };
            Ok(Some(OptionFill {
                instrument_key: contract.identifier.clone(),
                symbol: contract.identifier,
                price: candle.close,
                strike: contract.strike,
                option_type: contract.option_type,
            }))
        })
    }

    fn marks<'a>(
        &'a mut self,
        positions: Vec<bhav_engine::portfolio::Position>,
        bar: &'a bhav_engine::engine::StrategyBar,
    ) -> OptionMarksFuture<'a> {
        Box::pin(async move {
            let mut marks = BTreeMap::new();
            for position in positions {
                let contract = OptionContract {
                    live: position.instrument_key.starts_with("NFO_")
                        || position.instrument_key.starts_with("BFO_"),
                    identifier: position.instrument_key.clone(),
                    strike: position.strike.unwrap_or_default(),
                    option_type: position.option_type.clone().unwrap_or_default(),
                    expiry: bar.trading_date,
                };
                let candles = self.candles_for(&contract, bar.trading_date).await?;
                if let Some(candle) = candles
                    .iter()
                    .filter(|candle| candle.timestamp_utc <= bar.candle.timestamp_utc)
                    .max_by_key(|candle| candle.timestamp_utc)
                {
                    marks.insert(position.instrument_key, candle.close);
                }
            }
            Ok(marks)
        })
    }
}

async fn store_token(state: &AppState, provider: &str, token: String) -> Result<(), ()> {
    if token.trim().is_empty() {
        return Err(());
    }
    state
        .inner
        .write()
        .await
        .credentials
        .insert(provider.to_owned(), token.trim().to_owned());
    Ok(())
}

pub fn default_runs_dir() -> PathBuf {
    PathBuf::from("runs")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bhav_data::{
        client::CandleBatch,
        delta_cache::{CachedRange, CoverageState},
        market_data::{Candle, ParsedCandleResponse},
        planner::RequestWindow,
    };
    use chrono::{DateTime, NaiveDate, Utc};
    use futures_util::StreamExt;

    use super::*;

    #[test]
    fn cache_coverage_requires_every_calendar_date_in_a_provider_window() {
        let start = NaiveDate::from_ymd_opt(2025, 3, 3).unwrap();
        let window = RequestWindow {
            start,
            end_exclusive: start.checked_add_days(Days::new(3)).unwrap(),
        };
        let complete = BTreeMap::from([
            (start, CoverageState::Present),
            (start.succ_opt().unwrap(), CoverageState::Empty),
            (
                start.checked_add_days(Days::new(2)).unwrap(),
                CoverageState::Present,
            ),
        ]);
        assert!(coverage_is_complete(&complete, window));
        let incomplete = CachedRange::default();
        assert!(!coverage_is_complete(&incomplete.coverage, window));
    }

    #[test]
    fn option_quote_never_uses_a_candle_after_the_signal_instant() {
        let earlier = candle("2025-03-03T03:45:00Z", 100.0);
        let later = candle("2025-03-03T03:47:00Z", 200.0);
        let selected = latest_candle_at_or_before(
            vec![later, earlier.clone()],
            DateTime::parse_from_rfc3339("2025-03-03T03:46:00Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        assert_eq!(selected, Some(earlier));
    }

    #[tokio::test]
    async fn streamed_provider_batch_is_cached_replayed_and_published_as_results() {
        let cache_dir = tempfile::tempdir().unwrap();
        let output_dir = tempfile::tempdir().unwrap();
        let date = NaiveDate::from_ymd_opt(2025, 3, 3).unwrap();
        let instrument = "NFO_TESTFUT".to_owned();
        let candles = [
            candle("2025-03-03T03:45:00Z", 100.0),
            candle("2025-03-03T10:00:00Z", 105.0),
        ];
        let batch = CandleBatch {
            window: RequestWindow {
                start: date,
                end_exclusive: date.succ_opt().unwrap(),
            },
            interval: "1minute".into(),
            requested_ids: vec![instrument.clone()],
            data: ParsedCandleResponse {
                candles: BTreeMap::from([(instrument.clone(), candles.to_vec())]),
                omitted_keys: Vec::new(),
            },
        };
        let cache = DeltaCandleCache::new(cache_dir.path());
        let streamed = cache_then_forward(futures_util::stream::iter([Ok(batch)]), cache.clone());
        let events = run_streaming(
            streamed,
            SampleLongFutures {
                lot_size: 1,
                entered: false,
            },
            BacktestConfig::default(),
        );
        futures_util::pin_mut!(events);
        let mut completed = None;
        while let Some(event) = events.next().await {
            if let BacktestEvent::Completed(result) = event.unwrap() {
                completed = Some(result);
            }
        }
        let result = completed.unwrap();
        assert_eq!(result.processed_candles, 2);
        assert_eq!(result.portfolio.closed_trades.len(), 1);

        let cached = cache
            .load_range(&instrument, "1minute", date, date)
            .await
            .unwrap();
        assert_eq!(cached.candles.len(), 2);
        assert_eq!(cached.coverage.get(&date), Some(&CoverageState::Present));

        let metrics = compute_metrics(&result.portfolio);
        let writer = bhav_output::ResultWriter::new(output_dir.path());
        writer
            .write(
                "stream-smoke",
                &result.portfolio,
                &metrics,
                "sample_long_futures",
                json!({}),
            )
            .unwrap();
        let artifacts = writer.read("stream-smoke").unwrap();
        assert_eq!(artifacts.trades.len(), 1);
        assert_eq!(artifacts.metrics.total_trades, 1);
    }

    fn candle(timestamp: &str, price: f64) -> Candle {
        Candle {
            timestamp_utc: DateTime::parse_from_rfc3339(timestamp)
                .unwrap()
                .with_timezone(&Utc),
            open: price,
            high: price + 1.0,
            low: price - 1.0,
            close: price,
            volume: 100,
        }
    }
}
