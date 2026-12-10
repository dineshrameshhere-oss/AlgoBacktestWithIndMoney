use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path as FsPath, PathBuf},
    pin::Pin,
    sync::Arc,
};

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
    expiry_calc::{nifty_all_expiries, nifty_futures_roll_from_cache},
    instrument::underlying_by_key,
    instruments::{InstrumentResolver, OptionContract},
    planner::{DateRangeError, RequestWindow, plan_request_windows},
};
use bhav_engine::strategy::{
    ChannelKind, SignalSide, TradetronAction, TradetronBbFutures, TradetronBbFuturesParams,
    TradetronPositionView,
};
use bhav_engine::proxy_v2::{ProxyV2, ProxyV2Params};
use bhav_engine::ema_adx_st_trend::{EmaAdxStTrend, EmaAdxStTrendParams};
use bhav_engine::enhanced_bb_pivot_st::{EnhancedBbPivotSt, EnhancedBbPivotStParams};
use bhav_engine::hybrid_sweep_trend::{HybridSweepTrend, HybridSweepTrendParams};
use bhav_engine::ifvg_sweep::{IfvgSweep, IfvgSweepParams};
use bhav_engine::liquidity_sweep::{LiquiditySweep, LiquiditySweepParams};
use bhav_engine::mean_rev_vol_breakout::{MeanRevVolBreakout, MeanRevVolBreakoutParams};
use bhav_engine::mtf_confluence::{MtFConfluence, MtFConfluenceParams};
use bhav_engine::gap_and_go::{GapAndGo, GapAndGoParams};
use bhav_engine::fast_scalp::{FastScalpEngine, fast_scalp_variants};
use bhav_engine::volume_structure_breakout::{EntryMode, VolumeStructureBreakout, VolumeStructureParams};
use bhav_engine::orb_vwap_volume::{OrbVwapVolume, OrbVwapVolumeParams};
use bhav_engine::tradetron_sweep::{TradetronSweep, TradetronSweepParams};
use bhav_engine::vwap_zscore_reversion::{VwapZscoreReversion, VwapZscoreReversionParams};
use bhav_engine::{
    engine::{
        BacktestConfig, BacktestEvent, OptionExecutionFuture, OptionExecutor, OptionFill,
        OptionIntent, OptionMarksFuture, OptionOrderResult, Strategy, StrategyContext,
        run_streaming, run_streaming_with_options,
    },
    metrics::{DEFAULT_MONTE_CARLO_SEED, compute_metrics, run_monte_carlo},
    portfolio::IndianCostModel,
    strategy::{NiftyPivotBollingerSupertrendRsi, SignalAction},
};
use chrono::{DateTime, Datelike, Utc};
use chrono::{Days, NaiveDate};
use futures_util::{Stream, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::RwLock;

const MAX_ACTIVE_RUNS: usize = 2;
const NIFTY_OPTIONS_STRATEGY: &str = "dd_nifty_pivot_bb_supertrend_rsi";
const BB_FUTURES_STRATEGY: &str = "dd_nifty_bb_futures_v1";
const PROXY_V2_STRATEGY: &str = "nifty_proxy_v2";
const LIQUIDITY_SWEEP_STRATEGY: &str = "nifty_liquidity_sweep";
const IFVG_SWEEP_STRATEGY: &str = "nifty_ifvg_sweep";
const TRADETRON_SWEEP_STRATEGY: &str = "nifty_tradetron_sweep";
const FAST_SCALP_STRATEGY: &str = "nifty_fast_scalp";
const VARIANT_CONCURRENCY: usize = 4;
const MAX_SWEEP_JOBS: usize = 8;

/// Variants run at once: `BHAV_JOBS` if set to a positive number, else the core count capped at
/// `MAX_SWEEP_JOBS` (each running variant holds its own portfolio and option-candle memo).
fn jobs_from(env_value: Option<&str>, cores: usize) -> usize {
    env_value
        .and_then(|text| text.trim().parse::<usize>().ok())
        .filter(|jobs| *jobs > 0)
        .unwrap_or_else(|| cores.clamp(1, MAX_SWEEP_JOBS))
}

fn sweep_jobs() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
    jobs_from(std::env::var("BHAV_JOBS").ok().as_deref(), cores)
}

/// Run jobs on separate tokio tasks (so they use several cores), at most `limit` at once.
/// Results come back in input order, so sweeps rank identically however jobs finish.
async fn run_parallel<T, Job>(jobs: Vec<Job>, limit: usize) -> Result<Vec<T>, String>
where
    T: Send + 'static,
    Job: Future<Output = Result<T, String>> + Send + 'static,
{
    let gate = Arc::new(tokio::sync::Semaphore::new(limit.max(1)));
    let handles = jobs
        .into_iter()
        .map(|job| {
            let gate = Arc::clone(&gate);
            tokio::spawn(async move {
                let _permit = gate.acquire_owned().await.map_err(|error| error.to_string())?;
                job.await
            })
        })
        .collect::<Vec<_>>();
    let mut results = Vec::with_capacity(handles.len());
    let mut first_error = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(value)) => results.push(value),
            Ok(Err(error)) => {
                first_error.get_or_insert(error);
            }
            Err(error) => {
                first_error.get_or_insert(error.to_string());
            }
        }
    }
    first_error.map_or(Ok(results), Err)
}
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
    #[serde(default)]
    pub params: Option<TradetronBbFuturesParams>,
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
        params: None,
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
        "sample_long_futures" | NIFTY_OPTIONS_STRATEGY | BB_FUTURES_STRATEGY
    ) {
        return Err((
            StatusCode::BAD_REQUEST,
            "strategy must be sample_long_futures, dd_nifty_pivot_bb_supertrend_rsi or dd_nifty_bb_futures_v1",
        ));
    }
    if matches!(
        request.strategy.as_str(),
        NIFTY_OPTIONS_STRATEGY | BB_FUTURES_STRATEGY
    ) && request.underlying != "NSE_INDEX|Nifty 50"
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "the translated options strategies currently support NIFTY 50 only",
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
            } else if request.strategy == BB_FUTURES_STRATEGY {
            let history_start = start
                .checked_sub_days(Days::new(40))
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
            let blocked = blocked_monthly_expiry_dates(
                &client,
                &request.underlying,
                start,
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
                    TradetronOptionsStrategy {
                        signal: TradetronBbFutures::new(
                            request.params.clone().unwrap_or_default(),
                        ),
                        underlying_key: request.underlying.clone(),
                        lot_size,
                        prior_sessions,
                        vix_sessions,
                        blocked,
                    },
                    config,
                    executor,
                )),
                "5m-resampled-futures-signals/nifty-index-options",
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
    // Use cache-scanned futures roll (matches cache identifiers exactly)
    let cache_root = FsPath::new("cache/indstocks");
    let roll = nifty_futures_roll_from_cache(underlying_key, start, end, cache_root)?;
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
                } else {
                    // Coverage incomplete (holidays/gaps) - yield empty batch instead of API fallback
                    // (token lacks permission for expired/1minute endpoint)
                    let data = bhav_data::market_data::ParsedCandleResponse {
                        candles: BTreeMap::new(),
                        omitted_keys: vec![segment.identifier.clone()],
                    };
                    yield CandleBatch {
                        window,
                        interval: interval.clone(),
                        requested_ids: vec![segment.identifier.clone()],
                        data,
                    };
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
    let id = if crate::offline::requested() {
        crate::offline::cached_index_id("cache/indstocks", interval).map_err(IndstocksError::Cache)?
    } else {
        client.index_code(exchange, index_name).await?
    };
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

/// Dates that are two or three calendar days before that month's last NIFTY expiry.
async fn blocked_monthly_expiry_dates(
    client: &IndstocksClient,
    underlying_key: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<BTreeSet<NaiveDate>, String> {
    let from = start.checked_sub_days(Days::new(40)).unwrap_or(start);
    let to = end.checked_add_days(Days::new(40)).unwrap_or(end);
    let expiries = client
        .option_expiries(underlying_key, from, to)
        .await
        .map_err(|error| error.to_string())?;
    Ok(blocked_monthly_expiry_dates_from(&expiries, start, end))
}

fn blocked_monthly_expiry_dates_from(
    expiries: &[NaiveDate],
    start: NaiveDate,
    end: NaiveDate,
) -> BTreeSet<NaiveDate> {
    let mut monthly: BTreeMap<(i32, u32), NaiveDate> = BTreeMap::new();
    for &expiry in expiries {
        monthly
            .entry((expiry.year(), expiry.month()))
            .and_modify(|latest| {
                if expiry > *latest {
                    *latest = expiry;
                }
            })
            .or_insert(expiry);
    }
    let mut blocked = BTreeSet::new();
    let mut day = start;
    while day <= end {
        if let Some(expiry) = monthly.get(&(day.year(), day.month())) {
            let days = (*expiry - day).num_days();
            if days == 2 || days == 3 {
                blocked.insert(day);
            }
        }
        let Some(next) = day.succ_opt() else { break };
        day = next;
    }
    blocked
}

/// Fetch daily HLC from cached daily futures data (no API call) - avoids 1day/1minute API permission issue
async fn fetch_daily_from_1min(
    client: &IndstocksClient,
    cache: DeltaCandleCache,
    underlying_key: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<BTreeMap<NaiveDate, (f64, f64, f64)>, String> {
    // Use cache-scanned futures roll to get segments matching cache identifiers
    let cache_root = FsPath::new("cache/indstocks");
    let roll = bhav_data::expiry_calc::nifty_futures_roll_from_cache(underlying_key, start, end, cache_root)
        .map_err(|e| e.to_string())?;
    let segments = roll.segments(start, end).map_err(|e| e.to_string())?;
    
    let mut daily_hlc = BTreeMap::new();
    
    for segment in segments {
        // Load daily data directly from cache for this segment's identifier
        let cached = cache.load_range(&segment.identifier, "1day", segment.start, segment.end_inclusive)
            .await
            .map_err(|e| e.to_string())?;
        
        // Group candles by date and compute HLC
        let mut by_date: BTreeMap<NaiveDate, Vec<(f64, f64, f64)>> = BTreeMap::new();
        for candle in cached.candles {
            let date = candle
                .timestamp_utc
                .with_timezone(&chrono_tz::Asia::Kolkata)
                .date_naive();
            by_date.entry(date).or_default().push((candle.high, candle.low, candle.close));
        }
        
        // Compute HLC for each day (high of highs, low of lows, last close)
        for (date, hlcs) in by_date {
            if hlcs.is_empty() { continue; }
            let high = hlcs.iter().map(|(h, _, _)| *h).fold(f64::NEG_INFINITY, f64::max);
            let low = hlcs.iter().map(|(_, l, _)| *l).fold(f64::INFINITY, f64::min);
            let close = hlcs.last().unwrap().2;
            daily_hlc.insert(date, (high, low, close));
        }
    }
    
    Ok(daily_hlc)
}

/// Fetch daily VIX close from cache only (no API call) - avoids 1day/1minute API permission issue
async fn fetch_vix_daily_from_1min(
    client: &IndstocksClient,
    cache: DeltaCandleCache,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<BTreeMap<NaiveDate, f64>, String> {
    // Use known VIX instrument ID from cache: NIDX_40000107
    let vix_id = "NIDX_40000107";
    
    // Load directly from cache (no API fallback)
    let cached = cache.load_range(vix_id, "1day", start, end)
        .await
        .map_err(|e| e.to_string())?;
    
    let mut daily_vix = BTreeMap::new();
    // Group candles by date and take the last one (close)
    let mut by_date: BTreeMap<NaiveDate, Vec<f64>> = BTreeMap::new();
    for candle in cached.candles {
        let date = candle
            .timestamp_utc
            .with_timezone(&chrono_tz::Asia::Kolkata)
            .date_naive();
        by_date.entry(date).or_default().push(candle.close);
    }
    for (date, closes) in by_date {
        if let Some(&last_close) = closes.last() {
            daily_vix.insert(date, last_close);
        }
    }
    
    Ok(daily_vix)
}

fn coverage_is_complete(
    coverage: &BTreeMap<NaiveDate, bhav_data::delta_cache::CoverageState>,
    window: RequestWindow,
) -> bool {
    let mut day = window.start;
    while day < window.end_exclusive {
        // Skip weekends (Sat/Sun) - cache only has trading days
        if day.weekday() != chrono::Weekday::Sat && day.weekday() != chrono::Weekday::Sun {
            if !coverage.contains_key(&day) {
                return false;
            }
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

/// Commit an option batch. Only a response that carried the contract key (rows or an empty
/// list) is a clean success and gets coverage, including `empty`. An omitted key may be a
/// partial or permission failure, so it writes nothing and the day is re-fetched next time.
async fn store_option_batch(
    cache: &DeltaCandleCache,
    batch: CandleBatch,
    identifier: &str,
) -> Result<(), IndstocksError> {
    if let Some(unexpected) = batch.data.omitted_keys.iter().find(|id| *id != identifier) {
        return Err(IndstocksError::MissingResponseKey(unexpected.clone()));
    }
    if batch.requested_ids != [identifier] {
        return Err(IndstocksError::MissingResponseKey(identifier.to_owned()));
    }
    if !batch.data.omitted_keys.is_empty() {
        return Ok(());
    }
    cache
        .append_batch(&batch)
        .await
        .map_err(|error| IndstocksError::Cache(error.to_string()))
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
            store_option_batch(cache, batch?, &contract.identifier).await?;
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

struct TradetronOptionsStrategy {
    signal: TradetronBbFutures,
    underlying_key: String,
    lot_size: i64,
    prior_sessions: BTreeMap<NaiveDate, (f64, f64, f64)>,
    vix_sessions: BTreeMap<NaiveDate, f64>,
    blocked: BTreeSet<NaiveDate>,
}

impl Strategy for TradetronOptionsStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let prior_hlc = self
            .prior_sessions
            .range(..date)
            .next_back()
            .map(|(_, value)| *value);
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal
            .start_session(prior_hlc, &vix, self.blocked.contains(&date));
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let tags = self.signal.take_pending_tags();
                let _ = ctx.buy_option_banded_tagged(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                    None,
                    tags,
                );
            }
            TradetronAction::EnterShort => {
                let tags = self.signal.take_pending_tags();
                let _ = ctx.buy_option_banded_tagged(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                    None,
                    tags,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct ProxyV2Strategy {
    signal: ProxyV2,
    underlying_key: String,
    lot_size: i64,
    prior_sessions: BTreeMap<NaiveDate, (f64, f64, f64)>,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for ProxyV2Strategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let prior_hlc = self
            .prior_sessions
            .range(..date)
            .next_back()
            .map(|(_, value)| *value);
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal
            .start_session(prior_hlc, &vix, ctx.bar.candle.open);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct LiquiditySweepStrategy {
    signal: LiquiditySweep,
    underlying_key: String,
    lot_size: i64,
}

struct IfvgSweepStrategy {
    signal: IfvgSweep,
    underlying_key: String,
    lot_size: i64,
}

struct TradetronSweepStrategy {
    signal: TradetronSweep,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
    last_trade_count: usize,
}

impl Strategy for TradetronSweepStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        while self.last_trade_count < ctx.portfolio.closed_trades.len() {
            let pnl = ctx.portfolio.closed_trades[self.last_trade_count].pnl_net;
            self.signal.record_closed_trade_pnl(pnl);
            self.last_trade_count += 1;
        }
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

impl Strategy for IfvgSweepStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        self.signal.start_session();
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

impl Strategy for LiquiditySweepStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        self.signal.start_session();
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

// New strategy wrappers for the 4 approaches

struct HybridSweepTrendStrategy {
    signal: HybridSweepTrend,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for HybridSweepTrendStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct MeanRevVolBreakoutStrategy {
    signal: MeanRevVolBreakout,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for MeanRevVolBreakoutStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct MtFConfluenceStrategy {
    signal: MtFConfluence,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for MtFConfluenceStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct EnhancedBbPivotStStrategy {
    signal: EnhancedBbPivotSt,
    underlying_key: String,
    lot_size: i64,
    prior_sessions: BTreeMap<NaiveDate, (f64, f64, f64)>,
    vix_sessions: BTreeMap<NaiveDate, f64>,
    blocked: BTreeSet<NaiveDate>,
}

impl Strategy for EnhancedBbPivotStStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let prior_hlc = self
            .prior_sessions
            .range(..date)
            .next_back()
            .map(|(_, value)| *value);
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.sync_closed_trades(&ctx.portfolio.closed_trades);
        self.signal.start_session(prior_hlc, &vix, self.blocked.contains(&date));
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        self.signal.sync_closed_trades(&ctx.portfolio.closed_trades);
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

// New indicator-combination wrappers (non-BB)

struct VolumeStructureStrategy {
    signal: VolumeStructureBreakout,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
    premium_band: Option<(f64, f64)>,
}

impl Strategy for VolumeStructureStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position.as_ref()) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option_banded(self.underlying_key.clone(), "CE", 0, 1, self.lot_size, ctx.bar.candle.close, self.premium_band);
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option_banded(self.underlying_key.clone(), "PE", 0, 1, self.lot_size, ctx.bar.candle.close, self.premium_band);
            }
            TradetronAction::Exit(reason) => {
                let _ = ctx.close_all(reason);
            }
            TradetronAction::Hold => {}
        }
        Ok(())
    }

    fn on_option_order(&mut self, result: OptionOrderResult) {
        // Only a rejected ENTRY consumes a daily slot. A rejected exit (Close)
        // must not refund it, or a failed close would grant an extra entry.
        if let OptionOrderResult::Rejected { intent } = result {
            if matches!(intent, OptionIntent::BuyAtm { .. }) {
                self.signal.reject_entry();
            }
        }
    }
}

struct FastScalpStrategy {
    signal: FastScalpEngine,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl FastScalpStrategy {
    /// Spec: every fill must land inside the ₹80–₹100 premium band.
    pub const PREMIUM_BAND: (f64, f64) = (80.0, 100.0);

    /// Tags the sweep writes onto every entry so `trades.parquet` can join them.
    fn pending_entry_tags(&self) -> Option<BTreeMap<String, serde_json::Value>> {
        self.signal.pending_signal().map(|signal| signal.to_tags())
    }
}

impl Strategy for FastScalpStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        // Causal: only closes strictly before today may drive the VIX filter.
        let date = ctx.bar.trading_date;
        let prior_vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .next()
            .map(|(_, close)| *close);
        self.signal.start_session(date, prior_vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position.as_ref()) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option_banded_tagged(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                    Some(Self::PREMIUM_BAND),
                    self.pending_entry_tags().unwrap_or_default(),
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option_banded_tagged(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                    Some(Self::PREMIUM_BAND),
                    self.pending_entry_tags().unwrap_or_default(),
                );
            }
            TradetronAction::Exit(reason) => {
                let instrument_key = ctx
                    .portfolio
                    .positions
                    .values()
                    .find(|position| position.is_option)
                    .map(|position| position.instrument_key.clone());
                if let Some(instrument_key) = instrument_key {
                    let _ = ctx.close_option_tagged(&instrument_key, reason, exit_tags(reason));
                }
            }
            TradetronAction::Hold => {}
        }
        Ok(())
    }

    fn on_option_order(&mut self, result: OptionOrderResult) {
        // Only a rejected ENTRY consumes a daily slot. A rejected exit (Close)
        // must not refund it, or a failed close would grant an extra entry.
        if let OptionOrderResult::Rejected { intent } = result
            && matches!(intent, OptionIntent::BuyAtm { .. })
        {
            self.signal.refund_entry();
        }
    }
}

/// Exit-side tag payload; `exit_reason` itself is added by `Portfolio::close`.
fn exit_tags(reason: &str) -> BTreeMap<String, serde_json::Value> {
    BTreeMap::from([(
        "exit_reason_detail".to_owned(),
        serde_json::json!(reason),
    )])
}

struct OrbVwapVolumeStrategy {
    signal: OrbVwapVolume,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for OrbVwapVolumeStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct EmaAdxStTrendStrategy {
    signal: EmaAdxStTrend,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for EmaAdxStTrendStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct VwapZscoreReversionStrategy {
    signal: VwapZscoreReversion,
    underlying_key: String,
    lot_size: i64,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for VwapZscoreReversionStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "CE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(
                    self.underlying_key.clone(),
                    "PE",
                    0,
                    1,
                    self.lot_size,
                    ctx.bar.candle.close,
                );
            }
            TradetronAction::Exit(reason) => ctx.close_all(reason),
            TradetronAction::Hold => {}
        }
        Ok(())
    }
}

struct GapGoStrategy {
    signal: GapAndGo,
    underlying_key: String,
    lot_size: i64,
    prior_sessions: BTreeMap<NaiveDate, (f64, f64, f64)>,
    vix_sessions: BTreeMap<NaiveDate, f64>,
}

impl Strategy for GapGoStrategy {
    type Error = std::convert::Infallible;

    fn on_day_start(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let date = ctx.bar.trading_date;
        let prev_close = self.prior_sessions.range(..date).rev().next().map(|(_, hlc)| hlc.2);
        let mut vix = self
            .vix_sessions
            .range(..date)
            .rev()
            .take(15)
            .map(|(_, close)| *close)
            .collect::<Vec<_>>();
        vix.reverse();
        self.signal.start_session(date, prev_close, &vix);
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        let position = ctx
            .portfolio
            .positions
            .values()
            .find(|position| position.is_option)
            .map(|position| {
                let mark = ctx
                    .mark_price(&position.instrument_key)
                    .unwrap_or(position.avg_price);
                TradetronPositionView {
                    side: if position.option_type.as_deref() == Some("CE") {
                        SignalSide::Long
                    } else {
                        SignalSide::Short
                    },
                    entry_price: position.avg_price,
                    mark_price: mark,
                    entry_time: position.entry_time,
                }
            });
        match self.signal.on_bar(ctx.bar, position) {
            TradetronAction::EnterLong => {
                let _ = ctx.buy_option(self.underlying_key.clone(), "CE", 0, 1, self.lot_size, ctx.bar.candle.close);
            }
            TradetronAction::EnterShort => {
                let _ = ctx.buy_option(self.underlying_key.clone(), "PE", 0, 1, self.lot_size, ctx.bar.candle.close);
            }
            TradetronAction::Exit(reason) => {
                let _ = ctx.close_all(reason);
            }
            TradetronAction::Hold => {}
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
        Ok(Self::with_resolver(client, cache, underlying_key, resolver))
    }

    pub fn with_resolver(
        client: IndstocksClient,
        cache: DeltaCandleCache,
        underlying_key: &str,
        resolver: InstrumentResolver,
    ) -> Self {
        Self {
            client,
            cache,
            resolver,
            underlying_key: underlying_key.to_owned(),
            day_candles: BTreeMap::new(),
        }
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

fn band_scan_offsets(option_type: &str, requested_offset: i64) -> Vec<i64> {
    if requested_offset != 0 {
        return vec![requested_offset];
    }
    if option_type == "PE" {
        vec![0, -1, -2, -3, -4, -5, -6, 1]
    } else {
        vec![0, 1, 2, 3, 4, 5, 6, -1]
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
                    premium_band,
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
                    if let Some((min_p, max_p)) = premium_band
                        && strike_offset == 0
                    {
                        for offset in band_scan_offsets(&option_type, strike_offset) {
                            let Some(strike) = atm.checked_add(offset * self.resolver.atm_step())
                            else {
                                continue;
                            };
                            let Ok(Some(resolved)) =
                                self.resolver.resolve(expiry, strike, &option_type).await
                            else {
                                continue;
                            };
                            let Ok(candles) =
                                self.candles_for(&resolved.contract, bar.trading_date).await
                            else {
                                continue;
                            };
                            if let Some(candle) = candles
                                .iter()
                                .filter(|candle| candle.timestamp_utc <= bar.candle.timestamp_utc)
                                .max_by_key(|candle| candle.timestamp_utc)
                                && candle.close >= min_p
                                && candle.close <= max_p
                            {
                                return Ok(Some(OptionFill {
                                    instrument_key: resolved.contract.identifier.clone(),
                                    symbol: resolved.contract.identifier,
                                    price: candle.close,
                                    strike: resolved.contract.strike,
                                    option_type: resolved.contract.option_type,
                                }));
                            }
                        }
                        return Ok(None);
                    }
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

/// Read cached candles for one instrument/interval/date straight from the parquet cache.
/// Read-only: never touches the API, so it works for expired contracts and offline windows.
pub async fn inspect_cached_candles(
    instrument: &str,
    interval: &str,
    date: NaiveDate,
) -> Result<Vec<bhav_data::market_data::Candle>, String> {
    let cache = DeltaCandleCache::new("cache/indstocks");
    let range = cache
        .load_range(instrument, interval, date, date)
        .await
        .map_err(|error| error.to_string())?;
    Ok(range.candles)
}

pub fn default_runs_dir() -> PathBuf {
    PathBuf::from("runs")
}

#[derive(Clone, Debug, Serialize)]
pub struct VariantSpec {
    pub name: String,
    pub params: TradetronBbFuturesParams,
}

#[derive(Clone, Debug, Serialize)]
pub struct VariantOutcome {
    pub name: String,
    pub total_return_pct: f64,
    pub max_drawdown_pct: f64,
    pub profit_factor: Option<f64>,
    pub win_rate_pct: f64,
    pub total_trades: usize,
    pub ending_equity: f64,
    pub result_path: String,
}

pub fn default_bb_futures_variants() -> Vec<VariantSpec> {
    let base = TradetronBbFuturesParams::default();
    let variant = |name: &str, params: TradetronBbFuturesParams| VariantSpec {
        name: name.to_owned(),
        params,
    };
    vec![
        variant(
            "exit_80_140",
            TradetronBbFuturesParams {
                stop_loss: 0.80,
                target: 1.40,
                ..base
            },
        ),
        variant(
            "exit_80_140_veto",
            TradetronBbFuturesParams {
                stop_loss: 0.80,
                target: 1.40,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                ..base
            },
        ),
        variant(
            "fade_absorption",
            TradetronBbFuturesParams {
                fade_enabled: 1.0,
                fade_only: 1.0,
                fade_volume_mult: 1.5,
                fade_atr_stop_mult: 1.0,
                fade_atr_target_mult: 1.5,
                fade_max_hold_minutes: 60,
                fade_premium_stop: 0.80,
                ..base
            },
        ),
        variant(
            "fade_absorption_novol",
            TradetronBbFuturesParams {
                fade_enabled: 1.0,
                fade_only: 1.0,
                fade_volume_mult: 0.0,
                fade_atr_stop_mult: 1.0,
                fade_atr_target_mult: 1.5,
                fade_max_hold_minutes: 60,
                fade_premium_stop: 0.80,
                ..base
            },
        ),
        variant("exit_85_135", base),
        // Deployed Tradetron baseline geometry (BB_Pivot_ST_VIX_H15_SL65_TP180).
        variant(
            "exit_65_180_h15",
            TradetronBbFuturesParams {
                stop_loss: 0.65,
                target: 1.80,
                max_hold_minutes: 15,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                ..base
            },
        ),
        // Same geometry, but the trailing peak is sampled on completed 5-minute bars, which is
        // the cadence the deployed plan's Leg TSL actually used. This is the run whose fills
        // reproduce the deployed +519.75% book.
        variant(
            "exit_65_180_h15_peak5",
            TradetronBbFuturesParams {
                stop_loss: 0.65,
                target: 1.80,
                max_hold_minutes: 15,
                fake_breakout_veto: 1.0,
                fake_breakout_vol_ratio: 0.7,
                fake_breakout_close_frac: 0.05,
                trailing_peak_minutes: 5,
                ..base
            },
        ),
        variant(
            "exit_90_130",
            TradetronBbFuturesParams {
                stop_loss: 0.90,
                target: 1.30,
                ..base
            },
        ),
        variant(
            "exit_75_125",
            TradetronBbFuturesParams {
                stop_loss: 0.75,
                target: 1.25,
                ..base
            },
        ),
        variant(
            "exit_95_145",
            TradetronBbFuturesParams {
                stop_loss: 0.95,
                target: 1.45,
                ..base
            },
        ),
        variant(
            "exit_80_150",
            TradetronBbFuturesParams {
                stop_loss: 0.80,
                target: 1.50,
                ..base
            },
        ),
        variant(
            "tsl12",
            TradetronBbFuturesParams {
                trailing_stop: 0.12,
                ..base
            },
        ),
        variant(
            "tsl10",
            TradetronBbFuturesParams {
                trailing_stop: 0.10,
                ..base
            },
        ),
        variant(
            "tsl15",
            TradetronBbFuturesParams {
                trailing_stop: 0.15,
                ..base
            },
        ),
        variant(
            "hold45",
            TradetronBbFuturesParams {
                max_hold_minutes: 45,
                ..base
            },
        ),
        variant(
            "hold60",
            TradetronBbFuturesParams {
                max_hold_minutes: 60,
                ..base
            },
        ),
        variant(
            "entry0830_1430",
            TradetronBbFuturesParams {
                entry_start_minute: 510,
                entry_end_minute: 870,
                ..base
            },
        ),
        variant(
            "entry0825_1445",
            TradetronBbFuturesParams {
                entry_start_minute: 505,
                entry_end_minute: 885,
                ..base
            },
        ),
        variant(
            "adx_adx20",
            TradetronBbFuturesParams {
                adx_period: 14,
                adx_threshold: 20.0,
                ..base
            },
        ),
        variant(
            "ema200_entry",
            TradetronBbFuturesParams {
                ema_period: 200,
                ..base
            },
        ),
        variant(
            "keltner_breakout",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                ..base
            },
        ),
        variant(
            "vwap_breakout",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Vwap,
                ..base
            },
        ),
        variant(
            "donchian_breakout",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Donchian,
                donchian_period: 20,
                ..base
            },
        ),
        variant(
            "vol_spike_filter",
            TradetronBbFuturesParams {
                volume_filter_mult: 1.5,
                ..base
            },
        ),
        variant(
            "bb_adx",
            TradetronBbFuturesParams {
                bb_period: 18,
                adx_period: 14,
                adx_threshold: 20.0,
                ..base
            },
        ),
        variant(
            "adx_vwap",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Vwap,
                adx_period: 14,
                adx_threshold: 20.0,
                ..base
            },
        ),
        variant(
            "keltner_adx",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                adx_period: 14,
                adx_threshold: 20.0,
                ..base
            },
        ),
        variant(
            "donchian55",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Donchian,
                donchian_period: 55,
                ..base
            },
        ),
        variant(
            "vwap_adx",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Vwap,
                adx_period: 14,
                adx_threshold: 25.0,
                ..base
            },
        ),
        variant(
            "volume_adx",
            TradetronBbFuturesParams {
                volume_filter_mult: 1.5,
                adx_period: 14,
                adx_threshold: 20.0,
                ..base
            },
        ),
        variant(
            "ema200_adx",
            TradetronBbFuturesParams {
                ema_period: 200,
                adx_period: 14,
                adx_threshold: 20.0,
                ..base
            },
        ),
        variant(
            "tsl08_adx",
            TradetronBbFuturesParams {
                trailing_stop: 0.08,
                adx_period: 14,
                adx_threshold: 25.0,
                ..base
            },
        ),
        variant(
            "hold90",
            TradetronBbFuturesParams {
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "entry1115",
            TradetronBbFuturesParams {
                entry_end_minute: 675,
                ..base
            },
        ),
        variant(
            "bb_adx_volume",
            TradetronBbFuturesParams {
                bb_period: 18,
                adx_period: 14,
                adx_threshold: 20.0,
                volume_filter_mult: 1.5,
                ..base
            },
        ),
        variant(
            "keltner_hold90",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_hold60",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                max_hold_minutes: 60,
                ..base
            },
        ),
        variant(
            "keltner_adx20_hold90",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                adx_period: 14,
                adx_threshold: 20.0,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_adx25_hold90",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                adx_period: 14,
                adx_threshold: 25.0,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_rsi65_hold90",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                rsi_long: 65.0,
                rsi_short: 35.0,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_rsi65",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                rsi_long: 65.0,
                rsi_short: 35.0,
                ..base
            },
        ),
        variant(
            "keltner_exit80_140_hold90",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                stop_loss: 0.80,
                target: 1.40,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_narrow_hold90",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                keltner_multiplier: 1.0,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_narrow_rsi65",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                keltner_multiplier: 1.0,
                rsi_long: 65.0,
                rsi_short: 35.0,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915",
            TradetronBbFuturesParams {
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_cutoff1515",
            TradetronBbFuturesParams {
                max_hold_minutes: 90,
                entry_start_minute: 555,
                entry_end_minute: 915,
                ..base
            },
        ),
        variant(
            "bb_hold90_cutoff1530",
            TradetronBbFuturesParams {
                max_hold_minutes: 90,
                entry_start_minute: 555,
                entry_end_minute: 930,
                ..base
            },
        ),
        variant(
            "bb_hold90_0900_1515",
            TradetronBbFuturesParams {
                max_hold_minutes: 90,
                entry_start_minute: 540,
                entry_end_minute: 915,
                ..base
            },
        ),
        variant(
            "keltner_exit80_140_hold90_rsi75",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                stop_loss: 0.80,
                target: 1.40,
                rsi_long: 75.0,
                rsi_short: 25.0,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_exit80_140_hold90_rsi80",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                stop_loss: 0.80,
                target: 1.40,
                rsi_long: 80.0,
                rsi_short: 20.0,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "keltner_exit80_140_hold90_tsl12",
            TradetronBbFuturesParams {
                channel_kind: ChannelKind::Keltner,
                stop_loss: 0.80,
                target: 1.40,
                trailing_stop: 0.12,
                max_hold_minutes: 90,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_dev18",
            TradetronBbFuturesParams {
                bb_deviation: 1.8,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_dev19",
            TradetronBbFuturesParams {
                bb_deviation: 1.9,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_period18",
            TradetronBbFuturesParams {
                bb_period: 18,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_dev18_rsi75",
            TradetronBbFuturesParams {
                bb_deviation: 1.8,
                rsi_long: 75.0,
                rsi_short: 25.0,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_dev19_rsi75",
            TradetronBbFuturesParams {
                bb_deviation: 1.9,
                rsi_long: 75.0,
                rsi_short: 25.0,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold120_entry0915_dev18",
            TradetronBbFuturesParams {
                bb_deviation: 1.8,
                max_hold_minutes: 120,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p16_d18",
            TradetronBbFuturesParams {
                bb_period: 16,
                bb_deviation: 1.8,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p17_d18",
            TradetronBbFuturesParams {
                bb_period: 17,
                bb_deviation: 1.8,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p16_d19",
            TradetronBbFuturesParams {
                bb_period: 16,
                bb_deviation: 1.9,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p16_d17",
            TradetronBbFuturesParams {
                bb_period: 16,
                bb_deviation: 1.7,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p15_d18",
            TradetronBbFuturesParams {
                bb_period: 15,
                bb_deviation: 1.8,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p17_d19",
            TradetronBbFuturesParams {
                bb_period: 17,
                bb_deviation: 1.9,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p16_d16",
            TradetronBbFuturesParams {
                bb_period: 16,
                bb_deviation: 1.6,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p16_d165",
            TradetronBbFuturesParams {
                bb_period: 16,
                bb_deviation: 1.65,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p15_d17",
            TradetronBbFuturesParams {
                bb_period: 15,
                bb_deviation: 1.7,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p17_d17",
            TradetronBbFuturesParams {
                bb_period: 17,
                bb_deviation: 1.7,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p15_d16",
            TradetronBbFuturesParams {
                bb_period: 15,
                bb_deviation: 1.6,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p14_d18",
            TradetronBbFuturesParams {
                bb_period: 14,
                bb_deviation: 1.8,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p14_d16",
            TradetronBbFuturesParams {
                bb_period: 14,
                bb_deviation: 1.6,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p14_d17",
            TradetronBbFuturesParams {
                bb_period: 14,
                bb_deviation: 1.7,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p15_d15",
            TradetronBbFuturesParams {
                bb_period: 15,
                bb_deviation: 1.5,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p16_d155",
            TradetronBbFuturesParams {
                bb_period: 16,
                bb_deviation: 1.55,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
        variant(
            "bb_hold90_entry0915_p17_d16",
            TradetronBbFuturesParams {
                bb_period: 17,
                bb_deviation: 1.6,
                max_hold_minutes: 90,
                entry_start_minute: 555,
                ..base
            },
        ),
    ]
}

fn existing_variant_outcome(
    runs_dir: &FsPath,
    start: NaiveDate,
    end: NaiveDate,
    underlying: &str,
    starting_capital: f64,
    variant: &VariantSpec,
    cost_scale: CostScale,
) -> Option<VariantOutcome> {
    let expected_params = serde_json::to_value(variant.params).ok()?;
    for entry in std::fs::read_dir(runs_dir).ok()?.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let manifest: serde_json::Value = match std::fs::read(path.join("manifest.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        {
            Some(manifest) => manifest,
            None => continue,
        };
        let Some(config) = manifest.get("config") else {
            continue;
        };
        if manifest.get("strategy").and_then(|v| v.as_str()) != Some(BB_FUTURES_STRATEGY)
            || config.get("start_date").and_then(|v| v.as_str()) != Some(&start.to_string())
            || config.get("end_date").and_then(|v| v.as_str()) != Some(&end.to_string())
            || config.get("underlying").and_then(|v| v.as_str()) != Some(underlying)
            || config.get("starting_capital").and_then(|v| v.as_f64()) != Some(starting_capital)
        {
            continue;
        }
        // Manifests written before the cost-scale field used the corrected card.
        let manifest_scale = match config.get("cost_scale").and_then(|v| v.as_str()) {
            Some("legacy") => CostScale::Legacy,
            _ => CostScale::Corrected,
        };
        if manifest_scale != cost_scale {
            continue;
        }
        let Some(mut params) = config.get("params").cloned() else {
            continue;
        };
        if let (Some(actual), Some(expected)) = (
            params.as_object_mut(),
            expected_params.get("keltner_multiplier"),
        ) {
            actual
                .entry("keltner_multiplier")
                .or_insert_with(|| expected.clone());
        }
        // Older manifests predate the fake-breakout fields; treat missing as defaults.
        if let Some(actual) = params.as_object_mut() {
            let defaults = serde_json::to_value(TradetronBbFuturesParams::default())
                .ok()
                .and_then(|value| value.as_object().cloned())
                .unwrap_or_default();
            for key in [
                "fake_breakout_veto",
                "fake_breakout_vol_ratio",
                "fake_breakout_close_frac",
                "fade_enabled",
                "fade_only",
                "fade_volume_mult",
                "fade_atr_stop_mult",
                "fade_atr_target_mult",
                "fade_max_hold_minutes",
                "fade_premium_stop",
            ] {
                if let Some(default) = defaults.get(key) {
                    actual.entry(key).or_insert_with(|| default.clone());
                }
            }
        }
        if params != expected_params {
            continue;
        }
        if variant.params.channel_kind == ChannelKind::Donchian
            && config
                .get("donchian_lookback")
                .and_then(|value| value.as_str())
                != Some("previous_period_excluding_signal_bar")
        {
            continue;
        }
        let metrics: serde_json::Value = match std::fs::read(path.join("metrics.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        {
            Some(metrics) => metrics,
            None => continue,
        };
        let (
            Some(total_return_pct),
            Some(max_drawdown_pct),
            Some(win_rate_pct),
            Some(total_trades),
            Some(ending_equity),
        ) = (
            metrics.get("total_return_pct").and_then(|v| v.as_f64()),
            metrics.get("max_drawdown_pct").and_then(|v| v.as_f64()),
            metrics.get("win_rate_pct").and_then(|v| v.as_f64()),
            metrics.get("total_trades").and_then(|v| v.as_u64()),
            metrics.get("ending_equity").and_then(|v| v.as_f64()),
        )
        else {
            continue;
        };
        return Some(VariantOutcome {
            name: variant.name.clone(),
            total_return_pct,
            max_drawdown_pct,
            profit_factor: metrics.get("profit_factor").and_then(|v| v.as_f64()),
            win_rate_pct,
            total_trades: total_trades as usize,
            ending_equity,
            result_path: path.display().to_string(),
        });
    }
    None
}

fn write_bb_futures_sweep_summary(
    runs_dir: &FsPath,
    start: NaiveDate,
    end: NaiveDate,
    underlying: &str,
    starting_capital: f64,
    outcomes: &[VariantOutcome],
) -> Result<(), String> {
    std::fs::create_dir_all(runs_dir).map_err(|error| error.to_string())?;
    let summary = json!({
        "strategy": BB_FUTURES_STRATEGY,
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "results": outcomes,
    });
    std::fs::write(
        runs_dir.join("bb-futures-sweep-summary.json"),
        serde_json::to_vec_pretty(&summary).map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())
}

/// Run every variant over the same real-data window and write a ranked summary.
pub async fn run_bb_futures_sweep(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    variants: &[VariantSpec],
    runs_dir: PathBuf,
) -> Result<Vec<VariantOutcome>, String> {
    run_bb_futures_sweep_with_cost(
        token,
        start,
        end,
        starting_capital,
        underlying,
        variants,
        runs_dir,
        CostScale::Corrected,
    )
    .await
}

/// Transaction-cost scale used for a run. `Corrected` is the live-accurate NSE rate card;
/// `Legacy` reproduces the scale the deployed Tradetron headline (+519.75%) was measured on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CostScale {
    Corrected,
    Legacy,
}

impl CostScale {
    fn cost_model(self) -> IndianCostModel {
        match self {
            CostScale::Corrected => IndianCostModel::default(),
            CostScale::Legacy => IndianCostModel::legacy(),
        }
    }

    fn label(self) -> &'static str {
        match self {
            CostScale::Corrected => "corrected",
            CostScale::Legacy => "legacy",
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_bb_futures_sweep_with_cost(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    variants: &[VariantSpec],
    runs_dir: PathBuf,
    cost_scale: CostScale,
) -> Result<Vec<VariantOutcome>, String> {
    let mut outcomes = Vec::with_capacity(variants.len());
    let mut pending = Vec::new();
    for (index, variant) in variants.iter().enumerate() {
        if let Some(outcome) = existing_variant_outcome(
            &runs_dir,
            start,
            end,
            underlying,
            starting_capital,
            variant,
            cost_scale,
        ) {
            println!("[{}/{}] reuse {}", index + 1, variants.len(), variant.name);
            outcomes.push(outcome);
        } else {
            pending.push((index, variant.clone()));
        }
    }
    if pending.is_empty() {
        outcomes.sort_by(|left, right| right.total_return_pct.total_cmp(&left.total_return_pct));
        write_bb_futures_sweep_summary(
            &runs_dir,
            start,
            end,
            underlying,
            starting_capital,
            &outcomes,
        )?;
        return Ok(outcomes);
    }
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let history_start = start.checked_sub_days(Days::new(40)).unwrap_or(start);
    // Fetch 1-minute data for prior period and resample to daily (avoids 1day API permission issue)
    let prior_sessions = fetch_daily_from_1min(&client, cache.clone(), underlying, history_start, end).await?;
    let vix_sessions = fetch_vix_daily_from_1min(&client, cache.clone(), history_start, end).await?;
    let resolver =
        InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    // Use expiries that have cached option contracts, not naive Thursdays
    let expiry_start = start.checked_sub_days(Days::new(365 * 2)).unwrap_or(start);
    let expiry_end = end.checked_add_days(Days::new(365)).unwrap_or(end);
    let option_prefix = underlying_by_key(underlying)
        .map(|spec| spec.futures_name.to_string())
        .unwrap_or_else(|| "NIFTY".to_owned());
    let cached_expiries = bhav_data::instruments::cache_option_expiries(
        FsPath::new("cache/indstocks"),
        &option_prefix,
        expiry_start,
        expiry_end,
    );
    let expiries = if cached_expiries.is_empty() {
        nifty_all_expiries(expiry_start, expiry_end)
    } else {
        cached_expiries
    };
    resolver.set_expiries(expiries.clone()).map_err(|error| error.to_string())?;
    let blocked = blocked_monthly_expiry_dates_from(&expiries, start, end);
    let batches = cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
        .await
        .map_err(|error| error.to_string())?
        .try_collect::<Vec<_>>()
        .await
        .map_err(|error| error.to_string())?;
    let batches = Arc::new(batches);
    let total = variants.len();
    let tasks = pending.into_iter().map(|(index, variant)| {
        let client = client.clone();
        let cache = cache.clone();
        let batches = Arc::clone(&batches);
        let prior_sessions = prior_sessions.clone();
        let vix_sessions = vix_sessions.clone();
        let blocked = blocked.clone();
        let resolver = resolver.clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        async move {
            run_bb_futures_variant(
                index,
                total,
                variant,
                client,
                cache,
                resolver,
                batches,
                prior_sessions,
                vix_sessions,
                blocked,
                underlying,
                lot_size,
                starting_capital,
                start,
                end,
                runs_dir,
                cost_scale,
            )
            .await
        }
    }).collect();
    outcomes.extend(run_parallel(tasks, sweep_jobs()).await?);

    outcomes.sort_by(|left, right| right.total_return_pct.total_cmp(&left.total_return_pct));
    write_bb_futures_sweep_summary(
        &runs_dir,
        start,
        end,
        underlying,
        starting_capital,
        &outcomes,
    )?;
    Ok(outcomes)
}

#[allow(clippy::too_many_arguments)]
async fn run_bb_futures_variant(
    index: usize,
    total: usize,
    variant: VariantSpec,
    client: IndstocksClient,
    cache: DeltaCandleCache,
    resolver: InstrumentResolver,
    batches: Arc<Vec<CandleBatch>>,
    prior_sessions: BTreeMap<NaiveDate, (f64, f64, f64)>,
    vix_sessions: BTreeMap<NaiveDate, f64>,
    blocked: BTreeSet<NaiveDate>,
    underlying: String,
    lot_size: i64,
    starting_capital: f64,
    start: NaiveDate,
    end: NaiveDate,
    runs_dir: PathBuf,
    cost_scale: CostScale,
) -> Result<VariantOutcome, String> {
    println!("[{}/{}] {}", index + 1, total, variant.name);
    let config = BacktestConfig {
        starting_capital,
        cost_model: cost_scale.cost_model(),
        ..BacktestConfig::default()
    };
    let batches = futures_util::stream::iter(batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = TradetronOptionsStrategy {
        signal: TradetronBbFutures::new(variant.params),
        underlying_key: underlying.clone(),
        lot_size,
        prior_sessions,
        vix_sessions,
        blocked,
    };
    let mut events = Box::pin(run_streaming_with_options(
        batches, strategy, config, executor,
    ));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| format!("{} ended without a result", variant.name))?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let clean = variant
        .name
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect::<String>();
    let run_id = format!("bbv1-{clean}-{}-{index}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "variant": variant.name,
        "underlying": underlying,
        "interval": "1minute",
        "signal_interval": "5minute",
        "starting_capital": starting_capital,
        "cost_scale": cost_scale.label(),
        "execution": "5m-resampled-futures-signals/nifty-index-options",
        "donchian_lookback": "previous_period_excluding_signal_bar",
        "params": variant.params,
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(
            &run_id,
            &result.portfolio,
            &metrics,
            BB_FUTURES_STRATEGY,
            config_json,
            monte_carlo.as_ref(),
        )
        .map_err(|error| error.to_string())?;
    println!(
        "    return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics
            .profit_factor
            .map(|value| format!("{value:.2}"))
            .unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: variant.name,
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

/// Append one JSON line per saved trade, with the run's variant name and metrics attached.
/// Read-only: it reads `trades.parquet` and never re-runs a backtest.
pub fn dump_trades(runs_dir: &PathBuf, out: Option<&PathBuf>) -> Result<usize, String> {
    use std::io::Write;

    let mut run_dirs = std::fs::read_dir(runs_dir)
        .map_err(|error| format!("cannot read {}: {error}", runs_dir.display()))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.join("trades.parquet").is_file())
        .collect::<Vec<_>>();
    run_dirs.sort();
    if run_dirs.is_empty() {
        return Err(format!("no runs with trades.parquet under {}", runs_dir.display()));
    }
    let mut sink: Box<dyn Write> = match out {
        Some(path) => Box::new(std::io::BufWriter::new(
            std::fs::File::create(path).map_err(|error| error.to_string())?,
        )),
        None => Box::new(std::io::BufWriter::new(std::io::stdout())),
    };
    let mut count = 0usize;
    for dir in run_dirs {
        let manifest = std::fs::read_to_string(dir.join("manifest.json"))
            .ok()
            .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
            .unwrap_or(serde_json::Value::Null);
        let metrics = std::fs::read_to_string(dir.join("metrics.json"))
            .ok()
            .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
            .unwrap_or(serde_json::Value::Null);
        let variant = manifest["config"]["variant"]
            .as_str()
            .unwrap_or_else(|| dir.file_name().and_then(|name| name.to_str()).unwrap_or(""))
            .to_owned();
        for trade in bhav_output::read_trades(&dir.join("trades.parquet"))
            .map_err(|error| error.to_string())?
        {
            let row = serde_json::json!({
                "run": dir.file_name().and_then(|name| name.to_str()).unwrap_or(""),
                "variant": variant,
                "metrics": metrics,
                "symbol": trade.symbol,
                "instrument_key": trade.instrument_key,
                "entry_time": trade.entry_time.to_rfc3339(),
                "exit_time": trade.exit_time.to_rfc3339(),
                "qty": trade.qty,
                "entry_price": trade.entry_price,
                "exit_price": trade.exit_price,
                "pnl_gross": trade.pnl_gross,
                "costs": trade.costs,
                "pnl_net": trade.pnl_net,
                "reason": trade.reason,
                "tags": trade.tags,
            });
            writeln!(sink, "{row}").map_err(|error| error.to_string())?;
            count += 1;
        }
    }
    sink.flush().map_err(|error| error.to_string())?;
    Ok(count)
}

pub async fn run_proxy_v2_backtest(    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let history_start = start.checked_sub_days(Days::new(40)).unwrap_or(start);
    let prior_sessions =
        daily_futures_hlc_by_date(&client, cache.clone(), underlying, history_start, end).await?;
    let vix_sessions =
        daily_close_by_date(&client, cache.clone(), "INDIA VIX", history_start, end).await?;
    let resolver =
        InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let batches = cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
        .await
        .map_err(|error| error.to_string())?
        .try_collect::<Vec<_>>()
        .await
        .map_err(|error| error.to_string())?;

    let params = ProxyV2Params::default();
    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(batches.into_iter().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, underlying, resolver);
    let strategy = ProxyV2Strategy {
        signal: ProxyV2::new(params),
        underlying_key: underlying.to_owned(),
        lot_size,
        prior_sessions,
        vix_sessions,
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "proxy v2 ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("proxy-v2-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "interval": "1minute",
        "signal_interval": "5minute",
        "starting_capital": starting_capital,
        "execution": "proxy-v2/futures-signals/nifty-atm-options",
        "params": params,
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(
            &run_id,
            &result.portfolio,
            &metrics,
            PROXY_V2_STRATEGY,
            config_json,
            monte_carlo.as_ref(),
        )
        .map_err(|error| error.to_string())?;
    println!(
        "    return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics
            .profit_factor
            .map(|value| format!("{value:.2}"))
            .unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "proxy_v2".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

pub async fn run_liquidity_sweep_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let resolver =
        InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let batches = cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
        .await
        .map_err(|error| error.to_string())?
        .try_collect::<Vec<_>>()
        .await
        .map_err(|error| error.to_string())?;

    let params = LiquiditySweepParams::default();
    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(batches.into_iter().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, underlying, resolver);
    let strategy = LiquiditySweepStrategy {
        signal: LiquiditySweep::new(params),
        underlying_key: underlying.to_owned(),
        lot_size,
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "liquidity sweep ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("liquidity-sweep-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "interval": "1minute",
        "signal_interval": "5minute",
        "starting_capital": starting_capital,
        "execution": "liquidity-sweep/futures-signals/nifty-atm-ce",
        "params": params,
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(
            &run_id,
            &result.portfolio,
            &metrics,
            LIQUIDITY_SWEEP_STRATEGY,
            config_json,
            monte_carlo.as_ref(),
        )
        .map_err(|error| error.to_string())?;
    println!(
        "    return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics
            .profit_factor
            .map(|value| format!("{value:.2}"))
            .unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "liquidity_sweep".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IfvgVariant {
    Spot5m,
    Spot1m,
    Fut5m,
    Fut1m,
}

impl IfvgVariant {
    pub fn all() -> Vec<Self> {
        vec![Self::Spot5m, Self::Spot1m, Self::Fut5m, Self::Fut1m]
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot5m => "ifvg_spot_5m",
            Self::Spot1m => "ifvg_spot_1m",
            Self::Fut5m => "ifvg_fut_5m",
            Self::Fut1m => "ifvg_fut_1m",
        }
    }

    pub fn parse(raw: &str) -> Result<Vec<Self>, String> {
        match raw {
            "all" => Ok(Self::all()),
            "spot-5m" | "ifvg_spot_5m" => Ok(vec![Self::Spot5m]),
            "spot-1m" | "ifvg_spot_1m" => Ok(vec![Self::Spot1m]),
            "fut-5m" | "ifvg_fut_5m" => Ok(vec![Self::Fut5m]),
            "fut-1m" | "ifvg_fut_1m" => Ok(vec![Self::Fut1m]),
            other => Err(format!("unknown ifvg variant: {other}")),
        }
    }

    pub fn uses_futures(self) -> bool {
        matches!(self, Self::Fut5m | Self::Fut1m)
    }

    pub fn params(self) -> IfvgSweepParams {
        match self {
            Self::Spot5m | Self::Fut5m => IfvgSweepParams::swing_5m(),
            Self::Spot1m | Self::Fut1m => IfvgSweepParams::htf_1m(),
        }
    }
}

pub async fn run_ifvg_sweep_parallel(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    variants: &[IfvgVariant],
    runs_dir: PathBuf,
) -> Result<Vec<VariantOutcome>, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let resolver =
        InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;

    let need_spot = variants.iter().any(|v| !v.uses_futures());
    let need_fut = variants.iter().any(|v| v.uses_futures());

    let spot_batches = if need_spot {
        Some(Arc::new(
            cached_index_range(&client, cache.clone(), underlying, "1minute", start, end)
                .await
                .map_err(|error| error.to_string())?
                .try_collect::<Vec<_>>()
                .await
                .map_err(|error| error.to_string())?,
        ))
    } else {
        None
    };

    let fut_batches = if need_fut {
        Some(Arc::new(
            cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
                .await
                .map_err(|error| error.to_string())?
                .try_collect::<Vec<_>>()
                .await
                .map_err(|error| error.to_string())?,
        ))
    } else {
        None
    };

    let tasks = variants.iter().copied().map(|variant| {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = resolver.clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let batches = if variant.uses_futures() {
            fut_batches.clone().expect("fut batches loaded")
        } else {
            spot_batches.clone().expect("spot batches loaded")
        };
        async move {
            let params = variant.params();
            let config = BacktestConfig {
                starting_capital,
                cost_model: IndianCostModel::default(),
                ..BacktestConfig::default()
            };
            let stream = futures_util::stream::iter(
                batches.iter().cloned().map(Ok::<_, IndstocksError>),
            );
            let executor =
                IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = IfvgSweepStrategy {
                signal: IfvgSweep::new(params),
                underlying_key: underlying.clone(),
                lot_size,
            };
            let mut events =
                Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await {
                match event.map_err(|error| error.to_string())? {
                    BacktestEvent::Progress(_) => {}
                    BacktestEvent::Completed(result) => completed = Some(result),
                }
            }
            let result =
                completed.ok_or_else(|| format!("{} ended without a result", variant.as_str()))?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo =
                run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("{}-{}", variant.as_str(), Utc::now().timestamp());
            let config_json = json!({
                "start_date": start.to_string(),
                "end_date": end.to_string(),
                "underlying": underlying,
                "signal_source": if variant.uses_futures() { "futures" } else { "spot" },
                "interval": "1minute",
                "starting_capital": starting_capital,
                "variant": variant.as_str(),
                "params": params,
            });
            let path = bhav_output::ResultWriter::new(runs_dir)
                .write_full(
                    &run_id,
                    &result.portfolio,
                    &metrics,
                    IFVG_SWEEP_STRATEGY,
                    config_json,
                    monte_carlo.as_ref(),
                )
                .map_err(|error| error.to_string())?;
            println!(
                "  {:<14} return {:>7.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {:>4}  path {}",
                variant.as_str(),
                metrics.total_return_pct,
                metrics.max_drawdown_pct,
                metrics
                    .profit_factor
                    .map(|value| format!("{value:.2}"))
                    .unwrap_or_else(|| "inf".into()),
                metrics.win_rate_pct,
                metrics.total_trades,
                path.display(),
            );
            Ok::<VariantOutcome, String>(VariantOutcome {
                name: variant.as_str().into(),
                total_return_pct: metrics.total_return_pct,
                max_drawdown_pct: metrics.max_drawdown_pct,
                profit_factor: metrics.profit_factor,
                win_rate_pct: metrics.win_rate_pct,
                total_trades: metrics.total_trades,
                ending_equity: metrics.ending_equity,
                result_path: path.display().to_string(),
            })
        }
    });

    let mut outcomes = futures_util::stream::iter(tasks)
        .buffer_unordered(VARIANT_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    outcomes.sort_by(|a, b| b.total_return_pct.total_cmp(&a.total_return_pct));
    Ok(outcomes)
}

pub async fn run_tradetron_sweep_parallel(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<Vec<VariantOutcome>, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let resolver =
        InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let vix_start = start
        .checked_sub_days(Days::new(45))
        .ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions =
        Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let specs = vec![
        ("tt_sweep_opt", TradetronSweepParams::sweep_opt()),
        ("tt_fvg_opt", TradetronSweepParams::fixed_fvg_opt()),
    ];

    let sweep_tasks = specs.into_iter().map(|(name, params)| {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = resolver.clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let batches = fut_batches.clone();
        async move {
            let config = BacktestConfig {
                starting_capital,
                cost_model: IndianCostModel::default(),
                ..BacktestConfig::default()
            };
            let stream = futures_util::stream::iter(
                batches.iter().cloned().map(Ok::<_, IndstocksError>),
            );
            let executor =
                IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = TradetronSweepStrategy {
                signal: TradetronSweep::new(params),
                underlying_key: underlying.clone(),
                lot_size,
                vix_sessions: (*vix_sessions).clone(),
                last_trade_count: 0,
            };
            let mut events =
                Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await {
                match event.map_err(|error| error.to_string())? {
                    BacktestEvent::Progress(_) => {}
                    BacktestEvent::Completed(result) => completed = Some(result),
                }
            }
            let result = completed.ok_or_else(|| format!("{name} ended without a result"))?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo =
                run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("{name}-{}", Utc::now().timestamp());
            let config_json = json!({
                "start_date": start.to_string(),
                "end_date": end.to_string(),
                "underlying": underlying,
                "starting_capital": starting_capital,
                "variant": name,
                "params": params,
            });
            let path = bhav_output::ResultWriter::new(runs_dir)
                .write_full(
                    &run_id,
                    &result.portfolio,
                    &metrics,
                    TRADETRON_SWEEP_STRATEGY,
                    config_json,
                    monte_carlo.as_ref(),
                )
                .map_err(|error| error.to_string())?;
            println!(
                "  {:<16} return {:>7.2}%  dd {:>6.2}% (₹{:.0})  pf {:>5}  win {:>5.1}%  trades {:>4}  path {}",
                name,
                metrics.total_return_pct,
                metrics.max_drawdown_pct,
                metrics.max_drawdown_amount,
                metrics
                    .profit_factor
                    .map(|value| format!("{value:.2}"))
                    .unwrap_or_else(|| "inf".into()),
                metrics.win_rate_pct,
                metrics.total_trades,
                path.display(),
            );
            Ok::<VariantOutcome, String>(VariantOutcome {
                name: name.into(),
                total_return_pct: metrics.total_return_pct,
                max_drawdown_pct: metrics.max_drawdown_pct,
                profit_factor: metrics.profit_factor,
                win_rate_pct: metrics.win_rate_pct,
                total_trades: metrics.total_trades,
                ending_equity: metrics.ending_equity,
                result_path: path.display().to_string(),
            })
        }
    });

    let bb_veto_fut = async {
        let variants = vec![default_bb_futures_variants()
            .into_iter()
            .find(|v| v.name == "exit_80_140_veto")
            .ok_or_else(|| "missing exit_80_140_veto".to_owned())?];
        let mut res = run_bb_futures_sweep(
            token,
            start,
            end,
            starting_capital,
            underlying,
            &variants,
            runs_dir.clone(),
        )
        .await?;
        Ok::<VariantOutcome, String>(res.remove(0))
    };

    let (mut outcomes, bb_outcome) = tokio::try_join!(
        futures_util::stream::iter(sweep_tasks)
            .buffer_unordered(2)
            .try_collect::<Vec<_>>(),
        bb_veto_fut,
    )?;
    outcomes.push(bb_outcome);
    outcomes.sort_by(|a, b| b.total_return_pct.total_cmp(&a.total_return_pct));
    Ok(outcomes)
}

// --- New approach run functions ---

pub async fn run_hybrid_sweep_trend_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let resolver = InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = HybridSweepTrendStrategy {
        signal: HybridSweepTrend::new(HybridSweepTrendParams::default()),
        underlying_key: underlying.to_owned(),
        lot_size,
        vix_sessions: (*vix_sessions).clone(),
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "hybrid_sweep_trend ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("hybrid_sweep_trend-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "variant": "hybrid_sweep_trend",
        "params": HybridSweepTrendParams::default(),
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(&run_id, &result.portfolio, &metrics, "nifty_hybrid_sweep_trend", config_json, monte_carlo.as_ref())
        .map_err(|error| error.to_string())?;
    println!(
        "  hybrid_sweep_trend return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "hybrid_sweep_trend".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

pub async fn run_mean_rev_vol_breakout_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let resolver = InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = MeanRevVolBreakoutStrategy {
        signal: MeanRevVolBreakout::new(MeanRevVolBreakoutParams::default()),
        underlying_key: underlying.to_owned(),
        lot_size,
        vix_sessions: (*vix_sessions).clone(),
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "mean_rev_vol_breakout ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("mean_rev_vol_breakout-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "variant": "mean_rev_vol_breakout",
        "params": MeanRevVolBreakoutParams::default(),
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(&run_id, &result.portfolio, &metrics, "nifty_mean_rev_vol_breakout", config_json, monte_carlo.as_ref())
        .map_err(|error| error.to_string())?;
    println!(
        "  mean_rev_vol_breakout return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "mean_rev_vol_breakout".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

pub async fn run_mtf_confluence_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let resolver = InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = MtFConfluenceStrategy {
        signal: MtFConfluence::new(MtFConfluenceParams::default()),
        underlying_key: underlying.to_owned(),
        lot_size,
        vix_sessions: (*vix_sessions).clone(),
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "mtf_confluence ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("mtf_confluence-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "variant": "mtf_confluence",
        "params": MtFConfluenceParams::default(),
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(&run_id, &result.portfolio, &metrics, "nifty_mtf_confluence", config_json, monte_carlo.as_ref())
        .map_err(|error| error.to_string())?;
    println!(
        "  mtf_confluence return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "mtf_confluence".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

pub async fn run_enhanced_bb_pivot_st_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
    params: EnhancedBbPivotStParams,
    variant_name: &str,
    cost_scale: CostScale,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let history_start = start.checked_sub_days(Days::new(40)).unwrap_or(start);
    let prior_sessions = daily_futures_hlc_by_date(&client, cache.clone(), underlying, history_start, end).await?;
    let vix_sessions = daily_close_by_date(&client, cache.clone(), "INDIA VIX", history_start, end).await?;
    let resolver = InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    // Use expiries that have cached option contracts, not naive Thursdays
    let expiry_start = start.checked_sub_days(Days::new(365 * 2)).unwrap_or(start);
    let expiry_end = end.checked_add_days(Days::new(365)).unwrap_or(end);
    let option_prefix = underlying_by_key(underlying)
        .map(|spec| spec.futures_name.to_string())
        .unwrap_or_else(|| "NIFTY".to_owned());
    let cached_expiries = bhav_data::instruments::cache_option_expiries(
        FsPath::new("cache/indstocks"),
        &option_prefix,
        expiry_start,
        expiry_end,
    );
    let expiries = if cached_expiries.is_empty() {
        nifty_all_expiries(expiry_start, expiry_end)
    } else {
        cached_expiries
    };
    resolver.set_expiries(expiries.clone()).map_err(|error| error.to_string())?;
    let blocked = blocked_monthly_expiry_dates_from(&expiries, start, end);
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let config = BacktestConfig {
        starting_capital,
        cost_model: cost_scale.cost_model(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = EnhancedBbPivotStStrategy {
        signal: EnhancedBbPivotSt::new(params),
        underlying_key: underlying.to_owned(),
        lot_size,
        prior_sessions,
        vix_sessions,
        blocked,
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "enhanced_bb_pivot_st ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let clean = variant_name
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect::<String>();
    let run_id = format!("bbpst-{clean}-{}-{}", Utc::now().timestamp(), cost_scale.label());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "variant": variant_name,
        "cost_scale": cost_scale.label(),
        "params": params,
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(&run_id, &result.portfolio, &metrics, "nifty_enhanced_bb_pivot_st", config_json, monte_carlo.as_ref())
        .map_err(|error| error.to_string())?;
    let streaks = bhav_engine::streak_guard::streak_metrics(&result.portfolio.closed_trades);
    std::fs::write(path.join("streak_metrics.json"), serde_json::to_string_pretty(&streaks).map_err(|e| e.to_string())?)
        .map_err(|error| error.to_string())?;
    println!(
        "  {variant_name} streaks: max loss trades {}, max loss days {}, worst 5-trade cluster {} ({}), same-slot losses {}",
        streaks.max_consecutive_loss_trades,
        streaks.max_consecutive_loss_days,
        streaks.worst_cluster_losses_in_5,
        streaks.worst_cluster_pattern,
        streaks.same_slot_adjacent_losses,
    );
    println!(
        "  {variant_name} return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: variant_name.into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

pub async fn run_all_new_approaches_parallel(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<Vec<VariantOutcome>, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );
    let resolver = Arc::new(InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?);
    let history_start = start.checked_sub_days(Days::new(40)).unwrap_or(start);
    let prior_sessions = Arc::new(daily_futures_hlc_by_date(&client, cache.clone(), underlying, history_start, end).await?);
    // Use expiries that have cached option contracts, not naive Thursdays
    let expiry_start = start.checked_sub_days(Days::new(365 * 2)).unwrap_or(start);
    let expiry_end = end.checked_add_days(Days::new(365)).unwrap_or(end);
    let option_prefix = underlying_by_key(underlying)
        .map(|spec| spec.futures_name.to_string())
        .unwrap_or_else(|| "NIFTY".to_owned());
    let cached_expiries = bhav_data::instruments::cache_option_expiries(
        FsPath::new("cache/indstocks"),
        &option_prefix,
        expiry_start,
        expiry_end,
    );
    let expiries = if cached_expiries.is_empty() {
        nifty_all_expiries(expiry_start, expiry_end)
    } else {
        cached_expiries
    };
    resolver.set_expiries(expiries.clone()).map_err(|error| error.to_string())?;
    let blocked = Arc::new(blocked_monthly_expiry_dates_from(&expiries, start, end));

    // Run each strategy as a separate task with proper types
    let handle1 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let fut_batches = fut_batches.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = HybridSweepTrendStrategy { signal: HybridSweepTrend::new(HybridSweepTrendParams::default()), underlying_key: underlying.clone(), lot_size, vix_sessions: (*vix_sessions).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "hybrid_sweep_trend ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("hybrid_sweep_trend-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "hybrid_sweep_trend", "params": HybridSweepTrendParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_hybrid_sweep_trend", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  hybrid_sweep_trend      return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "hybrid_sweep_trend".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let handle2 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let fut_batches = fut_batches.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = MeanRevVolBreakoutStrategy { signal: MeanRevVolBreakout::new(MeanRevVolBreakoutParams::default()), underlying_key: underlying.clone(), lot_size, vix_sessions: (*vix_sessions).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "mean_rev_vol_breakout ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("mean_rev_vol_breakout-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "mean_rev_vol_breakout", "params": MeanRevVolBreakoutParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_mean_rev_vol_breakout", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  mean_rev_vol_breakout   return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "mean_rev_vol_breakout".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let handle3 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let fut_batches = fut_batches.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = MtFConfluenceStrategy { signal: MtFConfluence::new(MtFConfluenceParams::default()), underlying_key: underlying.clone(), lot_size, vix_sessions: (*vix_sessions).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "mtf_confluence ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("mtf_confluence-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "mtf_confluence", "params": MtFConfluenceParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_mtf_confluence", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  mtf_confluence          return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "mtf_confluence".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let handle4 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let fut_batches = fut_batches.clone();
        let prior_sessions = prior_sessions.clone();
        let blocked = blocked.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = EnhancedBbPivotStStrategy { signal: EnhancedBbPivotSt::new(EnhancedBbPivotStParams::default()), underlying_key: underlying.clone(), lot_size, prior_sessions: (*prior_sessions).clone(), vix_sessions: (*vix_sessions).clone(), blocked: (*blocked).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "enhanced_bb_pivot_st ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("enhanced_bb_pivot_st-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "enhanced_bb_pivot_st", "params": EnhancedBbPivotStParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_enhanced_bb_pivot_st", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  enhanced_bb_pivot_st    return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "enhanced_bb_pivot_st".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let (r1, r2, r3, r4) = tokio::join!(handle1, handle2, handle3, handle4);
    let mut outcomes = Vec::new();
    for r in [r1, r2, r3, r4] {
        match r {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(e)) => return Err(e),
            Err(e) => return Err(format!("task join error: {e}")),
        }
    }
    outcomes.sort_by(|a, b| b.total_return_pct.total_cmp(&a.total_return_pct));
    Ok(outcomes)
}

pub async fn run_orb_vwap_volume_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let resolver = InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = OrbVwapVolumeStrategy {
        signal: OrbVwapVolume::new(OrbVwapVolumeParams::default()),
        underlying_key: underlying.to_owned(),
        lot_size,
        vix_sessions: (*vix_sessions).clone(),
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "orb_vwap_volume ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("orb_vwap_volume-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "variant": "orb_vwap_volume",
        "params": OrbVwapVolumeParams::default(),
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(&run_id, &result.portfolio, &metrics, "nifty_orb_vwap_volume", config_json, monte_carlo.as_ref())
        .map_err(|error| error.to_string())?;
    println!(
        "  orb_vwap_volume return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "orb_vwap_volume".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

pub async fn run_ema_adx_st_trend_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let resolver = InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = EmaAdxStTrendStrategy {
        signal: EmaAdxStTrend::new(EmaAdxStTrendParams::default()),
        underlying_key: underlying.to_owned(),
        lot_size,
        vix_sessions: (*vix_sessions).clone(),
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "ema_adx_st_trend ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("ema_adx_st_trend-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "variant": "ema_adx_st_trend",
        "params": EmaAdxStTrendParams::default(),
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(&run_id, &result.portfolio, &metrics, "nifty_ema_adx_st_trend", config_json, monte_carlo.as_ref())
        .map_err(|error| error.to_string())?;
    println!(
        "  ema_adx_st_trend return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "ema_adx_st_trend".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

pub async fn run_vwap_zscore_reversion_backtest(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<VariantOutcome, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let resolver = InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?;
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );

    let config = BacktestConfig {
        starting_capital,
        cost_model: IndianCostModel::default(),
        ..BacktestConfig::default()
    };
    let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
    let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
    let strategy = VwapZscoreReversionStrategy {
        signal: VwapZscoreReversion::new(VwapZscoreReversionParams::default()),
        underlying_key: underlying.to_owned(),
        lot_size,
        vix_sessions: (*vix_sessions).clone(),
    };
    let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.map_err(|error| error.to_string())? {
            BacktestEvent::Progress(_) => {}
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.ok_or_else(|| "vwap_zscore_reversion ended without a result".to_owned())?;
    let metrics = compute_metrics(&result.portfolio);
    let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
    let run_id = format!("vwap_zscore_reversion-{}", Utc::now().timestamp());
    let config_json = json!({
        "start_date": start.to_string(),
        "end_date": end.to_string(),
        "underlying": underlying,
        "starting_capital": starting_capital,
        "variant": "vwap_zscore_reversion",
        "params": VwapZscoreReversionParams::default(),
    });
    let path = bhav_output::ResultWriter::new(runs_dir)
        .write_full(&run_id, &result.portfolio, &metrics, "nifty_vwap_zscore_reversion", config_json, monte_carlo.as_ref())
        .map_err(|error| error.to_string())?;
    println!(
        "  vwap_zscore_reversion return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
        metrics.total_return_pct,
        metrics.max_drawdown_pct,
        metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
        metrics.win_rate_pct,
        metrics.total_trades,
    );
    Ok(VariantOutcome {
        name: "vwap_zscore_reversion".into(),
        total_return_pct: metrics.total_return_pct,
        max_drawdown_pct: metrics.max_drawdown_pct,
        profit_factor: metrics.profit_factor,
        win_rate_pct: metrics.win_rate_pct,
        total_trades: metrics.total_trades,
        ending_equity: metrics.ending_equity,
        result_path: path.display().to_string(),
    })
}

/// Two VIX-regime order-flow strategies, split on the prior-day INDIA VIX close.
/// Both read order flow directly: LOW uses OBV breakout (price extreme confirmed by
/// on-balance volume); HIGH uses CVD (cumulative volume delta) divergence, because the
/// OBV-breakout edge is documented to break down above VIX 15 while delta divergence holds.
fn classic_variants() -> Vec<(&'static str, VolumeStructureParams)> {
    fn base() -> VolumeStructureParams {
        let mut p = VolumeStructureParams::default();
        p.breakout_lookback = 10; p.ema_period = 50;
        p.entry_start_minute = 570; p.entry_end_minute = 885;
        p.reentry_cooldown_minutes = 20;
        p.vix_hard_cap = 100.0; p.vix_lookback_days = 15;
        p
    }
    vec![
        // VIX < 15 : calm regime. OBV breakout, the proven champion exit stack.
        ("vix_low_obv", {
            let mut p = base();
            p.mode = EntryMode::ObvBreakout;
            p.max_hold_minutes = 15;
            p.option_sl_mult = 0.65; p.option_tp_mult = 1.80;
            p.trailing_trigger_r = 0.08; p.trailing_step_pct = 0.08;
            p.vix_ratio_cap = 1.05;
            p.vix_regime_max = 15.0;
            p
        }),
        // Tradetron-faithful twin of vix_low_obv: no trailing stop, no re-entry cooldown
        // (the Tradetron spec cannot express either). Isolates what the port changes.
        ("vix_low_obv_tt", {
            let mut p = base();
            p.mode = EntryMode::ObvBreakout;
            p.max_hold_minutes = 15;
            p.option_sl_mult = 0.65; p.option_tp_mult = 1.80;
            p.trailing_trigger_r = 99.0; p.trailing_step_pct = 0.08;
            p.reentry_cooldown_minutes = 0;
            p.vix_ratio_cap = 1.05;
            p.vix_regime_max = 15.0;
            p
        }),
        // VIX >= 15 : high-vol regime. CVD-divergence order flow, wider trail to ride the
        // larger swings, looser spike cap (elevated VIX is normal here).
        ("vix_high_delta", {
            let mut p = base();
            p.mode = EntryMode::DeltaApprox;
            p.max_hold_minutes = 12;
            p.option_sl_mult = 0.60; p.option_tp_mult = 1.80;
            p.trailing_trigger_r = 0.10; p.trailing_step_pct = 0.08;
            p.vix_ratio_cap = 1.20;
            p.vix_regime_min = 15.0;
            p
        }),
    ]
}

/// Scalper tournament: 22 premium-band 80-100 variants from the approved spec matrix.
fn scalper_variants() -> Vec<(&'static str, VolumeStructureParams)> {
    fn base(mode: EntryMode, tp: f64, sl: f64, trig: f64, step: f64, hold: i64, cool: i64) -> VolumeStructureParams {
        VolumeStructureParams {
            mode, premium_min: 80.0, premium_max: 100.0,
            option_tp_mult: tp, option_sl_mult: sl,
            trailing_trigger_r: trig, trailing_step_pct: step,
            max_hold_minutes: hold, reentry_cooldown_minutes: cool,
            entry_start_minute: 570, entry_end_minute: 885,
            vix_hard_cap: 100.0, vix_ratio_cap: 1.0e9,
            ..Default::default()
        }
    }
    vec![
        ("sc_ema_ribbon_base", base(EntryMode::EmaRibbon, 1.03, 0.985, 0.01, 0.005, 10, 10)),
        ("sc_ema_ribbon_vol", { let mut p = base(EntryMode::EmaRibbon, 1.03, 0.985, 0.01, 0.005, 10, 10); p.volume_filter_mult = 1.2; p }),
        ("sc_ema_ribbon_tight", { let mut p = base(EntryMode::EmaRibbon, 1.025, 0.99, 0.01, 0.005, 5, 10); p.clv_min = 0.5; p }),
        ("sc_vwap_pb_base", base(EntryMode::VwapPullback, 1.03, 0.985, 0.01, 0.005, 10, 10)),
        ("sc_vwap_pb_body", { let mut p = base(EntryMode::VwapPullback, 1.04, 0.98, 0.02, 0.01, 15, 10); p.candle_body_ratio_min = 1.2; p }),
        ("sc_orb_vwap_base", base(EntryMode::OrbVwap, 1.04, 0.98, 0.02, 0.01, 15, 10)),
        ("sc_orb_vwap_vol", { let mut p = base(EntryMode::OrbVwap, 1.04, 0.98, 0.02, 0.01, 15, 10); p.volume_filter_mult = 1.3; p }),
        ("sc_orb_retest", { let mut p = base(EntryMode::OrbVwap, 1.03, 0.985, 0.01, 0.005, 10, 10); p.orb_pullback = true; p }),
        ("sc_vrev_base", base(EntryMode::VReversal, 1.03, 0.985, 0.01, 0.005, 10, 10)),
        ("sc_vrev_vol", { let mut p = base(EntryMode::VReversal, 1.03, 0.985, 0.01, 0.005, 10, 10); p.volume_filter_mult = 1.5; p }),
        ("sc_box_base", base(EntryMode::BoxBreak, 1.03, 0.985, 0.01, 0.005, 5, 10)),
        ("sc_box_wick", { let mut p = base(EntryMode::BoxBreak, 1.03, 0.985, 0.01, 0.005, 5, 10); p.wick_anatomy = true; p }),
        ("sc_pdh_base", base(EntryMode::PdhPdl, 1.04, 0.98, 0.02, 0.01, 15, 10)),
        ("sc_pdh_ext", { let mut p = base(EntryMode::PdhPdl, 1.04, 0.98, 0.02, 0.01, 15, 10); p.ext_max_atr = 1.5; p }),
        ("sc_ha_base", base(EntryMode::HaMomentum, 1.03, 0.985, 0.01, 0.005, 10, 10)),
        ("sc_ha_tight", { let mut p = base(EntryMode::HaMomentum, 1.025, 0.99, 0.01, 0.005, 5, 10); p.clv_min = 0.5; p }),
        ("sc_ema_ribbon_sl2", base(EntryMode::EmaRibbon, 1.04, 0.98, 0.02, 0.01, 15, 10)),
        ("sc_orb_sl2", base(EntryMode::OrbVwap, 1.03, 0.985, 0.01, 0.005, 10, 10)),
        ("sc_vwap_pb_cool", base(EntryMode::VwapPullback, 1.03, 0.985, 0.01, 0.005, 10, 5)),
        ("sc_vrev_hold5", base(EntryMode::VReversal, 1.025, 0.99, 0.01, 0.005, 5, 10)),
        ("sc_box_stack", { let mut p = base(EntryMode::BoxBreak, 1.03, 0.985, 0.01, 0.005, 10, 10); p.volume_filter_mult = 1.2; p.wick_anatomy = true; p.clv_min = 0.5; p }),
        ("sc_orb_stack", { let mut p = base(EntryMode::OrbVwap, 1.04, 0.98, 0.02, 0.01, 15, 10); p.volume_filter_mult = 1.3; p.ext_max_atr = 1.5; p.candle_body_ratio_min = 1.2; p }),
    ]
}

/// Volume-confirmed structure breakout tournament: MFI pullback / OBV breakout / HH-LL structure.
pub async fn run_volume_structure_parallel(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<Vec<VariantOutcome>, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );
    let resolver = Arc::new(InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?);

    let variants = if std::env::var("VS_SET").as_deref() == Ok("scalpers") {
        scalper_variants()
    } else {
        classic_variants()
    };
    let mut handles = Vec::new();
    for (name, params) in variants {
        handles.push(spawn_tune_variant(
            name, fut_batches.clone(), client.clone(), cache.clone(), underlying.to_owned(),
            (*resolver).clone(), lot_size, starting_capital, runs_dir.clone(), start, end, json!(params),
            VolumeStructureStrategy {
                signal: VolumeStructureBreakout::new(params),
                underlying_key: underlying.to_owned(),
                lot_size,
                vix_sessions: (*vix_sessions).clone(),
                premium_band: (params.premium_min > 0.0 && params.premium_max >= params.premium_min)
                    .then_some((params.premium_min, params.premium_max)),
            },
        ));
    }
    let joined = futures_util::future::join_all(handles).await;
    let mut outcomes = Vec::new();
    for r in joined {
        match r {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(e)) => return Err(e),
            Err(e) => return Err(format!("task join error: {e}")),
        }
    }
    outcomes.sort_by(|a, b| b.total_return_pct.total_cmp(&a.total_return_pct));
    Ok(outcomes)
}

/// Run the 3 new non-BB indicator-combination strategies in parallel.
pub async fn run_new_combos_parallel(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<Vec<VariantOutcome>, String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(45)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let fut_batches = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|error| error.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?,
    );
    let resolver = Arc::new(InstrumentResolver::new(client.clone(), underlying).map_err(|error| error.to_string())?);
    let history_start = start.checked_sub_days(Days::new(40)).unwrap_or(start);
    let prior_sessions = Arc::new(daily_futures_hlc_by_date(&client, cache.clone(), underlying, history_start, end).await?);

    let handle1 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let fut_batches = fut_batches.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = OrbVwapVolumeStrategy { signal: OrbVwapVolume::new(OrbVwapVolumeParams::default()), underlying_key: underlying.clone(), lot_size, vix_sessions: (*vix_sessions).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "orb_vwap_volume ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("orb_vwap_volume-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "orb_vwap_volume", "params": OrbVwapVolumeParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_orb_vwap_volume", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  orb_vwap_volume        return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "orb_vwap_volume".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let handle2 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let fut_batches = fut_batches.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = EmaAdxStTrendStrategy { signal: EmaAdxStTrend::new(EmaAdxStTrendParams::default()), underlying_key: underlying.clone(), lot_size, vix_sessions: (*vix_sessions).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "ema_adx_st_trend ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("ema_adx_st_trend-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "ema_adx_st_trend", "params": EmaAdxStTrendParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_ema_adx_st_trend", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  ema_adx_st_trend       return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "ema_adx_st_trend".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let handle3 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let fut_batches = fut_batches.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = VwapZscoreReversionStrategy { signal: VwapZscoreReversion::new(VwapZscoreReversionParams::default()), underlying_key: underlying.clone(), lot_size, vix_sessions: (*vix_sessions).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "vwap_zscore_reversion ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("vwap_zscore_reversion-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "vwap_zscore_reversion", "params": VwapZscoreReversionParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_vwap_zscore_reversion", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  vwap_zscore_reversion  return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "vwap_zscore_reversion".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let handle4 = {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = (*resolver).clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let prior_sessions = prior_sessions.clone();
        let fut_batches = fut_batches.clone();
        tokio::spawn(async move {
            let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
            let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
            let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
            let strategy = GapGoStrategy { signal: GapAndGo::new(GapAndGoParams::default()), underlying_key: underlying.clone(), lot_size, prior_sessions: (*prior_sessions).clone(), vix_sessions: (*vix_sessions).clone() };
            let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
            let result = completed.ok_or_else(|| "gap_and_go ended without a result".to_owned())?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("gap_and_go-{}", Utc::now().timestamp());
            let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": "gap_and_go", "params": GapAndGoParams::default()});
            let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, "nifty_gap_and_go", config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
            println!("  gap_and_go             return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
            Ok::<VariantOutcome, String>(VariantOutcome { name: "gap_and_go".into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
        })
    };

    let (r1, r2, r3, r4) = tokio::join!(handle1, handle2, handle3, handle4);
    let mut outcomes = Vec::new();
    for r in [r1, r2, r3, r4] {
        match r {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(e)) => return Err(e),
            Err(e) => return Err(format!("task join error: {e}")),
        }
    }
    outcomes.sort_by(|a, b| b.total_return_pct.total_cmp(&a.total_return_pct));
    Ok(outcomes)
}

#[allow(clippy::too_many_arguments)]
fn spawn_tune_variant<S>(
    name: &'static str,
    fut_batches: Arc<Vec<CandleBatch>>,
    client: IndstocksClient,
    cache: DeltaCandleCache,
    underlying: String,
    resolver: InstrumentResolver,
    _lot_size: i64,
    starting_capital: f64,
    runs_dir: PathBuf,
    start: NaiveDate,
    end: NaiveDate,
    params_json: serde_json::Value,
    strategy: S,
) -> tokio::task::JoinHandle<Result<VariantOutcome, String>>
where
    S: Strategy + Send + 'static,
{
    tokio::spawn(async move {
        let config = BacktestConfig { starting_capital, cost_model: IndianCostModel::default(), ..BacktestConfig::default() };
        let stream = futures_util::stream::iter(fut_batches.iter().cloned().map(Ok::<_, IndstocksError>));
        let executor = IndstocksOptionExecutor::with_resolver(client, cache, &underlying, resolver);
        let mut events = Box::pin(run_streaming_with_options(stream, strategy, config, executor));
        let mut completed = None;
        while let Some(event) = events.next().await { match event.map_err(|e| e.to_string())? { BacktestEvent::Progress(_) => {}, BacktestEvent::Completed(r) => completed = Some(r) } }
        let result = completed.ok_or_else(|| format!("{name} ended without a result"))?;
        let metrics = compute_metrics(&result.portfolio);
        let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
        let run_id = format!("{name}-{}", Utc::now().timestamp());
        let config_json = json!({"start_date": start.to_string(), "end_date": end.to_string(), "underlying": underlying, "starting_capital": starting_capital, "variant": name, "params": params_json});
        let path = bhav_output::ResultWriter::new(runs_dir).write_full(&run_id, &result.portfolio, &metrics, &format!("nifty_{name}"), config_json, monte_carlo.as_ref()).map_err(|e| e.to_string())?;
        println!("  {name:<22} return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}", metrics.total_return_pct, metrics.max_drawdown_pct, metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()), metrics.win_rate_pct, metrics.total_trades);
        Ok::<VariantOutcome, String>(VariantOutcome { name: name.into(), total_return_pct: metrics.total_return_pct, max_drawdown_pct: metrics.max_drawdown_pct, profit_factor: metrics.profit_factor, win_rate_pct: metrics.win_rate_pct, total_trades: metrics.total_trades, ending_equity: metrics.ending_equity, result_path: path.display().to_string() })
    })
}

/// Run all 24 viral fast scalper variants in parallel with flat ₹10 brokerage and 80-100 premium band.
pub async fn run_fast_scalp_sweep(
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
    starting_capital: f64,
    underlying: &str,
    runs_dir: PathBuf,
) -> Result<Vec<VariantOutcome>, String> {
    let client = IndstocksClient::new(token).map_err(|e| e.to_string())?;
    let cache = DeltaCandleCache::new("cache/indstocks");
    let lot_size = underlying_by_key(underlying)
        .ok_or_else(|| format!("unsupported underlying: {underlying}"))?
        .lot_size as i64;
    let vix_start = start.checked_sub_days(Days::new(40)).ok_or_else(|| "start date underflow".to_owned())?;
    let vix_sessions = Arc::new(daily_close_by_date(&client, cache.clone(), "INDIA VIX", vix_start, end).await?);
    let futures_batches: Arc<Vec<CandleBatch>> = Arc::new(
        cached_futures_range(&client, cache.clone(), underlying, "1minute", start, end)
            .await
            .map_err(|e| e.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| e.to_string())?,
    );
    let resolver = Arc::new(InstrumentResolver::new(client.clone(), underlying).map_err(|e| e.to_string())?);
    let history_start = start.checked_sub_days(Days::new(40)).unwrap_or(start);
    let prior_sessions = Arc::new(daily_futures_hlc_by_date(&client, cache.clone(), underlying, history_start, end).await?);
    // Prefer expiries that have cached option contracts (real weekly expiries).
    let expiry_start = start.checked_sub_days(Days::new(365 * 2)).unwrap_or(start);
    let expiry_end = end.checked_add_days(Days::new(365)).unwrap_or(end);
    let option_prefix = underlying_by_key(underlying)
        .map(|spec| spec.futures_name.to_string())
        .unwrap_or_else(|| "NIFTY".to_owned());
    let cached_expiries = bhav_data::instruments::cache_option_expiries(
        FsPath::new("cache/indstocks"),
        &option_prefix,
        expiry_start,
        expiry_end,
    );
    let expiries = if cached_expiries.is_empty() {
        nifty_all_expiries(expiry_start, expiry_end)
    } else {
        cached_expiries
    };
    resolver.set_expiries(expiries.clone()).map_err(|e| e.to_string())?;
    let blocked = Arc::new(blocked_monthly_expiry_dates_from(&expiries, start, end));

    let cost_model = IndianCostModel::flat_10();
    let variants = fast_scalp_variants();
    let mut handles = Vec::new();

    for (name, params) in variants {
        let client = client.clone();
        let cache = cache.clone();
        let resolver = resolver.clone();
        let underlying = underlying.to_owned();
        let runs_dir = runs_dir.clone();
        let vix_sessions = vix_sessions.clone();
        let futures_batches = futures_batches.clone();
        let prior_sessions = prior_sessions.clone();
        let blocked = blocked.clone();
        let cost_model = cost_model.clone();
        let lot_size = lot_size;
        let starting_capital = starting_capital;
        let start = start;
        let end = end;

        handles.push(tokio::spawn(async move {
            let config = BacktestConfig {
                starting_capital,
                cost_model,
                ..BacktestConfig::default()
            };
            let batches_stream = futures_util::stream::iter(
                futures_batches.iter().cloned().map(Ok::<_, IndstocksError>),
            );
            let underlying_json = underlying.clone();
            let executor =
                IndstocksOptionExecutor::with_resolver(client, cache, &underlying, (*resolver).clone());
            let strategy = FastScalpStrategy {
                signal: FastScalpEngine::new(params),
                underlying_key: underlying,
                lot_size,
                vix_sessions: (*vix_sessions).clone(),
            };
            let mut events =
                Box::pin(run_streaming_with_options(batches_stream, strategy, config, executor));
            let mut completed = None;
            while let Some(event) = events.next().await {
                match event.map_err(|e| e.to_string())? {
                    BacktestEvent::Progress(_) => {}
                    BacktestEvent::Completed(result) => completed = Some(result),
                }
            }
            let result = completed.ok_or_else(|| format!("{name} ended without a result"))?;
            let metrics = compute_metrics(&result.portfolio);
            let monte_carlo = run_monte_carlo(&result.portfolio, 1_000, DEFAULT_MONTE_CARLO_SEED, 0.5);
            let run_id = format!("fs_{}-{}", name, Utc::now().timestamp());
            let config_json = json!({
                "start_date": start.to_string(),
                "end_date": end.to_string(),
                "underlying": underlying_json,
                "interval": "1minute",
                "starting_capital": starting_capital,
                "cost_model": "flat_10_rs",
            });
            let path = bhav_output::ResultWriter::new(runs_dir)
                .write_full(&run_id, &result.portfolio, &metrics, FAST_SCALP_STRATEGY, config_json, monte_carlo.as_ref())
                .map_err(|e| e.to_string())?;
            println!(
                "  {:<20} return {:>7.2}%  dd {:>6.2}%  pf {}  win {:>5.1}%  trades {}",
                name,
                metrics.total_return_pct,
                metrics.max_drawdown_pct,
                metrics.profit_factor.map(|v| format!("{v:.2}")).unwrap_or_else(|| "inf".into()),
                metrics.win_rate_pct,
                metrics.total_trades,
            );
            Ok::<VariantOutcome, String>(VariantOutcome {
                name: name.into(),
                total_return_pct: metrics.total_return_pct,
                max_drawdown_pct: metrics.max_drawdown_pct,
                profit_factor: metrics.profit_factor,
                win_rate_pct: metrics.win_rate_pct,
                total_trades: metrics.total_trades,
                ending_equity: metrics.ending_equity,
                result_path: path.display().to_string(),
            })
        }));
    }

    let joined = futures_util::future::join_all(handles).await;
    let mut outcomes = Vec::new();
    for r in joined {
        match r {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(e)) => return Err(e),
            Err(e) => return Err(format!("task join error: {e}")),
        }
    }
    outcomes.sort_by(|a, b| b.total_return_pct.total_cmp(&a.total_return_pct));
    Ok(outcomes)
}

#[derive(Clone, Debug, Serialize)]
pub struct BookComparison {
    pub days: usize,
    pub correlation: f64,
    pub base_return_pct: f64,
    pub fade_return_pct: f64,
    pub base_sharpe: f64,
    pub fade_sharpe: f64,
    pub combined_return_pct: f64,
    pub combined_max_drawdown_pct: f64,
    pub combined_sharpe: f64,
}

fn load_equity(path: &str) -> Result<Vec<(DateTime<Utc>, f64)>, String> {
    let path = FsPath::new(path);
    let root = path.parent().ok_or("run path has no parent")?;
    let run_id = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("run directory name is not UTF-8")?;
    let artifacts = bhav_output::ResultWriter::new(root)
        .read(run_id)
        .map_err(|error| error.to_string())?;
    Ok(artifacts.equity_curve)
}

fn daily_last_equity(equity: &[(DateTime<Utc>, f64)]) -> BTreeMap<NaiveDate, f64> {
    let mut days = BTreeMap::new();
    for (timestamp, value) in equity {
        days.insert(timestamp.date_naive(), *value);
    }
    days
}

fn daily_pnl(days: &BTreeMap<NaiveDate, f64>, capital: f64) -> BTreeMap<NaiveDate, f64> {
    let mut previous = capital;
    let mut out = BTreeMap::new();
    for (day, equity) in days {
        out.insert(*day, equity - previous);
        previous = *equity;
    }
    out
}

fn book_return_pct(days: &BTreeMap<NaiveDate, f64>, capital: f64) -> f64 {
    days.values().last().map_or(0.0, |last| (last - capital) / capital * 100.0)
}

/// Same annualization as `bhav_engine::metrics` (per-minute bars, 252 × 375).
fn sharpe_from_equity(equity: &[(DateTime<Utc>, f64)]) -> f64 {
    let returns: Vec<f64> = equity
        .windows(2)
        .filter_map(|pair| {
            let previous = pair[0].1;
            (previous != 0.0).then_some((pair[1].1 - previous) / previous)
        })
        .collect();
    if returns.is_empty() {
        return 0.0;
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let deviation = (returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>()
        / returns.len() as f64)
        .sqrt();
    if deviation == 0.0 {
        0.0
    } else {
        mean / deviation * (252.0 * 375.0_f64).sqrt()
    }
}

/// Daily P&L correlation plus a 50/50 combined book for two saved runs.
pub fn compare_saved_runs(
    base_path: &str,
    fade_path: &str,
    capital: f64,
) -> Result<BookComparison, String> {
    let base_equity = load_equity(base_path)?;
    let fade_equity = load_equity(fade_path)?;
    let base_days = daily_last_equity(&base_equity);
    let fade_days = daily_last_equity(&fade_equity);
    let base = daily_pnl(&base_days, capital);
    let fade = daily_pnl(&fade_days, capital);

    let dates: Vec<NaiveDate> = base
        .keys()
        .filter(|day| fade.contains_key(day))
        .copied()
        .collect();
    let n = dates.len() as f64;
    if n == 0.0 {
        return Err("the two runs share no trading days".into());
    }
    let (mut sx, mut sy, mut sxx, mut syy, mut sxy) = (0.0, 0.0, 0.0, 0.0, 0.0);
    for day in &dates {
        let x = base[day];
        let y = fade[day];
        sx += x;
        sy += y;
        sxx += x * x;
        syy += y * y;
        sxy += x * y;
    }
    let (mx, my) = (sx / n, sy / n);
    let covariance = sxy / n - mx * my;
    let variance = |sum_sq: f64, mean: f64| sum_sq / n - mean * mean;
    let (vx, vy) = (variance(sxx, mx), variance(syy, my));
    let correlation = if vx > 0.0 && vy > 0.0 {
        covariance / (vx.sqrt() * vy.sqrt())
    } else {
        0.0
    };

    let base_map: BTreeMap<DateTime<Utc>, f64> = base_equity.iter().copied().collect();
    let fade_map: BTreeMap<DateTime<Utc>, f64> = fade_equity.iter().copied().collect();
    let mut times: BTreeSet<DateTime<Utc>> = base_map.keys().copied().collect();
    times.extend(fade_map.keys().copied());
    let (mut last_base, mut last_fade) = (capital, capital);
    let mut combined = Vec::with_capacity(times.len());
    let mut peak = capital;
    let mut max_drawdown_pct: f64 = 0.0;
    for time in times {
        if let Some(value) = base_map.get(&time) {
            last_base = *value;
        }
        if let Some(value) = fade_map.get(&time) {
            last_fade = *value;
        }
        let equity = 0.5 * last_base + 0.5 * last_fade;
        peak = peak.max(equity);
        if peak > 0.0 {
            max_drawdown_pct = max_drawdown_pct.max((peak - equity) / peak * 100.0);
        }
        combined.push((time, equity));
    }
    let ending_equity = combined.last().map_or(capital, |(_, value)| *value);

    Ok(BookComparison {
        days: dates.len(),
        correlation,
        base_return_pct: book_return_pct(&base_days, capital),
        fade_return_pct: book_return_pct(&fade_days, capital),
        base_sharpe: sharpe_from_equity(&base_equity),
        fade_sharpe: sharpe_from_equity(&fade_equity),
        combined_return_pct: (ending_equity - capital) / capital * 100.0,
        combined_max_drawdown_pct: max_drawdown_pct,
        combined_sharpe: sharpe_from_equity(&combined),
    })
}

pub mod enhanced_variants;
pub mod bb_research_variants;
pub mod offline;
pub mod run;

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
    fn scalper_variants_have_band_and_tight_exits() {
        let variants = scalper_variants();
        assert_eq!(variants.len(), 22);
        let names: std::collections::BTreeSet<_> = variants.iter().map(|(n, _)| *n).collect();
        assert_eq!(names.len(), 22, "variant names must be unique");
        for (name, p) in &variants {
            assert_eq!(p.premium_min, 80.0, "{name}");
            assert_eq!(p.premium_max, 100.0, "{name}");
            assert!((1.02..=1.04).contains(&p.option_tp_mult), "{name} tp={}", p.option_tp_mult);
            assert!((0.98..=0.99).contains(&p.option_sl_mult), "{name} sl={}", p.option_sl_mult);
            assert_eq!(p.vix_hard_cap, 100.0, "{name}");
            assert_eq!(p.entry_start_minute, 570, "{name}");
            assert_eq!(p.entry_end_minute, 885, "{name}");
        }
    }

    #[test]
    fn volume_structure_runner_refunds_entry_slot_on_rejected_order() {
        use bhav_engine::strategy::TradetronAction;
        use chrono::TimeZone;
        let params = VolumeStructureParams {
            mode: EntryMode::PdhPdl, premium_min: 80.0, premium_max: 100.0,
            ..Default::default()
        };
        let mut strategy = VolumeStructureStrategy {
            signal: VolumeStructureBreakout::new(params),
            underlying_key: "NSE_INDEX|Nifty 50".to_owned(),
            lot_size: 65,
            vix_sessions: BTreeMap::new(),
            premium_band: Some((80.0, 100.0)),
        };
        // Session 1 builds the previous-day high; session 2 breaks it and takes an entry slot.
        let d1 = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let d2 = NaiveDate::from_ymd_opt(2025, 4, 2).unwrap();
        strategy.signal.start_session(d1, &[12.0; 15]);
        for m in 555..900u32 {
            let dt = Utc.with_ymd_and_hms(2025, 4, 1, (m / 60) - 5, m % 60, 0).unwrap();
            let bar = bhav_engine::engine::StrategyBar {
                trading_date: d1,
                candle: Candle { timestamp_utc: dt, open: 100.0, high: 100.0,
                    low: 100.0, close: 100.0, volume: 1000 },
                instrument: "TEST".to_owned(),
            };
            let _ = strategy.signal.on_bar(&bar, None);
        }
        strategy.signal.start_session(d2, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Utc.with_ymd_and_hms(2025, 4, 2, (m / 60) - 5, m % 60, 0).unwrap();
            let close = if m < 700 { 100.0 } else { 101.0 };
            let bar = bhav_engine::engine::StrategyBar {
                trading_date: d2,
                candle: Candle { timestamp_utc: dt, open: close - 0.2,
                    high: close + 0.2, low: close - 0.2, close, volume: 1000 },
                instrument: "TEST".to_owned(),
            };
            if matches!(strategy.signal.on_bar(&bar, None), TradetronAction::EnterLong) {
                entered = true;
                break;
            }
        }
        assert!(entered, "signal should take an entry slot");
        assert_eq!(strategy.signal.entries_today(), 1);
        strategy.on_option_order(OptionOrderResult::Rejected {
            intent: OptionIntent::BuyAtm {
                underlying_key: "NSE_INDEX|Nifty 50".to_owned(),
                option_type: "CE".to_owned(),
                strike_offset: 0,
                lots: 1,
                lot_size: 65,
                reference_price: 100.0,
                premium_band: Some((80.0, 100.0)),
                tags: Default::default(),
            },
        });
        assert_eq!(
            strategy.signal.entries_today(), 0,
            "a rejected fill must refund the daily entry slot so the scalper can retry"
        );
    }

    #[test]
    fn rejected_close_does_not_refund_entry_slot() {
        use bhav_engine::strategy::TradetronAction;
        use chrono::TimeZone;
        let params = VolumeStructureParams {
            mode: EntryMode::PdhPdl, premium_min: 80.0, premium_max: 100.0,
            ..Default::default()
        };
        let mut strategy = VolumeStructureStrategy {
            signal: VolumeStructureBreakout::new(params),
            underlying_key: "NSE_INDEX|Nifty 50".to_owned(),
            lot_size: 65,
            vix_sessions: BTreeMap::new(),
            premium_band: Some((80.0, 100.0)),
        };
        let d1 = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let d2 = NaiveDate::from_ymd_opt(2025, 4, 2).unwrap();
        strategy.signal.start_session(d1, &[12.0; 15]);
        for m in 555..900u32 {
            let dt = Utc.with_ymd_and_hms(2025, 4, 1, (m / 60) - 5, m % 60, 0).unwrap();
            let bar = bhav_engine::engine::StrategyBar {
                trading_date: d1,
                candle: Candle { timestamp_utc: dt, open: 100.0, high: 100.0,
                    low: 100.0, close: 100.0, volume: 1000 },
                instrument: "TEST".to_owned(),
            };
            let _ = strategy.signal.on_bar(&bar, None);
        }
        strategy.signal.start_session(d2, &[12.0; 15]);
        let mut entered = false;
        for m in 555..900u32 {
            let dt = Utc.with_ymd_and_hms(2025, 4, 2, (m / 60) - 5, m % 60, 0).unwrap();
            let close = if m < 700 { 100.0 } else { 101.0 };
            let bar = bhav_engine::engine::StrategyBar {
                trading_date: d2,
                candle: Candle { timestamp_utc: dt, open: close - 0.2,
                    high: close + 0.2, low: close - 0.2, close, volume: 1000 },
                instrument: "TEST".to_owned(),
            };
            if matches!(strategy.signal.on_bar(&bar, None), TradetronAction::EnterLong) {
                entered = true;
                break;
            }
        }
        assert!(entered, "signal should take an entry slot");
        assert_eq!(strategy.signal.entries_today(), 1);
        // A rejected exit (e.g. no candle for the held instrument) must NOT refund the
        // entry slot — that would hand out a 7th entry on a 6-entries/day cap.
        strategy.on_option_order(OptionOrderResult::Rejected {
            intent: OptionIntent::Close {
                instrument_key: "NSE_OPTION|NIFTY 25APR2025 24500 CE".to_owned(),
                reason: "sl".to_owned(),
                tags: BTreeMap::new(),
            },
        });
        assert_eq!(
            strategy.signal.entries_today(), 1,
            "a rejected exit must not refund the daily entry slot"
        );
    }

    #[test]
    fn default_sweep_contains_the_requested_variants() {
        let variants = default_bb_futures_variants();
        assert_eq!(variants.len(), 74);
        assert_eq!(
            variants
                .iter()
                .map(|variant| serde_json::to_string(&variant.params).unwrap())
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            74
        );
        assert_eq!(
            variants
                .iter()
                .map(|variant| variant.name.as_str())
                .collect::<Vec<_>>(),
            [
                "exit_80_140",
                "exit_80_140_veto",
                "fade_absorption",
                "fade_absorption_novol",
                "exit_85_135",
                "exit_65_180_h15",
                "exit_65_180_h15_peak5",
                "exit_90_130",
                "exit_75_125",
                "exit_95_145",
                "exit_80_150",
                "tsl12",
                "tsl10",
                "tsl15",
                "hold45",
                "hold60",
                "entry0830_1430",
                "entry0825_1445",
                "adx_adx20",
                "ema200_entry",
                "keltner_breakout",
                "vwap_breakout",
                "donchian_breakout",
                "vol_spike_filter",
                "bb_adx",
                "adx_vwap",
                "keltner_adx",
                "donchian55",
                "vwap_adx",
                "volume_adx",
                "ema200_adx",
                "tsl08_adx",
                "hold90",
                "entry1115",
                "bb_adx_volume",
                "keltner_hold90",
                "keltner_hold60",
                "keltner_adx20_hold90",
                "keltner_adx25_hold90",
                "keltner_rsi65_hold90",
                "keltner_rsi65",
                "keltner_exit80_140_hold90",
                "keltner_narrow_hold90",
                "keltner_narrow_rsi65",
                "bb_hold90_entry0915",
                "bb_hold90_cutoff1515",
                "bb_hold90_cutoff1530",
                "bb_hold90_0900_1515",
                "keltner_exit80_140_hold90_rsi75",
                "keltner_exit80_140_hold90_rsi80",
                "keltner_exit80_140_hold90_tsl12",
                "bb_hold90_entry0915_dev18",
                "bb_hold90_entry0915_dev19",
                "bb_hold90_entry0915_period18",
                "bb_hold90_entry0915_dev18_rsi75",
                "bb_hold90_entry0915_dev19_rsi75",
                "bb_hold120_entry0915_dev18",
                "bb_hold90_entry0915_p16_d18",
                "bb_hold90_entry0915_p17_d18",
                "bb_hold90_entry0915_p16_d19",
                "bb_hold90_entry0915_p16_d17",
                "bb_hold90_entry0915_p15_d18",
                "bb_hold90_entry0915_p17_d19",
                "bb_hold90_entry0915_p16_d16",
                "bb_hold90_entry0915_p16_d165",
                "bb_hold90_entry0915_p15_d17",
                "bb_hold90_entry0915_p17_d17",
                "bb_hold90_entry0915_p15_d16",
                "bb_hold90_entry0915_p14_d18",
                "bb_hold90_entry0915_p14_d16",
                "bb_hold90_entry0915_p14_d17",
                "bb_hold90_entry0915_p15_d15",
                "bb_hold90_entry0915_p16_d155",
                "bb_hold90_entry0915_p17_d16",
            ]
        );
    }

    #[test]
    fn sweep_resume_reuses_a_saved_result_only_for_the_same_configuration() {
        let directory = tempfile::tempdir().unwrap();
        let run_dir = directory.path().join("bbv1-saved");
        std::fs::create_dir_all(&run_dir).unwrap();
        let params = TradetronBbFuturesParams::default();
        std::fs::write(
            run_dir.join("manifest.json"),
            serde_json::to_vec(&json!({
                "strategy": BB_FUTURES_STRATEGY,
                "config": {
                    "start_date": "2025-04-01",
                    "end_date": "2026-10-29",
                    "underlying": "NSE_INDEX|Nifty 50",
                    "starting_capital": 500000.0,
                    "params": params,
                }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            run_dir.join("metrics.json"),
            serde_json::to_vec(&json!({
                "total_return_pct": 8.5,
                "max_drawdown_pct": 1.9,
                "profit_factor": 1.5,
                "win_rate_pct": 52.0,
                "total_trades": 281,
                "ending_equity": 542500.0,
            }))
            .unwrap(),
        )
        .unwrap();
        let start = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(2026, 10, 29).unwrap();
        let variant = VariantSpec {
            name: "saved".into(),
            params,
        };
        let outcome = existing_variant_outcome(
            directory.path(),
            start,
            end,
            "NSE_INDEX|Nifty 50",
            500000.0,
            &variant,
            CostScale::Corrected,
        )
        .unwrap();
        assert_eq!(outcome.total_return_pct, 8.5);
        assert_eq!(outcome.name, "saved");
        assert!(
            existing_variant_outcome(
                directory.path(),
                start,
                end.succ_opt().unwrap(),
                "NSE_INDEX|Nifty 50",
                500000.0,
                &variant,
                CostScale::Corrected,
            )
            .is_none()
        );
        let stale_dir = directory.path().join("bbv1-stale-donchian");
        std::fs::create_dir_all(&stale_dir).unwrap();
        let donchian_params = TradetronBbFuturesParams {
            channel_kind: ChannelKind::Donchian,
            ..params
        };
        std::fs::write(
            stale_dir.join("manifest.json"),
            serde_json::to_vec(&json!({
                "strategy": BB_FUTURES_STRATEGY,
                "config": {
                    "start_date": "2025-04-01",
                    "end_date": "2026-10-29",
                    "underlying": "NSE_INDEX|Nifty 50",
                    "starting_capital": 500000.0,
                    "params": donchian_params,
                }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::copy(run_dir.join("metrics.json"), stale_dir.join("metrics.json")).unwrap();
        assert!(
            existing_variant_outcome(
                directory.path(),
                start,
                end,
                "NSE_INDEX|Nifty 50",
                500000.0,
                &VariantSpec {
                    name: "donchian".into(),
                    params: donchian_params,
                },
                CostScale::Corrected,
            )
            .is_none()
        );
    }

    fn option_batch(
        date: NaiveDate,
        id: &str,
        rows: Option<Vec<Candle>>,
    ) -> CandleBatch {
        CandleBatch {
            window: RequestWindow {
                start: date,
                end_exclusive: date.succ_opt().unwrap(),
            },
            interval: "1minute".into(),
            requested_ids: vec![id.to_owned()],
            data: ParsedCandleResponse {
                omitted_keys: if rows.is_none() { vec![id.to_owned()] } else { Vec::new() },
                candles: rows.map(|rows| BTreeMap::from([(id.to_owned(), rows)])).unwrap_or_default(),
            },
        }
    }

    #[tokio::test]
    async fn omitted_option_key_writes_no_coverage() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        let date = NaiveDate::from_ymd_opt(2025, 3, 3).unwrap();
        store_option_batch(&cache, option_batch(date, "NFO_OPT", None), "NFO_OPT")
            .await
            .unwrap();
        let cached = cache.load_range("NFO_OPT", "1minute", date, date).await.unwrap();
        assert!(cached.coverage.is_empty());
    }

    #[tokio::test]
    async fn clean_empty_option_response_writes_empty_coverage() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        let date = NaiveDate::from_ymd_opt(2025, 3, 3).unwrap();
        store_option_batch(&cache, option_batch(date, "NFO_OPT", Some(Vec::new())), "NFO_OPT")
            .await
            .unwrap();
        let cached = cache.load_range("NFO_OPT", "1minute", date, date).await.unwrap();
        assert_eq!(cached.coverage.get(&date), Some(&CoverageState::Empty));
    }

    #[tokio::test]
    async fn omitting_a_different_key_is_still_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        let date = NaiveDate::from_ymd_opt(2025, 3, 3).unwrap();
        let batch = option_batch(date, "NFO_OTHER", None);
        assert!(store_option_batch(&cache, batch, "NFO_OPT").await.is_err());
    }

    #[tokio::test]
    async fn fetched_window_with_a_holiday_becomes_complete() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        let monday = NaiveDate::from_ymd_opt(2025, 3, 3).unwrap();
        let window = RequestWindow {
            start: monday,
            end_exclusive: monday.checked_add_days(Days::new(5)).unwrap(),
        };
        let check = |cached: bhav_data::delta_cache::CachedRange| coverage_is_complete(&cached.coverage, window);
        let friday = monday.checked_add_days(Days::new(4)).unwrap();
        assert!(!check(cache.load_range("NFO_FUT", "1minute", monday, friday).await.unwrap()));
        // Wednesday (03-05) is a holiday: no rows that day.
        let rows = vec![
            candle("2025-03-03T03:45:00Z", 1.0),
            candle("2025-03-04T03:45:00Z", 1.0),
            candle("2025-03-06T03:45:00Z", 1.0),
            candle("2025-03-07T03:45:00Z", 1.0),
        ];
        let batch = CandleBatch {
            window,
            interval: "1minute".into(),
            requested_ids: vec!["NFO_FUT".into()],
            data: ParsedCandleResponse {
                candles: BTreeMap::from([("NFO_FUT".to_owned(), rows)]),
                omitted_keys: Vec::new(),
            },
        };
        cache.append_batch(&batch).await.unwrap();
        assert!(check(cache.load_range("NFO_FUT", "1minute", monday, friday).await.unwrap()));
    }

    #[tokio::test]
    async fn run_parallel_returns_results_in_input_order() {
        let jobs = (0..6_u64)
            .map(|n| async move {
                tokio::time::sleep(std::time::Duration::from_millis((6 - n) * 5)).await;
                Ok::<u64, String>(n)
            })
            .collect();
        assert_eq!(run_parallel(jobs, 3).await.unwrap(), vec![0, 1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn run_parallel_never_exceeds_the_limit() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (running, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let jobs = (0..8)
            .map(|_| {
                let (running, peak) = (running.clone(), peak.clone());
                async move {
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok::<(), String>(())
                }
            })
            .collect();
        run_parallel(jobs, 2).await.unwrap();
        assert_eq!(peak.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn run_parallel_reports_the_first_error_after_all_jobs_finish() {
        let jobs = vec![
            futures_util::FutureExt::boxed(futures_util::future::ready(Ok::<u8, String>(1))),
            futures_util::FutureExt::boxed(futures_util::future::ready(Err("boom".to_owned()))),
        ];
        assert_eq!(run_parallel(jobs, 2).await, Err("boom".to_owned()));
    }

    #[test]
    fn job_count_prefers_a_valid_env_value_else_caps_cores() {
        assert_eq!(jobs_from(Some("3"), 16), 3);
        assert_eq!(jobs_from(None, 16), 8);
        assert_eq!(jobs_from(None, 4), 4);
        assert_eq!(jobs_from(Some("0"), 4), 4);
        assert_eq!(jobs_from(Some("x"), 4), 4);
    }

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

    #[test]
    fn daily_pnl_turns_equity_into_per_day_changes() {
        let day = |d| NaiveDate::from_ymd_opt(2025, 4, d).unwrap();
        let days = BTreeMap::from([
            (day(1), 505_000.0),
            (day(2), 502_000.0),
            (day(3), 510_000.0),
        ]);
        let pnl = daily_pnl(&days, 500_000.0);
        assert_eq!(pnl[&day(1)], 5_000.0);
        assert_eq!(pnl[&day(2)], -3_000.0);
        assert_eq!(pnl[&day(3)], 8_000.0);
        assert!((book_return_pct(&days, 500_000.0) - 2.0).abs() < 1e-9);
    }

    #[test]
    fn band_scan_offsets_order_ce_and_pe() {
        assert_eq!(band_scan_offsets("CE", 0), vec![0, 1, 2, 3, 4, 5, 6, -1]);
        assert_eq!(band_scan_offsets("PE", 0), vec![0, -1, -2, -3, -4, -5, -6, 1]);
        assert_eq!(band_scan_offsets("CE", 2), vec![2]);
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

    #[test]
    fn fast_scalp_strategy_populates_required_trade_tags() {
        use bhav_engine::fast_scalp::{FastScalpEngine, fast_scalp_variants};
        use bhav_engine::strategy::TradetronAction;
        use chrono::TimeZone;

        let params = fast_scalp_variants()
            .into_iter()
            .find(|(name, _)| *name == "fs_ema5_toxic")
            .map(|(_, params)| params)
            .expect("fs_ema5_toxic variant");
        let mut strategy = FastScalpStrategy {
            signal: FastScalpEngine::new(params),
            underlying_key: "NSE_INDEX|Nifty 50".to_owned(),
            lot_size: 65,
            vix_sessions: BTreeMap::new(),
        };
        assert_eq!(FastScalpStrategy::PREMIUM_BAND, (80.0, 100.0));

        // 2025-04-01, prior-day VIX 15.0 fed causally through start_session.
        let d = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        strategy.signal.start_session(d, Some(15.0));
        let mut bar_at = |m: u32, o: f64, h: f64, l: f64, c: f64| {
            let dt = Utc.with_ymd_and_hms(2025, 4, 1, (m / 60) - 5, m % 60, 0).unwrap();
            bhav_engine::engine::StrategyBar {
                trading_date: d,
                candle: Candle { timestamp_utc: dt, open: o, high: h, low: l, close: c, volume: 1000 },
                instrument: "TEST".to_owned(),
            }
        };
        // Warm-up: 40 rising bars so the 5-EMA sits far above the next two bars.
        for i in 0..40u32 {
            let close = 100.0 + 0.5 * f64::from(i);
            let _ = strategy
                .signal
                .on_bar(&bar_at(555 + i, close - 0.2, close + 0.2, close - 0.2, close), None);
        }
        // A bar entirely below the 5-EMA (positive CLV, so no short fires), then a reclaim.
        let _ = strategy.signal.on_bar(&bar_at(595, 96.5, 97.0, 96.5, 97.0), None);
        let action = strategy.signal.on_bar(&bar_at(596, 96.9, 97.5, 96.9, 97.5), None);
        assert!(matches!(action, TradetronAction::EnterLong), "got {action:?}");
        assert_eq!(strategy.signal.entries_today(), 1);

        let tags = strategy.pending_entry_tags().expect("entry must carry tags");
        for key in [
            "signal_indicator",
            "timeframe",
            "signal_candle_open",
            "signal_candle_high",
            "signal_candle_low",
            "signal_candle_close",
            "signal_candle_volume",
            "entry_reason",
            "baiter_filter",
        ] {
            assert!(tags.contains_key(key), "missing {key}");
        }
        assert_eq!(tags["vix"], json!(15.0), "prior-day VIX must ride along");
        assert_eq!(tags["signal_indicator"], json!("ema5_toxic"));
        assert!(tags["signal_candle_close"].is_f64());
        assert!(tags["signal_candle_volume"].is_f64());

        // A rejected entry must refund the daily slot so the sweep retries.
        strategy.on_option_order(OptionOrderResult::Rejected {
            intent: OptionIntent::BuyAtm {
                underlying_key: "NSE_INDEX|Nifty 50".to_owned(),
                option_type: "CE".to_owned(),
                strike_offset: 0,
                lots: 1,
                lot_size: 65,
                reference_price: 100.0,
                premium_band: Some((80.0, 100.0)),
                tags: Default::default(),
            },
        });
        assert_eq!(strategy.signal.entries_today(), 0);
    }
}
