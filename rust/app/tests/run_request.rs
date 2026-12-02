use axum::{body::Body, http::Request};
use bhav_app::{AppState, router};
use http_body_util::BodyExt;
use tower::ServiceExt;

async fn post_run(app: axum::Router, body: &'static str) -> axum::http::Response<Body> {
    app.oneshot(
        Request::post("/api/runs")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn run_request_rejects_reversed_dates_before_starting_a_job() {
    let response = post_run(
        router(AppState::default()),
        r#"{"strategy":"sample_long_futures","start_date":"2025-03-02","end_date":"2025-03-01","underlying":"NSE_INDEX|Nifty 50","starting_capital":500000.0}"#,
    )
    .await;
    assert_eq!(response.status(), 400);
}

#[tokio::test]
async fn run_request_requires_an_indstocks_credential() {
    let response = post_run(
        router(AppState::default()),
        r#"{"strategy":"sample_long_futures","start_date":"2025-03-01","end_date":"2025-03-02","underlying":"NSE_INDEX|Nifty 50","starting_capital":500000.0}"#,
    )
    .await;
    assert_eq!(response.status(), 409);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(!String::from_utf8(body.to_vec()).unwrap().contains("token"));
}

#[tokio::test]
async fn translated_nifty_options_strategy_is_accepted_for_nifty() {
    let response = post_run(
        router(AppState::default()),
        r#"{"strategy":"dd_nifty_pivot_bb_supertrend_rsi","start_date":"2025-03-01","end_date":"2025-03-02","underlying":"NSE_INDEX|Nifty 50","starting_capital":500000.0}"#,
    )
    .await;
    assert_eq!(
        response.status(),
        409,
        "the strategy passed validation and asks for credentials"
    );
}

#[tokio::test]
async fn translated_nifty_options_strategy_rejects_other_underlyings() {
    let response = post_run(
        router(AppState::default()),
        r#"{"strategy":"dd_nifty_pivot_bb_supertrend_rsi","start_date":"2025-03-01","end_date":"2025-03-02","underlying":"BSE_INDEX|SENSEX","starting_capital":500000.0}"#,
    )
    .await;
    assert_eq!(response.status(), 400);
}
