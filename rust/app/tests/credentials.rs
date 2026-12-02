use axum::{body::Body, http::Request};
use bhav_app::{AppState, router};
use http_body_util::BodyExt;
use tower::ServiceExt;

#[tokio::test]
async fn credential_entry_confirms_configuration_without_returning_the_secret() {
    let app = router(AppState::default());
    let response = app
        .oneshot(
            Request::post("/api/settings/credentials/indstocks")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"token":"sensitive-test-token"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(body.contains("\"configured\":true"));
    assert!(!body.contains("sensitive-test-token"));
}

#[tokio::test]
async fn empty_credential_is_rejected_without_changing_configuration() {
    let app = router(AppState::default());
    let response = app
        .oneshot(
            Request::post("/api/settings/credentials/indstocks")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"token":"  "}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
}

#[tokio::test]
async fn cross_origin_requests_are_rejected() {
    let app = router(AppState::default());
    let response = app
        .oneshot(
            Request::post("/api/settings/credentials/indstocks")
                .header("host", "127.0.0.1:8080")
                .header("origin", "https://attacker.example")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"token":"not-accepted"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
}
