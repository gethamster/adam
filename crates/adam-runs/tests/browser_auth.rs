use adam_runs::auth::JwksAuthorizer;
use adam_runs::browser_auth::{BrowserAuth, BrowserConfig, router};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use std::sync::Arc;
use tower::ServiceExt;

#[tokio::test]
async fn login_requires_internal_token_and_sets_secure_bound_cookie() {
    let dir = tempfile::tempdir().unwrap();
    let auth = Arc::new(
        JwksAuthorizer::new(
            "https://accounts.google.com".into(),
            "client".into(),
            "https://www.googleapis.com/oauth2/v3/certs".into(),
            vec![],
        )
        .unwrap(),
    );
    let browser = BrowserAuth::new(
        dir.path().join("auth.db"),
        BrowserConfig {
            public_origin: "https://adam.example".into(),
            client_id: "client".into(),
            client_secret: "secret".into(),
        },
        auth,
        "a".repeat(32),
    )
    .await
    .unwrap();
    let app = router(browser);
    let request = || {
        Request::builder()
            .method("POST")
            .uri("/internal/browser/login")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(request()).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let mut req = request();
    req.headers_mut().insert(
        "authorization",
        "Bearer aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".parse().unwrap(),
    );
    let response = app.oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let cookie = response.headers()["set-cookie"].to_str().unwrap();
    assert!(cookie.starts_with("__Host-adam-login="));
    assert!(cookie.contains("Secure; HttpOnly; SameSite=Lax"));
    let location = response.headers()["location"].to_str().unwrap();
    assert!(location.starts_with("https://accounts.google.com/o/oauth2/v2/auth?"));
    assert!(location.contains("code_challenge_method=S256"));
}
