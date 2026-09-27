use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use branch_agent::browser::{BrowserClient, BrowserOperation};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

type CapturedRequest = Arc<Mutex<Option<(HeaderMap, Value)>>>;

#[test]
fn auth_adapter_rejects_remote_cleartext_and_non_origin_public_urls() {
    for base in [
        "http://runs.example",
        "https://user:pass@runs.example",
        "https://runs.example/path",
    ] {
        assert!(BrowserClient::new(base, "x".repeat(32), "https://adam.example").is_err());
    }
    for origin in [
        "http://adam.example",
        "https://adam.example/path",
        "https://adam.example?redirect=x",
    ] {
        assert!(BrowserClient::new("http://127.0.0.1:8080", "x".repeat(32), origin).is_err());
    }
    assert!(
        BrowserClient::new(
            "http://127.0.0.1:8080",
            "short".into(),
            "https://adam.example"
        )
        .is_err()
    );
}

#[tokio::test]
async fn adapter_uses_service_credential_and_forwards_only_selected_request_data() {
    let seen = Arc::new(Mutex::new(None));
    let app = Router::new()
        .route(
            "/internal/browser/session",
            post(
                |State(seen): State<CapturedRequest>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    *seen.lock().unwrap() = Some((headers, body));
                    (
                        StatusCode::OK,
                        Json(json!({"subject":"alice","csrf_token":"csrf"})),
                    )
                },
            ),
        )
        .with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = BrowserClient::new(
        &format!("http://{address}"),
        "x".repeat(32),
        "https://adam.example",
    )
    .unwrap();
    let reply = client
        .request(
            BrowserOperation::Session,
            Some("__Host-adam-session=opaque"),
            json!({"method":"POST","origin":"https://adam.example","csrf_token":"csrf"}),
        )
        .await
        .unwrap();
    assert_eq!(reply.status, 200);
    let (headers, body) = seen.lock().unwrap().clone().unwrap();
    assert_eq!(
        headers["authorization"],
        format!("Bearer {}", "x".repeat(32))
    );
    assert_eq!(headers["cookie"], "__Host-adam-session=opaque");
    assert_eq!(body["method"], "POST");
    assert!(!headers.contains_key("x-forwarded-host"));
    server.abort();
}

#[tokio::test]
async fn anonymous_conversation_remains_unauthenticated_without_browser_configuration() {
    let request = adam::channel::http::ChannelRequest::new(
        http::Method::GET,
        url::Url::parse("https://adam.example/eve/v1/info").unwrap(),
    );
    assert!(matches!(
        branch_agent::browser::session_subject(&request).await,
        Err(adam_runs::auth::AuthError::Unauthenticated)
    ));
}

#[tokio::test]
async fn adapter_preserves_callback_cookies_without_following_redirects() {
    let app = Router::new().route(
        "/internal/browser/callback",
        post(|| async {
            let mut response = axum::response::Response::new(axum::body::Body::empty());
            *response.status_mut() = StatusCode::SEE_OTHER;
            response
                .headers_mut()
                .insert("location", "https://unrelated.example/".parse().unwrap());
            for value in [
                "__Host-adam-login=; Max-Age=0",
                "__Host-adam-session=opaque; Secure; HttpOnly",
            ] {
                response
                    .headers_mut()
                    .append("set-cookie", value.parse().unwrap());
            }
            response
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = BrowserClient::new(
        &format!("http://{address}"),
        "x".repeat(32),
        "https://adam.example",
    )
    .unwrap();
    let reply = client
        .request(
            BrowserOperation::Callback,
            None,
            json!({"code":"code","state":"state"}),
        )
        .await
        .unwrap();
    assert_eq!(reply.status, 303);
    assert_eq!(
        reply
            .headers
            .iter()
            .filter(|(key, _)| key == "set-cookie")
            .count(),
        2
    );
    assert!(
        reply
            .headers
            .iter()
            .any(|(key, value)| key == "location" && value == "https://unrelated.example/")
    );
    server.abort();
}

#[tokio::test]
async fn adapter_bounds_response_size_and_cookie_size() {
    let app = Router::new().route(
        "/internal/browser/session",
        post(|| async { "x".repeat(65537) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = BrowserClient::new(
        &format!("http://{address}"),
        "x".repeat(32),
        "https://adam.example",
    )
    .unwrap();
    assert!(
        client
            .request(BrowserOperation::Session, None, json!({}))
            .await
            .is_err()
    );
    assert!(
        client
            .request(
                BrowserOperation::Session,
                Some(&"x".repeat(8193)),
                json!({})
            )
            .await
            .is_err()
    );
    server.abort();
}

#[test]
fn local_http_origin_requires_explicit_mode_and_loopback() {
    assert!(
        BrowserClient::new_with_local_mode(
            "http://127.0.0.1:8080",
            "x".repeat(32),
            "http://foundry.localhost:17300",
            true
        )
        .is_ok()
    );
    assert!(
        BrowserClient::new_with_local_mode(
            "http://127.0.0.1:8080",
            "x".repeat(32),
            "http://public.example",
            true
        )
        .is_err()
    );
    assert!(
        BrowserClient::new_with_local_mode(
            "http://127.0.0.1:8080",
            "x".repeat(32),
            "http://foundry.localhost:17300",
            false
        )
        .is_err()
    );
}
