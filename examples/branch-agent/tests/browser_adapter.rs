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
#[test]
fn actual_eve_routes_bind_the_correct_persisted_operation_field() {
    use branch_agent::browser::chat_operation_field;
    assert_eq!(chat_operation_field("/eve/v1/session"), Some("operationId"));
    assert_eq!(
        chat_operation_field("/eve/v1/session/session-1"),
        Some("deliveryId")
    );
    for path in [
        "/eve/v1/session/",
        "/eve/v1/session/session-1/stream",
        "/eve/v1/session/session-1/cancel",
        "/eve/v1/session/session-1/message",
        "/untrusted/message",
    ] {
        assert_eq!(chat_operation_field(path), None)
    }
}

#[tokio::test]
async fn fixed_browser_delivery_routes_forward_checkpoint_scope_and_preserve_service_errors() {
    use adam::channel::http::ChannelRequest;
    let seen = Arc::new(Mutex::new(Vec::<(String, HeaderMap, Value)>::new()));
    let captured = seen.clone();
    let app = Router::new().route(
        "/internal/browser/delivery/{operation}",
        post(
            move |axum::extract::Path(operation): axum::extract::Path<String>,
                  headers: HeaderMap,
                  Json(body): Json<Value>| {
                let captured = captured.clone();
                async move {
                    captured.lock().unwrap().push((operation, headers, body));
                    (
                        StatusCode::CONFLICT,
                        Json(json!({"error":"stale checkpoint"})),
                    )
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = BrowserClient::new(
        &format!("http://{address}"),
        "s".repeat(32),
        "https://adam.example",
    )
    .unwrap();
    for (method, path, operation, body) in [
        (
            http::Method::GET,
            "/browser/v1/sessions/session-1/events?after=17",
            "events",
            None,
        ),
        (
            http::Method::POST,
            "/browser/v1/sessions/session-1/accept",
            "accept",
            Some(json!({"idempotency_key":"accept-key","commit_sha":"a".repeat(40)})),
        ),
    ] {
        let mut request = ChannelRequest::new(
            method,
            format!("https://adam.example{path}").parse().unwrap(),
        )
        .with_header("cookie", "__Host-adam-session=opaque")
        .with_header("origin", "https://adam.example")
        .with_header("x-adam-csrf", "csrf");
        if let Some(body) = body {
            request = request.with_body(body.to_string());
        }
        let response =
            branch_agent::browser::delivery_route_with_client(request, operation, &client).await;
        assert_eq!(response.status, StatusCode::CONFLICT);
        assert_eq!(response.headers["cache-control"], "no-store");
        assert!(!response.headers.contains_key("authorization"));
    }
    let captured = seen.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].2["session_id"], "session-1");
    assert_eq!(captured[0].2["data"]["after"], 17);
    assert_eq!(captured[1].2["csrf_token"], "csrf");
    assert_eq!(captured[1].2["data"]["idempotency_key"], "accept-key");
    assert_eq!(
        captured[1].1["authorization"],
        format!("Bearer {}", "s".repeat(32))
    );
    server.abort();
}

#[tokio::test]
async fn auth_routes_keep_browser_credentials_private_and_resolve_only_verified_subjects() {
    use adam::channel::http::ChannelRequest;
    let seen = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let captured = seen.clone();
    let app = Router::new().route(
        "/internal/browser/{operation}",
        post(
            move |axum::extract::Path(operation): axum::extract::Path<String>,
                  headers: HeaderMap,
                  Json(body): Json<Value>| {
                let captured = captured.clone();
                async move {
                    captured.lock().unwrap().push((operation.clone(), body));
                    let cookie = headers
                        .get("cookie")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("alice");
                    let (status, subject) = match cookie {
                        "expired" => (StatusCode::UNAUTHORIZED, json!(null)),
                        "denied" => (StatusCode::FORBIDDEN, json!(null)),
                        "unavailable" => (StatusCode::SERVICE_UNAVAILABLE, json!(null)),
                        "empty" => (StatusCode::OK, json!("")),
                        _ => (StatusCode::OK, json!("alice")),
                    };
                    let mut response = axum::response::IntoResponse::into_response((
                        status,
                        Json(json!({"subject":subject})),
                    ));
                    response.headers_mut().insert(
                        "set-cookie",
                        "__Host-adam-session=opaque; HttpOnly".parse().unwrap(),
                    );
                    response
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = BrowserClient::new(
        &format!("http://{address}"),
        "s".repeat(32),
        "https://adam.example",
    )
    .unwrap();
    let request = |path: &str| {
        ChannelRequest::new(
            http::Method::POST,
            format!("https://adam.example{path}").parse().unwrap(),
        )
        .with_header("cookie", "alice")
        .with_header("origin", "https://adam.example")
        .with_header("x-adam-csrf", "csrf")
    };
    for (operation, path) in [
        (BrowserOperation::Login, "/auth/login"),
        (
            BrowserOperation::Callback,
            "/auth/callback?code=code&state=state",
        ),
        (BrowserOperation::Session, "/auth/session"),
        (BrowserOperation::Logout, "/auth/logout"),
    ] {
        let response = branch_agent::browser::public_route_with_client(
            request(path),
            operation,
            &client,
            false,
        )
        .await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.headers["referrer-policy"], "no-referrer");
        assert_eq!(response.headers["cache-control"], "no-store");
        assert!(response.headers.contains_key("set-cookie"));
        assert!(!response.headers.contains_key("authorization"));
    }
    let response = branch_agent::browser::public_route_with_client(
        request("/auth/login").with_body(json!({"token":"installation-user-token"}).to_string()),
        BrowserOperation::Login,
        &client,
        true,
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    let form = branch_agent::browser::public_route_with_client(
        ChannelRequest::new(
            http::Method::GET,
            "http://local.localhost:17400/auth/login".parse().unwrap(),
        ),
        BrowserOperation::Login,
        &client,
        true,
    )
    .await;
    assert_eq!(form.status, StatusCode::OK);
    assert_eq!(
        branch_agent::browser::session_subject_with_client(&request("/eve/v1/info"), &client)
            .await
            .unwrap(),
        "alice"
    );
    for (cookie, expected) in [
        ("expired", adam_runs::auth::AuthError::Unauthenticated),
        ("denied", adam_runs::auth::AuthError::Forbidden),
        ("unavailable", adam_runs::auth::AuthError::Unavailable),
        ("empty", adam_runs::auth::AuthError::Unauthenticated),
    ] {
        assert!(
            std::mem::discriminant(
                &branch_agent::browser::session_subject_with_client(
                    &request("/eve/v1/info").with_header("cookie", cookie),
                    &client
                )
                .await
                .unwrap_err()
            ) == std::mem::discriminant(&expected)
        );
    }
    let captured = seen.lock().unwrap();
    assert_eq!(captured[1].1["code"], "code");
    assert_eq!(captured[1].1["state"], "state");
    assert_eq!(captured[4].1["token"], "installation-user-token");
    server.abort();
}
