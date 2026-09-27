use adam_runs::auth::{Action, Authorizer, Grant};
use adam_runs::local_auth::{LocalAuthorizer, LocalBrowser, router, validate_origin};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use serde_json::json;
use tower::ServiceExt;
fn identity() -> LocalAuthorizer {
    LocalAuthorizer::new(
        "local-human".into(),
        "h".repeat(32),
        vec![Grant {
            subject: "local-human".into(),
            tenant_id: "tenant".into(),
            project_id: "hello".into(),
            roles: vec!["contributor".into()],
        }],
    )
    .unwrap()
}
#[tokio::test]
async fn local_bearer_preserves_project_and_role_grants() {
    let identity = identity();
    let mut headers = axum::http::HeaderMap::new();
    assert!(
        identity
            .authorize(&headers, "tenant", "hello", Action::Submit)
            .await
            .is_err()
    );
    headers.insert(
        "authorization",
        format!("Bearer {}", "h".repeat(32)).parse().unwrap(),
    );
    assert_eq!(
        identity
            .authorize(&headers, "tenant", "hello", Action::Submit)
            .await
            .unwrap()
            .actor_id,
        "local-human"
    );
    assert!(
        identity
            .authorize(&headers, "tenant", "notes", Action::Submit)
            .await
            .is_err()
    );
    assert!(
        identity
            .authorize(&headers, "other", "hello", Action::Read)
            .await
            .is_err()
    );
    assert!(
        identity
            .authorize(&headers, "tenant", "hello", Action::Release)
            .await
            .is_err()
    );
    assert!(
        identity
            .authorize_subject("invented", "tenant", "hello", Action::Submit)
            .await
            .is_err()
    );
}
#[test]
fn development_identity_requires_an_isolated_loopback_hostname() {
    for origin in [
        "http://public.example",
        "https://127.0.0.1",
        "http://127.0.0.1/path",
        "http://user@localhost",
        "http://localhost?x=y",
        "http://127.0.0.1:17300",
        "http://localhost:17300",
        "http://preview.localhost:17300",
        "http://foundry.localhost.evil.example:17300",
    ] {
        assert!(validate_origin(origin).is_err());
    }
    assert!(validate_origin("http://foundry.localhost:17300").is_ok());
    assert!(validate_origin("http://local.localhost:17400").is_ok());
    assert!(LocalAuthorizer::new("local-human".into(), "short".into(), vec![]).is_err());
}
fn request(path: &str, body: serde_json::Value, cookie: Option<&str>) -> Request<Body> {
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {}", "s".repeat(32)));
    if let Some(cookie) = cookie {
        request = request.header("cookie", cookie);
    }
    request.body(Body::from(body.to_string())).unwrap()
}
#[tokio::test]
async fn browser_login_csrf_and_logout_are_scoped_and_revocable() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let app = router(
        LocalBrowser::new(
            identity(),
            "http://foundry.localhost:17300".into(),
            "s".repeat(32),
            pool,
        )
        .await
        .unwrap(),
    );
    for (token, origin) in [
        ("wrong".to_string(), "http://foundry.localhost:17300"),
        ("h".repeat(32), "http://foreign.example"),
    ] {
        assert_eq!(
            app.clone()
                .oneshot(request(
                    "/internal/browser/login",
                    json!({"token":token,"origin":origin}),
                    None
                ))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let response = app
        .clone()
        .oneshot(request(
            "/internal/browser/login",
            json!({"token":"h".repeat(32),"origin":"http://foundry.localhost:17300"}),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let raw_cookie = response.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .to_owned();
    assert!(raw_cookie.contains("HttpOnly; SameSite=Strict"));
    assert!(!raw_cookie.to_ascii_lowercase().contains("domain="));
    let cookie = raw_cookie.split(';').next().unwrap();
    let body: serde_json::Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["subject"], "local-human");
    let safe = json!({"method":"GET","origin":null,"csrf_token":null});
    assert_eq!(
        app.clone()
            .oneshot(request(
                "/internal/browser/session",
                safe.clone(),
                Some(cookie)
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let bad =
        json!({"method":"POST","origin":"http://foundry.localhost:17300","csrf_token":"wrong"});
    assert_eq!(
        app.clone()
            .oneshot(request("/internal/browser/session", bad, Some(cookie)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let foreign = json!({"method":"POST","origin":"http://local.localhost:17400","csrf_token":body["csrf_token"]});
    assert_eq!(
        app.clone()
            .oneshot(request("/internal/browser/session", foreign, Some(cookie)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let good = json!({"method":"POST","origin":"http://foundry.localhost:17300","csrf_token":body["csrf_token"]});
    assert_eq!(
        app.clone()
            .oneshot(request("/internal/browser/logout", good, Some(cookie)))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.oneshot(request("/internal/browser/session", safe, Some(cookie)))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
}
#[test]
fn compose_transport_requires_explicit_opt_in() {
    let tokens = std::collections::HashMap::from([("hello".into(), "h".repeat(32))]);
    assert!(adam_runs::HordeClient::new("http://deliver-bridge:8090", tokens.clone()).is_err());
    assert!(
        adam_runs::HordeClient::new_with_local_transport(
            "http://deliver-bridge:8090",
            tokens.clone(),
            true
        )
        .is_ok()
    );
    assert!(
        adam_runs::HordeClient::new_with_local_transport(
            "http://public.example:8090",
            tokens,
            true
        )
        .is_err()
    );
    assert!(
        adam_runs::reconcile::ReleasesClient::new("http://release:8082".into(), "s".repeat(32))
            .is_err()
    );
    assert!(
        adam_runs::reconcile::ReleasesClient::new_with_local_transport(
            "http://release:8082".into(),
            "s".repeat(32),
            true
        )
        .is_ok()
    );
}

#[tokio::test]
async fn foundry_and_local_browser_sessions_have_distinct_hosts_and_cookies() {
    let mut apps = Vec::new();
    let mut cookies = Vec::new();
    for origin in [
        "http://foundry.localhost:17300",
        "http://local.localhost:17400",
    ] {
        let origin = origin.to_string();
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let app = router(
            LocalBrowser::new(identity(), origin.clone(), "s".repeat(32), pool)
                .await
                .unwrap(),
        );
        let response = app
            .clone()
            .oneshot(request(
                "/internal/browser/login",
                json!({"token":"h".repeat(32),"origin":origin}),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        cookies.push(
            response.headers()["set-cookie"]
                .to_str()
                .unwrap()
                .split(';')
                .next()
                .unwrap()
                .to_string(),
        );
        apps.push(app);
    }
    assert_ne!(cookies[0].split('=').next(), cookies[1].split('=').next());
    let cookie_jar = cookies.join("; ");
    for app in apps {
        assert_eq!(
            app.oneshot(request(
                "/internal/browser/session",
                json!({"method":"GET","origin":null,"csrf_token":null}),
                Some(&cookie_jar)
            ))
            .await
            .unwrap()
            .status(),
            StatusCode::OK
        );
    }
}
