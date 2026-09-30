use adam_runs::auth::Grant;
use adam_runs::local_auth::{LocalAuthorizer, LocalBrowser};
use adam_runs::{RunApi, RunStore};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

#[tokio::test]
async fn browser_context_is_durable_owner_scoped_and_csrf_protected() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("runs.sqlite");
    let store = RunStore::open(&db).await.unwrap();
    let identity = LocalAuthorizer::new(
        "alice".into(),
        "u".repeat(32),
        vec![Grant {
            subject: "alice".into(),
            tenant_id: "tenant".into(),
            project_id: "hello".into(),
            roles: vec!["contributor".into()],
        }],
    )
    .unwrap();
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db.display()))
        .await
        .unwrap();
    let auth = LocalBrowser::new(
        identity.clone(),
        "http://local.localhost:17400".into(),
        "s".repeat(32),
        pool,
    )
    .await
    .unwrap();
    let api = RunApi::new(store, std::sync::Arc::new(identity))
        .with_project_repositories(vec![adam_runs::http::ProjectRepository {
            tenant_id: "tenant".into(),
            project_id: "hello".into(),
            repo: "/approved/hello".into(),
        }])
        .unwrap();
    let app = adam_runs::local_auth::router(auth.clone())
        .merge(adam_runs::browser_delivery::router(api, auth.into()));
    let login = app
        .clone()
        .oneshot(
            Request::post("/internal/browser/login")
                .header("authorization", format!("Bearer {}", "s".repeat(32)))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"token":"u".repeat(32),"origin":"http://local.localhost:17400"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let cookie = login.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let body: Value =
        serde_json::from_slice(&login.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let request = |operation: &str, method: &str, data: Value, csrf: Value| {
        Request::post(format!("/internal/browser/delivery/{operation}")).header("authorization",format!("Bearer {}","s".repeat(32))).header("cookie",&cookie).header("content-type","application/json").body(Body::from(json!({"method":method,"origin":"http://local.localhost:17400","csrf_token":csrf,"session_id":"conversation-1","data":data}).to_string())).unwrap()
    };
    let denied = app
        .clone()
        .oneshot(request(
            "context",
            "POST",
            json!({"tenant_id":"tenant","project_id":"hello"}),
            Value::Null,
        ))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let selected = app
        .clone()
        .oneshot(request(
            "context",
            "POST",
            json!({"tenant_id":"tenant","project_id":"hello"}),
            body["csrf_token"].clone(),
        ))
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let first: Value =
        serde_json::from_slice(&selected.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let restored = app
        .clone()
        .oneshot(request("snapshot", "GET", json!({}), Value::Null))
        .await
        .unwrap();
    assert_eq!(restored.status(), StatusCode::OK);
    let saved: Value =
        serde_json::from_slice(&restored.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(first["association"], saved["association"]);
    let denied = app
        .oneshot(request(
            "context",
            "POST",
            json!({"tenant_id":"tenant","project_id":"other"}),
            body["csrf_token"].clone(),
        ))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
}
