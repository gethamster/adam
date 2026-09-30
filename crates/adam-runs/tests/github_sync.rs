use adam_runs::auth::{Action, AuthError, Authorizer, Principal};
use adam_runs::{RunApi, RunStore, router};
use async_trait::async_trait;
use axum::{
    body::Body,
    http::{HeaderMap, Request, StatusCode},
};
use std::sync::Arc;
use tower::ServiceExt;
struct Grants;
#[async_trait]
impl Authorizer for Grants {
    async fn authorize(
        &self,
        headers: &HeaderMap,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<Principal, AuthError> {
        let role = headers
            .get("x-role")
            .and_then(|v| v.to_str().ok())
            .ok_or(AuthError::Unauthenticated)?;
        if tenant != "team" || project != "app" || (action == Action::Release && role != "release")
        {
            return Err(AuthError::Forbidden);
        }
        Ok(Principal {
            actor_id: role.into(),
        })
    }
}
#[tokio::test]
async fn synchronization_requires_project_grants_and_release_role() {
    let dir = tempfile::tempdir().unwrap();
    let app = router(RunApi::new(
        RunStore::open(dir.path().join("runs.db")).await.unwrap(),
        Arc::new(Grants),
    ));
    for (path, role, status) in [
        (
            "/adam/v1/sync?tenant_id=team&project_id=app",
            None,
            StatusCode::UNAUTHORIZED,
        ),
        (
            "/adam/v1/sync?tenant_id=other&project_id=app",
            Some("reader"),
            StatusCode::FORBIDDEN,
        ),
        (
            "/adam/v1/sync?tenant_id=team&project_id=app",
            Some("reader"),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            "/adam/v1/sync/release-1/retry?tenant_id=team&project_id=app",
            Some("reader"),
            StatusCode::FORBIDDEN,
        ),
        (
            "/adam/v1/sync/release-1/retry?tenant_id=team&project_id=app",
            Some("release"),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let mut req = Request::builder()
            .uri(path)
            .method(if path.contains("retry") {
                "POST"
            } else {
                "GET"
            });
        if let Some(role) = role {
            req = req.header("x-role", role);
        }
        assert_eq!(
            app.clone()
                .oneshot(req.body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status(),
            status
        );
    }
}

#[tokio::test]
async fn synchronization_forwards_exact_scope_and_does_not_promote() {
    use adam_runs::reconcile::ReleasesClient;
    use axum::{
        Json, Router,
        extract::{Path, Query},
        routing::{get, post},
    };
    use serde_json::{Value, json};
    use std::collections::HashMap;
    async fn read(headers: HeaderMap, Query(query): Query<HashMap<String, String>>) -> Json<Value> {
        assert_eq!(
            headers["authorization"],
            format!("Bearer {}", "s".repeat(32))
        );
        if query["tenant_id"] == "missing-schema" {
            return Json(json!({"tenant_id":"missing-schema","project_id":"app"}));
        }
        if query["tenant_id"] == "future-schema" {
            return Json(
                json!({"schema_version":2,"tenant_id":"future-schema","project_id":"app"}),
            );
        }
        assert_eq!(query["tenant_id"], "team");
        if query["project_id"] == "other" {
            return Json(json!({"schema_version":1,"tenant_id":"team","project_id":"app"}));
        }
        assert_eq!(query["project_id"], "app");
        Json(
            json!({"schema_version":1,"tenant_id":"team","project_id":"app","observations":[{"source_ref":"refs/heads/main","commit_sha":"a".repeat(40),"present":true}],"publications":[]}),
        )
    }
    async fn retry(
        Path(id): Path<String>,
        Query(query): Query<HashMap<String, String>>,
    ) -> (StatusCode, Json<Value>) {
        assert_eq!(id, "release-1");
        assert_eq!(query["tenant_id"], "team");
        assert_eq!(query["project_id"], "app");
        (
            StatusCode::ACCEPTED,
            Json(
                json!({"schema_version":1,"tenant_id":"team","project_id":"app","publications":[{"release_id":id,"state":"pending"}]}),
            ),
        )
    }
    let remote = Router::new()
        .route("/v1/sync", get(read))
        .route("/v1/sync/{release_id}/retry", post(retry));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, remote).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let client = ReleasesClient::new(format!("http://{address}"), "s".repeat(32)).unwrap();
    assert!(
        client
            .synchronization("team", "app", Some("../release"))
            .await
            .is_err()
    );
    assert!(client.synchronization("team", "other", None).await.is_err());
    assert!(
        client
            .synchronization("missing-schema", "app", None)
            .await
            .is_err()
    );
    assert!(
        client
            .synchronization("future-schema", "app", None)
            .await
            .is_err()
    );

    let app = router(
        RunApi::new(
            RunStore::open(dir.path().join("runs.db")).await.unwrap(),
            Arc::new(Grants),
        )
        .with_releases(Arc::new(client)),
    );
    for (method, path) in [
        ("GET", "/adam/v1/sync?tenant_id=team&project_id=app"),
        (
            "POST",
            "/adam/v1/sync/release-1/retry?tenant_id=team&project_id=app",
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("x-role", "release")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        use http_body_util::BodyExt;
        let value: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        if method == "GET" {
            assert_eq!(value["observations"][0]["present"], true);
        } else {
            assert_eq!(value["publications"][0]["state"], "pending");
        }
    }
    server.abort();
}
