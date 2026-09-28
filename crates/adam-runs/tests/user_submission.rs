use adam_runs::auth::{Action, AuthError, Authorizer, Principal};
use adam_runs::http::ProjectRepository;
use adam_runs::{HordeClient, RunApi, RunStore, router};
use async_trait::async_trait;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, Request, StatusCode},
    routing::post,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::IntoFuture;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tower::ServiceExt;
struct Auth;
#[async_trait]
impl Authorizer for Auth {
    async fn authorize(
        &self,
        headers: &HeaderMap,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<Principal, AuthError> {
        if headers.get("authorization").is_none() {
            return Err(AuthError::Unauthenticated);
        }
        if headers["authorization"] != "Bearer contributor"
            || tenant != "team"
            || project != "app"
            || action != Action::Submit
        {
            return Err(AuthError::Forbidden);
        }
        Ok(Principal {
            actor_id: "person".into(),
        })
    }
    async fn authorize_subject(
        &self,
        subject: &str,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<(), AuthError> {
        if subject == "person" && tenant == "team" && project == "app" && action == Action::Submit {
            Ok(())
        } else {
            Err(AuthError::Forbidden)
        }
    }
}
async fn bridge(
    Path((project, method)): Path<(String, String)>,
    State(calls): State<Arc<AtomicUsize>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    assert_eq!(project, "app");
    if method == "submit_task" {
        calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(body["repo"], "/approved/repo");
        assert_eq!(
            body["request_id"],
            "user:89e607b6e992a18977239a8a653a95ea75a07dd5fd767beb19f99c1c83e12809"
        );
        if calls.load(Ordering::SeqCst) == 1 {
            return (
                StatusCode::GATEWAY_TIMEOUT,
                Json(
                    json!({"schema_version":1,"error":{"code":"outcome_unknown","message":"accepted but response lost","retryable":false}}),
                ),
            );
        }
        return (StatusCode::OK, Json(json!({"id":"run-1"})));
    }
    if calls.load(Ordering::SeqCst) == 1 {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({})));
    }
    (
        StatusCode::OK,
        Json(
            json!({"run":{"tenant_id":"team","project_id":"app","thread_id":"thread-1","brief_id":"brief-1","run_id":"run-1","branch_ref":"refs/heads/horde/run-1","head_commit_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}),
        ),
    )
}

async fn pending_branch_bridge(
    Path((project, method)): Path<(String, String)>,
    State(calls): State<Arc<AtomicUsize>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    assert_eq!(project, "app");
    match method.as_str() {
        "submit_task" => {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                body["request_id"],
                "user:89e607b6e992a18977239a8a653a95ea75a07dd5fd767beb19f99c1c83e12809"
            );
            if call == 0 {
                return (
                    StatusCode::GATEWAY_TIMEOUT,
                    Json(json!({"error":{"code":"outcome_unknown"}})),
                );
            }
            (StatusCode::OK, Json(json!({"id":"run-1"})))
        }
        "summary" => {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            let head = if call == 2 {
                Value::Null
            } else {
                json!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            };
            (
                StatusCode::OK,
                Json(
                    json!({"run":{"tenant_id":"team","project_id":"app","thread_id":"thread-1","brief_id":"brief-1","run_id":"run-1","branch_ref":"refs/heads/horde/run-1","head_commit_sha":head}}),
                ),
            )
        }
        _ => panic!("unexpected bridge method"),
    }
}

#[tokio::test]
async fn submission_binds_task_before_branch_head_and_retries_without_duplicate_task() {
    let calls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(
        axum::serve(
            listener,
            Router::new()
                .route(
                    "/v1/projects/{project}/operations/{method}",
                    post(pending_branch_bridge),
                )
                .with_state(calls.clone()),
        )
        .into_future(),
    );
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let horde = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("app".into(), "bridge".into())]),
    )
    .unwrap();
    let app = router(
        RunApi::new(store, Arc::new(Auth))
            .with_horde(Arc::new(horde))
            .with_project_repositories(vec![ProjectRepository {
                tenant_id: "team".into(),
                project_id: "app".into(),
                repo: "/approved/repo".into(),
            }])
            .unwrap(),
    );
    let body = json!({"tenant_id":"team","project_id":"app","thread_id":"thread-1","brief_id":"brief-1","objective":"Build it"});
    let uri = "/adam/v1/run-submissions/key-1";
    let lost = app
        .clone()
        .oneshot(request(body.clone(), Some("contributor"), uri))
        .await
        .unwrap();
    assert_eq!(lost.status(), StatusCode::GATEWAY_TIMEOUT);
    let pending = app
        .clone()
        .oneshot(request(body.clone(), Some("contributor"), uri))
        .await
        .unwrap();
    assert_eq!(pending.status(), StatusCode::ACCEPTED);
    let pending: Value =
        serde_json::from_slice(&pending.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(pending["run"]["state"], "initializing");
    assert_eq!(pending["run"]["run_id"], "run-1");
    assert_eq!(pending["run"]["branch_ref"], "refs/heads/horde/run-1");
    let ready = app
        .clone()
        .oneshot(request(body.clone(), Some("contributor"), uri))
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    let ready: Value =
        serde_json::from_slice(&ready.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(ready["run"]["state"], "submitted");
    assert_eq!(ready["run"]["run_id"], "run-1");
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        app.oneshot(request(body, Some("contributor"), uri))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    server.abort();
}
fn request(body: Value, token: Option<&str>, uri: &str) -> Request<Body> {
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    req.body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap()
}
#[tokio::test]
async fn contributor_submission_denies_scope_and_repo_changes_and_replays_lost_response() {
    let calls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(
        axum::serve(
            listener,
            Router::new()
                .route("/v1/projects/{project}/operations/{method}", post(bridge))
                .with_state(calls.clone()),
        )
        .into_future(),
    );
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let horde = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("app".into(), "bridge".into())]),
    )
    .unwrap();
    let app = router(
        RunApi::new(store, Arc::new(Auth))
            .with_horde(Arc::new(horde))
            .with_project_repositories(vec![ProjectRepository {
                tenant_id: "team".into(),
                project_id: "app".into(),
                repo: "/approved/repo".into(),
            }])
            .unwrap()
            .with_agent_lookup_token("a".repeat(32)),
    );
    let body = json!({"tenant_id":"team","project_id":"app","thread_id":"thread-1","brief_id":"brief-1","objective":"Build it"});
    let uri = "/adam/v1/run-submissions/key-1";
    assert_eq!(
        app.clone()
            .oneshot(request(body.clone(), None, uri))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(request(body.clone(), Some("reader"), uri))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut wrong = body.clone();
    wrong["project_id"] = json!("other");
    assert_eq!(
        app.clone()
            .oneshot(request(wrong, Some("contributor"), uri))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut substituted = body.clone();
    substituted["repo"] = json!("/evil");
    assert_eq!(
        app.clone()
            .oneshot(request(substituted, Some("contributor"), uri))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let uncertain = app
        .clone()
        .oneshot(request(body.clone(), Some("contributor"), uri))
        .await
        .unwrap();
    assert_eq!(uncertain.status(), StatusCode::GATEWAY_TIMEOUT);
    let error: Value =
        serde_json::from_slice(&uncertain.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["error"]["code"], "outcome_unknown");
    assert_eq!(error["error"]["retryable"], false);
    assert_eq!(
        app.clone()
            .oneshot(request(body.clone(), Some("contributor"), uri))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(request(body.clone(), Some("contributor"), uri))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let mut changed = body.clone();
    changed["objective"] = json!("Other work");
    assert_eq!(
        app.clone()
            .oneshot(request(changed, Some("contributor"), uri))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let mut accepted_agent = body.clone();
    accepted_agent["subject"] = json!("person");
    accepted_agent["idempotency_key"] = json!("key-1");
    assert_eq!(
        app.clone()
            .oneshot(request(
                accepted_agent.clone(),
                None,
                "/internal/v1/run-submit"
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(request(
                accepted_agent.clone(),
                Some("wrong"),
                "/internal/v1/run-submit"
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(request(
                accepted_agent,
                Some(&"a".repeat(32)),
                "/internal/v1/run-submit"
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let mut agent = body;
    agent["subject"] = json!("outsider");
    agent["idempotency_key"] = json!("key-2");
    assert_eq!(
        app.oneshot(request(
            agent,
            Some(&"a".repeat(32)),
            "/internal/v1/run-submit"
        ))
        .await
        .unwrap()
        .status(),
        StatusCode::FORBIDDEN
    );
    server.abort();
}

#[tokio::test]
async fn repository_configuration_rejects_unsafe_paths_and_ambiguous_project_bindings() {
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let repository = |repo: &str| ProjectRepository {
        tenant_id: "team".into(),
        project_id: "app".into(),
        repo: repo.into(),
    };
    for path in ["relative", "/repo/../other", "/repo\0other"] {
        assert!(
            RunApi::new(store.clone(), Arc::new(Auth))
                .with_project_repositories(vec![repository(path)])
                .is_err()
        );
    }
    assert!(
        RunApi::new(store, Arc::new(Auth))
            .with_project_repositories(vec![repository("/repo"), repository("/other")])
            .is_err()
    );
}
