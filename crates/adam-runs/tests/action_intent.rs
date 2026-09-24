use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use adam_runs::auth::{Action, AuthError, Authorizer, Principal};
use adam_runs::http::{ActionPolicy, SignalsProjectToken};
use adam_runs::{HordeClient, RunApi, RunStore, router};
use async_trait::async_trait;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, Request, StatusCode},
    routing::post,
};
use serde_json::{Value, json};
use tower::ServiceExt;

struct Deny;
#[async_trait]
impl Authorizer for Deny {
    async fn authorize(
        &self,
        _: &HeaderMap,
        _: &str,
        _: &str,
        _: Action,
    ) -> Result<Principal, AuthError> {
        Err(AuthError::Forbidden)
    }
}

async fn horde(
    Path((project, method)): Path<(String, String)>,
    State(calls): State<Arc<AtomicUsize>>,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(project, "app");
    match method.as_str() {
        "submit_task" => {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(body["request_id"], "intent-1");
            assert!(body.get("on").is_none());
            Json(json!({"id":"run-1"}))
        }
        "summary" => Json(
            json!({"run":{"tenant_id":"team","project_id":"app","thread_id":"thread-1","brief_id":"brief-1","run_id":"run-1","branch_ref":"refs/heads/horde/run-1","head_commit_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}),
        ),
        _ => panic!("unexpected method"),
    }
}

#[tokio::test]
async fn signals_intent_requires_project_token_and_exact_policy_and_retries_without_duplicate_run()
{
    let calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/v1/projects/{project}/operations/{method}", post(horde))
        .with_state(calls.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let horde = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("app".into(), "horde-secret".into())]),
    )
    .unwrap();
    let app = router(
        RunApi::new(store, Arc::new(Deny))
            .with_horde(Arc::new(horde))
            .with_signals(
                vec![SignalsProjectToken {
                    tenant_id: "team".into(),
                    project_id: "app".into(),
                    token: "s".repeat(32),
                }],
                vec![ActionPolicy {
                    tenant_id: "team".into(),
                    project_id: "app".into(),
                    policy_id: "repair".into(),
                    kind: "run".into(),
                    repo: "/repo".into(),
                }],
            ),
    );
    let body = json!({"tenant_id":"team","project_id":"app","thread_id":"thread-1","brief_id":"brief-1",
        "kind":"run","source_finding_id":"finding-1","policy_id":"repair","objective":"Fix it","repo":"/repo"});
    let send = |body: Value, token: Option<&str>| {
        let mut request = Request::builder()
            .method("PUT")
            .uri("/adam/v1/action-intents/intent-1")
            .header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        request
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    };
    assert_eq!(
        app.clone()
            .oneshot(send(body.clone(), None))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(send(body.clone(), Some(&"x".repeat(32))))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(send(body.clone(), Some(&"s".repeat(32))))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(send(body.clone(), Some(&"s".repeat(32))))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let mut changed = body.clone();
    changed["objective"] = json!("Different work");
    assert_eq!(
        app.clone()
            .oneshot(send(changed, Some(&"s".repeat(32))))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let mut wrong = body;
    wrong["project_id"] = json!("other");
    assert_eq!(
        app.oneshot(send(wrong, Some(&"s".repeat(32))))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    server.abort();
}
