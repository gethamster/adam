use std::{collections::HashMap, sync::Arc};

use adam_runs::auth::{Action, AuthError, Authorizer, Principal};
use adam_runs::{CreateRun, HordeClient, RunApi, RunStore, router};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::{Json, Router, extract::Path, routing::post};
use serde_json::{Value, json};
use tower::ServiceExt;

struct TestAuthorizer;

#[async_trait]
impl Authorizer for TestAuthorizer {
    async fn authorize_subject(
        &self,
        subject: &str,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<(), AuthError> {
        if subject == "alice"
            && tenant == "tenant-a"
            && project == "project-a"
            && action == Action::Read
        {
            Ok(())
        } else {
            Err(AuthError::Forbidden)
        }
    }
    async fn authorize(
        &self,
        headers: &HeaderMap,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<Principal, AuthError> {
        let actor = headers
            .get("x-test-actor")
            .and_then(|value| value.to_str().ok())
            .ok_or(AuthError::Unauthenticated)?;
        if tenant != "tenant-a" || project != "project-a" {
            return Err(AuthError::Forbidden);
        }
        if action == Action::Update && actor != "horde" {
            return Err(AuthError::Forbidden);
        }
        Ok(Principal {
            actor_id: actor.to_string(),
        })
    }
}

#[tokio::test]
async fn routes_require_project_grants_and_attribute_feedback_to_verified_actor() {
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let bridge = Router::new().route(
        "/v1/projects/{project}/operations/{method}",
        post(
            |Path((project, method)): Path<(String, String)>, Json(_body): Json<Value>| async move {
                assert_eq!(project, "project-a");
                assert_eq!(method, "summary");
                Json(
                    json!({"run":{"tenant_id":"tenant-a","project_id":"project-a","run_id":"run-a",
                "thread_id":"thread-a","brief_id":"brief-a","branch_ref":"refs/heads/horde/run-a",
                "head_commit_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}),
                )
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, bridge).await.unwrap() });
    let horde = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("project-a".into(), "secret-a".into())]),
    )
    .unwrap();
    let app = router(
        RunApi::new(store, Arc::new(TestAuthorizer))
            .with_agent_lookup_token("s".repeat(32))
            .with_horde(Arc::new(horde)),
    );
    let run = CreateRun {
        tenant_id: "tenant-a".into(),
        project_id: "project-a".into(),
        run_id: "run-a".into(),
        thread_id: "thread-a".into(),
        brief_id: "brief-a".into(),
        branch_ref: "refs/heads/horde/run-a".into(),
        commit_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        idempotency_key: "create-1".into(),
    };
    let body = serde_json::to_vec(&run).unwrap();
    let unauthenticated = Request::builder()
        .method("PUT")
        .uri("/adam/v1/runs/run-a")
        .header("content-type", "application/json")
        .body(Body::from(body.clone()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(unauthenticated).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let unauthorized = Request::builder()
        .method("PUT")
        .uri("/adam/v1/runs/run-a")
        .header("content-type", "application/json")
        .header("x-test-actor", "alice")
        .body(Body::from(body.clone()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(unauthorized).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let mut wrong_sha = run.clone();
    wrong_sha.commit_sha = "b".repeat(40);
    let rejected = Request::builder()
        .method("PUT")
        .uri("/adam/v1/runs/run-a")
        .header("content-type", "application/json")
        .header("x-test-actor", "horde")
        .body(Body::from(serde_json::to_vec(&wrong_sha).unwrap()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(rejected).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    let authorized = Request::builder()
        .method("PUT")
        .uri("/adam/v1/runs/run-a")
        .header("content-type", "application/json")
        .header("x-test-actor", "horde")
        .body(Body::from(body))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(authorized).await.unwrap().status(),
        StatusCode::OK
    );
    let wrong_tenant = Request::builder()
        .uri("/adam/v1/runs/run-a?tenant_id=tenant-b&project_id=project-a")
        .header("x-test-actor", "alice")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(wrong_tenant).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let read = Request::builder()
        .uri("/adam/v1/runs/run-a?tenant_id=tenant-a&project_id=project-a")
        .header("x-test-actor", "alice")
        .body(Body::empty())
        .unwrap();
    assert_eq!(app.oneshot(read).await.unwrap().status(), StatusCode::OK);
    server.abort();
}

#[tokio::test]
async fn internal_lookup_rechecks_verified_subject_and_project_grant() {
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    store
        .create(&CreateRun {
            tenant_id: "tenant-a".into(),
            project_id: "project-a".into(),
            run_id: "run-a".into(),
            thread_id: "thread-a".into(),
            brief_id: "brief-a".into(),
            branch_ref: "refs/heads/horde/run-a".into(),
            commit_sha: "a".repeat(40),
            idempotency_key: "create-a".into(),
        })
        .await
        .unwrap();
    let app = router(
        RunApi::new(store, Arc::new(TestAuthorizer)).with_agent_lookup_token("s".repeat(32)),
    );
    let request = |subject: &str, tenant: &str, token: &str| {
        Request::builder()
            .method("POST")
            .uri("/internal/v1/run-lookup")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&serde_json::json!({"subject":subject,"tenant_id":tenant,
            "project_id":"project-a","run_id":"run-a"}))
                .unwrap(),
            ))
            .unwrap()
    };
    assert_eq!(
        app.clone()
            .oneshot(request("alice", "tenant-a", &"s".repeat(32)))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(request("bob", "tenant-a", &"s".repeat(32)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(request("alice", "tenant-b", &"s".repeat(32)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.oneshot(request("alice", "tenant-a", &"x".repeat(32)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
}
