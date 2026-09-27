use std::collections::HashMap;

use adam_runs::{HordeClient, HordeError};
use axum::extract::Path;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};

#[tokio::test]
async fn private_bridge_binds_project_and_sends_bearer_token() {
    let app = Router::new().route(
        "/v1/projects/{project}/operations/{method}",
        post(
            |Path((project, method)): Path<(String, String)>,
             headers: HeaderMap,
             Json(body): Json<Value>| async move {
                assert_eq!(project, "project-a");
                assert_eq!(method, "submit_task");
                assert_eq!(headers.get("authorization").unwrap(), "Bearer secret-a");
                assert_eq!(body["request_id"], "request-1");
                assert_eq!(body["thread_id"], "thread-1");
                assert_eq!(body["brief_id"], "brief-1");
                assert!(body.get("on").is_none());
                (StatusCode::OK, Json(json!({"id": "run-1"})))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("project-a".into(), "secret-a".into())]),
    )
    .unwrap();
    let result = client
        .submit(
            "project-a",
            "Build it",
            "/repo",
            "request-1",
            "thread-1",
            "brief-1",
        )
        .await
        .unwrap();
    assert_eq!(result["id"], "run-1");
    assert!(matches!(
        client
            .submit(
                "project-b",
                "Build it",
                "/repo",
                "request-2",
                "thread-1",
                "brief-1"
            )
            .await,
        Err(HordeError::MissingGrant)
    ));
    server.abort();
}

#[test]
fn bridge_rejects_plaintext_network_targets() {
    assert!(matches!(
        HordeClient::new("http://horde.internal:8090", HashMap::new()),
        Err(HordeError::InvalidUrl)
    ));
    assert!(HordeClient::new("http://horde.work.svc.cluster.local:8090", HashMap::new()).is_ok());
    assert!(HordeClient::new("http://horde.work.svc:8090", HashMap::new()).is_ok());
    assert!(matches!(
        HordeClient::new("http://horde.bad..svc.cluster.local:8090", HashMap::new()),
        Err(HordeError::InvalidUrl)
    ));
}

#[tokio::test]
async fn submission_retains_uncertain_outcome_from_the_http_contract() {
    let app = Router::new().route("/v1/projects/{project}/operations/{method}", post(|| async {
        (StatusCode::GATEWAY_TIMEOUT, Json(json!({"schema_version":1,"error":{"code":"outcome_unknown","message":"reconcile","retryable":false}})))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("project".into(), "token".into())]),
    )
    .unwrap();
    assert!(matches!(
        client
            .submit("project", "Build it", "/repo", "key", "thread", "brief")
            .await,
        Err(HordeError::OutcomeUnknown)
    ));
    server.abort();
}

#[test]
fn feedback_worker_selection_requires_one_idle_implement_agent_with_attempt() {
    let initial = json!({
        "task":{"id":"run-1","status":"succeeded"},
        "steps":[
            {"id":"plan-step","name":"plan","state":"succeeded","spec":"{\"kind\":\"agent\"}"},
            {"id":"implement-step","name":"implement","state":"succeeded","spec":"{\"kind\":\"agent\"}"},
            {"id":"review-step","name":"review","state":"succeeded","spec":"{\"kind\":\"agent\"}"}
        ],
        "workers":[
            {"id":"planner-worker","step":"plan-step","status":"idle"},
            {"id":"implement-worker","step":"implement-step","status":"idle"},
            {"id":"review-worker","step":"review-step","status":"idle"}
        ],
        "attempts":[{"worker":"implement-worker","step":"implement-step","state":"failed"}]
    });
    assert_eq!(
        adam_runs::horde::select_feedback_worker(&initial, "run-1"),
        Some("implement-worker".into())
    );
    let mut followup = initial.clone();
    followup["steps"][1]["name"] = json!("implement.followup-a1b2c3d4");
    assert_eq!(
        adam_runs::horde::select_feedback_worker(&followup, "run-1"),
        Some("implement-worker".into())
    );
    let mut ambiguous = initial.clone();
    ambiguous["workers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"second-implementer","step":"implement-step","status":"idle"}));
    ambiguous["attempts"]
        .as_array_mut()
        .unwrap()
        .push(json!({"worker":"second-implementer","step":"implement-step","state":"succeeded"}));
    assert_eq!(
        adam_runs::horde::select_feedback_worker(&ambiguous, "run-1"),
        None
    );
    let mut inactive = initial.clone();
    inactive["workers"][1]["status"] = json!("failed");
    assert_eq!(
        adam_runs::horde::select_feedback_worker(&inactive, "run-1"),
        None
    );
    let mut no_attempt = initial.clone();
    no_attempt["attempts"] = json!([]);
    assert_eq!(
        adam_runs::horde::select_feedback_worker(&no_attempt, "run-1"),
        None
    );
    let mut wrong_task = initial.clone();
    wrong_task["task"]["id"] = json!("other-run");
    assert_eq!(
        adam_runs::horde::select_feedback_worker(&wrong_task, "run-1"),
        None
    );
}

#[tokio::test]
async fn feedback_steers_only_bound_implement_worker_after_lost_response() {
    use adam_runs::{CreateRun, FeedbackInput, RunScope, RunStore};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    let inspected = Arc::new(AtomicUsize::new(0));
    let steered = Arc::new(Mutex::new(Vec::<Value>::new()));
    let app = Router::new().route("/v1/projects/{project}/operations/{method}", post({
        let inspected = inspected.clone();
        let steered = steered.clone();
        move |Path((project, method)): Path<(String, String)>, headers: HeaderMap, Json(body): Json<Value>| {
            let inspected = inspected.clone();
            let steered = steered.clone();
            async move {
                assert_eq!(project, "project-a");
                assert_eq!(headers.get("authorization").unwrap(), "Bearer secret-a");
                assert_eq!(body["task"], "run-1");
                match method.as_str() {
                    "inspect" => {
                        inspected.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::OK, Json(json!({
                            "task":{"id":"run-1","status":"succeeded"},
                            "steps":[{"id":"implement-step","name":"implement","state":"succeeded","spec":"{\"kind\":\"agent\"}"}],
                            "workers":[{"id":"implement-worker","step":"implement-step","status":"idle"}],
                            "attempts":[{"worker":"implement-worker","step":"implement-step","state":"failed"}]
                        })))
                    }
                    "steer" => {
                        assert_eq!(body["worker"], "implement-worker");
                        assert!(body.get("destination").is_none());
                        let mut calls = steered.lock().unwrap();
                        calls.push(body);
                        if calls.len() == 1 {
                            (StatusCode::BAD_GATEWAY, Json(json!({"error":{"code":"response_lost"}})))
                        } else {
                            (StatusCode::OK, Json(json!({"duplicate":true})))
                        }
                    }
                    _ => panic!("unexpected operation"),
                }
            }
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let scope = RunScope {
        tenant_id: "tenant-a".into(),
        project_id: "project-a".into(),
        run_id: "run-1".into(),
    };
    store
        .create(&CreateRun {
            tenant_id: scope.tenant_id.clone(),
            project_id: scope.project_id.clone(),
            run_id: scope.run_id.clone(),
            thread_id: "thread-1".into(),
            brief_id: "brief-1".into(),
            branch_ref: "refs/heads/horde/run-1".into(),
            commit_sha: "a".repeat(40),
            idempotency_key: "create-1".into(),
        })
        .await
        .unwrap();
    let run = store
        .add_feedback(
            &scope,
            "human-a",
            &FeedbackInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                feedback_id: "feedback-1".into(),
                idempotency_key: "feedback-key-1".into(),
                commit_sha: "a".repeat(40),
                body: "Revise".into(),
                path: None,
                line: None,
            },
        )
        .await
        .unwrap();
    let client = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("project-a".into(), "secret-a".into())]),
    )
    .unwrap();
    let feedback = run.feedback.first().unwrap();
    assert!(client.steer_feedback(&store, &run, feedback).await.is_err());
    assert_eq!(
        store
            .feedback_target(&scope, "feedback-1")
            .await
            .unwrap()
            .as_deref(),
        Some("implement-worker")
    );
    assert!(client.steer_feedback(&store, &run, feedback).await.is_ok());
    assert_eq!(inspected.load(Ordering::SeqCst), 1);
    let calls = steered.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["id"], calls[1]["id"]);
    assert_eq!(calls[0]["worker"], calls[1]["worker"]);
    server.abort();
}
