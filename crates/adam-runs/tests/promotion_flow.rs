use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use adam_runs::auth::{Action, AuthError, Authorizer, Principal};
use adam_runs::reconcile::{PreviewReconciler, ReleasesClient};
use adam_runs::{CreateRun, HordeClient, RunApi, RunScope, RunStore, router};
use async_trait::async_trait;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, Request, StatusCode},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

const SHA: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const MAIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const IMAGE: &str = "us-docker.pkg.dev/team/app@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

struct Invited;

#[async_trait]
impl Authorizer for Invited {
    async fn authorize(
        &self,
        headers: &HeaderMap,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<Principal, AuthError> {
        if tenant != "team" || project != "app" {
            return Err(AuthError::Forbidden);
        }
        let actor = headers
            .get("x-test-actor")
            .and_then(|h| h.to_str().ok())
            .ok_or(AuthError::Unauthenticated)?;
        if !matches!(
            (actor, action),
            ("alice", Action::Accept) | ("alice", Action::Read) | ("releaser", Action::Release)
        ) {
            return Err(AuthError::Forbidden);
        }
        Ok(Principal {
            actor_id: actor.into(),
        })
    }
}

#[derive(Clone)]
struct Mock {
    released: Arc<AtomicBool>,
    mode: Arc<AtomicUsize>,
    promotions: Arc<AtomicUsize>,
    preview_id: String,
    checkpoint_b64: String,
}

fn checkpoint() -> (String, String) {
    let body = json!({"tenant_id":"team","project_id":"app","thread_id":"thread-1",
        "brief_id":"brief-1","run_id":"run-1","branch_ref":"refs/heads/horde/run-1",
        "commit_sha":SHA,"validation_id":"validation-1","passed_checks":[["cargo","test"]]});
    let mut hasher = Sha256::new();
    for part in ["team", "app", "run-1", SHA] {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    hasher.update(b"validation-1");
    (
        STANDARD.encode(serde_json::to_vec(&body).unwrap()),
        hex::encode(hasher.finalize()),
    )
}

async fn mock_horde(
    Path((_project, method)): Path<(String, String)>,
    State(state): State<Mock>,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(body["task"], "run-1");
    match method.as_str() {
        "summary" => Json(
            json!({"run":{"tenant_id":"team","project_id":"app","thread_id":"thread-1",
            "brief_id":"brief-1","run_id":"run-1","branch_ref":"refs/heads/horde/run-1",
            "head_commit_sha":SHA,"commit_sha":SHA,
            "checkpoint":{"current":true,"commit_sha":SHA,"validation_id":"validation-1",
                "attestation":{"algorithm":"hmac-sha256","payload_b64":state.checkpoint_b64,"signature_hex":"a".repeat(64)}}}}),
        ),
        "run_main_head" => Json(
            json!({"run_id":"run-1","project_id":"app","branch_ref":"refs/heads/main","commit_sha":MAIN,"expected_main_head":MAIN}),
        ),
        _ => panic!("unexpected Horde method"),
    }
}

async fn preview(State(state): State<Mock>, Json(body): Json<Value>) -> Json<Value> {
    assert_eq!(body["checkpoint_payload_b64"], state.checkpoint_b64);
    Json(
        json!({"schema_version":1,"preview_id":state.preview_id,"tenant_id":"team","project_id":"app",
        "thread_id":"thread-1","brief_id":"brief-1","run_id":"run-1","branch_ref":"refs/heads/horde/run-1",
        "commit_sha":SHA,"validation_id":"validation-1","artifact_digest":IMAGE,"build_id":"build-1",
        "url":"https://run-1.preview.example.invalid","state":"ready","reason":null,"updated_at":"2026-09-24T00:00:00Z"}),
    )
}

fn release_record(state: &Mock, key: &str) -> Value {
    json!({"schema_version":1,"idempotency_key":key,"tenant_id":"team","project_id":"app",
        "thread_id":"thread-1","brief_id":"brief-1","run_id":"run-1","branch_ref":"refs/heads/horde/run-1",
        "validation_id":"validation-1","preview_id":state.preview_id,"actor_id":"alice",
        "state":"succeeded","commit_sha":SHA,"artifact_digest":IMAGE,"validated_tree_sha":"dddddddddddddddddddddddddddddddddddddddd","expected_main_head":MAIN,"merge_commit_sha":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee","reason":null,"updated_at":"2026-09-24T00:00:00Z"})
}

async fn release_status(
    Path(key): Path<String>,
    State(state): State<Mock>,
    query: axum::extract::Query<HashMap<String, String>>,
) -> Result<Json<Value>, StatusCode> {
    assert_eq!(query.get("tenant_id").map(String::as_str), Some("team"));
    assert_eq!(query.get("project_id").map(String::as_str), Some("app"));
    if state.released.load(Ordering::SeqCst) {
        Ok(Json(release_record(&state, &key)))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn promote_release(
    State(state): State<Mock>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    state.promotions.fetch_add(1, Ordering::SeqCst);
    if state.mode.load(Ordering::SeqCst) == 2 {
        state.mode.store(1, Ordering::SeqCst);
        return (StatusCode::CONFLICT, Json(json!({"error":"policy hold"})));
    }
    assert_eq!(body["expected_main_head"], MAIN);
    assert_eq!(body["artifact_digest"], IMAGE);
    assert_eq!(body["preview_id"], state.preview_id);
    let bytes = STANDARD
        .decode(body["acceptance_payload_b64"].as_str().unwrap())
        .unwrap();
    let accepted: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(accepted["decision"], "accept");
    assert_eq!(accepted["artifact_digest"], IMAGE);
    assert_eq!(accepted["actor_id"], "alice");
    state.released.store(true, Ordering::SeqCst);
    if state.mode.load(Ordering::SeqCst) == 1 {
        // Promotion committed, but the caller did not receive a valid result.
        return (StatusCode::SERVICE_UNAVAILABLE, Json(Value::Null));
    }
    (
        StatusCode::OK,
        Json(release_record(
            &state,
            body["idempotency_key"].as_str().unwrap(),
        )),
    )
}

async fn post_json(app: &Router, path: &str, actor: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("x-test-actor", actor)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn exercise_promotion(mode: usize) {
    let (checkpoint_b64, preview_id) = checkpoint();
    let state = Mock {
        released: Arc::new(AtomicBool::new(false)),
        mode: Arc::new(AtomicUsize::new(mode)),
        promotions: Arc::new(AtomicUsize::new(0)),
        preview_id: preview_id.clone(),
        checkpoint_b64,
    };
    let app = Router::new()
        .route(
            "/v1/projects/{project}/operations/{method}",
            post(mock_horde),
        )
        .route("/v1/previews", post(preview))
        .route("/v1/releases/{key}", get(release_status))
        .route("/v1/releases", post(promote_release))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let scope = RunScope {
        tenant_id: "team".into(),
        project_id: "app".into(),
        run_id: "run-1".into(),
    };
    store
        .create(&CreateRun {
            tenant_id: "team".into(),
            project_id: "app".into(),
            run_id: "run-1".into(),
            thread_id: "thread-1".into(),
            brief_id: "brief-1".into(),
            branch_ref: "refs/heads/horde/run-1".into(),
            commit_sha: MAIN.into(),
            idempotency_key: "create-1".into(),
        })
        .await
        .unwrap();
    let horde = Arc::new(
        HordeClient::new(
            &base,
            HashMap::from([("app".into(), "horde-secret".into())]),
        )
        .unwrap(),
    );
    let releases = Arc::new(
        ReleasesClient::new(base, "release-secret-token-0123456789abcdef".into()).unwrap(),
    );
    PreviewReconciler::new(Arc::new(store.clone()), horde.clone(), releases.clone())
        .reconcile_once()
        .await
        .unwrap();
    let run = store.get(&scope).await.unwrap();
    assert_eq!(run.preview.as_ref().unwrap().artifact_digest, IMAGE);
    let api = router(
        RunApi::new(store.clone(), Arc::new(Invited))
            .with_horde(horde)
            .with_releases(releases)
            .with_acceptance_key(vec![7u8; 32]),
    );
    let accept = json!({"tenant_id":"team","project_id":"app","idempotency_key":"accept-1",
        "commit_sha":SHA,"validation_id":"validation-1","preview_id":preview_id,"artifact_digest":IMAGE});
    let (status, proof) = post_json(&api, "/adam/v1/runs/run-1/accept", "alice", accept).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(proof["algorithm"], "hmac-sha256");
    let request = json!({"tenant_id":"team","project_id":"app","acceptance_idempotency_key":"accept-1",
        "idempotency_key":"promote-1","expected_main_head":MAIN});
    if mode == 2 {
        for _ in 0..2 {
            let (status, error) = post_json(
                &api,
                "/adam/v1/runs/run-1/promote",
                "releaser",
                request.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_GATEWAY);
            assert_eq!(error["schema_version"], 1);
            assert_eq!(error["error"]["code"], "upstream_failure");
            assert_eq!(error["error"]["retryable"], false);
            assert_ne!(store.get(&scope).await.unwrap().state, "released");
        }
        assert!(state.released.load(Ordering::SeqCst));
    }
    let (status, response) = post_json(
        &api,
        "/adam/v1/runs/run-1/promote",
        "releaser",
        request.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["state"], "succeeded");
    let released = store.get(&scope).await.unwrap();
    assert_eq!(released.state, "released");
    let association = released.release_association.unwrap();
    assert_eq!(association["built_commit_sha"], SHA);
    assert_eq!(association["artifact_digest"], IMAGE);
    assert_eq!(association["expected_main_head"], MAIN);
    assert_eq!(
        association["merge_commit_sha"],
        "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
    );
    assert_eq!(
        association["validated_tree_sha"],
        "dddddddddddddddddddddddddddddddddddddddd"
    );
    let (retry_status, retry) =
        post_json(&api, "/adam/v1/runs/run-1/promote", "releaser", request).await;
    assert_eq!(retry_status, StatusCode::OK, "{retry}");
    assert_eq!(retry, response);
    assert_eq!(
        state.promotions.load(Ordering::SeqCst),
        if mode == 2 { 2 } else { 1 }
    );
    server.abort();
}

#[tokio::test]
async fn checkpoint_preview_acceptance_and_promotion_close_exact_reviewed_image() {
    exercise_promotion(0).await;
}

#[tokio::test]
async fn held_and_lost_promotion_responses_require_same_key_reconciliation() {
    exercise_promotion(2).await;
}
