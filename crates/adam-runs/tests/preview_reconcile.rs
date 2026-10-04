use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use adam_runs::reconcile::{PreviewReconciler, ReleasesClient};
use adam_runs::{CreateRun, FeedbackInput, HordeClient, RunScope, RunStore};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const DIGEST: &str = "us-docker.pkg.dev/tenant-a/agents/preview@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

#[derive(Clone)]
struct MockState {
    available: Arc<AtomicBool>,
    wrong_commit: Arc<AtomicBool>,
    preview_calls: Arc<AtomicUsize>,
    summary: Value,
}

fn summary() -> Value {
    let payload = json!({
        "tenant_id":"tenant-a", "project_id":"project-a", "thread_id":"thread-a",
        "brief_id":"brief-a", "run_id":"run-a", "branch_ref":"refs/heads/horde/run-a",
        "commit_sha":B, "validation_id":"validation-b", "passed_checks":[["cargo","test"]]
    });
    json!({"run": {
        "tenant_id":"tenant-a", "project_id":"project-a", "thread_id":"thread-a",
        "brief_id":"brief-a", "run_id":"run-a", "branch_ref":"refs/heads/horde/run-a",
        "commit_sha":B, "head_commit_sha":B, "head_sha":B,
        "checkpoint": {
            "current":true, "commit_sha":B, "validation_id":"validation-b",
            "attestation": {
                "algorithm":"hmac-sha256", "payload_b64":STANDARD.encode(serde_json::to_vec(&payload).unwrap()),
                "signature_hex":"a".repeat(64)
            }
        }
    }})
}

fn native_summary() -> Value {
    let mut summary = summary();
    let attestation = &mut summary["run"]["checkpoint"]["attestation"];
    let mut payload: Value = serde_json::from_slice(
        &STANDARD
            .decode(attestation["payload_b64"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    payload["artifact_protocol_version"] = json!(1);
    payload["tree_sha"] = json!(A);
    payload["build_id"] = json!("build-a");
    payload["artifact_digest"] = json!(format!("sha256:{}", "d".repeat(64)));
    payload["artifact"] = json!({"kind":"native-archive", "digest":payload["artifact_digest"], "bytes":10240,
        "platform":{"os":"darwin","architecture":"arm64"}, "entrypoint":["bin/app"], "build_id":"build-a",
        "source":{"commit":B,"tree":A,"recipe_digest":"e".repeat(64)}});
    attestation["domain"] = json!("horde-native-checkpoint-v1");
    attestation["payload_b64"] = json!(STANDARD.encode(serde_json::to_vec(&payload).unwrap()));
    summary
}

async fn mock_server(state: MockState) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route(
            "/v1/projects/{project}/operations/{method}",
            post(horde_summary),
        )
        .route("/v1/capabilities", get(|| async { Json(json!({"native_artifact_protocol_version":1,"native_checkpoint_domain":"horde-native-checkpoint-v1"})) }))
        .route("/v1/previews", post(release_preview))
        .route("/v1/releases/{key}", get(release_status))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}"), handle)
}

async fn horde_summary(
    Path((project, method)): Path<(String, String)>,
    headers: HeaderMap,
    State(state): State<MockState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    if project != "project-a"
        || method != "summary"
        || body["task"] != "run-a"
        || headers
            .get("authorization")
            .is_none_or(|header| header != "Bearer horde-secret")
    {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(Json(state.summary))
}

async fn release_preview(
    headers: HeaderMap,
    State(state): State<MockState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    if headers
        .get("authorization")
        .is_none_or(|header| header != "Bearer release-secret-token-0123456789abcdef")
        || body["checkpoint_payload_b64"].as_str().is_none()
        || body["checkpoint_signature_hex"] != "a".repeat(64)
        || !body["idempotency_key"].is_null()
    {
        return Err(StatusCode::FORBIDDEN);
    }
    state.preview_calls.fetch_add(1, Ordering::SeqCst);
    if !state.available.load(Ordering::SeqCst) {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let payload = STANDARD
        .decode(body["checkpoint_payload_b64"].as_str().unwrap())
        .unwrap();
    let checkpoint: Value = serde_json::from_slice(&payload).unwrap();
    let mut hasher = sha2::Sha256::new();
    use sha2::Digest;
    for field in ["tenant_id", "project_id", "run_id", "commit_sha"] {
        hasher.update(checkpoint[field].as_str().unwrap().as_bytes());
        hasher.update([0]);
    }
    hasher.update(checkpoint["validation_id"].as_str().unwrap().as_bytes());
    let preview_id = hex::encode(hasher.finalize());
    Ok(Json(json!({
        "state":"ready", "preview_id":preview_id, "tenant_id":"tenant-a",
        "project_id":"project-a", "thread_id":"thread-a", "brief_id":"brief-a",
        "run_id":"run-a", "branch_ref":"refs/heads/horde/run-a",
        "commit_sha":if state.wrong_commit.load(Ordering::SeqCst) { A } else { B },
        "validation_id":"validation-b", "artifact_digest":checkpoint["artifact_digest"].as_str().unwrap_or(DIGEST), "build_id":checkpoint["build_id"],
        "url":"https://preview-run-a.example.invalid"
    })))
}

async fn release_status(
    Path(key): Path<String>,
    Query(scope): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    if headers
        .get("authorization")
        .is_none_or(|header| header != "Bearer release-secret-token-0123456789abcdef")
    {
        return Err(StatusCode::FORBIDDEN);
    }
    if scope.get("tenant_id").map(String::as_str) != Some("tenant-a")
        || scope.get("project_id").map(String::as_str) != Some("project-a")
    {
        return Err(StatusCode::FORBIDDEN);
    }
    if key != "prior-key" {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(Json(
        json!({"idempotency_key":"prior-key","state":"succeeded"}),
    ))
}

#[tokio::test]
async fn direct_push_advances_head_and_stales_feedback_without_a_checkpoint() {
    let (_dir, store, scope) = fixture().await;
    store
        .add_feedback(
            &scope,
            "alice",
            &FeedbackInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                feedback_id: "feedback-a".into(),
                idempotency_key: "feedback-a-key".into(),
                commit_sha: A.into(),
                body: "Please adjust this".into(),
                path: None,
                line: None,
            },
        )
        .await
        .unwrap();
    let mut unvalidated = summary();
    unvalidated["run"]["checkpoint"]["current"] = json!(false);
    unvalidated["run"]["checkpoint"]["commit_sha"] = json!(A);
    let state = MockState {
        available: Arc::new(AtomicBool::new(true)),
        wrong_commit: Arc::new(AtomicBool::new(false)),
        preview_calls: Arc::new(AtomicUsize::new(0)),
        summary: unvalidated,
    };
    let (reconciler, server) = reconciler(state.clone(), store.clone()).await;

    reconciler.reconcile_once().await.unwrap();
    let run = store.get(&scope).await.unwrap();
    assert_eq!(run.commit_sha, B);
    assert!(run.feedback[0].stale);
    assert!(run.validated_sha.is_none());
    assert!(run.preview.is_none());
    assert_eq!(state.preview_calls.load(Ordering::SeqCst), 0);
    server.abort();
}

#[tokio::test]
async fn mismatched_summary_identity_cannot_advance_head() {
    let (_dir, store, scope) = fixture().await;
    let mut wrong_project = summary();
    wrong_project["run"]["project_id"] = json!("other-project");
    let state = MockState {
        available: Arc::new(AtomicBool::new(true)),
        wrong_commit: Arc::new(AtomicBool::new(false)),
        preview_calls: Arc::new(AtomicUsize::new(0)),
        summary: wrong_project,
    };
    let (reconciler, server) = reconciler(state.clone(), store.clone()).await;
    reconciler.reconcile_once().await.unwrap();
    let run = store.get(&scope).await.unwrap();
    assert_eq!(run.commit_sha, A);
    assert!(run.preview.is_none());
    assert_eq!(state.preview_calls.load(Ordering::SeqCst), 0);
    server.abort();
}

async fn fixture() -> (tempfile::TempDir, Arc<RunStore>, RunScope) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        RunStore::open(dir.path().join("runs.sqlite"))
            .await
            .unwrap(),
    );
    let scope = RunScope {
        tenant_id: "tenant-a".into(),
        project_id: "project-a".into(),
        run_id: "run-a".into(),
    };
    store
        .create(&CreateRun {
            tenant_id: scope.tenant_id.clone(),
            project_id: scope.project_id.clone(),
            run_id: scope.run_id.clone(),
            thread_id: "thread-a".into(),
            brief_id: "brief-a".into(),
            branch_ref: "refs/heads/horde/run-a".into(),
            commit_sha: A.into(),
            idempotency_key: "create-run-a".into(),
        })
        .await
        .unwrap();
    (dir, store, scope)
}

async fn reconciler(
    state: MockState,
    store: Arc<RunStore>,
) -> (PreviewReconciler, tokio::task::JoinHandle<()>) {
    let (base, server) = mock_server(state).await;
    let horde = Arc::new(
        HordeClient::new(
            &base,
            HashMap::from([("project-a".into(), "horde-secret".into())]),
        )
        .unwrap(),
    );
    let releases = Arc::new(
        ReleasesClient::new(base, "release-secret-token-0123456789abcdef".into()).unwrap(),
    );
    (PreviewReconciler::new(store, horde, releases), server)
}

#[tokio::test]
async fn verified_checkpoint_becomes_ready_preview_once() {
    for native in [false, true] {
        let (_dir, store, scope) = fixture().await;
        let state = MockState {
            available: Arc::new(AtomicBool::new(true)),
            wrong_commit: Arc::new(AtomicBool::new(false)),
            preview_calls: Arc::new(AtomicUsize::new(0)),
            summary: if native { native_summary() } else { summary() },
        };
        let (reconciler, server) = reconciler(state.clone(), store.clone()).await;

        reconciler.reconcile_once().await.unwrap();
        let run = store.get(&scope).await.unwrap();
        assert_eq!(run.commit_sha, B);
        assert_eq!(run.validated_sha.as_deref(), Some(B));
        assert_eq!(run.validation_id.as_deref(), Some("validation-b"));
        let preview = run.preview.unwrap();
        assert_eq!(preview.commit_sha, B);
        assert_eq!(
            preview.artifact_digest,
            if native {
                format!("sha256:{}", "d".repeat(64))
            } else {
                DIGEST.into()
            }
        );
        assert_eq!(preview.url, "https://preview-run-a.example.invalid");
        assert!(!preview.stale);
        reconciler.reconcile_once().await.unwrap();
        assert_eq!(state.preview_calls.load(Ordering::SeqCst), 1);
        server.abort();
    }
}

#[tokio::test]
async fn preview_outage_is_recorded_and_retried_without_losing_checkpoint() {
    let (_dir, store, scope) = fixture().await;
    let state = MockState {
        available: Arc::new(AtomicBool::new(false)),
        wrong_commit: Arc::new(AtomicBool::new(false)),
        preview_calls: Arc::new(AtomicUsize::new(0)),
        summary: summary(),
    };
    let (reconciler, server) = reconciler(state.clone(), store.clone()).await;

    reconciler.reconcile_once().await.unwrap();
    let failed = store.get(&scope).await.unwrap();
    assert_eq!(failed.commit_sha, B);
    assert_eq!(failed.preview_failed_sha.as_deref(), Some(B));
    assert!(failed.preview.is_none());
    state.available.store(true, Ordering::SeqCst);
    reconciler.reconcile_once().await.unwrap();
    let ready = store.get(&scope).await.unwrap();
    assert!(ready.preview.is_some());
    assert!(ready.preview_error.is_none());
    assert_eq!(state.preview_calls.load(Ordering::SeqCst), 2);
    server.abort();
}

#[tokio::test]
async fn mismatched_release_identity_never_becomes_ready() {
    let (_dir, store, scope) = fixture().await;
    let state = MockState {
        available: Arc::new(AtomicBool::new(true)),
        wrong_commit: Arc::new(AtomicBool::new(true)),
        preview_calls: Arc::new(AtomicUsize::new(0)),
        summary: summary(),
    };
    let (reconciler, server) = reconciler(state, store.clone()).await;
    reconciler.reconcile_once().await.unwrap();
    let run = store.get(&scope).await.unwrap();
    assert!(run.preview.is_none());
    assert_eq!(run.preview_failed_sha.as_deref(), Some(B));
    server.abort();
}

#[tokio::test]
async fn release_status_distinguishes_prior_write_from_missing_key() {
    let state = MockState {
        available: Arc::new(AtomicBool::new(true)),
        wrong_commit: Arc::new(AtomicBool::new(false)),
        preview_calls: Arc::new(AtomicUsize::new(0)),
        summary: summary(),
    };
    let (base, server) = mock_server(state).await;
    let client = ReleasesClient::new(base, "release-secret-token-0123456789abcdef".into()).unwrap();
    assert_eq!(
        client
            .get_release("tenant-a", "project-a", "prior-key")
            .await
            .unwrap()
            .unwrap()["state"],
        "succeeded"
    );
    assert!(
        client
            .get_release("tenant-a", "project-a", "unknown-key")
            .await
            .unwrap()
            .is_none()
    );
    server.abort();
}

#[test]
fn releases_client_accepts_only_explicit_cluster_local_plaintext() {
    let token = "release-secret-token-0123456789abcdef".to_string();
    assert!(
        ReleasesClient::new(
            "http://releases.system.svc.cluster.local:8082".into(),
            token.clone()
        )
        .is_ok()
    );
    assert!(ReleasesClient::new("http://releases.system.svc:8082".into(), token.clone()).is_ok());
    assert!(ReleasesClient::new("http://releases.example.com:8082".into(), token.clone()).is_err());
    assert!(
        ReleasesClient::new(
            "http://releases.svc.cluster.local:8082".into(),
            token.clone()
        )
        .is_err()
    );
    assert!(
        ReleasesClient::new(
            "http://releases.system.svc.cluster.local:8082/path".into(),
            token
        )
        .is_err()
    );
}
