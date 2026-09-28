use adam_runs::{
    AcceptanceInput, CreateRun, FeedbackInput, HeadUpdate, PreviewFailure, PreviewInput,
    ReleaseClosure, RunError, RunScope, RunStore, ValidationInput, sign_acceptance_payload,
};
use base64::Engine as _;

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "cccccccccccccccccccccccccccccccccccccccc";
const DIGEST: &str = "us-docker.pkg.dev/tenant/app@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

#[tokio::test]
async fn event_cursor_is_stable_and_scoped_to_one_run() {
    let (_dir, store, scope) = fixture().await;
    let first = store.events(&scope, 0, 1).await.unwrap();
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.events[0].event_type, "run.created");
    assert_eq!(first.events[0].idempotency_key, "create-1");
    assert!(first.has_more);
    let second = store.events(&scope, first.next_cursor, 100).await.unwrap();
    assert_eq!(second.events[0].event_type, "run.checkpoint_validated");
    assert!(!second.has_more);
    assert_ne!(first.events[0].event_id, second.events[0].event_id);
    assert_eq!(
        store.events(&scope, first.next_cursor, 100).await.unwrap(),
        second
    );
    assert!(
        store
            .events(
                &RunScope {
                    tenant_id: "other".into(),
                    ..scope
                },
                0,
                100
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn action_intent_is_durable_and_rejects_changed_replay() {
    let (dir, store, _scope) = fixture().await;
    assert_eq!(
        store
            .begin_action_intent("tenant-a", "project-a", "intent-1", &"a".repeat(64))
            .await
            .unwrap()
            .run_id,
        None
    );
    store
        .complete_action_intent(
            "tenant-a",
            "project-a",
            "intent-1",
            &"a".repeat(64),
            "run-a",
        )
        .await
        .unwrap();
    let reopened = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    assert_eq!(
        reopened
            .begin_action_intent("tenant-a", "project-a", "intent-1", &"a".repeat(64))
            .await
            .unwrap()
            .run_id
            .as_deref(),
        Some("run-a")
    );
    assert!(matches!(
        reopened
            .begin_action_intent("tenant-a", "project-a", "intent-1", &"b".repeat(64))
            .await,
        Err(RunError::Conflict)
    ));
}

#[tokio::test]
async fn feedback_worker_route_is_durable_scoped_and_immutable() {
    let (dir, store, scope) = fixture().await;
    store
        .add_feedback(
            &scope,
            "human-a",
            &FeedbackInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                feedback_id: "feedback-a".into(),
                idempotency_key: "feedback-key-a".into(),
                commit_sha: A.into(),
                body: "Revise this".into(),
                path: None,
                line: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store.feedback_target(&scope, "feedback-a").await.unwrap(),
        None
    );
    assert_eq!(
        store
            .bind_feedback_target(&scope, "feedback-a", "implement-worker")
            .await
            .unwrap(),
        "implement-worker"
    );
    assert_eq!(
        store
            .bind_feedback_target(&scope, "feedback-a", "different-worker")
            .await
            .unwrap(),
        "implement-worker"
    );
    drop(store);
    let reopened = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    assert_eq!(
        reopened
            .feedback_target(&scope, "feedback-a")
            .await
            .unwrap()
            .as_deref(),
        Some("implement-worker")
    );
    let other = RunScope {
        project_id: "other-project".into(),
        ..scope.clone()
    };
    assert_eq!(
        reopened
            .feedback_target(&other, "feedback-a")
            .await
            .unwrap(),
        None
    );
    assert!(matches!(
        reopened
            .bind_feedback_target(&scope, "missing-feedback", "implement-worker")
            .await,
        Err(RunError::NotFound)
    ));
}

async fn fixture() -> (tempfile::TempDir, RunStore, RunScope) {
    let dir = tempfile::tempdir().unwrap();
    let store = RunStore::open(dir.path().join("runs.db")).await.unwrap();
    let scope = RunScope {
        tenant_id: "tenant-a".into(),
        project_id: "project-a".into(),
        run_id: "run-a".into(),
    };
    let initial = CreateRun {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        run_id: scope.run_id.clone(),
        thread_id: "thread-a".into(),
        brief_id: "brief-a".into(),
        branch_ref: "refs/heads/horde/run-a".into(),
        commit_sha: A.into(),
        idempotency_key: "create-1".into(),
    };
    store.create(&initial).await.unwrap();
    store
        .set_validation(
            &scope,
            &ValidationInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "validation-1".into(),
                commit_sha: A.into(),
                validation_id: "validation-a".into(),
            },
        )
        .await
        .unwrap();
    (dir, store, scope)
}

#[tokio::test]
async fn feedback_and_preview_remain_anchored_to_checkpoint_across_head_changes() {
    let (_dir, store, scope) = fixture().await;
    let feedback = FeedbackInput {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        feedback_id: "feedback-1".into(),
        idempotency_key: "feedback-key-1".into(),
        commit_sha: A.into(),
        body: "Please adjust the command output".into(),
        path: Some("src/main.rs".into()),
        line: Some(42),
    };
    store
        .add_feedback(&scope, "alice", &feedback)
        .await
        .unwrap();
    store
        .set_preview(
            &scope,
            &PreviewInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "preview-1".into(),
                commit_sha: A.into(),
                preview_id: "preview-a".into(),
                artifact_digest: DIGEST.into(),
                url: "https://run-a.preview.example".into(),
            },
        )
        .await
        .unwrap();
    let run = store
        .advance_head(
            &scope,
            &HeadUpdate {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                expected_sha: A.into(),
                commit_sha: B.into(),
                idempotency_key: "head-1".into(),
            },
        )
        .await
        .unwrap();
    assert!(run.feedback[0].stale);
    assert_eq!(run.feedback[0].commit_sha, A);
    assert!(run.preview.as_ref().unwrap().stale);
    assert_eq!(run.preview.as_ref().unwrap().artifact_digest, DIGEST);
    let run = store
        .fail_preview(
            &scope,
            &PreviewFailure {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "preview-fail-2".into(),
                commit_sha: B.into(),
                error: "build failed".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        run.preview.as_ref().unwrap().url,
        "https://run-a.preview.example"
    );
    assert_eq!(run.preview_failed_sha.as_deref(), Some(B));
    assert_eq!(run.preview_error.as_deref(), Some("build failed"));
    store
        .set_validation(
            &scope,
            &ValidationInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "validation-2".into(),
                commit_sha: B.into(),
                validation_id: "validation-b".into(),
            },
        )
        .await
        .unwrap();
    let run = store
        .set_preview(
            &scope,
            &PreviewInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "preview-2".into(),
                commit_sha: B.into(),
                preview_id: "preview-b".into(),
                artifact_digest: DIGEST.into(),
                url: "https://run-a.preview.example".into(),
            },
        )
        .await
        .unwrap();
    assert!(!run.preview.unwrap().stale);
    assert!(run.preview_error.is_none());
}

#[tokio::test]
async fn idempotency_and_expected_head_prevent_duplicate_or_stale_updates() {
    let (_dir, store, scope) = fixture().await;
    let head = HeadUpdate {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        expected_sha: A.into(),
        commit_sha: B.into(),
        idempotency_key: "head-1".into(),
    };
    store.advance_head(&scope, &head).await.unwrap();
    assert_eq!(
        store.advance_head(&scope, &head).await.unwrap().commit_sha,
        B
    );
    let stale = HeadUpdate {
        idempotency_key: "head-2".into(),
        commit_sha: C.into(),
        ..head.clone()
    };
    assert!(matches!(
        store.advance_head(&scope, &stale).await,
        Err(RunError::Conflict)
    ));
    let reused = HeadUpdate {
        commit_sha: C.into(),
        ..head
    };
    assert!(matches!(
        store.advance_head(&scope, &reused).await,
        Err(RunError::Conflict)
    ));
}

#[tokio::test]
async fn feedback_requires_known_checkpoint_and_cannot_be_rewritten() {
    let (_dir, store, scope) = fixture().await;
    let input = FeedbackInput {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        feedback_id: "feedback-1".into(),
        idempotency_key: "feedback-key-1".into(),
        commit_sha: B.into(),
        body: "Unknown checkpoint".into(),
        path: None,
        line: None,
    };
    assert!(matches!(
        store.add_feedback(&scope, "alice", &input).await,
        Err(RunError::Conflict)
    ));
    let input = FeedbackInput {
        commit_sha: A.into(),
        ..input
    };
    store.add_feedback(&scope, "alice", &input).await.unwrap();
    assert_eq!(
        store
            .add_feedback(&scope, "alice", &input)
            .await
            .unwrap()
            .feedback
            .len(),
        1
    );
    let changed = FeedbackInput {
        body: "Changed".into(),
        ..input
    };
    assert!(matches!(
        store.add_feedback(&scope, "alice", &changed).await,
        Err(RunError::Conflict)
    ));
}

#[tokio::test]
async fn tenant_and_project_scope_is_part_of_every_lookup() {
    let (_dir, store, scope) = fixture().await;
    let other = RunScope {
        tenant_id: "tenant-b".into(),
        ..scope.clone()
    };
    assert!(matches!(store.get(&other).await, Err(RunError::NotFound)));
    let input = FeedbackInput {
        tenant_id: "tenant-b".into(),
        project_id: scope.project_id.clone(),
        feedback_id: "feedback-1".into(),
        idempotency_key: "feedback-key-1".into(),
        commit_sha: A.into(),
        body: "Cross tenant".into(),
        path: None,
        line: None,
    };
    assert!(matches!(
        store.add_feedback(&scope, "alice", &input).await,
        Err(RunError::Conflict)
    ));
}

#[tokio::test]
async fn release_closes_only_the_previewed_head_and_retries_idempotently() {
    let (_dir, store, scope) = fixture().await;
    let closure = ReleaseClosure {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        release_id: "release-1".into(),
        idempotency_key: "release-key-1".into(),
        commit_sha: A.into(),
        artifact_digest: DIGEST.into(),
    };
    assert!(matches!(
        store.close_released(&scope, &closure).await,
        Err(RunError::Conflict)
    ));
    store
        .set_preview(
            &scope,
            &PreviewInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "preview-1".into(),
                commit_sha: A.into(),
                preview_id: "preview-a".into(),
                artifact_digest: DIGEST.into(),
                url: "https://run-a.preview.example".into(),
            },
        )
        .await
        .unwrap();
    let closed = store.close_released(&scope, &closure).await.unwrap();
    assert_eq!(closed.state, "released");
    assert_eq!(closed.release_id.as_deref(), Some("release-1"));
    assert_eq!(
        store.close_released(&scope, &closure).await.unwrap().state,
        "released"
    );
    assert!(matches!(
        store
            .advance_head(
                &scope,
                &HeadUpdate {
                    tenant_id: scope.tenant_id.clone(),
                    project_id: scope.project_id.clone(),
                    expected_sha: A.into(),
                    commit_sha: B.into(),
                    idempotency_key: "head-after-release".into(),
                }
            )
            .await,
        Err(RunError::Conflict)
    ));
}

#[tokio::test]
async fn pending_feedback_is_durable_and_blocks_release_until_delivered() {
    let (_dir, store, scope) = fixture().await;
    let input = FeedbackInput {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        feedback_id: "feedback-1".into(),
        idempotency_key: "feedback-key-1".into(),
        commit_sha: A.into(),
        body: "Please fix this first".into(),
        path: None,
        line: None,
    };
    store.add_feedback(&scope, "alice", &input).await.unwrap();
    let pending = store.pending_feedback(100).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].1.delivery_state, "pending");
    store
        .set_preview(
            &scope,
            &PreviewInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "preview-1".into(),
                commit_sha: A.into(),
                preview_id: "preview-a".into(),
                artifact_digest: DIGEST.into(),
                url: "https://run-a.preview.example".into(),
            },
        )
        .await
        .unwrap();
    let closure = ReleaseClosure {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        release_id: "release-1".into(),
        idempotency_key: "release-key-1".into(),
        commit_sha: A.into(),
        artifact_digest: DIGEST.into(),
    };
    assert!(matches!(
        store.close_released(&scope, &closure).await,
        Err(RunError::Conflict)
    ));
    store
        .mark_feedback_delivered(&scope, "feedback-1")
        .await
        .unwrap();
    assert!(store.pending_feedback(100).await.unwrap().is_empty());
    assert_eq!(
        store.close_released(&scope, &closure).await.unwrap().state,
        "released"
    );
}

#[tokio::test]
async fn acceptance_signs_only_the_current_validated_preview_and_is_idempotent() {
    let (_dir, store, scope) = fixture().await;
    let input = AcceptanceInput {
        tenant_id: scope.tenant_id.clone(),
        project_id: scope.project_id.clone(),
        idempotency_key: "accept-1".into(),
        commit_sha: A.into(),
        validation_id: "validation-a".into(),
        preview_id: "preview-a".into(),
        artifact_digest: DIGEST.into(),
    };
    let key: Vec<u8> = (0..32).collect();
    assert!(matches!(
        store.accept(&scope, "alice", &input, &key).await,
        Err(RunError::Conflict)
    ));
    store
        .set_preview(
            &scope,
            &PreviewInput {
                tenant_id: scope.tenant_id.clone(),
                project_id: scope.project_id.clone(),
                idempotency_key: "preview-1".into(),
                commit_sha: A.into(),
                preview_id: "preview-a".into(),
                artifact_digest: DIGEST.into(),
                url: "https://run-a.preview.example".into(),
            },
        )
        .await
        .unwrap();
    let proof = store.accept(&scope, "alice", &input, &key).await.unwrap();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&proof.payload_b64)
        .unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(payload["decision"], "accept");
    assert_eq!(payload["actor_id"], "alice");
    assert_eq!(payload["thread_id"], "thread-a");
    assert_eq!(payload["brief_id"], "brief-a");
    assert_eq!(payload["branch_ref"], "refs/heads/horde/run-a");
    assert_eq!(payload["commit_sha"], A);
    assert_eq!(payload["validation_id"], "validation-a");
    assert_eq!(payload["preview_id"], "preview-a");
    assert_eq!(payload["artifact_digest"], DIGEST);
    assert_eq!(
        proof.signature_hex,
        sign_acceptance_payload(&key, &bytes).unwrap()
    );
    assert_eq!(
        proof,
        store.accept(&scope, "alice", &input, &key).await.unwrap()
    );
    let wrong = AcceptanceInput {
        idempotency_key: "accept-2".into(),
        preview_id: "wrong".into(),
        ..input
    };
    assert!(matches!(
        store.accept(&scope, "alice", &wrong, &key).await,
        Err(RunError::Conflict)
    ));
}

#[test]
fn acceptance_signature_has_a_shared_fixed_vector() {
    let key: Vec<u8> = (0..32).collect();
    let payload = br#"{"decision":"accept","run_id":"run-a"}"#;
    assert_eq!(
        sign_acceptance_payload(&key, payload).unwrap(),
        "3224d7b3265902dcb4065fd79550f9e0375e3fa821b229ce8234b0bc06081984"
    );
}
