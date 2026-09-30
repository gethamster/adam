use adam_web::delivery::{Checkpoint, PendingMutation, SessionSnapshot};
use serde_json::{Value, json};

fn snapshot() -> SessionSnapshot {
    SessionSnapshot::from_value(json!({"run":{"run_id":"r1","head_commit_sha":"abc","validated_sha":"abc","validation_id":"v1","state":"open","feedback":[],"preview":{"url":"/preview/r1","access_state":"ready","commit_sha":"abc","preview_id":"p1","artifact_digest":"sha256:123","stale":false}},"permissions":{"submit":true,"feedback":true,"accept":true,"release":true},"main_head":"main1","acceptance":null})).unwrap()
}
#[test]
fn review_is_bound_to_exact_current_checkpoint() {
    let mut s = snapshot();
    assert!(s.can_accept());
    assert!(!s.can_release());
    let c = s.checkpoint().unwrap();
    s.value["acceptance"] = json!({"idempotency_key":"accept1","commit_sha":c.commit_sha,"validation_id":c.validation_id,"preview_id":c.preview_id,"artifact_digest":c.artifact_digest});
    assert!(s.can_release());
    s.value["run"]["preview"]["artifact_digest"] = json!("sha256:changed");
    assert!(!s.can_release());
}
#[test]
fn failed_stale_or_pending_feedback_prevents_acceptance() {
    for (path, value) in [("stale", json!(true)), ("access_state", json!("failed"))] {
        let mut s = snapshot();
        s.value["run"]["preview"][path] = value;
        assert!(!s.can_accept());
    }
    let mut s = snapshot();
    s.value["run"]["feedback"] = json!([{"delivery_state":"pending"}]);
    assert!(!s.can_accept());
    let mut s = snapshot();
    s.value["run"]["validated_sha"] = json!("old");
    assert!(!s.can_accept());
    let mut s = snapshot();
    s.value["run"]["preview_error"] = json!("validation failed");
    assert!(!s.can_accept());
}
#[test]
fn durable_request_restores_identical_checkpoint_and_payload() {
    let c: Checkpoint = snapshot().checkpoint().unwrap();
    let operation = PendingMutation::review("op1", "feedback", &c, Some("Change it"));
    let restored: PendingMutation =
        serde_json::from_str(&serde_json::to_string(&operation).unwrap()).unwrap();
    assert_eq!(operation, restored);
    assert_eq!(restored.body["idempotency_key"], "op1");
    assert_eq!(restored.body["message"], "Change it");
}
#[test]
fn untrusted_preview_url_cannot_be_opened() {
    for url in [
        "javascript:alert(1)",
        "//evil.test/",
        "https://evil.test/",
        "/\\evil.test/",
    ] {
        let mut s = snapshot();
        s.value["run"]["preview"]["url"] = json!(url);
        assert!(s.preview_url().is_none());
    }
}
#[test]
fn malformed_snapshots_fail_closed() {
    assert!(SessionSnapshot::from_value(json!([])).is_err());
    let s = SessionSnapshot::from_value(json!({})).unwrap();
    assert!(!s.can_accept());
    assert!(!s.can_release());
}

#[test]
fn local_preview_requires_server_grant_and_safe_loopback_origin() {
    let mut s = snapshot();
    s.value["run"]["preview"]["url"] = json!("http://127.0.0.1:17430/");
    assert!(s.preview_url().is_none());
    s.value["run"]["preview"]["access_state"] = json!("local-loopback");
    assert!(s.preview_url().is_some());
    assert!(s.can_accept());
    for url in [
        "http://alice@127.0.0.1:17430/",
        "http://evil.test:17430/",
        "https://127.0.0.1:17430/",
    ] {
        s.value["run"]["preview"]["url"] = json!(url);
        assert!(s.preview_url().is_none());
    }
}
#[test]
fn chat_draft_keeps_session_create_identity_after_reload() {
    let op = PendingMutation::chat("op1", "Do it", None, false);
    let restored: PendingMutation =
        serde_json::from_str(&serde_json::to_string(&op).unwrap()).unwrap();
    assert_eq!(op, restored);
    assert!(
        restored
            .chat_headers()
            .contains(&("X-Adam-Initial".into(), "1".into()))
    );
    let followup = PendingMutation::chat("op2", "Again", Some("s1"), true);
    assert_eq!(followup.body["session_id"], "s1");
    assert_eq!(followup.chat_headers().len(), 1);
}

#[test]
fn progress_and_release_request_follow_authoritative_state() {
    let mut s = snapshot();
    assert_eq!(s.progress(), "Your preview is ready to review.");
    assert!(s.can_feedback());
    assert!(PendingMutation::promote("p", &s).is_none());
    s.value["acceptance"] = json!({"idempotency_key":"a1","commit_sha":"abc","validation_id":"v1","preview_id":"p1","artifact_digest":"sha256:123"});
    assert_eq!(
        s.progress(),
        "Preview accepted. Release when you are ready."
    );
    let op = PendingMutation::promote("p1", &s).unwrap();
    assert_eq!(op.body["expected_main_head"], "main1");
    assert_eq!(op.body["acceptance_idempotency_key"], "a1");
    s.value["run"]["state"] = json!("released");
    assert_eq!(s.progress(), "Released");
    assert!(!s.can_feedback());
    assert!(!s.can_release());
    s.value["run"]["state"] = json!("open");
    s.value["run"]["feedback"] = json!([{"delivery_state":"delivered","target_commit_sha":"abc"}]);
    assert!(s.progress().contains("revision is in progress"));
    assert!(!s.can_accept());
    s.value["run"]["feedback"] = json!([]);
    s.value["run"]["preview_error"] = json!("build failed");
    assert!(s.progress().contains("needs attention"));
    s.value["run"]["preview_error"] = Value::Null;
    s.value["run"]["validated_sha"] = json!("old");
    assert!(s.progress().contains("Work is in progress"));
    s.value["run"] = Value::Null;
    assert!(s.progress().contains("Describe the change"));
}
#[test]
fn missing_identities_and_roles_never_enable_review() {
    let mut s = snapshot();
    s.value["run"]["validation_id"] = json!("");
    assert!(s.checkpoint().is_none());
    for field in ["preview_id", "artifact_digest"] {
        let mut s = snapshot();
        s.value["run"]["preview"][field] = json!("");
        assert!(s.checkpoint().is_none());
    }
    let mut s = snapshot();
    s.value["permissions"] = json!({});
    assert!(!s.can_feedback());
    assert!(!s.can_accept());
    assert!(!s.can_release());
    let mut s = snapshot();
    s.value["main_head"] = Value::Null;
    assert!(!s.can_release());
    let mut s = snapshot();
    s.value["run"]["head_commit_sha"] = json!("");
    assert!(s.checkpoint().is_none());
}

#[test]
fn actual_pipeline_phases_and_holds_disable_stale_review() {
    for (phase, text) in [
        ("queued", "queued"),
        ("waiting_for_review", "reviewed"),
        ("reviewing", "reviewed"),
        ("integrating", "up to date"),
        ("validating", "validated"),
        ("publishing", "built and published"),
        ("checkpointing", "recorded"),
        ("publishing_branch", "saved"),
        ("superseded", "newer revision"),
    ] {
        let mut s = snapshot();
        s.value["pipeline"] = json!({"phase":phase,"commit_sha":"abc"});
        assert!(s.progress().contains(text), "{phase}");
        assert!(!s.can_accept());
        assert!(!s.can_release());
    }
    let mut s = snapshot();
    s.value["pipeline"] = json!({"phase":"held","error":"Storage admission denied"});
    assert!(s.progress().contains("Storage admission denied"));
    assert!(!s.can_accept());
    s.value["pipeline"] = json!({"phase":"held"});
    assert!(s.progress().contains("Work is held"));
    s.value["pipeline"] = json!({"phase":"succeeded","commit_sha":"abc"});
    assert!(s.can_accept());
    s.value["pipeline"]["commit_sha"] = json!("old");
    assert!(!s.can_accept());
    s.value["pipeline"] = Value::Null;
    s.value["run"]["preview_pipeline"] = json!({"phase":"validating"});
    assert!(!s.can_accept());
}

#[test]
fn pending_server_operation_restores_its_exact_request() {
    let op = PendingMutation::review("op1", "accept", &snapshot().checkpoint().unwrap(), None);
    let value =
        json!({"state":"unknown","kind":"accept","idempotency_key":"op1","request":op.body});
    assert_eq!(PendingMutation::from_operation(&value), Some(op));
    for changed in [
        json!({"state":"succeeded","kind":"accept"}),
        json!({"state":"pending","kind":"other"}),
        json!({"state":"pending","kind":"accept","idempotency_key":"a","request":{"idempotency_key":"b"}}),
    ] {
        assert!(PendingMutation::from_operation(&changed).is_none());
    }
}

#[test]
fn conclusive_rejection_unlocks_a_fresh_checkpoint_without_replaying_the_old_request() {
    let op = PendingMutation::review(
        "old-accept",
        "accept",
        &snapshot().checkpoint().unwrap(),
        None,
    );
    let mut s = snapshot();
    for state in ["pending", "running", "unknown"] {
        s.value["operations"] = json!([{"idempotency_key":op.key,"kind":"accept","state":state}]);
        assert!(op.outcome(&s).is_none());
    }
    s.value["operations"] = json!([{"idempotency_key":"other","kind":"accept","state":"rejected"}]);
    assert!(op.outcome(&s).is_none());
    s.value["operations"] =
        json!([{"idempotency_key":op.key,"kind":"feedback","state":"rejected"}]);
    assert!(op.outcome(&s).is_none());
    s.value["operations"] = json!([{"idempotency_key":op.key,"kind":"accept","state":"rejected","result":{"status":409,"error":"private diagnostic"}}]);
    let error = op.outcome(&s).unwrap().unwrap_err();
    assert!(error.contains("preview changed"));
    assert!(!error.contains("private diagnostic"));
    s.value["operations"][0]["state"] = json!("succeeded");
    assert_eq!(op.outcome(&s), Some(Ok(())));
}
