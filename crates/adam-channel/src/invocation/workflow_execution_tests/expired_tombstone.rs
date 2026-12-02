//! A run purged at its terminal commit (explicit zero retention) still tells its owner how it
//! ended, from the payload-free tombstone the store keeps: status, timestamps and ownership.
use super::*;

fn expired_at() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-07-20T00:05:00.000Z")
        .unwrap()
        .with_timezone(&Utc)
}

/// The tombstone a purge leaves: no invocation token, input, output or error detail.
fn tombstone(status: InvocationRunStatus, owner: &str) -> InvocationRun {
    InvocationRun {
        run_id: "wrun_invocation".to_string(),
        status,
        attributes: BTreeMap::from([(INVOCATION_OWNER_ATTRIBUTE.to_string(), owner.to_string())]),
        created_at: created_at(),
        expired_at: Some(expired_at()),
    }
}

async fn read_purged(status: InvocationRunStatus) -> Option<JsonValue> {
    let harness = Harness::new();
    *harness.runs.tombstone.lock() = Some(tombstone(status, &invocation_owner_key(Some(&auth()))));
    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap();
    assert!(
        harness.runs.readable_calls().is_empty(),
        "a purged run's history is never read"
    );
    invocation.map(|invocation| serde_json::to_value(invocation).unwrap())
}

#[tokio::test]
async fn a_purged_failed_run_reports_failed_with_only_a_generic_error_and_its_run_id() {
    assert_eq!(
        read_purged(InvocationRunStatus::Failed).await,
        Some(json!({
            "invocationId": "wrun_invocation",
            "createdAt": "2026-07-20T00:00:00.000Z",
            "expiresAt": "2026-07-20T00:05:00.000Z",
            "status": "failed",
            "error": {
                "code": -32603,
                "message": "Invocation failed.",
                "data": { "runId": "wrun_invocation" },
            },
        }))
    );
}

#[tokio::test]
async fn a_purged_completed_run_reports_completed_without_a_result() {
    assert_eq!(
        read_purged(InvocationRunStatus::Completed).await,
        Some(json!({
            "invocationId": "wrun_invocation",
            "createdAt": "2026-07-20T00:00:00.000Z",
            "expiresAt": "2026-07-20T00:05:00.000Z",
            "status": "completed",
        }))
    );
}

#[tokio::test]
async fn a_purged_cancelled_run_reports_cancelled() {
    assert_eq!(
        read_purged(InvocationRunStatus::Cancelled).await,
        Some(json!({
            "invocationId": "wrun_invocation",
            "createdAt": "2026-07-20T00:00:00.000Z",
            "expiresAt": "2026-07-20T00:05:00.000Z",
            "status": "cancelled",
        }))
    );
}

#[tokio::test]
async fn a_purged_run_is_still_not_found_for_another_principal() {
    let harness = Harness::new();
    *harness.runs.tombstone.lock() = Some(tombstone(
        InvocationRunStatus::Failed,
        &invocation_owner_key(Some(&SessionAuthContext {
            principal_id: "bob".to_string(),
            ..auth()
        })),
    ));
    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap();
    assert_eq!(invocation, None);
}

#[tokio::test]
async fn an_unknown_run_stays_not_found() {
    let harness = Harness::new();
    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_unknown")
        .await
        .unwrap();
    assert_eq!(invocation, None);
}
