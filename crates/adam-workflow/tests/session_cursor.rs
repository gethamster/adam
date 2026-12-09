//! Storage contract for transactional continuation. The real Session workload has its own
//! end-to-end guard; this suite isolates atomicity, indexed recovery and immutable history.
#![allow(clippy::disallowed_methods)] // Real elapsed time is the subject of these storage tests.
use std::sync::Arc;

use adam_workflow::*;
use serde_json::json;

async fn start(store: &dyn WorldStore) -> (String, ExecutionOwner) {
    let run = store
        .create_event(
            None,
            CreateEvent::new(
                None,
                EventData::RunCreated {
                    deployment_id: "cursor-test".into(),
                    workflow_name: "session".into(),
                    input: json!({}),
                    attributes: None,
                    allow_reserved_attributes: false,
                    execution_context: None,
                },
            ),
            CreateEventParams::default(),
        )
        .await
        .unwrap()
        .run;
    store
        .create_event(
            Some(&run.run_id),
            CreateEvent::new(None, EventData::RunStarted {}),
            CreateEventParams::default(),
        )
        .await
        .unwrap();
    let lease = store
        .claim_run(&run.run_id, "cursor-owner", chrono::Utc::now(), 600_000)
        .await
        .unwrap()
        .unwrap();
    (run.run_id, ExecutionOwner { lease, step: None })
}

async fn content(
    store: &dyn WorldStore,
    run: &str,
    owner: &ExecutionOwner,
    value: serde_json::Value,
) -> JournalValueRef {
    store
        .put_journal_value_owned(run, value, owner)
        .await
        .unwrap()
}

async fn exercise_atomic_effects(store: Arc<dyn WorldStore>) {
    let (run, owner) = start(store.as_ref()).await;
    let state = content(store.as_ref(), &run, &owner, json!({"state":"initial"})).await;
    let continuation = content(store.as_ref(), &run, &owner, json!({"phase":"invoke"})).await;
    let input = content(
        store.as_ref(),
        &run,
        &owner,
        json!({"message":"send exactly once"}),
    )
    .await;
    let effect = SessionEffectRecord {
        key: SessionEffectKey {
            step_id: "step_1".into(),
            attempt: 1,
            ordinal: 0,
        },
        revision: 1,
        phase: SessionEffectPhase::Prepared,
        input,
        result: None,
        evidence: None,
        progress: None,
        usage: SessionEffectUsage::Unknown,
    };
    let prepared = SessionCursorCommit {
        key: "prepare-1".into(),
        expected_revision: 0,
        state,
        continuation,
        effects: vec![effect.clone()],
    };
    let receipt = store
        .commit_session_cursor_owned(&run, prepared.clone(), &owner)
        .await
        .unwrap();
    assert_eq!(
        store.load_session_cursor(&run).await.unwrap(),
        Some(receipt.cursor.clone())
    );
    assert_eq!(
        store.pending_session_effects(&run, None, 10).await.unwrap(),
        vec![effect.clone()]
    );
    // A lost ACK is recovered by the original key, without repeating an external operation.
    assert_eq!(
        store
            .commit_session_cursor_owned(&run, prepared.clone(), &owner)
            .await
            .unwrap(),
        receipt
    );
    let mut admitted = prepared.clone();
    admitted.key = "admit-1".into();
    admitted.expected_revision = 1;
    admitted.effects[0].revision = 2;
    admitted.effects[0].phase = SessionEffectPhase::Admitted;
    store
        .commit_session_cursor_owned(&run, admitted.clone(), &owner)
        .await
        .unwrap();
    assert_eq!(
        store
            .load_session_effect(&run, &effect.key)
            .await
            .unwrap()
            .unwrap()
            .usage,
        SessionEffectUsage::Unknown
    );
    let mut conflicting = admitted.clone();
    conflicting.effects[0].usage = SessionEffectUsage::NotApplicable;
    assert!(
        store
            .commit_session_cursor_owned(&run, conflicting, &owner)
            .await
            .is_err()
    );
    // Never erase an admitted effect by relabelling it as never executed.
    let mut abandoned = admitted.clone();
    abandoned.key = "unsafe-abandon".into();
    abandoned.expected_revision = 2;
    abandoned.effects[0].revision = 3;
    abandoned.effects[0].phase = SessionEffectPhase::Abandoned;
    assert!(
        store
            .commit_session_cursor_owned(&run, abandoned, &owner)
            .await
            .is_err()
    );
    assert_eq!(
        store.pending_session_effects(&run, None, 10).await.unwrap(),
        admitted.effects
    );
    let mut stale_owner = owner.clone();
    stale_owner.lease.generation.push_str("-stale");
    assert!(matches!(
        store
            .commit_session_cursor_owned(&run, admitted.clone(), &stale_owner)
            .await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    let result = content(store.as_ref(), &run, &owner, json!({"receipt":"remote-1"})).await;
    let mut complete = admitted.clone();
    complete.key = "complete-1".into();
    complete.expected_revision = 2;
    complete.effects[0].revision = 3;
    complete.effects[0].phase = SessionEffectPhase::Completed;
    complete.effects[0].result = Some(result);
    let completed = store
        .commit_session_cursor_owned(&run, complete.clone(), &owner)
        .await
        .unwrap();
    assert!(
        store
            .pending_session_effects(&run, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    // An old receipt remains recoverable after the head moves, but cannot change the head.
    assert_eq!(
        store
            .commit_session_cursor_owned(&run, prepared, &owner)
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(
        store.load_session_cursor(&run).await.unwrap(),
        Some(completed.cursor)
    );
    assert_eq!(
        store.session_cursor_receipts(&run, 1, 1).await.unwrap()[0].commit,
        admitted
    );
    let mut rollback = complete;
    rollback.key = "invalid-complete".into();
    rollback.expected_revision = 3;
    rollback.effects[0].revision = 4;
    rollback.effects[0].phase = SessionEffectPhase::Admitted;
    rollback.effects[0].result = None;
    assert!(
        store
            .commit_session_cursor_owned(&run, rollback, &owner)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .load_session_cursor(&run)
            .await
            .unwrap()
            .unwrap()
            .revision,
        3
    );
    store.purge_run(&run, chrono::Utc::now()).await.unwrap();
    assert!(store.load_session_cursor(&run).await.unwrap().is_none());
    assert!(
        store
            .load_session_effect(&run, &effect.key)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .session_cursor_receipts(&run, 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn memory_cursor_effects_and_receipts_are_atomic() {
    exercise_atomic_effects(Arc::new(MemoryStore::new())).await;
}

#[tokio::test]
async fn sqlite_cursor_effects_and_receipts_are_atomic() {
    exercise_atomic_effects(Arc::new(SqliteStore::in_memory().await.unwrap())).await;
}

#[tokio::test]
async fn sqlite_refuses_an_old_writer_lease_after_native_session_import() {
    let store = SqliteStore::in_memory().await.unwrap();
    let (run, owner) = start(&store).await;
    let state = content(&store, &run, &owner, json!({"current":true})).await;
    store
        .commit_session_cursor_owned(
            &run,
            SessionCursorCommit {
                key: "import".into(),
                expected_revision: 0,
                state: state.clone(),
                continuation: state,
                effects: vec![],
            },
            &owner,
        )
        .await
        .unwrap();
    // This is the actual lease UPDATE used by a pre-schema-2 binary. It neither checks the
    // cursor nor registers its supported writer version, so the database must refuse it.
    let old_claim = sqlx::query("UPDATE runs SET lease_worker='old-worker',lease_generation='old-generation' WHERE run_id=?")
        .bind(&run).execute(store.pool()).await;
    assert!(
        old_claim
            .unwrap_err()
            .to_string()
            .contains("cannot acquire this Session format")
    );
    assert!(
        store
            .renew_lease(
                &run,
                &owner.lease.worker_id,
                &owner.lease.generation,
                chrono::Utc::now(),
                60_000
            )
            .await
            .unwrap()
    );
    store
        .release_lease(
            &run,
            &owner.lease.worker_id,
            &owner.lease.generation,
            Some(chrono::Utc::now()),
            0,
        )
        .await
        .unwrap();
    let successor = store
        .claim_run(&run, "new-worker", chrono::Utc::now(), 60_000)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(successor.generation, owner.lease.generation);
    // A future cursor format is not acquired by this schema-2 writer either.
    sqlx::query("UPDATE session_cursors SET data=json_set(data,'$.version',3) WHERE run_id=?")
        .bind(&run)
        .execute(store.pool())
        .await
        .unwrap();
    store
        .release_lease(
            &run,
            &successor.worker_id,
            &successor.generation,
            Some(chrono::Utc::now()),
            0,
        )
        .await
        .unwrap();
    assert!(
        store
            .claim_run(&run, "schema-2-worker", chrono::Utc::now(), 60_000)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn sqlite_commit_failure_rolls_back_cursor_and_effect_together() {
    let store = SqliteStore::in_memory().await.unwrap();
    let (run, owner) = start(&store).await;
    let value = content(&store, &run, &owner, json!({"small":"value"})).await;
    let request = SessionCursorCommit {
        key: "fault".into(),
        expected_revision: 0,
        state: value.clone(),
        continuation: value.clone(),
        effects: vec![SessionEffectRecord {
            key: SessionEffectKey {
                step_id: "step_1".into(),
                attempt: 1,
                ordinal: 0,
            },
            revision: 1,
            phase: SessionEffectPhase::Prepared,
            input: value,
            result: None,
            evidence: None,
            progress: None,
            usage: SessionEffectUsage::Unknown,
        }],
    };
    sqlx::query("CREATE TRIGGER fail_cursor_receipt BEFORE INSERT ON session_cursor_commits BEGIN SELECT RAISE(ABORT, 'injected receipt write failure'); END").execute(store.pool()).await.unwrap();
    assert!(
        store
            .commit_session_cursor_owned(&run, request.clone(), &owner)
            .await
            .is_err()
    );
    assert!(store.load_session_cursor(&run).await.unwrap().is_none());
    assert!(
        store
            .load_session_effect(&run, &request.effects[0].key)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query("DROP TRIGGER fail_cursor_receipt")
        .execute(store.pool())
        .await
        .unwrap();
    assert_eq!(
        store
            .commit_session_cursor_owned(&run, request, &owner)
            .await
            .unwrap()
            .cursor
            .revision,
        1
    );
}

#[tokio::test]
async fn growing_history_is_linked_once_and_current_cursor_survives_cold_reopen() {
    const STEPS: u64 = 128;
    const PAYLOAD: usize = 8192;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cursor.sqlite");
    let mut store = SqliteStore::open(&path).await.unwrap();
    let (run, owner) = start(&store).await;
    let mut history: Option<JournalValueRef> = None;
    let mut first = None;
    let mut cursor = None;
    let mut last_bytes = 0i64;
    for step in 1..=STEPS {
        let began = std::time::Instant::now();
        let segment = content(&store, &run, &owner, json!({"previous":history,"step":step,"new":format!("{step:04}{}", "x".repeat(PAYLOAD))})).await;
        if first.is_none() {
            first = Some(segment.clone());
        }
        let continuation = content(
            &store,
            &run,
            &owner,
            json!({"phase":"next_step","step":step + 1}),
        )
        .await;
        let request = SessionCursorCommit {
            key: format!("step-{step}"),
            expected_revision: step - 1,
            state: segment.clone(),
            continuation,
            effects: Vec::new(),
        };
        let receipt = store
            .commit_session_cursor_owned(&run, request, &owner)
            .await
            .unwrap();
        assert_eq!(
            store.load_session_cursor(&run).await.unwrap().as_ref(),
            Some(&receipt.cursor)
        );
        let elapsed = began.elapsed();
        // Actual stored payload growth, not a claim based on compressed file size or caches.
        let written: i64 = sqlx::query_scalar("SELECT (SELECT COALESCE(SUM(length(data)),0) FROM journal_values) + (SELECT COALESCE(SUM(length(data)),0) FROM session_cursor_commits) + (SELECT COALESCE(SUM(length(data)),0) FROM session_cursors)")
            .fetch_one(store.pool()).await.unwrap();
        let delta = written - last_bytes;
        assert!(
            delta < (PAYLOAD + 4096) as i64,
            "step {step} wrote {delta} bytes for {PAYLOAD} new bytes"
        );
        eprintln!(
            "CURSOR step={step} elapsed_us={} new_stored_bytes={delta}",
            elapsed.as_micros()
        );
        last_bytes = written;
        history = Some(segment);
        cursor = Some(receipt.cursor);
        if step % 16 == 0 {
            drop(store);
            store = SqliteStore::open(&path).await.unwrap();
        }
    }
    assert_eq!(store.load_session_cursor(&run).await.unwrap(), cursor);
    let mut previous = history;
    let mut count = STEPS;
    while let Some(reference) = previous {
        let segment = store.get_journal_value(&run, &reference).await.unwrap();
        assert_eq!(segment["step"], count);
        assert_eq!(segment["new"].as_str().unwrap().len(), PAYLOAD + 4);
        previous = serde_json::from_value(segment["previous"].clone()).unwrap();
        count -= 1;
    }
    assert_eq!(count, 0);
    let page = store.session_cursor_receipts(&run, 100, 2).await.unwrap();
    assert_eq!(
        page.iter()
            .map(|receipt| receipt.cursor.revision)
            .collect::<Vec<_>>(),
        vec![101, 102]
    );
    // Cold current-state reads must not expand old content. Audit still detects corrupt bytes
    // when that historical content is explicitly requested.
    let first = first.unwrap();
    sqlx::query("UPDATE journal_values SET data='null' WHERE run_id=? AND hash=?")
        .bind(&run)
        .bind(&first.digest)
        .execute(store.pool())
        .await
        .unwrap();
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(store.load_session_cursor(&run).await.unwrap(), cursor);
    assert!(store.get_journal_value(&run, &first).await.is_err());
}

async fn exercise_effect_projection_transaction(store: Arc<dyn WorldStore>) {
    let (run, owner) = start(store.as_ref()).await;
    let value = content(store.as_ref(), &run, &owner, json!({"phase":"waiting"})).await;
    let cursor = store
        .commit_session_cursor_owned(
            &run,
            SessionCursorCommit {
                key: "initial".into(),
                expected_revision: 0,
                state: value.clone(),
                continuation: value.clone(),
                effects: Vec::new(),
            },
            &owner,
        )
        .await
        .unwrap()
        .cursor;
    let original = SessionEffectRecord {
        key: SessionEffectKey {
            step_id: "native-step".into(),
            attempt: 1,
            ordinal: 1,
        },
        revision: 1,
        phase: SessionEffectPhase::Prepared,
        input: value,
        result: None,
        evidence: None,
        progress: None,
        usage: SessionEffectUsage::Unknown,
    };
    let prepared = SessionEffectCommit {
        key: "prepare".into(),
        effects: vec![original.clone()],
        appends: Vec::new(),
    };
    let preparation = store
        .commit_session_effects_owned(&run, prepared.clone(), &owner)
        .await
        .unwrap();
    let text = "{\"type\":\"model.started\",\"text\":\"exact ✓ bytes\\n\"}\n";
    let chunk = content(store.as_ref(), &run, &owner, json!(text)).await;
    let mut admitted = original.clone();
    admitted.revision = 2;
    admitted.phase = SessionEffectPhase::Admitted;
    let admission = SessionEffectCommit {
        key: "admit".into(),
        effects: vec![admitted.clone()],
        appends: vec![SessionEffectAppend {
            name: "default".into(),
            expected_next_index: 0,
            chunks: vec![chunk.clone()],
        }],
    };
    // The second invalid append must roll back the first append AND its effect admission.
    let invalid_chunk = content(store.as_ref(), &run, &owner, json!({"not":"text"})).await;
    let mut invalid = admission.clone();
    invalid.appends.push(SessionEffectAppend {
        name: store::SESSION_LINES_STREAM.into(),
        expected_next_index: 0,
        chunks: vec![invalid_chunk],
    });
    assert!(
        store
            .commit_session_effects_owned(&run, invalid, &owner)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .load_session_effect(&run, &original.key)
            .await
            .unwrap(),
        Some(original.clone())
    );
    assert!(
        store
            .stream_chunks(&run, "default", 0, 10)
            .await
            .unwrap()
            .chunks
            .is_empty()
    );
    assert!(
        store
            .load_session_effect_receipt(&run, "admit")
            .await
            .unwrap()
            .is_none()
    );
    let receipt = store
        .commit_session_effects_owned(&run, admission.clone(), &owner)
        .await
        .unwrap();
    assert_eq!(store.load_session_cursor(&run).await.unwrap(), Some(cursor));
    // Exact retry after an uncertain ACK is not another append or another admission.
    assert_eq!(
        store
            .commit_session_effects_owned(&run, admission.clone(), &owner)
            .await
            .unwrap(),
        receipt
    );
    let chunks = store
        .stream_chunks(&run, "default", 0, 10)
        .await
        .unwrap()
        .chunks;
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].as_ref(), text.as_bytes());
    let mut conflict = admission.clone();
    conflict.appends[0].expected_next_index = 1;
    assert!(
        store
            .commit_session_effects_owned(&run, conflict, &owner)
            .await
            .is_err()
    );
    let mut stale = owner.clone();
    stale.lease.generation.push_str("old");
    assert!(matches!(
        store
            .commit_session_effects_owned(&run, admission.clone(), &stale)
            .await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    let mut complete = admission;
    complete.key = "complete".into();
    complete.effects[0].revision = 3;
    complete.effects[0].phase = SessionEffectPhase::Completed;
    complete.effects[0].result = Some(chunk);
    complete.appends.clear();
    store
        .commit_session_effects_owned(&run, complete, &owner)
        .await
        .unwrap();
    assert!(
        store
            .pending_session_effects(&run, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .commit_session_effects_owned(&run, prepared, &owner)
            .await
            .unwrap(),
        preparation
    );
    assert_eq!(
        store
            .load_session_effect_receipt(&run, "admit")
            .await
            .unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(
        store.session_effect_receipts(&run, 1, 1).await.unwrap(),
        vec![receipt]
    );
    store.purge_run(&run, chrono::Utc::now()).await.unwrap();
    assert!(
        store
            .load_session_effect_receipt(&run, "admit")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .session_effect_receipts(&run, 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn memory_effect_projection_commit_is_atomic_and_retry_safe() {
    exercise_effect_projection_transaction(Arc::new(MemoryStore::new())).await;
}

#[tokio::test]
async fn sqlite_effect_projection_commit_is_atomic_and_retry_safe() {
    exercise_effect_projection_transaction(Arc::new(SqliteStore::in_memory().await.unwrap())).await;
}

/// Coverage is a durable projection of atomic writes, not a cached transcript scan. An
/// unverified append permanently denies absence proofs, including after reopen.
#[tokio::test]
async fn sqlite_call_stream_coverage_is_atomic_and_survives_reopen() {
    use adam_protocol::{ActionsRequestedData, StreamEvent, StreamEventBody};
    use adam_workflow::store::{OwnedPublication, PublicationAppend, PublicationKey};
    use bytes::Bytes;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coverage.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let (run, mut owner) = start(&store).await;
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(true)
    );
    for event in [
        EventData::StepCreated {
            step_name: "publish".into(),
            input: json!({}),
        },
        EventData::StepStarted {
            step_name: Some("publish".into()),
            attempt: Some(1),
            owner_message_id: None,
        },
    ] {
        store
            .create_event(
                Some(&run),
                CreateEvent::new(Some("publisher"), event),
                CreateEventParams::default(),
            )
            .await
            .unwrap();
    }
    owner.step = Some(StepAttempt {
        step_id: "publisher".into(),
        attempt: 1,
    });
    let event = StreamEvent {
        meta: None,
        body: StreamEventBody::ActionsRequested(ActionsRequestedData {
            actions: vec![],
            presentation: None,
            sequence: 0,
            step_index: 0,
            turn_id: "turn".into(),
        }),
    };
    let chunk = adam_protocol::encode_message_stream_event(&event);
    let mut request = OwnedPublication {
        original_step_input: json!({}),
        key: PublicationKey {
            step_id: "publisher".into(),
            attempt: Some(1),
            ordinal: 0,
        },
        expected_receipt_tail: -1,
        binding: Bytes::from(
            serde_json::to_vec(&json!({"detail":{"kind":"normalized","event":event}})).unwrap(),
        ),
        transition: Bytes::from_static(b"admitted"),
        appends: vec![PublicationAppend {
            name: "default".into(),
            chunks: vec![chunk.clone()],
        }],
        close: vec![],
    };
    store
        .publish_owned(&run, request.clone(), &owner)
        .await
        .unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(true)
    );
    // An exact lost-ACK retry does not append or alter coverage.
    store
        .publish_owned(&run, request.clone(), &owner)
        .await
        .unwrap();
    assert_eq!(
        store.stream_info(&run, "default").await.unwrap().tail_index,
        0
    );
    request.key.ordinal = 1;
    // Wrong receipt tail rolls the whole transaction back, including its index changes.
    assert!(
        store
            .publish_owned(&run, request.clone(), &owner)
            .await
            .is_err()
    );
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(true)
    );
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(true)
    );
    // A direct append, even with identical bytes, has no atomic publication receipt.
    store
        .stream_write(&run, "default", vec![chunk])
        .await
        .unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(false)
    );
    request.expected_receipt_tail = 0;
    store.publish_owned(&run, request, &owner).await.unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(false)
    );
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(false)
    );
}

#[tokio::test]
async fn sqlite_call_stream_index_refuses_malformed_and_legacy_coverage() {
    use bytes::Bytes;
    use sqlx::Connection;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coverage-invalid.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let (run, _) = start(&store).await;
    store
        .stream_write(&run, "default", vec![Bytes::from_static(b"not JSON")])
        .await
        .unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&run).await.unwrap(),
        Some(false)
    );
    let (legacy, _) = start(&store).await;
    let mut connection = sqlx::SqliteConnection::connect(&format!("sqlite:{}", path.display()))
        .await
        .unwrap();
    // Simulates a run written before this index existed. Absence must never mean covered.
    sqlx::query("DELETE FROM session_call_streams WHERE run_id = ?")
        .bind(&legacy)
        .execute(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&legacy).await.unwrap(),
        None
    );
    let (changed, _) = start(&store).await;
    store
        .stream_write(&changed, "default", vec![Bytes::from_static(b"{}")])
        .await
        .unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&changed).await.unwrap(),
        Some(true)
    );
    sqlx::query("UPDATE stream_chunks SET bytes = '{}' WHERE run_id = ? AND name = 'default'")
        .bind(&changed)
        .execute(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&changed).await.unwrap(),
        Some(false)
    );
    store.purge_run(&changed, chrono::Utc::now()).await.unwrap();
    assert_eq!(
        store.session_call_stream_coverage(&changed).await.unwrap(),
        None
    );
}

async fn exercise_current_projection(store: Arc<dyn WorldStore>) {
    use adam_workflow::store::{
        OwnedPublication, PublicationAppend, PublicationKey, SessionProjectionBatch,
        SessionProjectionEntry,
    };
    use bytes::Bytes;
    let (run, mut owner) = start(store.as_ref()).await;
    let initial = content(store.as_ref(), &run, &owner, json!({"phase":"ready"})).await;
    store
        .commit_session_cursor_owned(
            &run,
            SessionCursorCommit {
                key: "cursor".into(),
                expected_revision: 0,
                state: initial.clone(),
                continuation: initial.clone(),
                effects: vec![],
            },
            &owner,
        )
        .await
        .unwrap();
    for event in [
        EventData::StepCreated {
            step_name: "publish".into(),
            input: json!({}),
        },
        EventData::StepStarted {
            step_name: Some("publish".into()),
            attempt: Some(1),
            owner_message_id: None,
        },
    ] {
        store
            .create_event(
                Some(&run),
                CreateEvent::new(Some("publisher"), event),
                CreateEventParams::default(),
            )
            .await
            .unwrap();
    }
    owner.step = Some(StepAttempt {
        step_id: "publisher".into(),
        attempt: 1,
    });
    let entry = |key: &str, active| SessionProjectionEntry {
        group: "model".into(),
        key: key.into(),
        partition: "publisher".into(),
        active,
        value: initial.clone(),
    };
    let mut request = OwnedPublication {
        original_step_input: json!({}),
        key: PublicationKey {
            step_id: "publisher".into(),
            attempt: Some(1),
            ordinal: 0,
        },
        expected_receipt_tail: -1,
        binding: Bytes::from(
            serde_json::to_vec(&json!({"current":SessionProjectionBatch {
                version: 2, import: true, entries: vec![entry("a",true), entry("b",false)],
            }}))
            .unwrap(),
        ),
        transition: Bytes::from_static(b"admitted"),
        appends: vec![PublicationAppend {
            name: "default".into(),
            chunks: vec![Bytes::from_static(b"{}")],
        }],
        close: vec![],
    };
    let receipt = store
        .publish_owned(&run, request.clone(), &owner)
        .await
        .unwrap();
    let saved = store
        .session_publication(&run, &request.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.receipt, receipt);
    assert_eq!(saved.binding, request.binding.as_ref());
    assert_eq!(saved.transition, request.transition.as_ref());
    assert!(
        store
            .session_publication(
                &run,
                &PublicationKey {
                    ordinal: 99,
                    ..request.key.clone()
                }
            )
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.session_projection_tail(&run).await.unwrap(), Some(0));
    assert_eq!(
        store
            .session_projection_entries(&run, "model", None, true, None, 10)
            .await
            .unwrap(),
        vec![entry("a", true)]
    );
    assert_eq!(
        store
            .session_projection_entries(&run, "model", Some("publisher"), false, Some("a"), 1)
            .await
            .unwrap(),
        vec![entry("b", false)]
    );
    assert_eq!(
        store
            .publish_owned(&run, request.clone(), &owner)
            .await
            .unwrap(),
        receipt
    );
    request.key.ordinal = 1;
    request.expected_receipt_tail = 0;
    let mut missing = entry("c", true);
    missing.value.digest = "00000000000000000000000000000000".into();
    request.binding = Bytes::from(serde_json::to_vec(&json!({"current":SessionProjectionBatch {version:2,import:false,entries:vec![entry("a",false),missing]}})).unwrap());
    assert!(
        store
            .publish_owned(&run, request.clone(), &owner)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .session_projection_entry(&run, "model", "a")
            .await
            .unwrap(),
        Some(entry("a", true))
    );
    assert_eq!(store.session_projection_tail(&run).await.unwrap(), Some(0));
    assert_eq!(
        store.stream_info(&run, "default").await.unwrap().tail_index,
        0
    );
    request.binding = Bytes::from(serde_json::to_vec(&json!({"current":SessionProjectionBatch {version:2,import:false,entries:vec![entry("a",false)]}})).unwrap());
    store.publish_owned(&run, request, &owner).await.unwrap();
    assert!(
        store
            .session_projection_entries(&run, "model", None, true, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .session_projection_entry(&run, "model", "b")
            .await
            .unwrap(),
        Some(entry("b", false))
    );
    assert_eq!(store.session_projection_tail(&run).await.unwrap(), Some(1));
    store.purge_run(&run, chrono::Utc::now()).await.unwrap();
    assert_eq!(store.session_projection_tail(&run).await.unwrap(), None);
}

#[tokio::test]
async fn memory_current_projection_commits_with_exact_publication() {
    exercise_current_projection(Arc::new(MemoryStore::new())).await;
}
#[tokio::test]
async fn sqlite_current_projection_commits_with_exact_publication() {
    let directory = tempfile::tempdir().unwrap();
    exercise_current_projection(Arc::new(
        SqliteStore::open(directory.path().join("current.sqlite"))
            .await
            .unwrap(),
    ))
    .await;
}

async fn call_names_survive_history_eviction(store: Arc<dyn WorldStore>) {
    let (run, owner) = start(store.as_ref()).await;
    assert!(!store.session_call_names_imported(&run).await.unwrap());
    assert!(
        store
            .reserve_session_call_name_owned(&run, Vec::new(), Some("same".into()), &owner)
            .await
            .is_err()
    );
    store
        .reserve_session_call_name_owned(&run, vec!["same".into(), "same_2".into()], None, &owner)
        .await
        .unwrap();
    for suffix in 3..=130 {
        store.release_run_caches(&run);
        assert_eq!(
            store
                .reserve_session_call_name_owned(&run, Vec::new(), Some("same".into()), &owner)
                .await
                .unwrap(),
            Some(format!("same_{suffix}"))
        );
    }
    // A selected current message can reserve an otherwise unused spelling too.
    assert_eq!(
        store
            .reserve_session_call_name_owned(
                &run,
                vec!["fresh".into()],
                Some("fresh".into()),
                &owner
            )
            .await
            .unwrap(),
        Some("fresh_2".into())
    );
    let mut stale = owner.clone();
    stale.lease.generation = "stale".into();
    assert!(
        store
            .reserve_session_call_name_owned(
                &run,
                vec!["not-reserved".into()],
                Some("foreign".into()),
                &stale
            )
            .await
            .is_err()
    );
    assert_eq!(
        store
            .reserve_session_call_name_owned(&run, Vec::new(), Some("not-reserved".into()), &owner)
            .await
            .unwrap(),
        Some("not-reserved".into())
    );
}

#[tokio::test]
async fn memory_call_names_are_indexed_and_fenced() {
    call_names_survive_history_eviction(Arc::new(MemoryStore::new())).await;
}

#[tokio::test]
async fn sqlite_call_names_are_indexed_and_fenced() {
    call_names_survive_history_eviction(Arc::new(SqliteStore::in_memory().await.unwrap())).await;
}
