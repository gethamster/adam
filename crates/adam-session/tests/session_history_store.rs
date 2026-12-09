use adam_harness::session_history::SessionHistory;
use adam_protocol::ModelMessage;
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::checkpoint_store::{hydrate_checkpoint, persist_checkpoint};
use adam_session::session::history_store::{hydrate_history, persist_history, read_history_tail};
use adam_workflow::*;
use serde_json::json;

async fn owner(store: &SqliteStore) -> ExecutionOwner {
    let created = store
        .create_event(
            None,
            CreateEvent::new(
                None,
                EventData::RunCreated {
                    deployment_id: "history-test".into(),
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
        .unwrap();
    let run_id = created.run.run_id;
    store
        .create_event(
            Some(&run_id),
            CreateEvent::new(None, EventData::RunStarted {}),
            CreateEventParams::default(),
        )
        .await
        .unwrap();
    ExecutionOwner {
        lease: store
            .claim_run(&run_id, "history-owner", chrono::Utc::now(), 600_000)
            .await
            .unwrap()
            .unwrap(),
        step: None,
    }
}

async fn bytes(store: &SqliteStore) -> i64 {
    sqlx::query_scalar("SELECT COALESCE(sum(length(data)),0) FROM journal_values")
        .fetch_one(store.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn snapshots_append_only_new_history_and_keep_exact_prior_versions() {
    let store = SqliteStore::in_memory().await.unwrap();
    let owner = owner(&store).await;
    let run = &owner.lease.run_id;
    let mut history = SessionHistory::default();
    let mut roots = Vec::new();
    let mut stored = 0;
    for step in 0..128 {
        let mut next = history.clone();
        next.push(ModelMessage::assistant_text(format!(
            "{step:04} {}",
            "x".repeat(4096)
        )));
        let root = persist_history(&store, run, &owner, &next).await.unwrap();
        let current = bytes(&store).await;
        assert!(
            current - stored < 6000,
            "step {step} rewrote prior history: {} bytes",
            current - stored
        );
        stored = current;
        roots.push(root);
        history = next;
    }
    let replay = hydrate_history(&store, run, roots.last().unwrap().as_ref())
        .await
        .unwrap();
    assert_eq!(replay, history);
    let tail = read_history_tail(&store, run, roots.last().unwrap().as_ref(), 3)
        .await
        .unwrap();
    assert_eq!(tail, history[125..]);
    let unchanged_bytes = bytes(&store).await;
    assert_eq!(
        persist_history(&store, run, &owner, &replay).await.unwrap(),
        *roots.last().unwrap()
    );
    assert_eq!(bytes(&store).await, unchanged_bytes);
    assert_eq!(
        hydrate_history(&store, run, roots[0].as_ref())
            .await
            .unwrap()
            .as_slice(),
        &history[..1]
    );

    let mut edited = history.clone();
    *edited.last_mut().unwrap() = ModelMessage::assistant_text("corrected final result");
    let edited_root = persist_history(&store, run, &owner, &edited).await.unwrap();
    assert!(bytes(&store).await - unchanged_bytes < 2000);
    assert_eq!(
        hydrate_history(&store, run, edited_root.as_ref())
            .await
            .unwrap(),
        edited
    );
    assert_eq!(
        hydrate_history(&store, run, roots.last().unwrap().as_ref())
            .await
            .unwrap(),
        history
    );

    let mut truncated = edited.clone();
    truncated.truncate(7);
    truncated.push(ModelMessage::assistant_text("new branch"));
    let truncated_root = persist_history(&store, run, &owner, &truncated)
        .await
        .unwrap();
    assert_eq!(
        hydrate_history(&store, run, truncated_root.as_ref())
            .await
            .unwrap(),
        truncated
    );
}

#[tokio::test]
async fn schema_two_checkpoint_restores_metadata_and_selected_history_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("checkpoint.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let owner = owner(&store).await;
    let session = adam_harness::types::HarnessSession {
        session_id: owner.lease.run_id.clone(),
        continuation_token: "original-continuation".into(),
        history: vec![
            ModelMessage::user_text("question"),
            ModelMessage::assistant_text("retained result"),
        ]
        .into(),
        ..Default::default()
    };
    let state = create_durable_session_state(&session);
    let reference = persist_checkpoint(&store, &owner, &state).await.unwrap();
    let stored = store
        .get_journal_value(&owner.lease.run_id, &reference)
        .await
        .unwrap();
    assert_eq!(stored["version"], 2);
    assert!(
        stored["metadata"]["snapshot"]["session"]["history"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(
        hydrate_checkpoint(&store, &owner.lease.run_id, &reference)
            .await
            .unwrap(),
        state
    );
}
