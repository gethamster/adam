//! The SQLite store keeps a growing step history once per run, reads it back exactly, and still
//! reads rows written before shared journal values existed.

use adam_workflow::model::{CreateEvent, CreateEventParams, EventData, Step};
use adam_workflow::{SqliteStore, WorldStore};
use serde_json::{Value, json};
use sqlx::Row;

const STEPS: usize = 24;

fn history(messages: usize) -> Value {
    let messages: Vec<Value> = (0..messages)
        .map(|index| {
            if index % 2 == 0 {
                json!({"role": "assistant", "content": [
                    {"type": "text", "text": format!("Step {index}: {}", "Looking at the code. ".repeat(40))},
                    {"type": "tool-call", "toolCallId": format!("call-{index}"), "toolName": "read_file", "input": {"path": format!("src/file_{index}.rs")}},
                ]})
            } else {
                json!({"role": "tool", "content": [
                    {"type": "tool-result", "toolCallId": format!("call-{}", index - 1), "output": "fn handler() -> Result<(), Error> { Ok(()) }\n".repeat(70)},
                ]})
            }
        })
        .collect();
    json!({"sessionState": {"version": 1, "snapshot": {"messages": messages}}, "serializedContext": {"title": "growth"}})
}

async fn append(store: &SqliteStore, run_id: &str, correlation: Option<&str>, data: EventData) {
    store
        .create_event(
            Some(run_id),
            CreateEvent::new(correlation, data),
            CreateEventParams::default(),
        )
        .await
        .unwrap();
}

/// Appends one turn step whose input is `messages` of history and whose result adds two more.
async fn turn_step(store: &SqliteStore, run_id: &str, index: usize, messages: usize) {
    let step_id = format!("step_{index:04}");
    append(
        store,
        run_id,
        Some(&step_id),
        EventData::StepCreated {
            step_name: "turnStep".into(),
            input: history(messages),
        },
    )
    .await;
    append(
        store,
        run_id,
        Some(&step_id),
        EventData::StepStarted {
            step_name: None,
            attempt: None,
            owner_message_id: None,
        },
    )
    .await;
    append(
        store,
        run_id,
        Some(&step_id),
        EventData::StepCompleted {
            step_name: None,
            result: history(messages + 2),
        },
    )
    .await;
}

async fn start(store: &SqliteStore) -> String {
    let created = store
        .create_event(
            None,
            CreateEvent::new(
                None,
                EventData::RunCreated {
                    deployment_id: "journal-values".into(),
                    workflow_name: "session".into(),
                    input: json!({"message": "hello"}),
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
    append(store, &run_id, None, EventData::RunStarted {}).await;
    run_id
}

async fn bytes(store: &SqliteStore) -> u64 {
    let row = sqlx::query(
        "SELECT (SELECT COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM events) \
         + (SELECT COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM steps) \
         + (SELECT COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM journal_values) AS bytes",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    row.get::<i64, _>("bytes") as u64
}

async fn journal(store: &SqliteStore, run_id: &str) -> (Value, Vec<Step>) {
    let events = store.list_events(run_id, 0, usize::MAX).await.unwrap();
    let steps = store.list_steps(run_id).await.unwrap();
    (serde_json::to_value(events).unwrap(), steps)
}

#[tokio::test]
async fn a_growing_history_costs_only_what_is_new_per_step_and_reads_back_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path().join("world.sqlite"))
        .await
        .unwrap();
    let run_id = start(&store).await;
    let mut per_step = Vec::new();
    let mut plain_per_step = Vec::new();
    for index in 0..STEPS {
        let messages = 1 + index * 2;
        let before = bytes(&store).await;
        turn_step(&store, &run_id, index, messages).await;
        per_step.push(bytes(&store).await - before);
        // What the same step cost as plain JSON: input twice (event and step row) and the
        // result twice.
        let input = serde_json::to_string(&history(messages)).unwrap().len();
        let result = serde_json::to_string(&history(messages + 2)).unwrap().len();
        plain_per_step.push((2 * input + 2 * result) as u64);
    }
    eprintln!("journal-values: bytes per step {per_step:?}");
    eprintln!("journal-values: plain JSON per step {plain_per_step:?}");

    let steps = store.list_steps(&run_id).await.unwrap();
    assert_eq!(steps.len(), STEPS);
    for (index, step) in steps.iter().enumerate() {
        assert_eq!(step.input, history(1 + index * 2));
        assert_eq!(step.output, Some(history(3 + index * 2)));
        assert_eq!(store.get_step(&run_id, &step.step_id).await.unwrap(), *step);
    }
    let events = store.list_events(&run_id, 0, usize::MAX).await.unwrap();
    assert_eq!(events.len(), 2 + STEPS * 3);
    match &events[2].data {
        EventData::StepCreated { input, .. } => assert_eq!(*input, history(1)),
        other => panic!("unexpected event {other:?}"),
    }

    // Only the new messages and the open tail slice of the list are written: a fixed ceiling,
    // whatever the history's length.
    assert!(
        per_step.iter().all(|bytes| *bytes < 12_000),
        "bytes per step grew with history: {per_step:?}"
    );
    let last = *per_step.last().unwrap();
    let plain_last = *plain_per_step.last().unwrap();
    assert!(
        last * 10 < plain_last,
        "the last step wrote {last} bytes against {plain_last} as plain JSON"
    );
}

#[tokio::test]
async fn rows_written_before_shared_values_still_read_and_mix_with_new_ones() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("world.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let run_id = start(&store).await;
    for index in 0..3 {
        turn_step(&store, &run_id, index, 1 + index * 2).await;
    }
    let expected = journal(&store, &run_id).await;

    // Rewrite the database as a store from before shared values left it: plain JSON rows, no
    // encoding column, no shared values.
    let events = store.list_events(&run_id, 0, usize::MAX).await.unwrap();
    let steps = store.list_steps(&run_id).await.unwrap();
    let pool = store.pool().clone();
    for event in &events {
        sqlx::query("UPDATE events SET data = ? WHERE run_id = ? AND slot = ?")
            .bind(serde_json::to_string(&event.data).unwrap())
            .bind(&run_id)
            .bind(event.slot as i64)
            .execute(&pool)
            .await
            .unwrap();
    }
    for step in &steps {
        sqlx::query("UPDATE steps SET data = ? WHERE run_id = ? AND step_id = ?")
            .bind(serde_json::to_string(step).unwrap())
            .bind(&run_id)
            .bind(&step.step_id)
            .execute(&pool)
            .await
            .unwrap();
    }
    for sql in [
        "DELETE FROM journal_values",
        "DROP TABLE journal_values",
        "ALTER TABLE events DROP COLUMN encoding",
        "ALTER TABLE steps DROP COLUMN encoding",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
    }
    drop(store);
    pool.close().await;

    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(journal(&store, &run_id).await, expected);

    // New steps are written shared next to the old plain rows; both read back.
    turn_step(&store, &run_id, 3, 7).await;
    let (events, steps) = journal(&store, &run_id).await;
    assert_eq!(steps.len(), 4);
    assert_eq!(steps[..3], expected.1[..]);
    assert_eq!(steps[3].input, history(7));
    assert_eq!(steps[3].output, Some(history(9)));
    assert_eq!(
        events.as_array().unwrap()[..expected.0.as_array().unwrap().len()],
        expected.0.as_array().unwrap()[..]
    );
    let encodings: Vec<i64> = sqlx::query_scalar("SELECT encoding FROM steps ORDER BY step_id")
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(encodings, vec![0, 0, 0, 1]);
}

fn large_turn_payload(step_label: &str, count: usize) -> Value {
    let entries: Vec<Value> = (0..count)
        .map(|index| {
            let body = format!("{step_label}-entry-{index:04}: {}", "x".repeat(2_800));
            json!({
                "role": if index % 2 == 0 { "assistant" } else { "tool" },
                "id": format!("{step_label}-{index:04}"),
                "content": [
                    {"type": "text", "text": body},
                    {"type": "tool-result", "toolCallId": format!("call-{step_label}-{index}"), "output": format!("result-{step_label}-{index}: {}", "y".repeat(600))},
                ]
            })
        })
        .collect();
    json!({
        "sessionState": {"version": 1, "snapshot": {"messages": entries}},
        "serializedContext": {"step": step_label}
    })
}

/// Replays the production multi-step shape: a first large turn step populates `journal_values`
/// pages, then a second large turn step appends ~150+ KB of distinct values in one transaction.
/// With `PRAGMA temp_store = MEMORY`, SQLite never creates an `etilqs_*` temp file for its
/// statement journal, so this passes even when temp-file creation is denied by a sandbox.
#[tokio::test]
async fn second_large_turn_step_does_not_need_a_temp_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path().join("world.sqlite"))
        .await
        .unwrap();
    let temp_store: i64 = sqlx::query_scalar("PRAGMA temp_store")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(
        temp_store, 2,
        "SqliteStore::open must set temp_store=MEMORY (2)"
    );
    let mem = SqliteStore::in_memory().await.unwrap();
    let mem_temp_store: i64 = sqlx::query_scalar("PRAGMA temp_store")
        .fetch_one(mem.pool())
        .await
        .unwrap();
    assert_eq!(
        mem_temp_store, 2,
        "SqliteStore::in_memory must set temp_store=MEMORY (2)"
    );
    let run_id = start(&store).await;

    let step1_input = large_turn_payload("step1-in", 30);
    let step1_output = large_turn_payload("step1-out", 50);
    append(
        &store,
        &run_id,
        Some("step_000008"),
        EventData::StepCreated {
            step_name: "turnStep".into(),
            input: step1_input,
        },
    )
    .await;
    append(
        &store,
        &run_id,
        Some("step_000008"),
        EventData::StepStarted {
            step_name: None,
            attempt: None,
            owner_message_id: None,
        },
    )
    .await;
    append(
        &store,
        &run_id,
        Some("step_000008"),
        EventData::StepCompleted {
            step_name: None,
            result: step1_output.clone(),
        },
    )
    .await;

    let step2_input = step1_output;
    let step2_output = large_turn_payload("step2-out", 50);
    append(
        &store,
        &run_id,
        Some("step_000010"),
        EventData::StepCreated {
            step_name: "turnStep".into(),
            input: step2_input,
        },
    )
    .await;
    append(
        &store,
        &run_id,
        Some("step_000010"),
        EventData::StepStarted {
            step_name: None,
            attempt: None,
            owner_message_id: None,
        },
    )
    .await;
    append(
        &store,
        &run_id,
        Some("step_000010"),
        EventData::StepCompleted {
            step_name: None,
            result: step2_output.clone(),
        },
    )
    .await;

    let step2 = store.get_step(&run_id, "step_000010").await.unwrap();
    assert_eq!(step2.output, Some(step2_output));
}

#[tokio::test]
async fn session_sources_keep_native_proof_without_retaining_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sources.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let run_id = start(&store).await;
    for index in 0..100 {
        turn_step(&store, &run_id, index, index * 2).await;
    }
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    let store = std::sync::Arc::new(store);
    let engine = adam_workflow::Engine::new(
        store.clone(),
        adam_workflow::WorkflowRegistry::new(),
        adam_workflow::EngineConfig::for_deployment("source-proof"),
    );
    let sources = engine.store().session_step_sources(&run_id).await.unwrap();
    assert_eq!(sources.len(), 100);
    assert_eq!(
        store.cached_runs().1,
        0,
        "metadata reads must not populate full-history step caches through the runtime wrapper"
    );
    for source in &sources {
        assert!(source.step.input.is_null());
        assert!(source.step.output.is_none());
        let raw = store.get_step(&run_id, &source.step.step_id).await.unwrap();
        let full = adam_workflow::store::SessionCompletedSource {
            step_id: raw.step_id,
            input: raw.input,
            output: raw.output.unwrap(),
            proof: None,
        };
        assert!(
            source.matches(&full),
            "full original source survives reopen"
        );
        assert!(
            source.matches(&source.compact()),
            "compact proof binds actual completion"
        );
        let mut forged = source.compact();
        forged.proof.as_mut().unwrap().output.push('0');
        assert!(!source.matches(&forged));
        let mut forged = source.compact();
        forged.input = json!({"foreign": true});
        assert!(!source.matches(&forged));
    }
    let events = store.list_replay_events(&run_id, 0, 1000).await.unwrap();
    for event in events {
        match event.data {
            EventData::StepCreated { input, .. } => assert!(input.is_null()),
            EventData::StepCompleted { result, .. } => assert!(result.is_null()),
            _ => {}
        }
    }
}

#[tokio::test]
async fn content_references_share_native_nodes_survive_reopen_and_reject_corruption() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("content.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let run_id = start(&store).await;
    let lease = store
        .claim_run(&run_id, "content-owner", chrono::Utc::now(), 60_000)
        .await
        .unwrap()
        .unwrap();
    let owner = adam_workflow::ExecutionOwner { lease, step: None };
    let value = history(20);
    let reference = store
        .put_journal_value_owned(&run_id, value.clone(), &owner)
        .await
        .unwrap();
    assert_eq!(
        reference.identity().unwrap(),
        adam_workflow::session_value_identity(&value).unwrap()
    );
    let first_bytes = bytes(&store).await;
    assert_eq!(
        store
            .put_journal_value_owned(&run_id, value.clone(), &owner)
            .await
            .unwrap(),
        reference
    );
    assert_eq!(
        bytes(&store).await,
        first_bytes,
        "idempotent content writes retain no duplicate snapshot"
    );
    let mut stale = owner.clone();
    stale.lease.generation.push_str("-stale");
    assert!(matches!(
        store
            .put_journal_value_owned(&run_id, json!({"stale": true}), &stale)
            .await,
        Err(adam_workflow::WorldError::ExecutionOwnershipLost)
    ));
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(
        store.get_journal_value(&run_id, &reference).await.unwrap(),
        value
    );
    let other = start(&store).await;
    assert!(
        store.get_journal_value(&other, &reference).await.is_err(),
        "references cannot cross runs"
    );
    sqlx::query("UPDATE journal_values SET data = '{}' WHERE run_id = ? AND hash = ?")
        .bind(&run_id)
        .bind(&reference.digest)
        .execute(store.pool())
        .await
        .unwrap();
    assert!(
        store
            .get_journal_value(&run_id, &reference)
            .await
            .unwrap_err()
            .to_string()
            .contains("digest")
    );
}
