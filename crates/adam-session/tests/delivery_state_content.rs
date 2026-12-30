//! Reading a session's current state leaves out the content of its turn snapshots. Nothing the
//! state is used for changes, and lost or changed content is still noticed where it is used.
#![allow(clippy::disallowed_methods)]

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "support/stopped_session.rs"]
#[allow(dead_code)]
mod stopped_session;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use adam_workflow::store::session_value_identity;
use adam_workflow::{Event, EventData, SqliteStore, StepStatus, WorldStore};
use serde_json::Value;
use stopped_session::{Host, SERIAL, STEP, TOOL_CALLS, install, last_step_id};

/// The event as the current state holds it: everything but the content.
fn without_content(mut event: Event) -> Event {
    match &mut event.data {
        EventData::StepCreated { input, .. } => *input = Value::Null,
        EventData::StepCompleted {
            step_name: Some(name),
            result,
        } if [
            "turnStep",
            "settleSessionDeliveries",
            "stageSessionTerminalReady",
        ]
        .contains(&name.as_str()) =>
        {
            *result = Value::Null;
        }
        _ => {}
    }
    event
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_state_lacks_only_the_content_of_its_turn_snapshots() {
    let _serial = SERIAL.lock().await;
    let seen = install().await;
    let directory = tempfile::tempdir().unwrap();
    let host = Host::open(&directory.path().join("state.sqlite")).await;
    let id = host.start().await;
    host.watch(&seen);
    host.deliver(&id, "Please go on.").await;
    host.finish(&id).await;

    let all: BTreeMap<u64, Event> = host
        .database
        .list_events(&id, 0, 10_000)
        .await
        .unwrap()
        .into_iter()
        .map(|event| (event.slot, event))
        .collect();
    let steps = host.database.list_steps(&id).await.unwrap();
    let ids: Vec<String> = steps.iter().map(|step| step.step_id.clone()).collect();
    let whole = host
        .database
        .session_delivery_view(&id, &ids, true)
        .await
        .unwrap()
        .expect("the session has a current state");
    let during = std::mem::take(&mut *seen.views.lock().unwrap());
    assert_eq!(during.len(), TOOL_CALLS + 1, "one state per model call");

    // During a turn and after it: every event is there as written, except for the content.
    let mut left_out = 0;
    for event in during.iter().chain([&whole]).flat_map(|view| &view.events) {
        let written = &all[&event.slot];
        assert_eq!(event, &without_content(written.clone()));
        left_out += usize::from(event != written);
    }
    assert!(left_out > 0, "the snapshots were left out");
    for view in &during {
        assert!(
            view.events.iter().any(|event| matches!(
                event.data,
                EventData::HookReceived { .. } | EventData::RunCreated { .. }
            )),
            "the message a turn answers keeps its content"
        );
    }
    let slots: BTreeSet<u64> = whole.events.iter().map(|event| event.slot).collect();
    for event in all.values() {
        if event
            .correlation_id
            .as_ref()
            .is_some_and(|step| ids.contains(step))
        {
            assert!(slots.contains(&event.slot), "no event of a step is missing");
        }
    }

    // The state still proves the content it leaves out.
    assert_eq!(whole.sources.len(), steps.len());
    for source in &whole.sources {
        let step = steps
            .iter()
            .find(|step| step.step_id == source.step.step_id)
            .unwrap();
        assert_eq!(
            source.proof.input,
            session_value_identity(&step.input).unwrap()
        );
        assert_eq!(
            source.proof.output,
            session_value_identity(step.output.as_ref().unwrap_or(&Value::Null)).unwrap()
        );
        assert_eq!(source.completed, step.status == StepStatus::Completed);
    }
    host.close().await;
}

#[derive(Clone, Copy, Debug)]
enum Damage {
    Changed,
    Missing,
}

/// The stored value a step's `input` or `output` points to.
struct Content {
    run: String,
    hash: String,
    data: String,
}

impl Content {
    async fn of(store: &SqliteStore, run: &str, step: &str, field: &str) -> Self {
        let hash: String = sqlx::query_scalar(&format!(
            "SELECT json_extract(data,'$.{field}.\"$adam.value\"') FROM steps WHERE run_id=? AND step_id=?"
        ))
        .bind(run)
        .bind(step)
        .fetch_one(store.pool())
        .await
        .unwrap();
        let data = sqlx::query_scalar("SELECT data FROM journal_values WHERE run_id=? AND hash=?")
            .bind(run)
            .bind(&hash)
            .fetch_one(store.pool())
            .await
            .unwrap();
        Self {
            run: run.into(),
            hash,
            data,
        }
    }

    async fn damage(&self, store: &SqliteStore, damage: Damage) {
        let statement = match damage {
            Damage::Changed => "UPDATE journal_values SET data='{}' WHERE run_id=? AND hash=?",
            Damage::Missing => "DELETE FROM journal_values WHERE run_id=? AND hash=?",
        };
        let changed = sqlx::query(statement)
            .bind(&self.run)
            .bind(&self.hash)
            .execute(store.pool())
            .await
            .unwrap();
        assert_eq!(changed.rows_affected(), 1);
    }

    async fn repair(&self, store: &SqliteStore) {
        sqlx::query("INSERT OR REPLACE INTO journal_values(run_id,hash,data) VALUES(?,?,?)")
            .bind(&self.run)
            .bind(&self.hash)
            .bind(&self.data)
            .execute(store.pool())
            .await
            .unwrap();
    }
}

/// The state loads without looking at the damaged content of `step`.
async fn state_still_loads(store: &SqliteStore, run: &str, step: &str) {
    let view = store
        .session_delivery_view(run, &[step.to_string()], true)
        .await
        .unwrap()
        .expect("the session has a current state");
    assert!(
        view.sources
            .iter()
            .any(|source| source.step.step_id == step)
    );
}

/// The process ends before a turn step starts. Its input is read again at the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_step_input_is_noticed_when_the_step_starts_after_a_crash() {
    let _serial = SERIAL.lock().await;
    for damage in [Damage::Changed, Damage::Missing] {
        let seen = install().await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("input.sqlite");
        let host = Host::open(&path).await;
        let id = host.start().await;
        host.deliver(&id, "Please go on.").await;
        let settled = last_step_id(&host.database, &id, "turnStep").await;
        host.stop_when(&format!(
            "NEW.event_type='step_started' AND {STEP}='turnStep'"
        ))
        .await;
        host.stop_after(&id, |store| {
            let (id, settled) = (id.clone(), settled.clone());
            async move { last_step_id(&store, &id, "turnStep").await != settled }
        })
        .await;

        let host = Host::open(&path).await;
        let (step, status) = last_step_id(&host.database, &id, "turnStep").await.unwrap();
        assert_eq!(status, "pending");
        let content = Content::of(&host.database, &id, &step, "input").await;
        content.damage(&host.database, damage).await;
        state_still_loads(&host.database, &id, &step).await;
        assert!(
            host.database.get_step(&id, &step).await.is_err(),
            "{damage:?}: the step cannot be read"
        );
        let calls = seen.requests.lock().unwrap().len();
        let outcome = host.drive(&id, Duration::from_secs(1)).await;
        assert!(
            !matches!(outcome, Some(Ok(_))),
            "{damage:?}: the run does not go on: {outcome:?}"
        );
        assert_eq!(seen.requests.lock().unwrap().len(), calls);
        assert_eq!(
            last_step_id(&host.database, &id, "turnStep").await.unwrap(),
            (step, status),
            "{damage:?}: the step never started"
        );

        // Nothing was lost: with the content back, the same run finishes the turn.
        content.repair(&host.database).await;
        host.finish(&id).await;
        seen.turns_ran_once(2);
        host.close().await;
    }
}

/// The process ends after a turn step completed and before its result was used. The next owner
/// reads the result from the journal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_step_result_is_noticed_when_it_is_used_after_a_crash() {
    let _serial = SERIAL.lock().await;
    for damage in [Damage::Changed, Damage::Missing] {
        let seen = install().await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("result.sqlite");
        let host = Host::open(&path).await;
        let id = host.start().await;
        host.deliver(&id, "Please go on.").await;
        let settled = last_step_id(&host.database, &id, "turnStep").await;
        host.stop_when(&format!(
            "NEW.event_type='step_created' AND {STEP}='settleSessionDeliveries'"
        ))
        .await;
        host.stop_after(&id, |store| {
            let (id, settled) = (id.clone(), settled.clone());
            async move {
                let last = last_step_id(&store, &id, "turnStep").await;
                last != settled && last.is_some_and(|(_, status)| status == "completed")
            }
        })
        .await;

        let host = Host::open(&path).await;
        let (step, _) = last_step_id(&host.database, &id, "turnStep").await.unwrap();
        let content = Content::of(&host.database, &id, &step, "output").await;
        content.damage(&host.database, damage).await;
        state_still_loads(&host.database, &id, &step).await;
        let calls = seen.requests.lock().unwrap().len();
        let outcome = host.drive(&id, Duration::from_secs(10)).await;
        assert!(
            matches!(outcome, Some(Err(_))),
            "{damage:?}: the run does not go on: {outcome:?}"
        );
        assert_eq!(seen.requests.lock().unwrap().len(), calls);

        content.repair(&host.database).await;
        host.finish(&id).await;
        seen.turns_ran_once(2);
        host.close().await;
    }
}
