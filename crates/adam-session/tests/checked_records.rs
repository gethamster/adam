//! A turn step reads and checks each saved record once and keeps it until the step ends. What it
//! then sees is what a step that reads everything again sees, and nothing outlives the step.
#![allow(clippy::disallowed_methods)]

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "support/stopped_session.rs"]
#[allow(dead_code)]
mod stopped_session;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use adam_session::session::delivery_state::{LoadForTest, StepForTest};
use adam_workflow::store::{
    PUBLICATION_RECEIPTS_STREAM, PublicationRange, SESSION_LINES_STREAM, SessionJournalRecord,
};
use adam_workflow::{SharedStore, SqliteStore};
use stopped_session::{Host, SERIAL, STEP, TOOL_CALLS, install};

async fn count_turn_steps(store: &SqliteStore, id: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM steps WHERE run_id=? AND json_extract(data,'$.stepName')='turnStep'",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

/// Drives the running turn until one more of its steps is done and the next one waits, stops the
/// owner there, and opens the session in a fresh host.
async fn one_step_further(host: Host, path: &Path, id: &str) -> Host {
    let steps = count_turn_steps(&host.database, id).await;
    // A turn that already has a waiting step first runs that one.
    let waiting: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM steps WHERE run_id=? AND json_extract(data,'$.stepName')='turnStep' AND json_extract(data,'$.status')='pending'",
    )
    .bind(id)
    .fetch_one(host.database.pool())
    .await
    .unwrap();
    let next = steps - waiting + 2;
    // The owner that was stopped here before counts as gone.
    sqlx::query("UPDATE runs SET lease_expires_at='1970-01-01T00:00:00.000Z' WHERE run_id=? AND lease_expires_at IS NOT NULL")
        .bind(id)
        .execute(host.database.pool())
        .await
        .unwrap();
    host.stop_when(&format!(
        "NEW.event_type='step_started' AND {STEP}='turnStep' AND (SELECT COUNT(*) FROM steps WHERE run_id=NEW.run_id AND json_extract(data,'$.stepName')='turnStep')>={next}"
    ))
    .await;
    host.stop_after(id, |store: Arc<SqliteStore>| async move {
        count_turn_steps(&store, id).await == next
    })
    .await;
    Host::open(path).await
}

async fn load(host: &Host, step: &StepForTest, id: &str) -> LoadForTest {
    let shared: SharedStore = host.database.clone();
    step.load(&shared, id).await.unwrap()
}

/// Loads with `step` twice, compares both with a step that starts now, and returns the first load
/// and the fresh one.
async fn same_as_fresh(host: &Host, step: &StepForTest, id: &str) -> (LoadForTest, LoadForTest) {
    let fresh = load(host, &StepForTest::new(), id).await;
    let first = load(host, step, id).await;
    let again = load(host, step, id).await;
    assert_eq!(first.state, fresh.state);
    assert_eq!(again.state, fresh.state);
    assert_eq!(first.records, fresh.records);
    // A new step holds nothing before it reads: it cannot keep more than it read itself.
    let (kept, read) = (fresh.kept.0, fresh.read);
    assert!(
        kept <= read,
        "a new step read {read} records and keeps {kept}"
    );
    // Only a record that accounts for other steps is not kept and is read each time.
    assert_eq!(again.read + kept, read, "a kept record is not read again");
    assert_eq!(again.kept, first.kept, "a record is kept once");
    (first, fresh)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_reads_each_record_once_and_sees_what_a_new_step_sees() {
    let _serial = SERIAL.lock().await;
    let _seen = install().await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("checked.sqlite");
    let mut host = Host::open(&path).await;
    let id = host.start().await;
    host.deliver(&id, "Please go on.").await;

    let step = StepForTest::new();
    let mut before: Option<LoadForTest> = None;
    for _ in 0..TOOL_CALLS {
        host = one_step_further(host, &path, &id).await;
        let (loaded, fresh) = same_as_fresh(&host, &step, &id).await;
        assert!(fresh.kept.0 > 1, "a running turn has records");
        if let Some(before) = &before {
            assert_ne!(loaded.state, before.state, "the session went on");
            assert!(loaded.read < fresh.read, "only new records are read");
        }

        // A message changes the state, and no record has to be read for it.
        host.deliver(&id, "Sent meanwhile.").await;
        let (with_message, fresh) = same_as_fresh(&host, &step, &id).await;
        assert_ne!(with_message.state, loaded.state, "the message is seen");
        assert_eq!(with_message.read + fresh.kept.0, fresh.read);
        before = Some(with_message);
    }
    host.finish(&id).await;
    host.close().await;
}

/// The bytes one record put into the stream of the session's facts.
struct Published {
    range: PublicationRange,
    bytes: Vec<u8>,
}

impl Published {
    /// By the newest record of the session's newest completed turn step.
    async fn newest(store: &SqliteStore, id: &str) -> Self {
        let step: String = sqlx::query_scalar(
            "SELECT s.step_id FROM steps AS s JOIN events AS e ON e.run_id=s.run_id AND e.correlation_id=s.step_id AND e.event_type='step_completed' WHERE s.run_id=? AND json_extract(s.data,'$.stepName')='turnStep' ORDER BY e.slot DESC LIMIT 1",
        )
        .bind(id)
        .fetch_one(store.pool())
        .await
        .unwrap();
        let receipts: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT bytes FROM stream_chunks WHERE run_id=? AND name=? ORDER BY idx",
        )
        .bind(id)
        .bind(PUBLICATION_RECEIPTS_STREAM)
        .fetch_all(store.pool())
        .await
        .unwrap();
        let range = receipts
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, bytes)| {
                match SessionJournalRecord::decode(bytes, index as u64).unwrap() {
                    SessionJournalRecord::Publication(record) if record.key.step_id == step => {
                        record.receipt.ranges.into_iter().find(|range| {
                            range.name == SESSION_LINES_STREAM && range.chunk_count > 0
                        })
                    }
                    _ => None,
                }
            })
            .expect("the step published something");
        let bytes = sqlx::query_scalar(
            "SELECT bytes FROM stream_chunks WHERE run_id=? AND name=? AND idx=?",
        )
        .bind(id)
        .bind(&range.name)
        .bind(range.first_index as i64)
        .fetch_one(store.pool())
        .await
        .unwrap();
        Self { range, bytes }
    }

    async fn write(&self, store: &SqliteStore, id: &str, bytes: &[u8]) {
        let written =
            sqlx::query("UPDATE stream_chunks SET bytes=? WHERE run_id=? AND name=? AND idx=?")
                .bind(bytes)
                .bind(id)
                .bind(&self.range.name)
                .bind(self.range.first_index as i64)
                .execute(store.pool())
                .await
                .unwrap();
        assert_eq!(written.rows_affected(), 1);
    }
}

/// The owner is lost between two steps of a turn, and the next one runs in the same process. The
/// first owner checked and kept the records of the finished step; the next one does not rely on
/// that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_owner_checks_every_record_itself() {
    let _serial = SERIAL.lock().await;
    // Damaged first: should records ever outlive their step, those of the other session, at the
    // same positions, must not be the ones that are kept.
    for damaged in [true, false] {
        let seen = install().await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("owner.sqlite");
        let host = Host::open(&path).await;
        let id = host.start().await;
        host.deliver(&id, "Please go on.").await;
        let host = one_step_further(host, &path, &id).await;
        let shared: SharedStore = host.database.clone();
        let first = StepForTest::new();
        first.load(&shared, &id).await.unwrap();
        if !damaged {
            host.finish(&id).await;
            seen.turns_ran_once(2);
            host.close().await;
            continue;
        }

        let published = Published::newest(&host.database, &id).await;
        published.write(&host.database, &id, b"{}").await;
        let unnoticed = first.load(&shared, &id).await;
        assert!(unnoticed.is_ok(), "the first step kept the damaged record");
        let refused = StepForTest::new().load(&shared, &id).await;
        assert!(refused.is_err(), "a new step reads the damaged record");
        published.write(&host.database, &id, &published.bytes).await;
        StepForTest::new().load(&shared, &id).await.unwrap();

        // The refusal ends the session and its data is deleted, so nothing is read after it.
        published.write(&host.database, &id, b"{}").await;
        let calls = seen.requests.lock().unwrap().len();
        let _ = host.drive(&id, Duration::from_secs(10)).await;
        assert_eq!(
            seen.requests.lock().unwrap().len(),
            calls,
            "the turn does not go on"
        );
        host.close().await;
    }
}
