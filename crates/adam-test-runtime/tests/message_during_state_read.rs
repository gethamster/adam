//! A step reads its session's saved state in several queries. A message that arrives between two
//! of them must not end the session: both messages are answered and the session stays open.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_protocol::{DeliverPayload, RunMode, SendCommand, SessionCommand, UserContent};
use adam_session::SessionRuntime;
use adam_test_runtime::{TestApp, TestRuntime, TestSession};
use adam_workflow::testing::{ChaosMode, ChaosStore};
use serde_json::Value;

const ASKED: &str = "Asked first.";
const MEANWHILE: &str = "Sent while the session reads its state.";

fn payload(text: &str) -> RunInputMessage {
    RunInputMessage {
        message: Some(UserContent::text(text)),
        ..Default::default()
    }
}

async fn send(runtime: &SessionRuntime, session: &str, text: &str) {
    let command = SessionCommand::Send(SendCommand {
        payload: DeliverPayload {
            message: Some(UserContent::text(text)),
            ..Default::default()
        },
        ..Default::default()
    });
    runtime.dispatch_session(session, command).await.unwrap();
}

/// Reads until the session waits for input, and refuses a session that ended.
async fn until_waiting(
    runtime: &TestRuntime,
    session: &mut TestSession,
    read: usize,
) -> Vec<Value> {
    let events = session
        .next_until("the session waits or ends", |event| {
            event["type"] == "session.waiting" || event["type"] == "session.failed"
        })
        .await;
    let last = events.last().unwrap();
    if last["type"] != "session.waiting" {
        let log = runtime.event_log(&session.session_id).await;
        let failures = log
            .iter()
            .filter(|event| event["error"].is_object() || event["error"].is_string())
            .collect::<Vec<_>>();
        panic!("read {read}: the session ended: {last}\nfailed attempts: {failures:#?}");
    }
    events
}

fn received(events: &[Value], text: &str) -> usize {
    events
        .iter()
        .filter(|event| event["type"] == "message.received")
        .filter(|event| event.to_string().contains(text))
        .count()
}

/// Sends a second message inside the session's state read number `read`. Returns false when
/// the first message was answered with fewer reads than that.
async fn message_arrives_in(runtime: &TestRuntime, store: &ChaosStore, read: usize) -> bool {
    let input = RunInput::new(
        ChannelAdapter::bare("http"),
        None,
        payload("Hello."),
        RunMode::Conversation,
    );
    let mut session = runtime.create_session(input).await;
    until_waiting(runtime, &mut session, read).await;

    let arrived = Arc::new(AtomicBool::new(false));
    store.arm_after_delivery_view(read, {
        let (sender, id) = (runtime.runtime.clone(), session.session_id.clone());
        let arrived = arrived.clone();
        move || {
            Box::pin(async move {
                send(&sender, &id, MEANWHILE).await;
                arrived.store(true, Ordering::SeqCst);
            })
        }
    });
    send(&runtime.runtime, &session.session_id, ASKED).await;
    let mut events = until_waiting(runtime, &mut session, read).await;
    if !arrived.load(Ordering::SeqCst) {
        return false;
    }
    while received(&events, MEANWHILE) == 0 {
        events.extend(until_waiting(runtime, &mut session, read).await);
    }
    assert_eq!(received(&events, ASKED), 1, "read {read}: {events:#?}");
    assert_eq!(received(&events, MEANWHILE), 1, "read {read}: {events:#?}");
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_arrives_during_a_state_read_does_not_end_the_session() {
    let wrapped = Arc::new(OnceLock::new());
    let app = TestApp::named("message-during-state-read").with_store({
        let wrapped = wrapped.clone();
        move |inner| {
            let store = ChaosStore::new(inner, usize::MAX, ChaosMode::BeforeCommit);
            let store = Arc::new(store.with_session_cursor());
            wrapped.set(store.clone()).ok();
            store
        }
    });
    let runtime = TestRuntime::start(app).await;
    let store = wrapped.get().unwrap();

    let mut read = 0;
    while message_arrives_in(&runtime, store, read).await {
        read += 1;
    }
    assert!(read > 3, "one answer reads the state several times: {read}");
    runtime.shutdown().await;
}
