//! A stop ends the running turn, never the session: whatever the turn is doing when the stop
//! arrives, the session stays open by itself and answers the next message.

// The cases observe a live worker: bounded wall-clock waits are the only way to do that.
#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_definitions::memory::{MemoryRecallResult, MemoryTurnStartedContext};
use adam_definitions::tool::{ToolContext, ToolDefinition, ToolError, ToolOutcome};
use adam_harness::HarnessError;
use adam_model::mock_authored::MockAuthoredModel;
use adam_model::{LanguageModel, ModelRequest, ModelResult, ModelStream, ModelStreamPart};
use adam_protocol::{
    CancelCommand, DeliverPayload, RunMode, SendCommand, SessionCommand, UserContent,
};
use adam_session::SessionRuntime;
use adam_test_runtime::authored::recall_memory_module;
use adam_test_runtime::{TestApp, TestRuntime, TestSession, events_of};
use adam_workflow::WorldStore;
use adam_workflow::testing::{ChaosMode, ChaosStore};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::Notify;

const HELLO: &str = "Hello.";
const HELD: &str = "Hold this reply.";
const NEXT: &str = "Sent after the stop.";
const MEANWHILE: &str = "Sent while the stop is handled.";
const TOOL: &str = "hold";
/// How long a stopped session is watched before the next message is sent.
const QUIET: Duration = Duration::from_secs(3);

/// Where a held model call waits.
#[derive(Clone, Copy)]
enum Held {
    BeforeItOpens,
    WhileItStreams,
    AfterItCalledATool,
}

/// Answers like the authored mock model, but never finishes a reply to [`HELD`].
struct HoldingModel {
    held: Held,
    started: Arc<Notify>,
}

fn tool_call() -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: "held-call".into(),
        tool_name: TOOL.into(),
        input: json!({}),
        raw_input: "{}".into(),
        provider_executed: false,
        invalid: None,
        provider_metadata: None,
    }
}

impl LanguageModel for HoldingModel {
    fn provider(&self) -> &str {
        "holding"
    }
    fn model_id(&self) -> &str {
        "holding"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let asked = format!("{:?}", request.messages.last());
        if !asked.contains(HELD) {
            return Box::pin(async { MockAuthoredModel::new("holding").stream(request).await });
        }
        let (held, started) = (self.held, self.started.clone());
        Box::pin(async move {
            if matches!(held, Held::BeforeItOpens) {
                started.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(Box::pin(async_stream::stream! {
                yield Ok(ModelStreamPart::TextDelta { id: "held".into(), delta: "Half a".into() });
                if matches!(held, Held::AfterItCalledATool) {
                    // The tool itself reports that it started; this call stays open beside it.
                    yield Ok(tool_call());
                } else {
                    started.notify_one();
                }
                std::future::pending::<()>().await;
            }) as ModelStream)
        })
    }
}

/// Waits for the stop, and either ends with it or carries on for a second as if it saw none.
fn holding_tool(started: Arc<Notify>, obeys: bool) -> ToolDefinition {
    let schema = json!({ "additionalProperties": false, "properties": {}, "type": "object" });
    ToolDefinition::new(
        "Waits until the turn is stopped.",
        schema.as_object().cloned().unwrap_or_default(),
        Arc::new(move |_input, context: Arc<dyn ToolContext>| {
            let started = started.clone();
            Box::pin(async move {
                started.notify_one();
                context.abort().cancelled().await;
                if obeys {
                    return Err(ToolError::message("This operation was aborted"));
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(ToolOutcome::Value(json!("Finished after the stop.")))
            })
        }),
    )
}

fn message(text: &str) -> RunInput {
    let message = RunInputMessage {
        message: Some(UserContent::text(text)),
        ..Default::default()
    };
    RunInput::new(
        ChannelAdapter::bare("http"),
        None,
        message,
        RunMode::Conversation,
    )
}

async fn send(runtime: &SessionRuntime, session: &str, text: &str) {
    let payload = DeliverPayload {
        message: Some(UserContent::text(text)),
        ..Default::default()
    };
    let command = SessionCommand::Send(SendCommand {
        payload,
        ..Default::default()
    });
    runtime.dispatch_session(session, command).await.unwrap();
}

async fn stop(runtime: &SessionRuntime, session: &str, turn: &str) {
    let command = SessionCommand::Cancel(CancelCommand {
        turn_id: Some(turn.into()),
        ..Default::default()
    });
    runtime.dispatch_session(session, command).await.unwrap();
}

/// Fails with the session's recorded errors.
async fn ended(runtime: &TestRuntime, session: &str, when: &str) -> ! {
    let log = runtime.event_log(session).await;
    let steps = runtime.engine.store().list_steps(session).await.unwrap();
    let errors = log
        .iter()
        .filter(|event| event["error"].is_object() || event["error"].is_string())
        .map(|event| {
            let step = steps
                .iter()
                .find(|step| event["correlationId"] == step.step_id);
            let name = step.map_or("the run", |step| step.step_name.as_str());
            format!("{name}: {}", event["error"])
        })
        .collect::<Vec<_>>();
    panic!("the session ended {when}: {errors:#?}");
}

/// Reads until the session waits for input, and refuses a session that ended.
async fn until_waiting(runtime: &TestRuntime, session: &mut TestSession, when: &str) -> Vec<Value> {
    let events = session
        .next_until("the session waits or ends", |event| {
            event["type"] == "session.waiting" || event["type"] == "session.failed"
        })
        .await;
    if events.last().unwrap()["type"] != "session.waiting" {
        ended(runtime, &session.session_id, when).await;
    }
    events
}

fn has(events: &[Value], kind: &str, text: &str) -> bool {
    events_of(events, kind)
        .iter()
        .any(|event| event.to_string().contains(text))
}

/// The session does not end by itself.
async fn stays_open(runtime: &TestRuntime, session: &str, when: &str) {
    let run = runtime.engine.get_run(session);
    if run.status().await.unwrap().is_terminal() {
        ended(runtime, session, when).await;
    }
}

/// The session answers one more message.
async fn answers_next(runtime: &TestRuntime, session: &mut TestSession, when: &str) {
    send(&runtime.runtime, &session.session_id, NEXT).await;
    let mut events = until_waiting(runtime, session, when).await;
    while !has(&events, "message.received", NEXT) {
        events.extend(until_waiting(runtime, session, when).await);
    }
    assert!(
        has(&events, "message.completed", NEXT),
        "{when}: {events:#?}"
    );
}

/// Stops the first turn, then watches the session and sends one more message.
async fn stopped_session_goes_on(runtime: &TestRuntime, mut session: TestSession) {
    stop(&runtime.runtime, &session.session_id, "turn_0").await;
    let stopped = until_waiting(runtime, &mut session, "with the stop").await;
    assert_eq!(
        events_of(&stopped, "turn.cancelled").len(),
        1,
        "{stopped:#?}"
    );
    tokio::time::sleep(QUIET).await;
    stays_open(runtime, &session.session_id, "by itself after the stop").await;
    answers_next(runtime, &mut session, "with the message after the stop").await;
}

async fn stop_in_model_call(name: &str, held: Held) {
    let started = Arc::new(Notify::new());
    let model = HoldingModel {
        held,
        started: started.clone(),
    };
    let app = TestApp::named(name).with_model(Arc::new(model));
    let runtime = TestRuntime::start(app).await;
    let session = runtime.create_session(message(HELD)).await;
    started.notified().await;
    stopped_session_goes_on(&runtime, session).await;
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_stop_before_a_model_call_opens_keeps_the_session() {
    stop_in_model_call("stop-model-opening", Held::BeforeItOpens).await;
}

#[tokio::test]
async fn a_stop_while_a_model_call_streams_keeps_the_session() {
    stop_in_model_call("stop-model-streaming", Held::WhileItStreams).await;
}

#[tokio::test]
async fn a_stop_just_after_a_tool_starts_in_an_open_model_call_keeps_the_session() {
    let started = Arc::new(Notify::new());
    let model = HoldingModel {
        held: Held::AfterItCalledATool,
        started: started.clone(),
    };
    let app = TestApp::named("stop-tool-in-open-call")
        .with_model(Arc::new(model))
        .with_tool(TOOL, holding_tool(started.clone(), true));
    let runtime = TestRuntime::start(app).await;
    let session = runtime.create_session(message(HELD)).await;
    started.notified().await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    stopped_session_goes_on(&runtime, session).await;
    runtime.shutdown().await;
}

async fn stop_in_tool(name: &str, obeys: bool) {
    let started = Arc::new(Notify::new());
    let app = TestApp::named(name).with_tool(TOOL, holding_tool(started.clone(), obeys));
    let runtime = TestRuntime::start(app).await;
    let session = runtime
        .create_session(message(&format!("Use the {TOOL} tool.")))
        .await;
    started.notified().await;
    stopped_session_goes_on(&runtime, session).await;
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_stop_while_a_tool_runs_keeps_the_session() {
    stop_in_tool("stop-tool", true).await;
}

#[tokio::test]
async fn a_stop_while_a_tool_runs_that_ignores_it_keeps_the_session() {
    stop_in_tool("stop-deaf-tool", false).await;
}

#[tokio::test]
async fn a_stop_while_memory_is_recalled_keeps_the_session() {
    let started = Arc::new(Notify::new());
    let recalling = started.clone();
    let recall = Arc::new(move |context: MemoryTurnStartedContext| {
        let recalling = recalling.clone();
        Box::pin(async move {
            if context.turn.sequence > 0 {
                return Ok(None::<MemoryRecallResult>.flatten());
            }
            recalling.notify_one();
            context.operation.abort.cancelled().await;
            Err(Box::new(HarnessError::turn_cancelled()) as adam_definitions::BoxError)
        })
            as adam_definitions::BoxFuture<
                'static,
                Result<MemoryRecallResult, adam_definitions::BoxError>,
            >
    });
    let memory = recall_memory_module("memory/held.rs", "held", "test", recall);
    let app = TestApp::named("stop-recall").with_module(memory);
    let runtime = TestRuntime::start(app).await;
    let session = runtime.create_session(message(HELLO)).await;
    started.notified().await;
    stopped_session_goes_on(&runtime, session).await;
    runtime.shutdown().await;
}

/// The moment inside the session's own work at which something else arrives.
#[derive(Clone, Copy)]
enum Moment {
    /// Between two queries of a read of the session's state.
    StateRead,
    /// After a step was found to own the session still: between its read of the state and what
    /// it then saves.
    OwnerCheck,
    /// Between the last read of the state and the commit that was checked against it.
    Commit,
}

impl Moment {
    fn arm(
        self,
        store: &ChaosStore,
        skip: usize,
        action: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static,
    ) {
        match self {
            Self::StateRead => store.arm_after_delivery_view(skip, action),
            Self::OwnerCheck => store.arm_after_owner_check(skip, action),
            Self::Commit => store.arm_before_publication(skip, action),
        }
    }
}

async fn observed_app(app: TestApp) -> (TestRuntime, Arc<ChaosStore>) {
    let wrapped = Arc::new(OnceLock::new());
    let app = app.with_store({
        let wrapped = wrapped.clone();
        move |inner| {
            let store = ChaosStore::new(inner, usize::MAX, ChaosMode::BeforeCommit);
            let store = Arc::new(store.with_session_cursor());
            wrapped.set(store.clone()).ok();
            store
        }
    });
    let runtime = TestRuntime::start(app).await;
    let store = wrapped.get().unwrap().clone();
    (runtime, store)
}

/// Sends the stop at moment number `at` of an answer. Returns the session, and whether the
/// answer had that many moments.
async fn stop_arrives_at(
    runtime: &TestRuntime,
    store: &ChaosStore,
    moment: Moment,
    at: usize,
) -> (TestSession, bool, bool) {
    let mut session = runtime.create_session(message(HELLO)).await;
    until_waiting(runtime, &mut session, "before the stop").await;
    let arrived = Arc::new(AtomicBool::new(false));
    moment.arm(store, at, {
        let (sender, id, arrived) = (
            runtime.runtime.clone(),
            session.session_id.clone(),
            arrived.clone(),
        );
        move || {
            Box::pin(async move {
                stop(&sender, &id, "turn_1").await;
                arrived.store(true, Ordering::SeqCst);
            })
        }
    });
    send(&runtime.runtime, &session.session_id, "Answer this.").await;
    let when = format!("with a stop at moment {at}");
    let events = until_waiting(runtime, &mut session, &when).await;
    let stopped = !events_of(&events, "turn.cancelled").is_empty();
    (session, arrived.load(Ordering::SeqCst), stopped)
}

/// Sends the stop at every moment of an answer, one session each, then checks every session.
async fn stop_at_every(name: &str, moment: Moment) {
    let (runtime, store) = observed_app(TestApp::named(name)).await;
    let (mut sessions, mut cancelled) = (Vec::new(), 0);
    loop {
        let at = sessions.len();
        let (session, arrived, stopped) = stop_arrives_at(&runtime, &store, moment, at).await;
        if !arrived {
            break;
        }
        cancelled += usize::from(stopped);
        sessions.push(session);
    }
    assert!(sessions.len() > 3, "an answer has several such moments");
    assert!(cancelled > 0, "a stop during the answer ends its turn");
    tokio::time::sleep(QUIET).await;
    for (at, session) in sessions.iter_mut().enumerate() {
        let when = format!("after a stop at moment {at}");
        stays_open(&runtime, &session.session_id, &when).await;
        answers_next(&runtime, session, &when).await;
    }
    runtime.shutdown().await;
}

/// Lets a tool that ignored the stop return while the step of its turn still finishes: after the
/// end of the stopped model call ended the tool's call, and before the step checks and saves its
/// own result. A slow machine reaches this order by itself.
fn return_within_the_step(
    store: &Arc<ChaosStore>,
    tool_returns: Arc<Notify>,
    returned: Arc<AtomicBool>,
) {
    let hooked = store.clone();
    // The step saves what its model call used right after that call ended.
    store.arm_before_admitted_effect(move |run, _| {
        Box::pin(async move {
            let calls = calls_of(&hooked, &run).await;
            if calls.is_empty() || calls.iter().any(|call| call["outcome"].is_null()) {
                return_within_the_step(&hooked, tool_returns, returned);
                return;
            }
            let (read, was_read) = tokio::sync::oneshot::channel();
            hooked.arm_after_delivery_view(0, move || {
                Box::pin(async move {
                    read.send(()).ok();
                })
            });
            tool_returns.notify_one();
            // The late report reads the session's state first. The step is held here meanwhile
            // and for a moment longer, so the report is over before the step goes on.
            let _ = tokio::time::timeout(Duration::from_secs(10), was_read).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            returned.store(true, Ordering::SeqCst);
        })
    });
}

/// The session's tool calls as its current state records them.
async fn calls_of(store: &ChaosStore, session: &str) -> Vec<Value> {
    let entries = store
        .session_projection_entries(session, "call", None, false, None, 10)
        .await
        .unwrap();
    let mut calls = Vec::new();
    for entry in entries {
        calls.push(
            store
                .get_journal_value(session, &entry.value)
                .await
                .unwrap(),
        );
    }
    calls
}

#[tokio::test]
async fn a_tool_that_returns_while_its_stopped_step_finishes_keeps_the_session() {
    let (started, tool_returns) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let schema = json!({ "additionalProperties": false, "properties": {}, "type": "object" });
    let tool = ToolDefinition::new(
        "Ignores the stop and returns when the test says so.",
        schema.as_object().cloned().unwrap_or_default(),
        Arc::new({
            let (started, tool_returns) = (started.clone(), tool_returns.clone());
            move |_input, _context: Arc<dyn ToolContext>| {
                let (started, tool_returns) = (started.clone(), tool_returns.clone());
                Box::pin(async move {
                    started.notify_one();
                    tool_returns.notified().await;
                    Ok(ToolOutcome::Value(json!("Finished after the stop.")))
                })
            }
        }),
    );
    let app = TestApp::named("stop-late-tool").with_tool(TOOL, tool);
    let (runtime, store) = observed_app(app).await;
    let returned = Arc::new(AtomicBool::new(false));
    return_within_the_step(&store, tool_returns, returned.clone());
    let session = runtime
        .create_session(message(&format!("Use the {TOOL} tool.")))
        .await;
    let id = session.session_id.clone();
    started.notified().await;
    stopped_session_goes_on(&runtime, session).await;
    assert!(
        returned.load(Ordering::SeqCst),
        "the tool returned while the step still finished"
    );
    let calls = calls_of(&store, &id).await;
    assert_eq!(calls.len(), 1, "{calls:#?}");
    assert_eq!(calls[0]["outcome"], "interrupted", "the first end stays");
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_any_state_read_keeps_the_session() {
    stop_at_every("stop-in-state-read", Moment::StateRead).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_between_any_state_read_and_its_save_keeps_the_session() {
    stop_at_every("stop-before-save", Moment::OwnerCheck).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_before_any_commit_keeps_the_session() {
    stop_at_every("stop-before-commit", Moment::Commit).await;
}

/// Stops a held model call and sends a message at moment number `at` of the stop's handling.
async fn message_arrives_at(
    runtime: &TestRuntime,
    store: &ChaosStore,
    started: &Notify,
    moment: Moment,
    at: usize,
) -> (TestSession, bool) {
    let mut session = runtime.create_session(message(HELD)).await;
    started.notified().await;
    let arrived = Arc::new(AtomicBool::new(false));
    moment.arm(store, at, {
        let (sender, id, arrived) = (
            runtime.runtime.clone(),
            session.session_id.clone(),
            arrived.clone(),
        );
        move || {
            Box::pin(async move {
                send(&sender, &id, MEANWHILE).await;
                arrived.store(true, Ordering::SeqCst);
            })
        }
    });
    stop(&runtime.runtime, &session.session_id, "turn_0").await;
    let when = format!("with a message at moment {at} of the stop");
    let mut events = until_waiting(runtime, &mut session, &when).await;
    if !arrived.load(Ordering::SeqCst) {
        return (session, false);
    }
    while !has(&events, "message.received", MEANWHILE) {
        events.extend(until_waiting(runtime, &mut session, &when).await);
    }
    assert_eq!(events_of(&events, "turn.cancelled").len(), 1, "{events:#?}");
    assert!(
        has(&events, "message.completed", MEANWHILE),
        "{when}: {events:#?}"
    );
    (session, true)
}

/// Sends a message at every moment of a stop's handling, one session each.
async fn message_at_every(name: &str, moment: Moment) {
    let started = Arc::new(Notify::new());
    let model = HoldingModel {
        held: Held::WhileItStreams,
        started: started.clone(),
    };
    let app = TestApp::named(name).with_model(Arc::new(model));
    let (runtime, store) = observed_app(app).await;
    let mut sessions = Vec::new();
    loop {
        let at = sessions.len();
        let (session, arrived) = message_arrives_at(&runtime, &store, &started, moment, at).await;
        if !arrived {
            break;
        }
        sessions.push(session);
    }
    assert!(sessions.len() > 1, "a stop has several such moments");
    tokio::time::sleep(QUIET).await;
    for (at, session) in sessions.iter_mut().enumerate() {
        let when = format!("after a message at moment {at} of the stop");
        stays_open(&runtime, &session.session_id, &when).await;
        answers_next(&runtime, session, &when).await;
    }
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_during_any_state_read_of_a_stop_keeps_the_session() {
    message_at_every("message-in-stop-read", Moment::StateRead).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_between_any_state_read_of_a_stop_and_its_save_keeps_the_session() {
    message_at_every("message-in-stop-save", Moment::OwnerCheck).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_before_any_commit_of_a_stop_keeps_the_session() {
    message_at_every("message-in-stop-commit", Moment::Commit).await;
}
