//! `execution/turn-cancellation.integration.test.ts`.
//!
//! Turn cancellation settles as `turn.cancelled` -> `session.waiting` with zero failure events,
//! no step retries, and a session that accepts the next message normally. Ported on
//! [`TestRuntime`] (a real engine over SQLite with a live worker) instead of eve's shared
//! `getWorld()`/`start(workflowEntry, ...)` world: every case starts its own session and reads
//! its live stream, the same shape [`TestSession::next_turn`] already gives every other
//! `adam-test-runtime` port.
//!
//! eve's `buildWaitForCancelTool` becomes [`wait_for_cancel_tool`], a plain (non-workflow) tool
//! whose `execute` races `ctx.abort().cancelled()` against an optional completion signal, wired
//! in through [`TestApp::with_tool`] exactly as the `agent-cancellation` e2e fixture's own
//! `wait-for-cancellation` tool does. eve's `defineMemory({ provider: { recall: ... } })` becomes
//! [`recall_memory_module`], already authored in this crate for `turn-step.test.ts`'s abort-shaped
//! recall cases.
//!
//! One adaptation: eve's `isTurnCancellation` treats any error named `"AbortError"` as a
//! cancellation, so both memory-recall cases throw the same abort-shaped error and are told apart
//! only by whether the real turn signal was aborted. adam's `SessionError::from_box`
//! (`adam-session/src/error.rs`) recognizes only the canonical `adam_harness::HarnessError`
//! cancellation marker, not an arbitrary error name — so the two cases are ported against that
//! real distinction instead: the provider returns `HarnessError::turn_cancelled()` when the real
//! abort signal actually fired ("settles an abort-shaped memory recall error after explicit
//! cancellation"), and a plain message error when it did not ("keeps an abort-shaped memory
//! recall error terminal while the turn signal is active"), which is exactly the behavior the two
//! titles describe.
//!
//! All 8 call-sites (10 concrete cases after `it.each` expansion) are ported; none are
//! JS/Vercel/npm-only.

// The cases observe a live worker and a real cooperative-cancellation race: bounded wall-clock
// waits and sleeps are the only way to do either.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::channel_address::{ChannelAddressInput, create_channel_address};
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::compiled_channel::Channel;
use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
use adam_channel::http::{ChannelRequest, ChannelResponse, ResponseBody};
use adam_channel::route_context::TypeMap;
use adam_channel::routes::{RouteDefinition, RouteHandlerArgs};
use adam_channel::runtime::{RunInput, RunInputMessage, SharedRuntime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn, create_session};
use adam_channel_eve::EveChannelInput;
use adam_definitions::memory::{MemoryRecallResult, MemoryTurnStartedContext};
use adam_definitions::tool::{ToolContext, ToolDefinition, ToolError, ToolOutcome};
use adam_harness::HarnessError;
use adam_protocol::inbox::session_inbox_hook_token;
use adam_protocol::routes::create_eve_session_cancel_route_path;
use adam_protocol::{CancelCommand, RunMode, UserContent};
use adam_test_runtime::authored::recall_memory_module;
use adam_test_runtime::{TestApp, TestRuntime, TestSession, events_of};
use serde_json::{Value as JsonValue, json};
use tokio::sync::Notify;

const WAIT_TOOL_NAME: &str = "wait_for_cancel";
const FAILURE_EVENT_TYPES: [&str; 3] = ["step.failed", "turn.failed", "session.failed"];

fn event_type(event: &JsonValue) -> &str {
    event["type"].as_str().unwrap_or_default()
}

fn expect_no_failure_events(events: &[JsonValue]) {
    for event in events {
        let kind = event_type(event);
        assert!(
            !FAILURE_EVENT_TYPES.contains(&kind),
            "unexpected failure event {kind}: {events:#?}"
        );
    }
}

/// eve's `containsEventSequence`.
fn contains_event_sequence(events: &[JsonValue], sequence: &[&str]) -> bool {
    let mut wanted = sequence.iter();
    let mut next = wanted.next();
    for event in events {
        if next.is_none() {
            return true;
        }
        if event_type(event) == *next.expect("checked above") {
            next = wanted.next();
        }
    }
    next.is_none()
}

/// The retry canary (eve's `expectNoStepRetries`): an aborted step settles by *returning*, so no
/// `step_failed`/`step_retrying` workflow event is ever recorded, and at most one
/// `step_completed` per correlation id exists (a superseded attempt may re-dispatch under the
/// same correlation id, but never completes twice).
async fn expect_no_step_retries(runtime: &TestRuntime, run_id: &str) {
    let events = runtime.event_log(run_id).await;
    let mut completions: BTreeMap<String, usize> = BTreeMap::new();
    let mut failures = Vec::new();
    for event in &events {
        let event_type = event["eventType"].as_str().unwrap_or_default();
        let correlation_id = event["correlationId"].as_str().unwrap_or("?").to_string();
        if event_type == "step_failed" || event_type == "step_retrying" {
            failures.push(format!("{event_type}:{correlation_id}"));
        }
        if event_type == "step_completed" {
            *completions.entry(correlation_id).or_insert(0) += 1;
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
    let duplicates: Vec<_> = completions
        .into_iter()
        .filter(|(_, count)| *count > 1)
        .collect();
    assert!(duplicates.is_empty(), "{duplicates:?}");
}

/// eve's `buildWaitForCancelTool`: hangs until the turn signal aborts, then rejects with the
/// abort reason, unless `completion` resolves first.
fn wait_for_cancel_tool(
    started: Arc<Notify>,
    starts: Arc<AtomicUsize>,
    aborts: Arc<AtomicUsize>,
    completion: Option<Arc<Notify>>,
) -> ToolDefinition {
    ToolDefinition::new(
        "Waits until the turn is cancelled.",
        json!({ "additionalProperties": false, "properties": {}, "type": "object" })
            .as_object()
            .cloned()
            .unwrap_or_default(),
        Arc::new(move |_input, ctx: Arc<dyn ToolContext>| {
            let started = started.clone();
            let starts = starts.clone();
            let aborts = aborts.clone();
            let completion = completion.clone();
            Box::pin(async move {
                starts.fetch_add(1, Ordering::SeqCst);
                started.notify_one();
                match completion {
                    Some(completion) => tokio::select! {
                        () = ctx.abort().cancelled() => {
                            aborts.fetch_add(1, Ordering::SeqCst);
                            Err(ToolError::message("This operation was aborted"))
                        }
                        () = completion.notified() => {
                            Ok(ToolOutcome::Value(json!("Work completed successfully.")))
                        }
                    },
                    None => {
                        ctx.abort().cancelled().await;
                        aborts.fetch_add(1, Ordering::SeqCst);
                        Err(ToolError::message("This operation was aborted"))
                    }
                }
            })
        }),
    )
}

struct WaitToolFixture {
    runtime: TestRuntime,
    started: Arc<Notify>,
    starts: Arc<AtomicUsize>,
    aborts: Arc<AtomicUsize>,
}

impl WaitToolFixture {
    async fn started(&self) {
        self.started.notified().await;
    }
    fn starts(&self) -> usize {
        self.starts.load(Ordering::SeqCst)
    }
    fn aborts(&self) -> usize {
        self.aborts.load(Ordering::SeqCst)
    }
}

async fn create_wait_tool_runtime(
    agent_name: &str,
    completion: Option<Arc<Notify>>,
) -> WaitToolFixture {
    let started = Arc::new(Notify::new());
    let starts = Arc::new(AtomicUsize::new(0));
    let aborts = Arc::new(AtomicUsize::new(0));
    let tool = wait_for_cancel_tool(started.clone(), starts.clone(), aborts.clone(), completion);
    let runtime =
        TestRuntime::start(TestApp::named(agent_name).with_tool(WAIT_TOOL_NAME, tool)).await;
    WaitToolFixture {
        runtime,
        started,
        starts,
        aborts,
    }
}

struct RecallRecord {
    input: String,
    messages: String,
    sequence: u64,
}

struct AbortRecallFixture {
    runtime: TestRuntime,
    started: Arc<Notify>,
    recalls: Arc<parking_lot::Mutex<Vec<RecallRecord>>>,
}

impl AbortRecallFixture {
    async fn recall_started(&self) {
        self.started.notified().await;
    }
    fn recalls(&self) -> Vec<RecallRecord> {
        self.recalls
            .lock()
            .iter()
            .map(|record| RecallRecord {
                input: record.input.clone(),
                messages: record.messages.clone(),
                sequence: record.sequence,
            })
            .collect()
    }
}

/// eve's `createAbortRecallRuntime`. `wait_for_abort: true` waits for the real turn signal before
/// rejecting (an actual cancellation, `HarnessError::turn_cancelled()`); `false` rejects
/// immediately with a plain error that carries no cancellation marker (see the module doc's
/// adaptation note).
async fn create_abort_recall_runtime(agent_name: &str, wait_for_abort: bool) -> AbortRecallFixture {
    let started = Arc::new(Notify::new());
    let recalls: Arc<parking_lot::Mutex<Vec<RecallRecord>>> = Arc::default();
    let recall_sink = recalls.clone();
    let started_sink = started.clone();
    let recall = Arc::new(move |context: MemoryTurnStartedContext| {
        let recall_sink = recall_sink.clone();
        let started_sink = started_sink.clone();
        Box::pin(async move {
            recall_sink.lock().push(RecallRecord {
                input: serde_json::to_string(&context.turn.input).unwrap_or_default(),
                messages: serde_json::to_string(&context.operation.messages).unwrap_or_default(),
                sequence: context.turn.sequence,
            });
            if context.turn.sequence > 0 {
                return Ok(None::<MemoryRecallResult>.flatten());
            }
            started_sink.notify_one();
            if !wait_for_abort {
                return Err(
                    Box::new(HarnessError::message("This operation was aborted"))
                        as adam_definitions::BoxError,
                );
            }
            context.operation.abort.cancelled().await;
            Err(Box::new(HarnessError::turn_cancelled()) as adam_definitions::BoxError)
        })
            as adam_definitions::BoxFuture<
                'static,
                Result<MemoryRecallResult, adam_definitions::BoxError>,
            >
    });
    let runtime = TestRuntime::start(TestApp::named(agent_name).with_module(recall_memory_module(
        "memory/abort-recall.rs",
        "abort-recall-namespace",
        "test",
        recall,
    )))
    .await;
    AbortRecallFixture {
        runtime,
        started,
        recalls,
    }
}

fn run_input(token: &str, message: &str) -> RunInput {
    RunInput {
        continuation_token: Some(format!("http:{token}")),
        ..RunInput::new(
            ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text(message)),
                ..Default::default()
            },
            RunMode::Conversation,
        )
    }
}

async fn send(runtime: &TestRuntime, token: &str, message: &str, turn_policy: Option<&str>) {
    let mut payload = json!({ "kind": "send", "payload": { "message": message } });
    if let Some(policy) = turn_policy {
        payload["turnPolicy"] = json!(policy);
    }
    runtime
        .resume_session_inbox(&format!("http:{token}"), payload)
        .await;
}

async fn cancel_via_command(runtime: &TestRuntime, session: &TestSession, body: JsonValue) {
    let mut payload = json!({ "kind": "cancel" });
    if let JsonValue::Object(extra) = body {
        for (key, value) in extra {
            payload[key] = value;
        }
    }
    runtime
        .resume_session_inbox(&session.command_token(), payload)
        .await;
}

fn eve_cancel_channel() -> Channel {
    adam_channel_eve::eve_channel(EveChannelInput::new(vec![adam_channel_auth::none()]))
}

fn response_json(response: &ChannelResponse) -> JsonValue {
    match &response.body {
        ResponseBody::Bytes(bytes) => serde_json::from_slice(bytes).expect("json response body"),
        ResponseBody::Stream(_) => panic!("expected a buffered JSON response body"),
    }
}

/// eve's `createCancelRouteCaller`: calls the eve channel's cancel route handler directly against
/// a live [`TestRuntime`], with no HTTP server in between.
async fn call_cancel_route(
    channel: &Channel,
    runtime: SharedRuntime,
    session_id: &str,
    body: Option<JsonValue>,
) -> ChannelResponse {
    let route = channel
        .routes
        .iter()
        .find_map(|route| match route {
            RouteDefinition::Http(http)
                if http.path == adam_protocol::routes::EVE_SESSION_CANCEL_ROUTE_PATTERN =>
            {
                Some(http)
            }
            _ => None,
        })
        .expect("eve_channel registers the cancel route");
    let mut request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse(&format!(
            "https://example.com{}",
            create_eve_session_cancel_route_path(session_id)
        ))
        .expect("cancel route url"),
    );
    if let Some(body) = &body {
        request = request.with_json_body(body);
    }
    let mut params = BTreeMap::new();
    params.insert("sessionId".to_string(), session_id.to_string());
    let operations = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: ChannelAdapter::bare("eve"),
        channel_name: "eve".to_string(),
        metadata: None,
        runtime: runtime.clone(),
        turn_policy: None,
    });
    let args = RouteHandlerArgs {
        from: operations.from,
        resolve_session: operations.resolve_session,
        attach_session: create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default()),
        to: create_cross_channel_to_fn(runtime, Vec::new()),
        params,
        wait_until: Arc::new(|_| {}),
        request_ip: Some("127.0.0.1".to_string()),
        extensions: TypeMap::default(),
    };
    (route.handler)(request, args)
        .await
        .expect("cancel route responds")
}

fn expect_cancel_accepted(response: &ChannelResponse, session_id: &str) {
    assert_eq!(response.status, http::StatusCode::ACCEPTED, "{response:?}");
    let body = response_json(response);
    assert_eq!(
        body,
        json!({ "ok": true, "sessionId": session_id, "status": "accepted" })
    );
}

fn expect_cancel_no_active_turn(response: &ChannelResponse) {
    assert_eq!(response.status, http::StatusCode::OK, "{response:?}");
    let body = response_json(response);
    assert_eq!(body, json!({ "ok": true, "status": "no_active_turn" }));
}

// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn settles_an_abort_shaped_memory_recall_error_after_explicit_cancellation() {
    let fixture = create_abort_recall_runtime("turn-steer-memory-recall", true).await;
    let token = "turn-steer-memory-recall";
    let mut session = fixture
        .runtime
        .create_session(run_input(token, "remember this interrupted request"))
        .await;

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&format!("http:{token}"))),
        )
        .await;
    fixture.recall_started().await;

    cancel_via_command(&fixture.runtime, &session, json!({})).await;
    send(
        &fixture.runtime,
        token,
        "replacement after recall abort",
        None,
    )
    .await;

    let cancelled_turn = session.next_turn().await;
    assert!(
        contains_event_sequence(
            &cancelled_turn,
            &["turn.started", "turn.cancelled", "session.waiting"]
        ),
        "{cancelled_turn:#?}"
    );
    expect_no_failure_events(&cancelled_turn);
    expect_no_step_retries(&fixture.runtime, &session.session_id).await;

    let replacement_turn = session.next_turn().await;
    assert_eq!(events_of(&replacement_turn, "turn.started").len(), 1);
    assert_eq!(events_of(&replacement_turn, "turn.cancelled").len(), 0);
    expect_no_failure_events(&replacement_turn);
    assert!(
        replacement_turn
            .iter()
            .any(|event| event_type(event) == "message.received"
                && event["data"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("replacement after recall abort"))),
        "{replacement_turn:#?}"
    );

    let recalls = fixture.recalls();
    let replacement_recall = recalls
        .iter()
        .find(|record| record.sequence == 1)
        .expect("a sequence-1 recall was recorded");
    assert!(
        replacement_recall
            .messages
            .contains("remember this interrupted request")
    );
    assert!(
        replacement_recall
            .input
            .contains("replacement after recall abort")
    );

    session.cancel().await;
}

#[tokio::test]
async fn never_reads_an_abort_shaped_memory_recall_error_as_turn_cancellation() {
    let fixture = create_abort_recall_runtime("turn-active-memory-abort", false).await;
    let mut session = fixture
        .runtime
        .create_session(run_input("turn-active-memory-abort", "fail memory recall"))
        .await;

    fixture.recall_started().await;
    // A memory provider error does not end the session: the turn continues without recall.
    // An error that merely looks like an abort is never treated as the turn being cancelled.
    let turn = session.next_turn().await;
    assert_eq!(
        event_type(turn.last().expect("an event")),
        "session.waiting"
    );
    assert_eq!(events_of(&turn, "turn.completed").len(), 1, "{turn:#?}");
    assert_eq!(events_of(&turn, "turn.cancelled").len(), 0, "{turn:#?}");

    // The next message is answered, and memory is asked again for it.
    send(
        &fixture.runtime,
        "turn-active-memory-abort",
        "message after the failed recall",
        None,
    )
    .await;
    let next = session.next_turn().await;
    assert_eq!(events_of(&next, "turn.completed").len(), 1, "{next:#?}");
    expect_no_failure_events(&next);
    let sequences: Vec<_> = fixture.recalls().iter().map(|r| r.sequence).collect();
    assert_eq!(sequences, [0, 0, 1], "one second try, then the next turn");

    session.cancel().await;
}

async fn admits_deliveries_without_aborting(turn_policy: Option<&str>, turn_count: usize) {
    let completion = Arc::new(Notify::new());
    let fixture = create_wait_tool_runtime("turn-steer-message", Some(completion.clone())).await;
    let token = "turn-steer-message";
    let mut session = fixture
        .runtime
        .create_session(run_input(token, &format!("Use the {WAIT_TOOL_NAME} tool.")))
        .await;

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&format!("http:{token}"))),
        )
        .await;
    fixture.started().await;

    send(&fixture.runtime, token, "follow-up after work", turn_policy).await;
    completion.notify_one();

    let mut events = session.next_turn().await;
    if turn_count == 2 {
        events.extend(session.next_turn().await);
    }
    assert_eq!(fixture.aborts(), 0);
    assert_eq!(events_of(&events, "turn.started").len(), turn_count);
    assert_eq!(events_of(&events, "turn.cancelled").len(), 0);
    expect_no_failure_events(&events);
    assert!(
        events
            .iter()
            .any(|event| event_type(event) == "message.received"
                && event["data"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("follow-up after work"))),
        "{events:#?}"
    );

    session.cancel().await;
}

#[tokio::test]
async fn admits_undefined_deliveries_without_aborting_one_turn() {
    admits_deliveries_without_aborting(None, 1).await;
}

#[tokio::test]
async fn admits_steer_deliveries_without_aborting_one_turn() {
    admits_deliveries_without_aborting(Some("steer"), 1).await;
}

#[tokio::test]
async fn admits_queue_deliveries_without_aborting_two_turns() {
    admits_deliveries_without_aborting(Some("queue"), 2).await;
}

#[tokio::test]
async fn cancels_a_turn_mid_tool_and_accepts_the_next_message_normally() {
    let fixture = create_wait_tool_runtime("turn-cancel-tool", None).await;
    let token = "turn-cancel-tool";
    let mut session = fixture
        .runtime
        .create_session(run_input(token, &format!("Use the {WAIT_TOOL_NAME} tool.")))
        .await;

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&session.command_token())),
        )
        .await;
    fixture.started().await;
    // A matching turn guard cancels the observed turn (the first turn's id is `turn_0`).
    cancel_via_command(&fixture.runtime, &session, json!({ "turnId": "turn_0" })).await;

    let cancelled_turn = session.next_turn().await;

    // A duplicate cancel after the turn settled is consumed by the parked owner and must not
    // disturb the session.
    cancel_via_command(&fixture.runtime, &session, json!({})).await;

    assert_eq!(
        event_type(cancelled_turn.last().expect("an event")),
        "session.waiting"
    );
    assert!(
        contains_event_sequence(
            &cancelled_turn,
            &["turn.started", "turn.cancelled", "session.waiting"]
        ),
        "{cancelled_turn:#?}"
    );
    assert_eq!(events_of(&cancelled_turn, "turn.started").len(), 1);
    assert_eq!(events_of(&cancelled_turn, "turn.cancelled").len(), 1);
    // The superseding step attempt settles before any model work, so the cancelled turn streams
    // exactly one step.
    assert_eq!(events_of(&cancelled_turn, "step.started").len(), 1);
    expect_no_failure_events(&cancelled_turn);
    assert_eq!(fixture.starts(), 1);

    expect_no_step_retries(&fixture.runtime, &session.session_id).await;

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&format!("http:{token}"))),
        )
        .await;
    send(&fixture.runtime, token, "follow up after cancel", None).await;

    let follow_up_turn = session.next_turn().await;
    assert_eq!(
        event_type(follow_up_turn.last().expect("an event")),
        "session.waiting"
    );
    assert_eq!(events_of(&follow_up_turn, "turn.cancelled").len(), 0);
    expect_no_failure_events(&follow_up_turn);
    assert!(
        follow_up_turn
            .iter()
            .any(|event| event_type(event) == "message.completed"
                && event["data"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("follow up after cancel"))),
        "{follow_up_turn:#?}"
    );

    session.cancel().await;
}

#[tokio::test]
async fn cancels_a_turn_through_the_eve_channel_cancel_route() {
    let fixture = create_wait_tool_runtime("turn-cancel-route", None).await;
    let token = "turn-cancel-route";
    let channel = eve_cancel_channel();
    let shared_runtime: SharedRuntime = fixture.runtime.runtime.clone();

    expect_cancel_no_active_turn(
        &call_cancel_route(&channel, shared_runtime.clone(), "missing-session", None).await,
    );

    let mut session = fixture
        .runtime
        .create_session(run_input(token, &format!("Use the {WAIT_TOOL_NAME} tool.")))
        .await;

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&session.command_token())),
        )
        .await;
    fixture.started().await;

    let cancelled =
        call_cancel_route(&channel, shared_runtime.clone(), &session.session_id, None).await;
    expect_cancel_accepted(&cancelled, &session.session_id);

    let cancelled_turn = session.next_turn().await;

    assert_eq!(
        event_type(cancelled_turn.last().expect("an event")),
        "session.waiting"
    );
    assert!(
        contains_event_sequence(
            &cancelled_turn,
            &["turn.started", "turn.cancelled", "session.waiting"]
        ),
        "{cancelled_turn:#?}"
    );
    assert_eq!(events_of(&cancelled_turn, "turn.cancelled").len(), 1);
    expect_no_failure_events(&cancelled_turn);
    assert_eq!(fixture.aborts(), 1);

    let started = events_of(&cancelled_turn, "turn.started")
        .into_iter()
        .next()
        .expect("the cancelled turn started");
    let started_turn_id = started["data"]["turnId"]
        .as_str()
        .expect("turn.started carries a turnId")
        .to_string();

    // The stable inbox remains owned while the session is parked, so a guarded duplicate is
    // harmless even if another alias resolves first.
    let duplicate = call_cancel_route(
        &channel,
        shared_runtime.clone(),
        &session.session_id,
        Some(json!({ "turnId": started_turn_id })),
    )
    .await;
    expect_cancel_accepted(&duplicate, &session.session_id);

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&format!("http:{token}"))),
        )
        .await;
    send(
        &fixture.runtime,
        token,
        "follow up after route cancel",
        None,
    )
    .await;

    let follow_up_turn = session.next_turn().await;
    assert_eq!(
        event_type(follow_up_turn.last().expect("an event")),
        "session.waiting"
    );
    assert_eq!(events_of(&follow_up_turn, "turn.cancelled").len(), 0);
    expect_no_failure_events(&follow_up_turn);
    assert!(
        follow_up_turn
            .iter()
            .any(|event| event_type(event) == "message.completed"
                && event["data"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("follow up after route cancel"))),
        "{follow_up_turn:#?}"
    );

    session.cancel().await;
}

#[tokio::test]
async fn cancels_a_turn_from_a_channel_route_helper_addressed_by_continuation_token() {
    let fixture = create_wait_tool_runtime("turn-cancel-helper", None).await;
    let raw_token = "turn-cancel-helper";
    let shared_runtime: SharedRuntime = fixture.runtime.runtime.clone();
    let address_input = ChannelAddressInput {
        task_delivery_policy: None,
        adapter: ChannelAdapter::bare("http"),
        channel_name: "http".to_string(),
        metadata: None,
        runtime: shared_runtime.clone(),
        turn_policy: None,
    };

    // A token no session owns is the benign "nothing to cancel" success and must never start a
    // session.
    let unowned = create_channel_address(&address_input, "no-such-thread").expect("address");
    assert_eq!(
        unowned.cancel(None).await.expect("cancel"),
        adam_protocol::CancelTurnResult::NoActiveTurn
    );

    let mut session = fixture
        .runtime
        .create_session(run_input(
            raw_token,
            &format!("Use the {WAIT_TOOL_NAME} tool."),
        ))
        .await;

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&format!("http:{raw_token}"))),
        )
        .await;
    fixture.started().await;

    let address = create_channel_address(&address_input, raw_token).expect("address");
    match address.cancel(None).await.expect("cancel") {
        adam_protocol::CancelTurnResult::Accepted { session_id } => {
            assert_eq!(session_id, session.session_id);
        }
        other => panic!("expected an accepted cancel, got {other:?}"),
    }

    let cancelled_turn = session.next_turn().await;

    assert_eq!(
        event_type(cancelled_turn.last().expect("an event")),
        "session.waiting"
    );
    assert!(
        contains_event_sequence(
            &cancelled_turn,
            &["turn.started", "turn.cancelled", "session.waiting"]
        ),
        "{cancelled_turn:#?}"
    );
    assert_eq!(events_of(&cancelled_turn, "turn.cancelled").len(), 1);
    expect_no_failure_events(&cancelled_turn);
    assert_eq!(fixture.aborts(), 1);

    // `Session::cancel()` addresses the same parked session by its stable ID.
    let fixed_session = create_session(
        session.session_id.clone(),
        shared_runtime.clone(),
        SessionHandleMetadata::default(),
    );
    match fixed_session
        .cancel(CancelCommand::default())
        .await
        .expect("cancel")
    {
        adam_protocol::CancelTurnResult::Accepted { session_id } => {
            assert_eq!(session_id, session.session_id);
        }
        other => panic!("expected an accepted cancel, got {other:?}"),
    }

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&format!("http:{raw_token}"))),
        )
        .await;
    send(
        &fixture.runtime,
        raw_token,
        "follow up after helper cancel",
        None,
    )
    .await;

    let follow_up_turn = session.next_turn().await;
    assert_eq!(
        event_type(follow_up_turn.last().expect("an event")),
        "session.waiting"
    );
    assert_eq!(events_of(&follow_up_turn, "turn.cancelled").len(), 0);
    expect_no_failure_events(&follow_up_turn);
    assert!(
        follow_up_turn
            .iter()
            .any(|event| event_type(event) == "message.completed"
                && event["data"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("follow up after helper cancel"))),
        "{follow_up_turn:#?}"
    );

    session.cancel().await;
}

#[tokio::test]
async fn consumes_a_cancel_with_a_stale_turn_guard_as_a_no_op_and_keeps_the_turn_running() {
    let fixture = create_wait_tool_runtime("turn-cancel-stale-guard", None).await;
    let token = "turn-cancel-stale-guard";
    let mut session = fixture
        .runtime
        .create_session(run_input(token, &format!("Use the {WAIT_TOOL_NAME} tool.")))
        .await;

    fixture
        .runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&session.command_token())),
        )
        .await;
    fixture.started().await;

    // A guard naming a turn the session has never run: the payload is consumed as a no-op — the
    // caller's cancel must never leak onto a turn they did not observe.
    cancel_via_command(&fixture.runtime, &session, json!({ "turnId": "turn_99" })).await;

    // The turn must still be cancellable afterwards: the skip loop re-arms the durable read
    // rather than consuming the hook.
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    assert_eq!(fixture.aborts(), 0);

    cancel_via_command(&fixture.runtime, &session, json!({ "turnId": "turn_0" })).await;

    let cancelled_turn = session.next_turn().await;

    assert_eq!(
        event_type(cancelled_turn.last().expect("an event")),
        "session.waiting"
    );
    assert_eq!(events_of(&cancelled_turn, "turn.cancelled").len(), 1);
    expect_no_failure_events(&cancelled_turn);
    assert_eq!(fixture.aborts(), 1);

    session.cancel().await;
}

#[tokio::test]
async fn treats_a_cancel_after_the_turn_settled_as_a_benign_no_op() {
    let runtime = TestRuntime::start(TestApp::named("turn-cancel-late")).await;
    let token = "turn-cancel-late";
    let mut session = runtime
        .create_session(run_input(token, "hello there"))
        .await;

    let first_turn = session.next_turn().await;
    assert_eq!(
        event_type(first_turn.last().expect("an event")),
        "session.waiting"
    );
    assert_eq!(events_of(&first_turn, "turn.completed").len(), 1);

    // Hook aliases can be observed out of order. Target the completed turn so a delayed
    // cancellation cannot apply to a follow-up, as in the client.
    let completed_turn_id = events_of(&first_turn, "turn.started")
        .into_iter()
        .next()
        .expect("turn.started")["data"]["turnId"]
        .as_str()
        .expect("turnId")
        .to_string();
    cancel_via_command(&runtime, &session, json!({ "turnId": completed_turn_id })).await;

    runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&format!("http:{token}"))),
        )
        .await;
    send(&runtime, token, "follow up after late cancel", None).await;

    let second_turn = session.next_turn().await;
    assert_eq!(
        event_type(second_turn.last().expect("an event")),
        "session.waiting"
    );
    assert_eq!(events_of(&second_turn, "turn.cancelled").len(), 0);
    expect_no_failure_events(&second_turn);
    assert!(
        second_turn
            .iter()
            .any(|event| event_type(event) == "message.completed"
                && event["data"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("follow up after late cancel"))),
        "{second_turn:#?}"
    );

    session.cancel().await;
}
