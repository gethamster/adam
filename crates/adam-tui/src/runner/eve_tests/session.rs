//! 1:1 ports of eve's `runner.test.ts` session-lifecycle cases (`EveTUIRunner terminal-failure
//! recovery`, `delayed dev build errors`, `mid-turn message queue`, `session id reporting`,
//! `native continuation state`, `reused step indexes`, `replay guards`), driven through the
//! fake eve server in [`crate::runner::harness`].

use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures::StreamExt;
use serde_json::{Value, json};

use crate::runner::harness::{
    Deferred, EventStream, FakeEve, FakeRenderer, FakeSession, PromptStep, Reply, TurnFn, events,
    options, ready, run,
};
use crate::runner::{
    AgentTUIInputDisplay, AgentTUIInputQuestionResponse, AgentTUIStreamEvent, AgentTUIStreamOutcome,
};

fn waiting() -> Value {
    json!({"type": "session.waiting", "data": {"continuationToken": "session-id", "wait": "next-user-message"}})
}

/// A turn stream that yields `before`, waits for `gate`, then yields `after`.
fn gated(before: Vec<Value>, gate: Arc<Deferred<()>>, after: Vec<Value>) -> TurnFn {
    Box::new(move || {
        let stream: EventStream = Box::pin(async_stream::stream! {
            for event in before {
                yield event;
            }
            gate.wait().await;
            for event in after {
                yield event;
            }
        });
        stream
    })
}

// ---- EveTUIRunner terminal-failure recovery ----------------------------------------------------

/// "starts a fresh session and posts a notice after session.failed"
#[tokio::test(start_paused = true)]
async fn starts_a_fresh_session_and_posts_a_notice_after_session_failed() {
    let eve = FakeEve::new();
    let failing = FakeSession::yielding(
        "session_test",
        vec![
            json!({"type": "session.failed", "data": {"code": "HookConflictError", "message": "HookConflictError: token in use"}}),
        ],
    );
    let recovered = FakeSession::yielding("session_recovered", Vec::new());
    eve.creates_session(&recovered);
    let renderer = FakeRenderer::submitting(&["what else can you do"]);
    run(options(
        &renderer,
        eve.source(Some(&failing), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    // Exactly one recovery: the failed session ran only its (failing) turn, and the
    // replacement is created lazily by the next prompt, which never comes.
    assert_eq!(eve.creates.load(Ordering::SeqCst), 0);
    assert_eq!(failing.sends.lock().len(), 1);
    assert!(recovered.sends.lock().is_empty());
    // adapted: eve's fake renderer has no `renderSessionBoundary`, so eve falls back to the
    // plain "Session ended — started a new session." notice; adam's renderer contract always
    // carries the boundary, which is what eve renders when the member exists.
    let log = renderer.log.lock();
    assert_eq!(log.boundaries, 1);
    assert!(log.notices.is_empty(), "{:?}", log.notices);
}

/// "preserves the session and posts a notice when the stream ends without a boundary"
#[tokio::test(start_paused = true)]
async fn preserves_the_session_and_posts_a_notice_when_the_stream_ends_without_a_boundary() {
    let eve = FakeEve::new();
    let stranded = FakeSession::yielding(
        "session_test",
        vec![json!({"type": "turn.started", "data": {}})],
    );
    let renderer = FakeRenderer::submitting(&["run something long"]);
    run(options(
        &renderer,
        eve.source(Some(&stranded), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    assert_eq!(eve.creates.load(Ordering::SeqCst), 0);
    let log = renderer.log.lock();
    assert_eq!(log.notices.len(), 1, "{:?}", log.notices);
    assert!(log.notices[0].contains("Lost"));
    assert!(!log.notices[0].contains("new session"));
    assert_eq!(log.boundaries, 0);
}

/// "starts a fresh session when the user interrupts a turn mid-stream"
#[tokio::test(start_paused = true)]
async fn starts_a_fresh_session_when_the_user_interrupts_a_turn_mid_stream() {
    let eve = FakeEve::new();
    let interrupted = FakeSession::yielding(
        "session_test",
        vec![json!({"type": "turn.started", "data": {}})],
    );
    let replacement = FakeSession::yielding("session_replacement", Vec::new());
    eve.creates_session(&replacement);
    let renderer = FakeRenderer::submitting(&["run something long"]).on_stream(|result| {
        let abort = result.abort.clone();
        let mut events = result.events;
        Box::pin(async move {
            if events.next().await.is_some() {
                abort.expect("abortable")();
            }
            AgentTUIStreamOutcome::Completed
        })
    });
    run(options(
        &renderer,
        eve.source(Some(&interrupted), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    assert_eq!(eve.creates.load(Ordering::SeqCst), 0);
    let log = renderer.log.lock();
    assert_eq!(log.notices.len(), 1, "{:?}", log.notices);
    assert!(log.notices[0].contains("new session"));
    assert!(log.notices[0].contains("may still be running"));
}

// ---- EveTUIRunner delayed dev build errors -----------------------------------------------------

/// "flushes delayed dev build errors before dispatching a user prompt"
#[tokio::test(start_paused = true)]
async fn flushes_delayed_dev_build_errors_before_dispatching_a_user_prompt() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", vec![json!({"type": "session.waiting"})]);
    let renderer = FakeRenderer::submitting(&["hello"]);
    let log = renderer.log.clone();
    session.on_post(move |_| {
        log.lock().calls.push("send".into());
        None
    });
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    let log = renderer.log.lock();
    let order: Vec<&str> = log
        .calls
        .iter()
        .map(String::as_str)
        .filter(|call| matches!(*call, "flush" | "send"))
        .collect();
    assert_eq!(order, vec!["flush", "send"]);
    assert_eq!(log.flushes, 1);
}

/// "does not flush delayed dev build errors for local slash commands"
#[tokio::test(start_paused = true)]
async fn does_not_flush_delayed_dev_build_errors_for_local_slash_commands() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", vec![json!({"type": "session.waiting"})]);
    let renderer = FakeRenderer::submitting(&["/help"]);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");
    assert_eq!(renderer.log.lock().flushes, 0);
}

// ---- EveTUIRunner mid-turn message queue -------------------------------------------------------

/// "submits the queued prompt as the next turn without reading the prompt"
#[tokio::test(start_paused = true)]
async fn submits_the_queued_prompt_as_the_next_turn_without_reading_the_prompt() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", vec![json!({"type": "session.waiting"})]);
    let renderer = FakeRenderer::submitting(&["hello"]).queueing(&["queued follow-up"]);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    assert_eq!(session.sent_messages(), vec!["hello", "queued follow-up"]);
    assert_eq!(session.sends.lock()[1]["turnPolicy"], json!("queue"));
    // The drained prompt bypasses the interactive prompt read entirely.
    assert_eq!(renderer.log.lock().prompt_reads.len(), 2);
}

/// "does not drain the queue when the stream ends without a turn boundary"
#[tokio::test(start_paused = true)]
async fn does_not_drain_the_queue_when_the_stream_ends_without_a_turn_boundary() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", Vec::new());
    let renderer = FakeRenderer::submitting(&["hello"]).queueing(&["should stay queued"]);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    // The lost-stream turn keeps queued input for the prompt's draft restore.
    assert!(
        !renderer
            .log
            .lock()
            .calls
            .contains(&"take_queued_prompt".to_string())
    );
    assert_eq!(session.sends.lock().len(), 1);
}

/// "retries a cancel that raced turn dispatch and scopes it once the turn id is known"
#[tokio::test(start_paused = true)]
async fn retries_a_cancel_that_raced_turn_dispatch_and_scopes_it_once_the_turn_id_is_known() {
    let eve = FakeEve::new();
    let gate = Deferred::new();
    let session = FakeSession::scripted(
        "session_test",
        vec![gated(
            vec![json!({"type": "turn.started", "data": {"turnId": "turn-1", "sequence": 1}})],
            gate.clone(),
            vec![
                json!({"type": "turn.cancelled", "data": {"turnId": "turn-1", "sequence": 2}}),
                json!({"type": "session.waiting"}),
            ],
        )],
    );
    let cancel_gate = gate.clone();
    let mut cancels = 0;
    session.on_cancel(move |_| {
        cancels += 1;
        if cancels >= 2 {
            cancel_gate.resolve(());
            ready(Reply::Json(
                200,
                json!({"ok": true, "status": "accepted", "sessionId": "session_test"}),
            ))
        } else {
            // The first request arrived before the owner began the turn.
            ready(Reply::Json(
                200,
                json!({"ok": true, "status": "no_active_turn"}),
            ))
        }
    });
    let renderer = FakeRenderer::submitting(&["hello"]).on_stream(|result| {
        // Esc lands before the first stream event arrives.
        (result.cancel.clone().expect("cancellable"))();
        let mut events = result.events;
        Box::pin(async move {
            let mut seen = Vec::new();
            while let Some(event) = events.next().await {
                seen.push(event);
            }
            assert!(
                seen.contains(&AgentTUIStreamEvent::TurnCancelled),
                "{seen:?}"
            );
            AgentTUIStreamOutcome::Completed
        })
    });
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    let cancels = session.cancels.lock().clone();
    assert_eq!(cancels.len(), 2, "{cancels:?}");
    // An early key waits for this dispatch's first turn. A no-active-turn race retries
    // that same exact owner instead of sending an unscoped cancellation.
    assert_eq!(cancels[0]["turnId"], json!("turn-1"));
    assert_eq!(cancels[1]["turnId"], json!("turn-1"));
}

/// "drops a cancel request that arrives after the turn boundary"
#[tokio::test(start_paused = true)]
async fn drops_a_cancel_request_that_arrives_after_the_turn_boundary() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding(
        "session_test",
        vec![
            json!({"type": "turn.started", "data": {"turnId": "turn-1", "sequence": 1}}),
            json!({"type": "session.waiting"}),
        ],
    );
    let renderer = FakeRenderer::submitting(&["hello"]).on_stream(|result| {
        let cancel = result.cancel.clone().expect("cancellable");
        let mut events = result.events;
        Box::pin(async move {
            while events.next().await.is_some() {}
            // An Esc landing exactly as the boundary settles has nothing left to cancel.
            cancel();
            AgentTUIStreamOutcome::Completed
        })
    });
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");
    crate::runner::harness::settle().await;
    assert!(session.cancels.lock().is_empty());
}

// ---- EveTUIRunner session id reporting ---------------------------------------------------------

/// "pushes the accepted session id and keeps it sticky across /reset"
#[tokio::test(start_paused = true)]
async fn pushes_the_accepted_session_id_and_keeps_it_sticky_across_reset() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", vec![json!({"type": "session.waiting"})]);
    let renderer = FakeRenderer::submitting(&["hello", "/reset"]);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");
    assert_eq!(renderer.log.lock().session_ids, vec!["session_test"]);
}

/// "keeps the interrupted session's id for the parting line after Ctrl-C recovery"
#[tokio::test(start_paused = true)]
async fn keeps_the_interrupted_sessions_id_for_the_parting_line_after_ctrl_c_recovery() {
    let eve = FakeEve::new();
    let gate = Deferred::new();
    let session = FakeSession::scripted(
        "session_interrupted",
        vec![gated(
            vec![json!({"type": "turn.started", "data": {"turnId": "turn-1", "sequence": 1}})],
            gate.clone(),
            Vec::new(),
        )],
    );
    let renderer = FakeRenderer::submitting(&["hello"]).on_stream(move |result| {
        // Ctrl-C: abort the turn without draining the stream.
        (result.abort.clone().expect("abortable"))();
        gate.resolve(());
        Box::pin(async { AgentTUIStreamOutcome::Completed })
    });
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    let log = renderer.log.lock();
    assert_eq!(log.session_ids, vec!["session_interrupted"]);
    assert!(
        log.notices
            .iter()
            .any(|text| text.contains("started a new session")),
        "{:?}",
        log.notices
    );
}

// ---- EveTUIRunner native continuation state ----------------------------------------------------

fn approval_request(request_id: &str) -> Value {
    json!({"type": "input.requested", "data": {"requests": [{
        "action": {"callId": "call-1", "input": {"city": "SF"}, "kind": "tool-call", "toolName": "get_weather"},
        "display": "confirmation",
        "kind": "tool-approval",
        "options": [{"id": "approve", "label": "Approve"}, {"id": "cancel", "label": "Cancel"}],
        "prompt": "Approve get_weather?",
        "requestId": request_id,
    }]}})
}

/// "continues an input request from eve-native turn state"
#[tokio::test(start_paused = true)]
async fn continues_an_input_request_from_eve_native_turn_state() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding_turns(
        "session_test",
        vec![
            vec![approval_request("request-1"), waiting()],
            vec![waiting()],
        ],
    );
    let renderer = FakeRenderer::submitting(&["approve this"]);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    assert_eq!(session.sent_messages(), vec!["approve this"]);
    assert_eq!(session.sends.lock()[0]["turnPolicy"], json!("queue"));
    let responds = session.responds.lock().clone();
    assert_eq!(responds.len(), 1);
    assert_eq!(
        responds[0]["inputResponses"],
        json!([{"optionId": "approve", "requestId": "request-1"}])
    );
}

async fn session_limit_continuation(chosen: &'static str) {
    let eve = FakeEve::new();
    let session = FakeSession::yielding_turns(
        "session_test",
        vec![
            vec![
                json!({"type": "input.requested", "data": {"requests": [{
                    "action": {"callId": "wrun_1:limit:input:19093", "input": {"kind": "input", "limit": 10_000, "usedTokens": 19_093}, "kind": "tool-call", "toolName": "session_limit_continuation"},
                    "allowFreeform": false,
                    "display": "confirmation",
                    "kind": "session-limit",
                    "options": [{"id": "continue", "label": "Approve"}, {"id": "stop", "label": "Stop"}],
                    "prompt": "This session has hit the input-token limit (10K) per session.",
                    "requestId": "wrun_1:limit:input:19093",
                }]}}),
                waiting(),
            ],
            vec![waiting()],
        ],
    );
    let renderer = FakeRenderer::submitting(&["keep going"]).answering(move |_| {
        Some(AgentTUIInputQuestionResponse {
            option_id: Some(chosen.to_string()),
            text: None,
        })
    });
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Limit Agent",
    ))
    .await
    .expect("run");

    // Renders in the question pane with the prompt copy and labeled options — never through
    // the y/n tool-approval flow.
    let log = renderer.log.lock();
    assert!(log.approvals.is_empty());
    assert_eq!(log.questions.len(), 1);
    let question = &log.questions[0];
    assert_eq!(question.display, AgentTUIInputDisplay::Select);
    assert_eq!(
        question.prompt,
        "This session has hit the input-token limit (10K) per session."
    );
    let options: Vec<(&str, &str)> = question
        .options
        .iter()
        .map(|option| (option.id.as_str(), option.label.as_str()))
        .collect();
    assert_eq!(options, vec![("continue", "Approve"), ("stop", "Stop")]);
    assert_eq!(
        session.responds.lock()[0]["inputResponses"],
        json!([{"optionId": chosen, "requestId": "wrun_1:limit:input:19093"}])
    );
}

/// "renders a session-limit continuation as a question and submits $chosenOptionId" (continue)
#[tokio::test(start_paused = true)]
async fn renders_a_session_limit_continuation_as_a_question_and_submits_continue() {
    session_limit_continuation("continue").await;
}

/// "renders a session-limit continuation as a question and submits $chosenOptionId" (stop)
#[tokio::test(start_paused = true)]
async fn renders_a_session_limit_continuation_as_a_question_and_submits_stop() {
    session_limit_continuation("stop").await;
}

// ---- EveTUIRunner reused step indexes / replay guards ------------------------------------------

/// "renders the post-subagent message that the harness emits under a reused stepIndex"
#[tokio::test(start_paused = true)]
async fn renders_the_post_subagent_message_that_the_harness_emits_under_a_reused_step_index() {
    let eve = FakeEve::new();
    let step = |finish: Option<&str>| match finish {
        None => {
            json!({"type": "step.started", "data": {"sequence": 0, "stepIndex": 0, "turnId": "t0"}})
        }
        Some(reason) => {
            json!({"type": "step.completed", "data": {"finishReason": reason, "sequence": 0, "stepIndex": 0, "turnId": "t0", "usage": {}}})
        }
    };
    let message = |text: &str, reason: &str| {
        vec![
            json!({"type": "message.appended", "data": {"messageDelta": text, "sequence": 0, "stepIndex": 0, "turnId": "t0"}}),
            json!({"type": "message.completed", "data": {"finishReason": reason, "message": text, "sequence": 0, "stepIndex": 0, "turnId": "t0"}}),
        ]
    };
    let mut turn = vec![step(None)];
    turn.extend(message("I'll call the subagent.", "tool-calls"));
    turn.push(step(Some("tool-calls")));
    turn.push(step(None));
    turn.extend(message("The subagent returned TOKEN-123.", "stop"));
    turn.push(json!({"type": "turn.completed", "data": {"sequence": 0, "turnId": "t0"}}));
    turn.push(waiting());
    let session = FakeSession::yielding("session_test", turn);
    let renderer = FakeRenderer::submitting(&["delegate to the subagent"]);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    let log = renderer.log.lock();
    let deltas: Vec<(&str, &str)> = log
        .stream_events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::AssistantDelta { id, delta } => {
                Some((id.as_str(), delta.as_str()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(deltas.len(), 2, "{deltas:?}");
    // Distinct block ids — the second message is its own generation/block.
    assert_ne!(deltas[0].0, deltas[1].0);
    assert_eq!(deltas[0].1, "I'll call the subagent.");
    assert_eq!(deltas[1].1, "The subagent returned TOKEN-123.");
    let completes = log
        .stream_events
        .iter()
        .filter(|event| matches!(event, AgentTUIStreamEvent::AssistantComplete { .. }))
        .count();
    assert_eq!(completes, 2);
}

/// "renders every call in a 100-way bash fan-out with identical input"
#[tokio::test(start_paused = true)]
async fn renders_every_call_in_a_100_way_bash_fan_out_with_identical_input() {
    let eve = FakeEve::new();
    let sentence = (1..=100)
        .map(|index| format!("word-{index}"))
        .collect::<Vec<_>>()
        .join(" ");
    let command = format!("printf '%s\\n' '{sentence}'");
    let mut turn: Vec<Value> = (1..=100)
        .map(|index| {
            json!({"type": "actions.requested", "data": {"actions": [{
                "callId": format!("bash-{index}"),
                "input": {"command": command},
                "kind": "tool-call",
                "toolName": "bash",
            }], "sequence": 0, "stepIndex": 0, "turnId": "turn_0"}})
        })
        .collect();
    turn.push(waiting());
    let session = FakeSession::yielding("session_test", turn);
    let renderer = FakeRenderer::submitting(&["run the fan-out"]);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    let ids: Vec<String> = renderer
        .log
        .lock()
        .stream_events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::ToolCall { tool_call_id, .. } => Some(tool_call_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        ids,
        (1..=100)
            .map(|index| format!("bash-{index}"))
            .collect::<Vec<_>>()
    );
}

/// Keeps `events` referenced for helpers only some tests use.
#[allow(dead_code)]
fn unused_helpers() -> Vec<crate::runner::harness::EventStream> {
    vec![events(Vec::new())]
}

/// Keeps `PromptStep` referenced for helpers only some tests use.
#[allow(dead_code)]
fn unused_step() -> PromptStep {
    PromptStep::Close
}
