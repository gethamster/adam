//! 1:1 ports of eve's `runner.test.ts` `EveTUIRunner idle session follow` cases not already
//! ported in `run_loop_session_tests.rs`, driven through [`crate::runner::harness`] with tokio's
//! paused clock as eve's fake timers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};

use crate::prompt_commands::PromptCommandExtensionName;
use crate::runner::AgentTUIStreamEvent;
use crate::runner::harness::{
    Deferred, FakeEve, FakeHandler, FakeRenderer, FakeSession, FakeSetupFlow, PromptStep, Reply,
    events, held, options, outcome, ready, run, settle,
};

fn waiting() -> Value {
    json!({"type": "session.waiting", "data": {"continuationToken": "session-id", "wait": "next-user-message"}})
}

/// Advances the paused clock in small steps, letting every timer due along the way fire in
/// order (eve's `vi.advanceTimersByTimeAsync`).
async fn advance_by(total: Duration) {
    let step = Duration::from_millis(100);
    let mut elapsed = Duration::ZERO;
    while elapsed < total {
        tokio::time::advance(step).await;
        settle().await;
        elapsed += step;
    }
}

/// "does not start idle following when model setup has no session"
#[tokio::test(start_paused = true)]
async fn does_not_start_idle_following_when_model_setup_has_no_session() {
    let eve = FakeEve::new();
    let handler = FakeHandler::new(|_| ready(outcome("dismissed")));
    let renderer = FakeRenderer::new(Vec::new())
        .with_idle()
        .with_setup(FakeSetupFlow::new());
    let mut options = options(&renderer, eve.source(None, true), "Weather Agent");
    options.app_root = Some("/tmp/weather-agent".into());
    options.onboard = true;
    options.prompt_command_handler = Some(handler.clone());
    options.vercel_auth_status = Some(Arc::new(|_, _| {
        Box::pin(std::future::ready(Ok(
            crate::runner::VercelAuthStatus::Authenticated,
        )))
    }));
    run(options).await.expect("run");

    let handled = handler.handled.lock();
    assert_eq!(handled.len(), 1);
    assert_eq!(handled[0].0.name, PromptCommandExtensionName::Login);
    assert_eq!(handled[0].0.argument, "");
    assert!(handled[0].1, "the provider step is authorized");
    assert_eq!(renderer.log.lock().idle_streams, 0);
}

/// "renders background completion after two quiet minutes without another user message"
#[tokio::test(start_paused = true)]
async fn renders_background_completion_after_two_quiet_minutes_without_another_user_message() {
    let eve = FakeEve::new();
    let wake_events = vec![
        json!({"type": "turn.started", "data": {"sequence": 1, "turnId": "wake-turn"}}),
        json!({"type": "step.started", "data": {"modelId": "test-model", "sequence": 1, "stepIndex": 0, "turnId": "wake-turn"}}),
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "Alice's background review is ready for Bob.", "sequence": 1, "stepIndex": 0, "turnId": "wake-turn"}}),
        json!({"type": "turn.completed", "data": {"sequence": 1, "turnId": "wake-turn"}}),
        json!({"type": "session.waiting", "data": {"wait": "next-user-message"}}),
    ];
    let connections = Arc::new(AtomicUsize::new(0));
    let counted = connections.clone();
    let mut wake = Some(wake_events);
    let session = FakeSession::stub("session_test").on_stream(move |_| {
        let connection = counted.fetch_add(1, Ordering::SeqCst) + 1;
        if connection == 8
            && let Some(wake) = wake.take()
        {
            return ready(Reply::Events(events(wake)));
        }
        ready(Reply::Events(held(Vec::new())))
    });
    let prompt = Deferred::<Option<String>>::new();
    let renderer = FakeRenderer::new(vec![PromptStep::Await(prompt.wait())]).with_idle();
    let options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Research Agent",
    );
    let running = tokio::spawn(run(options));
    advance_by(Duration::from_secs(130)).await;

    assert!(connections.load(Ordering::SeqCst) >= 8);
    {
        let log = renderer.log.lock();
        assert!(log.idle_events.contains(&AgentTUIStreamEvent::TurnStart {
            turn_id: "wake-turn".into()
        }));
        assert!(log.idle_events.contains(&AgentTUIStreamEvent::StepStart {
            model_id: Some("test-model".into())
        }));
        assert!(
            log.idle_events
                .contains(&AgentTUIStreamEvent::AssistantComplete {
                    id: "text:wake-turn:0".into(),
                    text: Some("Alice's background review is ready for Bob.".into()),
                }),
            "{:?}",
            log.idle_events
        );
    }
    assert!(session.sends.lock().is_empty());

    prompt.resolve(None);
    running.await.expect("joins").expect("run");
    settle().await;
    let reads = eve.requests_to("/eve/v1/session/session_test/stream");
    assert!(
        reads.iter().all(|read| read
            .signal
            .as_ref()
            .is_some_and(|signal| signal.is_cancelled())),
        "every follow read was aborted"
    );
}

async fn stops_idle_following_at(boundary: &'static str) {
    let eve = FakeEve::new();
    let event = json!({"type": boundary, "data": {"sessionId": "session_test", "code": "SESSION_FAILED", "message": "Session ended."}});
    let event = if boundary == "session.completed" {
        json!({"type": "session.completed"})
    } else {
        event
    };
    let session = FakeSession::stub("session_test")
        .on_stream(move |_| ready(Reply::Events(events(vec![event.clone()]))));
    let prompt = Deferred::<Option<String>>::new();
    let renderer = FakeRenderer::new(vec![PromptStep::Await(prompt.wait())]).with_idle();
    let options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Research Agent",
    );
    let running = tokio::spawn(run(options));
    advance_by(Duration::from_secs(130)).await;
    assert_eq!(
        eve.requests_to("/eve/v1/session/session_test/stream").len(),
        1
    );
    prompt.resolve(None);
    running.await.expect("joins").expect("run");
}

/// "stops idle following at %s even while the prompt remains open" (session.completed)
#[tokio::test(start_paused = true)]
async fn stops_idle_following_at_session_completed_even_while_the_prompt_remains_open() {
    stops_idle_following_at("session.completed").await;
}

/// "stops idle following at %s even while the prompt remains open" (session.failed)
#[tokio::test(start_paused = true)]
async fn stops_idle_following_at_session_failed_even_while_the_prompt_remains_open() {
    stops_idle_following_at("session.failed").await;
}

/// "reconnects idle following when a transport stream ends before an approval arrives"
#[tokio::test(start_paused = true)]
async fn reconnects_idle_following_when_a_transport_stream_ends_before_an_approval_arrives() {
    let eve = FakeEve::new();
    let request_id = "task_123:approval-after-reconnect";
    let first_wake = vec![
        json!({"type": "message.appended", "data": {"messageDelta": "Still working.", "sequence": 1, "stepIndex": 0, "turnId": "progress-turn"}}),
        waiting(),
    ];
    let wake = vec![
        json!({"type": "input.requested", "data": {"sequence": 1, "stepIndex": 0, "turnId": "wake-turn", "requests": [{
            "action": {"callId": "call-1", "input": {"address": "connection/linear"}, "kind": "tool-call", "toolName": "selfmod__registry_add"},
            "display": "confirmation",
            "kind": "tool-approval",
            "options": [{"id": "approve", "label": "Approve"}, {"id": "cancel", "label": "Cancel"}],
            "prompt": "Approve tool call: selfmod__registry_add",
            "requestId": request_id,
        }]}}),
        waiting(),
    ];
    let stream_calls = Arc::new(AtomicUsize::new(0));
    let counted = stream_calls.clone();
    let session = FakeSession::stub("session_test").on_stream(move |call| {
        counted.store(call, Ordering::SeqCst);
        match call {
            1 => ready(Reply::Events(events(first_wake.clone()))),
            2 => ready(Reply::Events(held(wake.clone()))),
            _ => ready(Reply::Events(events(Vec::new()))),
        }
    });
    let prompt = Deferred::<Option<String>>::new();
    let fallback = prompt.clone();
    tokio::spawn(async move {
        crate::env::Sleeper::sleep(&crate::env::TokioSleeper, Duration::from_secs(1)).await;
        fallback.resolve(None);
    });
    let renderer = FakeRenderer::new(vec![PromptStep::Await(prompt.wait())])
        .with_idle()
        .interrupting()
        .approving(|_| false);
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Task Agent",
    ))
    .await
    .expect("run");

    assert!(stream_calls.load(Ordering::SeqCst) >= 2);
    let log = renderer.log.lock();
    let deltas: Vec<(String, String)> = log
        .idle_events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::AssistantDelta { id, delta } => Some((id.clone(), delta.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        deltas,
        vec![(
            "text:progress-turn:0".to_string(),
            "Still working.".to_string()
        )]
    );
    assert_eq!(log.approvals.len(), 1);
    assert_eq!(log.approvals[0].approval_id, request_id);
    assert_eq!(log.approvals[0].tool_name, "selfmod__registry_add");
}

/// "replaces a failed idle source exactly once before submitting the prompt"
#[tokio::test(start_paused = true)]
async fn replaces_a_failed_idle_source_exactly_once_before_submitting_the_prompt() {
    let eve = FakeEve::new();
    let failed = FakeSession::stub("session-a").on_stream(|_| {
        ready(Reply::Events(events(vec![
            json!({"type": "session.failed", "data": {
                "code": "SESSION_FAILED",
                "message": "idle source failed",
                "sessionId": "session-a",
            }}),
        ])))
    });
    let replacement = FakeSession::yielding("session-b", vec![json!({"type": "session.waiting"})]);
    eve.creates_session(&replacement);
    let prompt = Deferred::<Option<String>>::new();
    let resolve = prompt.clone();
    let renderer = FakeRenderer::new(vec![PromptStep::Await(prompt.wait())]).on_idle(move |_| {
        resolve.resolve(Some("hello after failure".into()));
    });
    run(options(&renderer, eve.source(Some(&failed), false), "eve"))
        .await
        .expect("run");

    assert_eq!(eve.creates.load(Ordering::SeqCst), 1);
    assert_eq!(replacement.sent_messages(), vec!["hello after failure"]);
    assert!(failed.sends.lock().is_empty());
}

/// "does not replace B for a stale idle failure from A"
#[tokio::test(start_paused = true)]
async fn does_not_replace_b_for_a_stale_idle_failure_from_a() {
    let eve = FakeEve::new();
    let failed = FakeSession::stub("session-a").on_stream(|_| {
        ready(Reply::Events(events(vec![
            json!({"type": "session.failed", "data": {
                "code": "SESSION_FAILED",
                "message": "idle source failed",
                "sessionId": "session-a",
            }}),
        ])))
    });
    let session_b = FakeSession::yielding("session-b", vec![json!({"type": "session.waiting"})]);
    eve.creates_session(&session_b);
    let first_prompt = Deferred::<Option<String>>::new();
    let resolve = first_prompt.clone();
    let renderer = FakeRenderer::new(vec![
        PromptStep::Await(first_prompt.wait()),
        PromptStep::Submit("hello on B".into()),
    ])
    .on_idle(move |_| resolve.resolve(Some("/reset".into())));
    run(options(&renderer, eve.source(Some(&failed), false), "eve"))
        .await
        .expect("run");

    assert_eq!(failed.resets.load(Ordering::SeqCst), 1);
    assert_eq!(eve.creates.load(Ordering::SeqCst), 1);
    assert_eq!(session_b.sent_messages(), vec!["hello on B"]);
}
