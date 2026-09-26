//! 1:1 port of eve's `registryHandoffAddress` runner case that gates a child session's stream
//! on the idle prompt, driven through [`crate::runner::harness`].

use std::sync::Arc;

use serde_json::json;

use crate::prompt_commands::PromptCommandExtensionName;
use crate::runner::harness::{
    Deferred, FakeEve, FakeHandler, FakeRenderer, FakeSession, PromptStep, RecordingView, Reply,
    events, options, ready, run,
};

/// "suspends the idle prompt before opening a subagent registry handoff"
#[tokio::test(start_paused = true)]
async fn suspends_the_idle_prompt_before_opening_a_subagent_registry_handoff() {
    let eve = FakeEve::new();
    let idle_prompt_started = Deferred::<()>::new();
    let registry_add = json!({"callId": "registry-add", "input": {"address": "channel/slack"}, "kind": "tool-call", "toolName": "registry_add"});
    let started = idle_prompt_started.clone();
    let first_child_read = vec![
        json!({"type": "actions.requested", "data": {"actions": [registry_add], "sequence": 1, "stepIndex": 0, "turnId": "child-turn"}}),
        json!({"type": "input.requested", "data": {"requests": [{
            "action": registry_add,
            "display": "confirmation",
            "kind": "tool-approval",
            "options": [{"id": "approve", "label": "Approve"}, {"id": "cancel", "label": "Cancel"}],
            "prompt": "Approve tool call: registry_add",
            "requestId": "approval-1",
        }], "sequence": 2, "stepIndex": 0, "turnId": "child-turn"}}),
        json!({"type": "session.waiting", "data": {"continuationToken": "child-session", "wait": "next-user-message"}}),
    ];
    let second_child_read = vec![
        json!({"type": "actions.requested", "data": {"actions": [registry_add], "sequence": 3, "stepIndex": 0, "turnId": "child-turn"}}),
        json!({"type": "action.result", "data": {"result": {
            "callId": "registry-add",
            "kind": "tool-result",
            "output": {"status": "needs-terminal", "address": "channel/slack"},
            "toolName": "registry_add",
        }, "sequence": 4, "status": "completed", "stepIndex": 0, "turnId": "child-turn"}}),
        json!({"type": "session.completed"}),
    ];
    let mut first = Some(first_child_read);
    let mut second = Some(second_child_read);
    eve.attach(&FakeSession::stub("child-session").on_stream(move |call| {
        if call == 1 {
            return ready(Reply::Events(events(first.take().unwrap_or_default())));
        }
        let turn = second.take().unwrap_or_default();
        let started = started.clone();
        Box::pin(async move {
            started.wait().await;
            Reply::Events(events(turn))
        })
    }));
    let session = FakeSession::yielding(
        "session_test",
        vec![
            json!({"type": "subagent.called", "data": {
                "callId": "selfmod-call",
                "childSessionId": "child-session",
                "childStreamPath": "/eve/v1/session/child-session/stream",
                "name": "self-modification__agent",
                "sequence": 0,
                "turnId": "parent-turn",
            }}),
            json!({"type": "turn.completed", "data": {"sequence": 1, "turnId": "parent-turn"}}),
            json!({"type": "session.waiting", "data": {"continuationToken": "parent-session", "wait": "next-user-message"}}),
        ],
    );
    let prompt_started = idle_prompt_started.clone();
    let renderer = FakeRenderer::new(vec![
        PromptStep::Submit("add slack".into()),
        // The second prompt opens idle; the runner's suspension rejects it.
        PromptStep::Await(Box::pin(async move {
            prompt_started.resolve(());
            std::future::pending::<Option<String>>().await
        })),
    ])
    .interrupting()
    .with_view(Arc::new(RecordingView::default()));
    let handler = FakeHandler::new(|_| {
        ready(crate::prompt_command_handler::PromptCommandOutcome {
            message: Some("Slack setup completed.".into()),
            tone: Some(crate::prompt_command_handler::PromptCommandTone::Success),
            summary: None,
            effect: None,
            cancelled: false,
        })
    });
    let mut options = options(&renderer, eve.source(Some(&session), true), "Weather Agent");
    options.app_root = Some("/tmp/weather-agent".into());
    options.prompt_command_handler = Some(handler.clone());
    run(options).await.expect("run");

    let reads = eve.requests_to("/eve/v1/session/child-session/stream");
    assert!(reads.len() >= 2, "{reads:?}");
    assert_eq!(reads[1].param("startIndex").as_deref(), Some("3"));
    let handled = handler.handled.lock();
    assert_eq!(handled.len(), 1);
    assert_eq!(handled[0].0.name, PromptCommandExtensionName::Add);
    assert_eq!(handled[0].0.argument, "channel/slack");
    assert_eq!(handled[0].2, "Add to your agent");
    assert_eq!(renderer.log.lock().suspends, 1);
}
