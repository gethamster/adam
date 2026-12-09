//! In-turn summary failures settle once without replaying the durable step or turn model.
//! Summary calls currently have one attempt; these cases do not introduce a retry policy.

use super::manual_compaction::{is_summary, summary_requests, user};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct NoRetryClock {
    sleeps: PlMutex<Vec<u64>>,
}

impl crate::types::HarnessClock for NoRetryClock {
    fn now_ms(&self) -> u64 {
        1_767_225_600_000
    }
    fn sleep(&self, ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
        self.sleeps.lock().push(ms);
        Box::pin(async {})
    }
    fn random_unit(&self) -> f64 {
        0.5
    }
}

fn compaction_session() -> HarnessSession {
    let mut session = test_session();
    session.history = vec![
        user("Original requester instruction"),
        ModelMessage::assistant_text("Earlier progress"),
    ]
    .into();
    session.compaction.last_known_input_tokens = Some(150_000);
    session.compaction.last_known_prompt_message_count = Some(session.history.len());
    session.compaction.recent_window_size = 1;
    session
}

fn requester_context() -> adam_context::SharedContext {
    let ctx = test_context();
    let auth: adam_protocol::SessionAuthContext = serde_json::from_value(json!({
        "authenticator":"fixture", "principalId":"alice", "principalType":"user", "attributes":{}
    }))
    .unwrap();
    ctx.lock()
        .set(&adam_context::keys::AUTH_KEY, Some(auth.clone()));
    let mut bound = ctx
        .lock()
        .get(&adam_context::keys::SESSION_KEY)
        .cloned()
        .unwrap();
    bound.auth.current = Some(auth);
    ctx.lock().set(&adam_context::keys::SESSION_KEY, bound);
    ctx
}

fn assert_requester() {
    assert_eq!(
        adam_context::current_context()
            .unwrap()
            .lock()
            .get(&adam_context::keys::AUTH_KEY)
            .cloned()
            .flatten()
            .unwrap()
            .principal_id,
        "alice"
    );
}

fn event_count(collector: &EventCollector, kind: &str) -> usize {
    collector
        .types()
        .iter()
        .filter(|event| **event == kind)
        .count()
}

#[tokio::test]
async fn summary_failure_containment_preserves_input_and_allows_a_new_message_without_replay() {
    for status in [429, 400] {
        let summaries = StdArc::new(AtomicUsize::new(0));
        let observed_summaries = summaries.clone();
        let turn_calls = StdArc::new(AtomicUsize::new(0));
        let observed_turns = turn_calls.clone();
        let model = ScriptedModel::new(move |request, _| {
            assert_requester();
            if is_summary(request) {
                if observed_summaries.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(api_error(status, "Summary request failed"));
                }
                return Ok(reply("Earlier progress checkpoint", FinishReason::Stop));
            }
            let turn = observed_turns.fetch_add(1, Ordering::SeqCst);
            assert!(
                serde_json::to_string(&request.messages)
                    .unwrap()
                    .contains("short follow-up")
            );
            if turn == 0 {
                return Ok(vec![
                    tool_call("recovered-effect", "mark", json!({})),
                    finish(FinishReason::ToolCalls, usage(10, 1)),
                ]);
            }
            Ok(reply("Recovered", FinishReason::Stop))
        });
        let collector = EventCollector::new();
        let effects = StdArc::new(AtomicUsize::new(0));
        let executed = effects.clone();
        let mut tool = inline_tool("mark", json!("marked"));
        tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
            assert_requester();
            executed.fetch_add(1, Ordering::SeqCst);
            async { Ok(ToolOutcome::Value(json!("marked"))) }
        }));
        let clock = StdArc::new(NoRetryClock::default());
        let mut config = scripted_config(
            RunMode::Conversation,
            tool_map(vec![tool]),
            &model,
            &collector,
        );
        config.clock = clock.clone();
        let harness = ToolLoopHarness::new(config);
        let initial = compaction_session();
        let original_history = initial.history.clone();
        let failed = adam_context::scoped(
            requester_context(),
            harness.run_step(initial, Some(user_input("retained failed input"))),
        )
        .await
        .expect("summary failure settles the turn, not the durable step");
        assert!(failed.next.is_park());
        assert!(
            failed
                .settled_turn
                .as_ref()
                .is_some_and(|turn| turn.is_error == Some(true))
        );
        assert_eq!(
            &failed.session.history[..original_history.len()],
            original_history.as_slice()
        );
        assert_eq!(
            failed
                .session
                .history
                .iter()
                .filter(|message| **message == user("retained failed input"))
                .count(),
            1
        );
        assert!(
            !history_json(&failed.session)
                .to_string()
                .contains("context.compaction")
        );
        assert_eq!(summaries.load(Ordering::SeqCst), 1);
        assert_eq!(turn_calls.load(Ordering::SeqCst), 0);
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert!(
            clock.sleeps.lock().is_empty(),
            "no summary or ordinary reissue backoff"
        );
        for kind in [
            "compaction.requested",
            "step.failed",
            "turn.failed",
            "session.waiting",
        ] {
            assert_eq!(event_count(&collector, kind), 1, "{kind}, status {status}");
        }
        for kind in [
            "compaction.completed",
            "session.failed",
            "session.completed",
            "action.result",
        ] {
            assert_eq!(event_count(&collector, kind), 0, "{kind}, status {status}");
        }
        // Model-call starts are instrumentation metadata, not a public stream event.
        // Inspect actual requests to prove compaction never entered the ordinary model.
        assert_eq!(model.calls(), 1);
        assert_eq!(summary_requests(&model).len(), 1);
        let reopened: HarnessSession =
            serde_json::from_value(serde_json::to_value(&failed.session).unwrap()).unwrap();
        collector.clear();
        let recovered_context = requester_context();
        let mut recovered = adam_context::scoped(
            recovered_context.clone(),
            harness.run_step(reopened, Some(user_input("short follow-up"))),
        )
        .await
        .unwrap();
        while recovered.next.is_continue() {
            assert!(
                turn_calls.load(Ordering::SeqCst) < 3,
                "recovery must finish"
            );
            recovered = adam_context::scoped(
                recovered_context.clone(),
                harness.run_step(recovered.session, None),
            )
            .await
            .unwrap();
        }
        assert_eq!(turn_calls.load(Ordering::SeqCst), 2);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        assert_eq!(event_count(&collector, "action.result"), 1);
        assert_eq!(summaries.load(Ordering::SeqCst), 2);
        assert_eq!(summary_requests(&model).len(), 2);
        assert_eq!(event_count(&collector, "turn.failed"), 0);
        assert_eq!(event_count(&collector, "step.started"), 2);
        assert_eq!(
            recovered
                .session
                .history
                .iter()
                .filter(|message| **message == user("short follow-up"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn summary_failure_containment_preserves_task_failure_policy_without_durable_rethrow() {
    for status in [429, 400] {
        let model = ScriptedModel::new(move |request, _| {
            assert!(
                is_summary(request),
                "no ordinary provider call after failed summary"
            );
            Err(api_error(status, "Summary request failed"))
        });
        let collector = EventCollector::new();
        let config = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
        let failed = adam_context::scoped(
            requester_context(),
            ToolLoopHarness::new(config).run_step(
                compaction_session(),
                Some(user_input("retained task input")),
            ),
        )
        .await
        .expect("the existing task policy returns Done, not durable replay");
        assert!(matches!(failed.next, StepNext::Done(_)));
        assert_eq!(model.calls(), 1);
        assert_eq!(event_count(&collector, "step.failed"), 1);
        assert!(
            failed
                .session
                .history
                .contains(&user("retained task input"))
        );
    }
}

#[tokio::test]
async fn summary_failure_containment_checks_parent_cancellation_before_the_recorded_summary_error()
{
    let abort = CancelToken::new();
    let cancel = abort.clone();
    let model = ScriptedModel::new(move |request, _| {
        assert!(is_summary(request));
        cancel.cancel();
        Err(api_error(429, "Summary raced cancellation"))
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.abort = Some(abort);
    let error = adam_context::scoped(
        requester_context(),
        ToolLoopHarness::new(config)
            .run_step(compaction_session(), Some(user_input("cancelled input"))),
    )
    .await
    .unwrap_err();
    assert!(
        crate::turn_cancellation::is_turn_cancellation(&error),
        "{error:?}"
    );
    assert_eq!(model.calls(), 1);
    assert_eq!(event_count(&collector, "turn.failed"), 0);
    assert_eq!(event_count(&collector, "step.failed"), 0);
}

#[tokio::test]
async fn summary_failure_containment_keeps_critical_boundary_priority_over_parent_cancellation() {
    let abort = CancelToken::new();
    let cancel = abort.clone();
    let model =
        ScriptedModel::new(|_, _| panic!("critical compaction boundary failed before provider"));
    let collector = EventCollector::new();
    let emit = collector.emit_fn();
    let mut config = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
    config.abort = Some(abort);
    config.handle_event = Some(StdArc::new(move |event, snapshot| {
        if matches!(event, StreamEventBody::CompactionRequested(_)) {
            cancel.cancel();
            return Box::pin(async {
                Err(HarnessError::boundary_hook(HarnessError::message(
                    "critical compaction boundary",
                )))
            });
        }
        emit(event, snapshot)
    }));
    let result = adam_context::scoped(
        requester_context(),
        ToolLoopHarness::new(config)
            .run_step(compaction_session(), Some(user_input("boundary input"))),
    )
    .await
    .unwrap();
    assert!(matches!(result.next, StepNext::Done(_)));
    assert_eq!(model.calls(), 0);
    assert_eq!(event_count(&collector, "step.failed"), 1);
}
