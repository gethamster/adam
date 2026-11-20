//! A fresh budget answer is a decision, not part of the queued work it releases.
use super::*;
use crate::pending_input_batches::get_deferred_step_input;
use crate::turn_tag_state::get_turn_usage_state;
use adam_context::keys::{AUTH_KEY, SESSION_KEY};
use adam_protocol::{SessionAuthContext, UserMessageContent};
use std::sync::atomic::{AtomicUsize, Ordering};

const INITIAL: &str = "Initial limited request";
const QUEUED: &str = "Queued review due Friday";

fn actor() -> SessionAuthContext {
    serde_json::from_value(json!({"authenticator":"fixture","principalId":"alice","principalType":"user","attributes":{}})).unwrap()
}
fn context() -> adam_context::SharedContext {
    let context = test_context();
    context.lock().set(&AUTH_KEY, Some(actor()));
    let mut session = context.lock().get(&SESSION_KEY).unwrap().clone();
    session.auth.current = Some(actor());
    context.lock().set_virtual_context(&SESSION_KEY, session);
    context
}
fn user_texts(messages: &[ModelMessage]) -> Vec<&str> {
    messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::User {
                content: UserMessageContent::Text(text),
                ..
            } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_fresh_budget_answer_releases_queued_work_once_without_entering_model_history() {
    for native_text in [false, true] {
        let effects = StdArc::new(AtomicUsize::new(0));
        let performed = effects.clone();
        let mut tool = inline_tool("mark", json!("done"));
        tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
            assert_eq!(
                adam_context::current_context()
                    .unwrap()
                    .lock()
                    .get(&AUTH_KEY)
                    .cloned()
                    .flatten()
                    .unwrap()
                    .principal_id,
                "alice"
            );
            performed.fetch_add(1, Ordering::SeqCst);
            async { Ok(ToolOutcome::Value(json!("done"))) }
        }));
        let model = ScriptedModel::new(|request, index| {
            let texts = user_texts(&request.messages);
            assert_eq!(texts.iter().filter(|text| **text == QUEUED).count(), 1);
            assert!(!texts.contains(&"approve"));
            assert!(!texts.iter().any(|text| text.contains("DISPLAY decision")));
            assert!(
                texts.iter().position(|text| *text == INITIAL).unwrap()
                    < texts.iter().position(|text| *text == QUEUED).unwrap()
            );
            if index == 0 {
                return Ok(vec![
                    tool_call("budget-released-effect", "mark", json!({})),
                    finish(FinishReason::ToolCalls, usage(1, 0)),
                ]);
            }
            Ok(reply("Finished queued work", FinishReason::Stop))
        });
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(input_limit_config(
            RunMode::Conversation,
            tool_map(vec![tool]),
            &model,
            &collector,
        ));
        let ctx = context();
        let parked = adam_context::scoped(
            ctx.clone(),
            harness.run_step(create_limit_reached_session(), Some(user_input(INITIAL))),
        )
        .await
        .unwrap();
        let held = adam_context::scoped(
            ctx.clone(),
            harness.run_step(parked.session, Some(user_input(QUEUED))),
        )
        .await
        .unwrap();
        assert!(held.next.is_park());
        assert_eq!(model.calls(), 0);
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert_eq!(
            get_deferred_step_input(&held.session).unwrap().message,
            Some(QUEUED.into())
        );
        let request_id =
            crate::pending_input_batches::get_pending_input_batches(held.session.state.as_ref())[0]
                .requests[0]
                .request_id
                .clone();
        collector.clear();
        let answer = if native_text {
            StepInput {
                message: Some("DISPLAY decision from Alice".into()),
                input_text: Some("approve".into()),
                message_auth: Some(Some(actor())),
                message_source_delivery_id: Some("budget-current-source".into()),
                ..Default::default()
            }
        } else {
            user_input("approve")
        };
        let reopened =
            serde_json::from_value(serde_json::to_value(&held.session).unwrap()).unwrap();
        let mut result =
            adam_context::scoped(ctx.clone(), harness.run_step(reopened, Some(answer)))
                .await
                .unwrap();
        for _ in 0..4 {
            if !result.next.is_continue() {
                break;
            }
            result = adam_context::scoped(ctx.clone(), harness.run_step(result.session, None))
                .await
                .unwrap();
        }
        assert!(result.next.is_park());
        assert_eq!(model.calls(), 2);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        assert_eq!(
            user_texts(&result.session.history)
                .iter()
                .filter(|text| **text == QUEUED)
                .count(),
            1
        );
        let resolution = serde_json::to_value(collector.find("input.resolved").unwrap()).unwrap();
        assert_eq!(
            resolution["data"]["resolutions"][0]["requestId"],
            json!(request_id)
        );
        assert_eq!(
            resolution["data"]["resolutions"][0]["response"]["optionId"],
            json!("continue")
        );
        let kinds = collector.types();
        assert!(
            kinds
                .iter()
                .position(|kind| *kind == "input.resolved")
                .unwrap()
                < kinds
                    .iter()
                    .position(|kind| *kind == "step.started")
                    .unwrap()
        );
        let granted_window = get_turn_usage_state(result.session.state.as_ref())
            .unwrap()
            .usage_window
            .unwrap();
        assert_eq!(granted_window.index, 1);
        assert_eq!(granted_window.start.input_tokens, 12);
        let settled =
            serde_json::from_value(serde_json::to_value(&result.session).unwrap()).unwrap();
        collector.clear();
        // A new direct Harness invocation may call the model. It must not replay queued work
        // or grant another continuation after the original budget request was settled.
        let idle = adam_context::scoped(ctx, harness.run_step(settled, None))
            .await
            .unwrap();
        assert!(idle.next.is_park());
        assert_eq!(model.calls(), 3);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        assert_eq!(
            get_turn_usage_state(idle.session.state.as_ref())
                .unwrap()
                .usage_window,
            Some(granted_window)
        );
        assert!(get_deferred_step_input(&idle.session).is_none());
        assert!(collector.find("input.resolved").is_none());
        assert_eq!(
            user_texts(&idle.session.history)
                .iter()
                .filter(|text| **text == QUEUED)
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn a_fresh_budget_stop_with_queued_work_keeps_the_limit_and_never_calls_a_model() {
    let model = ScriptedModel::new(|_, _| panic!("budget stop must not enter provider"));
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(input_limit_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let ctx = context();
    let parked = adam_context::scoped(
        ctx.clone(),
        harness.run_step(create_limit_reached_session(), Some(user_input(INITIAL))),
    )
    .await
    .unwrap();
    let held = adam_context::scoped(
        ctx.clone(),
        harness.run_step(parked.session, Some(user_input(QUEUED))),
    )
    .await
    .unwrap();
    collector.clear();
    let error = adam_context::scoped(
        ctx.clone(),
        harness.run_step(held.session, Some(user_input("stop"))),
    )
    .await
    .unwrap_err();
    assert!(crate::turn_cancellation::is_session_limit_decline(&error));
    assert_eq!(model.calls(), 0);
    let applied = crate::applied_session::read(&ctx).unwrap().0;
    assert!(
        crate::session_usage_limits::evaluate_session_usage_limit(
            harness.config().session_usage_limit.as_ref(),
            &applied
        )
        .unwrap()
        .is_some()
    );
    assert_eq!(
        collector
            .types()
            .iter()
            .filter(|kind| **kind == "input.resolved")
            .count(),
        1
    );
    assert!(!collector.types().contains(&"action.result"));
}

#[tokio::test]
async fn an_old_budget_answer_cannot_release_current_queued_work() {
    let model = ScriptedModel::new(|_, _| panic!("stale budget decision must not enter provider"));
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(input_limit_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let ctx = context();
    let parked = adam_context::scoped(
        ctx.clone(),
        harness.run_step(create_limit_reached_session(), Some(user_input(INITIAL))),
    )
    .await
    .unwrap();
    let held = adam_context::scoped(
        ctx.clone(),
        harness.run_step(parked.session, Some(user_input(QUEUED))),
    )
    .await
    .unwrap();
    let request_id =
        crate::pending_input_batches::get_pending_input_batches(held.session.state.as_ref())[0]
            .requests[0]
            .request_id
            .clone();
    let stale = StepInput {
        input_responses: Some(vec![InputResponse {
            request_id: "sess-test:999:limit:input:12".into(),
            option_id: Some("continue".into()),
            text: None,
        }]),
        ..Default::default()
    };
    let refused = adam_context::scoped(ctx, harness.run_step(held.session, Some(stale)))
        .await
        .unwrap();
    assert!(refused.next.is_park());
    assert_eq!(model.calls(), 0);
    assert_eq!(
        crate::pending_input_batches::get_pending_input_batches(refused.session.state.as_ref())[0]
            .requests[0]
            .request_id,
        request_id
    );
    assert_eq!(
        get_deferred_step_input(&refused.session).unwrap().message,
        Some(QUEUED.into())
    );
    assert!(
        crate::session_usage_limits::evaluate_session_usage_limit(
            harness.config().session_usage_limit.as_ref(),
            &refused.session
        )
        .unwrap()
        .is_some()
    );
}
