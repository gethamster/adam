//! Actual Harness typed policy, held-turn sign-in scope and cold native state.
use super::*;
use adam_context::keys::{AUTH_KEY, SESSION_KEY};
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use std::sync::atomic::{AtomicUsize, Ordering};

fn actor(id: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(
        json!({"authenticator":"fixture","principalId":id,"principalType":"user","attributes":{}}),
    )
    .unwrap()
}
fn context() -> adam_context::SharedContext {
    let ctx = test_context();
    ctx.lock().set(&AUTH_KEY, Some(actor("alice")));
    let mut value = ctx.lock().get(&SESSION_KEY).unwrap().clone();
    value.auth.current = Some(actor("alice"));
    ctx.lock().set_virtual_context(&SESSION_KEY, value);
    ctx
}
fn challenge(name: &str) -> crate::authorization::AuthorizationChallenge {
    serde_json::from_value(json!({"name":name,"attemptId":format!("attempt-{name}"),"challenge":{"url":format!("https://signin.example/{name}")},"hookUrl":"https://callback.example"})).unwrap()
}
fn authorization(session: &HarnessSession, name: &str, sequence: u64) -> HarnessSession {
    let challenge = challenge(name);
    let state = crate::authorization::set_pending_authorization(
        session.state.as_ref(),
        std::slice::from_ref(&challenge),
    );
    session.with_state(Some(
        crate::clear_context::remember_authorization_coordinates(
            state,
            &[challenge],
            crate::pending_input_batches::PendingInputBatchEvent {
                sequence,
                step_index: 0,
                turn_id: format!("turn_{sequence}"),
            },
        )
        .unwrap(),
    ))
}
fn names(session: &HarnessSession) -> Vec<String> {
    let mut names = crate::authorization::get_pending_authorization(session.state.as_ref())
        .map(|p| p.challenges.into_iter().map(|c| c.name).collect::<Vec<_>>())
        .unwrap_or_default();
    names.sort();
    names
}
fn reopen(session: &HarnessSession) -> HarnessSession {
    serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap()
}
async fn settle(
    harness: &ToolLoopHarness,
    ctx: &adam_context::SharedContext,
    mut result: StepResult,
) -> StepResult {
    for _ in 0..6 {
        if !result.next.is_continue() {
            break;
        }
        result = adam_context::scoped(
            ctx.clone(),
            Box::pin(harness.run_step(result.session, None)),
        )
        .await
        .unwrap();
    }
    assert!(result.next.is_park());
    result
}
fn gate(
    name: &str,
    approver: &'static str,
    effects: &StdArc<AtomicUsize>,
    policies: &StdArc<PlMutex<Vec<(Option<String>, String)>>>,
) -> HarnessToolDefinition {
    let mut tool = inline_tool(name, json!("done"));
    let effects = effects.clone();
    let policies = policies.clone();
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(StdArc::new(move |ctx| {
            let policies = policies.clone();
            Box::pin(async move {
                policies.lock().push((
                    ctx.request
                        .principal
                        .as_ref()
                        .map(|a| a.principal_id.clone()),
                    ctx.responder.principal_id.clone(),
                ));
                Ok(if ctx.responder.principal_id == approver {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "A different approver is required.".into(),
                    }
                })
            })
        })),
    });
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        effects.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!("done"))) }
    }));
    tool
}
fn fixture() -> (
    ToolLoopHarness,
    StdArc<ScriptedModel>,
    StdArc<EventCollector>,
    StdArc<AtomicUsize>,
    StdArc<PlMutex<Vec<(Option<String>, String)>>>,
) {
    let effects = StdArc::new(AtomicUsize::new(0));
    let policies = StdArc::new(PlMutex::new(Vec::new()));
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call("gate-a", "gate_a", json!({})),
                tool_call("gate-b", "gate_b", json!({})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            reply("Done", FinishReason::Stop)
        })
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![
            gate("gate_a", "alice", &effects, &policies),
            gate("gate_b", "bob", &effects, &policies),
        ]),
        &model,
        &collector,
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    (
        ToolLoopHarness::new(config),
        model,
        collector,
        effects,
        policies,
    )
}
async fn actual_t2_park(
    harness: &ToolLoopHarness,
    ctx: &adam_context::SharedContext,
) -> StepResult {
    let session = crate::emission_state::set_harness_emission_state(
        &test_session(),
        &HarnessEmissionState {
            sequence: 2,
            step_index: 0,
            turn_id: String::new(),
            session_started: true,
            assistant_output_started: None,
        },
    );
    let session = authorization(&session, "old-t1", 1);
    let input = StepInput {
        message: Some("A task result is available.".into()),
        framework_message_kind: Some(adam_protocol::UserMessageKind::ExecutionBackgroundTask),
        ..Default::default()
    };
    let parked = adam_context::scoped(
        ctx.clone(),
        Box::pin(harness.run_step(session, Some(input))),
    )
    .await
    .unwrap();
    let parked = settle(harness, ctx, parked).await;
    assert_eq!(
        crate::held_turn::event(&parked.session).unwrap().turn_id,
        "turn_2"
    );
    assert_eq!(names(&parked.session), ["old-t1"]);
    parked
}
fn approve(actor_id: &str) -> StepInput {
    StepInput {
        message: Some("DISPLAY wrapped answer".into()),
        input_text: Some("approve".into()),
        message_auth: Some(Some(actor(actor_id))),
        message_source_delivery_id: Some(format!("source-{actor_id}")),
        ..Default::default()
    }
}
#[tokio::test]
async fn typed_answers_keep_concurrent_signins_and_both_native_response_policies_after_reopen() {
    let (harness, model, collector, effects, policies) = fixture();
    let ctx = context();
    let first = actual_t2_park(&harness, &ctx).await;
    let state = authorization(&authorization(&first.session, "new-t2-a", 2), "new-t2-b", 2);
    let expected = names(&state);
    let first_head = crate::prompt_selection::next_prompt_head(&state, &Default::default())
        .unwrap()
        .unwrap()
        .request()
        .request_id
        .clone();
    collector.clear();
    let answered = adam_context::scoped(
        ctx.clone(),
        Box::pin(harness.run_step(reopen(&state), Some(approve("alice")))),
    )
    .await
    .unwrap();
    let answered = settle(&harness, &ctx, answered).await;
    assert_eq!(names(&answered.session), expected);
    assert!(events_of(&collector, "authorization.completed").is_empty());
    let second_head =
        crate::prompt_selection::next_prompt_head(&answered.session, &Default::default())
            .unwrap()
            .unwrap()
            .request()
            .request_id
            .clone();
    assert_ne!(first_head, second_head);
    assert_eq!(model.calls(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let done = adam_context::scoped(
        ctx.clone(),
        Box::pin(harness.run_step(reopen(&answered.session), Some(approve("bob")))),
    )
    .await
    .unwrap();
    let done = settle(&harness, &ctx, done).await;
    assert_eq!(names(&done.session), expected);
    assert!(events_of(&collector, "authorization.completed").is_empty());
    assert_eq!(effects.load(Ordering::SeqCst), 2);
    assert_eq!(model.calls(), 2);
    assert_eq!(
        &*policies.lock(),
        &[
            (Some("alice".into()), "alice".into()),
            (Some("alice".into()), "bob".into())
        ]
    );
}
#[tokio::test]
async fn genuine_steering_ends_only_the_actual_t2_signins_and_missing_or_stale_owner_preserves_t1()
{
    for variant in ["t1-only", "t2-owned", "missing", "stale"] {
        let (harness, _model, collector, effects, policies) = fixture();
        let ctx = context();
        let parked = actual_t2_park(&harness, &ctx).await;
        let mut session = if variant == "t1-only" {
            parked.session
        } else {
            authorization(&parked.session, "new-t2", 2)
        };
        if variant == "missing" {
            session = session.without_state_entry(crate::held_turn::KEY);
        }
        if variant == "stale" {
            session=session.with_state_entry(crate::held_turn::KEY,json!({"kind":"running","event":{"sequence":9,"stepIndex":0,"turnId":"foreign-turn"}}));
        }
        collector.clear();
        let outcome = adam_context::scoped(
            ctx.clone(),
            Box::pin(harness.run_step(
                reopen(&session),
                Some(StepInput {
                    message: Some("Please change the task.".into()),
                    message_auth: Some(Some(actor("alice"))),
                    ..Default::default()
                }),
            )),
        )
        .await;
        if matches!(variant, "missing" | "stale") {
            assert!(
                matches!(outcome, Err(crate::HarnessError::Type(_))),
                "unknown current authorization owner must refuse progression"
            );
            assert!(events_of(&collector, "authorization.completed").is_empty());
            assert!(names(&session).contains(&"old-t1".into()));
            assert!(names(&session).contains(&"new-t2".into()));
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            assert!(policies.lock().is_empty());
            continue;
        }
        let steered = settle(&harness, &ctx, outcome.unwrap()).await;
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert!(policies.lock().is_empty());
        let completions = events_of(&collector, "authorization.completed");
        if variant == "t2-owned" {
            assert_eq!(names(&steered.session), ["old-t1"]);
            assert_eq!(completions.len(), 1);
            assert_eq!(completions[0]["data"]["name"], "new-t2");
            assert_eq!(completions[0]["data"]["turnId"], "turn_2");
            assert_eq!(completions[0]["data"]["outcome"], "declined");
        } else {
            assert!(completions.is_empty(), "{variant}");
            assert!(names(&steered.session).contains(&"old-t1".into()));
            if variant != "t1-only" {
                assert!(names(&steered.session).contains(&"new-t2".into()));
            }
        }
    }
}
