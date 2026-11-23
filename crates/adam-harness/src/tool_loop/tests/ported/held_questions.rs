//! Actual Conversation question production and answer resumption. These Harness checks do not
//! establish Session admission-cut authority or durable actor/reopen qualification.
use super::*;
use adam_definitions::approval::ApprovalResponseDecision;
use adam_definitions::authorization::{AuthorizationChallenge, AuthorizationSignal};
use adam_protocol::{AttributedInputResponse, InputResolutionOutcome, SessionAuthContext};
use std::sync::atomic::{AtomicUsize, Ordering};

fn question_input() -> JsonValue {
    json!({"prompt":"Choose a color.","allowFreeform":false,
        "options":[{"id":"red","label":"Red"},{"id":"blue","label":"Blue"}]})
}

fn questions(ids: &[&str]) -> Vec<ModelStreamPart> {
    let mut parts: Vec<_> = ids
        .iter()
        .map(|id| tool_call(id, "ask_question", question_input()))
        .collect();
    parts.push(finish(FinishReason::ToolCalls, usage(7, 3)));
    parts
}

fn count(collector: &EventCollector, kind: &str) -> usize {
    collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == kind)
        .count()
}

fn assert_held(session: &HarnessSession, collector: &EventCollector, turn: &str, completed: usize) {
    assert_held_with_waits(session, collector, turn, completed, completed);
}

fn assert_held_with_waits(
    session: &HarnessSession,
    collector: &EventCollector,
    turn: &str,
    completed: usize,
    waiting: usize,
) {
    assert_eq!(
        get_harness_emission_state(session.state.as_ref()).turn_id,
        turn
    );
    let hold = crate::prompt_selection::current_question_hold(session)
        .unwrap()
        .expect("fresh question scope");
    assert_eq!(hold.turn_id, turn);
    assert_eq!(count(collector, "turn.completed"), completed);
    assert_eq!(count(collector, "session.waiting"), waiting);
}

async fn settle(harness: &ToolLoopHarness, mut result: StepResult) -> StepResult {
    for _ in 0..4 {
        if !result.next.is_continue() {
            break;
        }
        result = Box::pin(harness.run_step(result.session, None))
            .await
            .unwrap();
    }
    assert!(result.next.is_park(), "{:?}", result.next);
    result
}

fn tool_results(request: &ModelRequest, id: &str) -> usize {
    request
        .messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Tool { content, .. } => Some(content),
            _ => None,
        })
        .flatten()
        .filter(|part| {
            matches!(part,
        adam_protocol::ToolContentPart::ToolResult { tool_call_id, .. } if tool_call_id == id)
        })
        .count()
}

#[tokio::test]
async fn fresh_question_holds_t0_and_matching_answer_settles_it_once() {
    let model = ScriptedModel::new(|request, index| match index {
        0 => Ok(questions(&["fresh-q"])),
        1 => {
            assert_eq!(tool_results(request, "fresh-q"), 1);
            Ok(reply("Red selected.", FinishReason::Stop))
        }
        _ => Err(ModelError::other("question work must not rerun")),
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![question_tool()],
        &model,
        &collector,
    ));
    let first = harness
        .run_step(test_session(), Some(user_input("Ask a color")))
        .await
        .unwrap();
    assert!(first.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_eq!(count(&collector, "input.requested"), 1);
    assert_held(&first.session, &collector, "turn_0", 0);
    let answered = harness
        .run_step(first.session, Some(respond_to("fresh-q", "red")))
        .await
        .unwrap();
    let done = settle(&harness, answered).await;
    assert_eq!(model.calls(), 2);
    assert!(pending_ids(&done.session).is_empty());
    assert!(
        get_harness_emission_state(done.session.state.as_ref())
            .turn_id
            .is_empty()
    );
    assert_eq!(count(&collector, "turn.started"), 1);
    assert_eq!(count(&collector, "turn.completed"), 1);
    assert_eq!(count(&collector, "session.waiting"), 1);
    let events = collector.events.lock();
    let resolved: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::InputResolved(data) => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].turn_id, "turn_0");
    assert_eq!(resolved[0].resolutions.len(), 1);
    assert_eq!(resolved[0].resolutions[0].request_id, "fresh-q");
    assert_eq!(
        resolved[0].resolutions[0].outcome,
        InputResolutionOutcome::Answered
    );
    assert!(events.iter().all(|event| match event {
        StreamEventBody::TurnCompleted(data) => data.turn_id == "turn_0",
        _ => true,
    }));
}

#[tokio::test]
async fn partial_answer_retains_paid_question_work_until_the_second_answer() {
    let model = ScriptedModel::new(|request, index| match index {
        0 => Ok(questions(&["q-a", "q-b"])),
        1 => {
            assert_eq!(tool_results(request, "q-a"), 1);
            assert_eq!(tool_results(request, "q-b"), 1);
            Ok(reply("Both choices received.", FinishReason::Stop))
        }
        _ => Err(ModelError::other(
            "partial answers must not rerun the provider",
        )),
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![question_tool()],
        &model,
        &collector,
    ));
    let first = harness
        .run_step(test_session(), Some(user_input("Ask twice")))
        .await
        .unwrap();
    assert_held(&first.session, &collector, "turn_0", 0);
    let partial = harness
        .run_step(first.session, Some(user_input("Red")))
        .await
        .unwrap();
    assert!(partial.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_held(&partial.session, &collector, "turn_0", 0);
    assert!(crate::pending_input_batches::get_deferred_step_input(&partial.session).is_some());
    let answered = harness
        .run_step(partial.session, Some(respond_to("q-b", "blue")))
        .await
        .unwrap();
    let done = settle(&harness, answered).await;
    assert_eq!(model.calls(), 2);
    assert!(pending_ids(&done.session).is_empty());
    assert_eq!(count(&collector, "turn.completed"), 1);
    assert_eq!(count(&collector, "session.waiting"), 1);
    assert_eq!(count(&collector, "turn.started"), 1);
}

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"authenticator":"fixture","principalId":id,
        "principalType":"user","attributes":{}}))
    .unwrap()
}

fn approval_answer(request_id: &str, responder: &str, option: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            auth: Some(actor(responder)),
            source_delivery_id: None,
            response: InputResponse {
                request_id: request_id.into(),
                option_id: Some(option.into()),
                text: None,
            },
        }]),
        ..Default::default()
    }
}

#[tokio::test]
async fn refused_and_accepted_old_approval_answers_do_not_settle_the_fresh_question_turn() {
    let model = ScriptedModel::new(|request, index| match index {
        0 => Ok(vec![
            tool_call("old-gate", "gate", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ]),
        1 => Ok(questions(&["fresh-q"])),
        2 => {
            assert_eq!(tool_results(request, "fresh-q"), 1);
            Ok(reply(
                "Question finished; old action stayed denied.",
                FinishReason::Stop,
            ))
        }
        _ => Err(ModelError::other(
            "old approval must not resume the provider during a question hold",
        )),
    });
    let effects = StdArc::new(AtomicUsize::new(0));
    let checks = StdArc::new(PlMutex::new(Vec::new()));
    let mut gate =
        HarnessToolDefinition::new("gate", "Old action", object(json!({"type":"object"})));
    gate.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(StdArc::new({
            let checks = checks.clone();
            move |ctx| {
                let checks = checks.clone();
                Box::pin(async move {
                    checks.lock().push(ctx.responder.principal_id.clone());
                    Ok(if ctx.responder.principal_id == "owner" {
                        ApprovalResponseDecision::Allowed
                    } else {
                        ApprovalResponseDecision::Rejected {
                            reason: "Wrong approver".into(),
                        }
                    })
                })
            }
        })),
    });
    gate.execute = Some(HarnessToolDefinition::execute_fn({
        let effects = effects.clone();
        move |_, _| {
            let effects = effects.clone();
            async move {
                effects.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(json!("executed")))
            }
        }
    }));
    let collector = EventCollector::new();
    let mut config = request_input_config(
        RunMode::Conversation,
        vec![gate, question_tool()],
        &model,
        &collector,
    );
    config.approval_wait_message_policy = crate::types::ApprovalWaitMessagePolicy::Join;
    let harness = ToolLoopHarness::new(config);
    let context = test_context();
    context
        .lock()
        .set(&adam_context::keys::AUTH_KEY, Some(actor("owner")));
    let mut session_context = context
        .lock()
        .get(&adam_context::keys::SESSION_KEY)
        .unwrap()
        .clone();
    session_context.auth.current = Some(actor("owner"));
    context
        .lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, session_context);
    let first = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(test_session(), Some(user_input("Prepare an action")))),
    )
    .await
    .unwrap();
    assert_eq!(
        count(&collector, "turn.completed"),
        0,
        "current approval producers keep their turn live"
    );
    let old_id = pending_ids(&first.session).into_iter().next().unwrap();
    let question = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(
            legacy_completed_approval_snapshot(first.session),
            Some(user_input("Ask a color while approval waits")),
        )),
    )
    .await
    .unwrap();
    assert_held(&question.session, &collector, "turn_1", 0);
    let refused = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(
            question.session,
            Some(approval_answer(&old_id, "wrong", "approve")),
        )),
    )
    .await
    .unwrap();
    let refused = adam_context::scoped(context.clone(), Box::pin(settle(&harness, refused))).await;
    assert_eq!(model.calls(), 2);
    assert_held_with_waits(&refused.session, &collector, "turn_1", 0, 1);
    assert!(pending_ids(&refused.session).contains(&old_id));
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let denied = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(
            refused.session,
            Some(approval_answer(&old_id, "owner", "cancel")),
        )),
    )
    .await
    .unwrap();
    let denied = adam_context::scoped(context.clone(), Box::pin(settle(&harness, denied))).await;
    assert_eq!(model.calls(), 2);
    assert_held_with_waits(&denied.session, &collector, "turn_1", 0, 1);
    assert!(!pending_ids(&denied.session).contains(&old_id));
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_eq!(*checks.lock(), vec!["wrong", "owner"]);
    let answered = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(denied.session, Some(respond_to("fresh-q", "red")))),
    )
    .await
    .unwrap();
    let done = adam_context::scoped(context, Box::pin(settle(&harness, answered))).await;
    assert_eq!(model.calls(), 3);
    assert!(pending_ids(&done.session).is_empty());
    assert_eq!(count(&collector, "turn.started"), 2);
    assert_eq!(count(&collector, "turn.completed"), 1);
}

#[tokio::test]
async fn real_signin_producer_retains_its_original_conversation_turn() {
    let attempts = StdArc::new(AtomicUsize::new(0));
    let mut tool =
        HarnessToolDefinition::new("signin", "Sign in", object(json!({"type":"object"})));
    tool.execute = Some(HarnessToolDefinition::execute_fn({
        let attempts = attempts.clone();
        move |_, _| {
            attempts.fetch_add(1, Ordering::SeqCst);
            async {
                let challenge: AuthorizationChallenge = serde_json::from_value(json!({
                "name":"fixture", "attemptId":"attempt-held-control",
                "challenge":{"url":"https://signin.example/control"}, "hookUrl":"https://callback.example/control"
            })).unwrap();
                Ok(ToolOutcome::Authorization(AuthorizationSignal::new(vec![
                    challenge,
                ])))
            }
        }
    }));
    let model = ScriptedModel::new(|_, index| match index {
        0 => Ok(vec![
            tool_call("signin-call", "signin", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ]),
        _ => Err(ModelError::other("sign-in must park without retry")),
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![tool],
        &model,
        &collector,
    ));
    let parked = adam_context::scoped(
        test_context(),
        Box::pin(harness.run_step(test_session(), Some(user_input("Sign in")))),
    )
    .await
    .unwrap();
    assert!(parked.next.is_park());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 1);
    assert_eq!(count(&collector, "authorization.required"), 1);
    assert_eq!(count(&collector, "turn.completed"), 0);
    assert_eq!(count(&collector, "session.waiting"), 0);
    assert!(
        crate::prompt_selection::current_question_hold(&parked.session)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        get_harness_emission_state(parked.session.state.as_ref()).turn_id,
        "turn_0"
    );
    assert_eq!(
        crate::prompt_selection::current_authorization_hold(&parked.session)
            .unwrap()
            .unwrap()
            .turn_id,
        "turn_0"
    );
    let schema = object(json!({"type":"object","properties":{"result":{"type":"string"}}}));
    let waiting = harness
        .run_step(
            parked.session,
            Some(StepInput {
                context: Some(vec!["pending context".into()]),
                client_context: Some(vec!["pending client context".into()]),
                output_schema: Some(schema.clone()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(waiting.next.is_park());
    assert_eq!(model.calls(), 1, "metadata cannot advance a held sign-in");
    let deferred = crate::pending_input_batches::get_deferred_step_input(&waiting.session).unwrap();
    assert_eq!(deferred.context, Some(vec!["pending context".into()]));
    assert_eq!(
        deferred.client_context,
        Some(vec!["pending client context".into()])
    );
    assert_eq!(deferred.output_schema, Some(schema));
}

#[tokio::test]
async fn ordinary_stop_and_ended_legacy_questions_keep_their_completion_boundary() {
    for historical in [false, true] {
        let model = ScriptedModel::new(|_, index| match index {
            0 => Ok(reply("Completed normally.", FinishReason::Stop)),
            _ => Err(ModelError::other("ordinary completion must not repeat")),
        });
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(request_input_config(
            RunMode::Conversation,
            vec![question_tool()],
            &model,
            &collector,
        ));
        // This is an explicit old-layout control: no unfinished turn and no saved event coordinates.
        // It must never substitute for the fresh producer assertions above.
        let session = if historical {
            pending_question_session(question_input())
        } else {
            test_session()
        };
        assert!(
            crate::prompt_selection::current_question_hold(&session)
                .unwrap()
                .is_none()
        );
        let done = harness
            .run_step(session, Some(user_input("Continue normally")))
            .await
            .unwrap();
        let done = settle(&harness, done).await;
        assert_eq!(model.calls(), 1);
        assert_eq!(count(&collector, "turn.completed"), 1);
        assert_eq!(count(&collector, "session.waiting"), 1);
        assert!(
            get_harness_emission_state(done.session.state.as_ref())
                .turn_id
                .is_empty()
        );
    }
}

fn service_actor(actor: &str) -> SessionAuthContext {
    serde_json::from_value(
        json!({"authenticator":"studio-service", "principalId":"conversation",
        "principalType":"service", "attributes":{"studio_actor_id":actor}}),
    )
    .unwrap()
}

/// This Harness seam receives runtime-attributed input. Session native-cut/HTTP admission is
/// separate qualification; the producer/resolver order and author projection are real here.
#[tokio::test]
async fn actual_text_hook_boundary_cancels_before_question_resolution_or_second_model() {
    for incoming in [Some(service_actor("accepted-current")), None] {
        let model = ScriptedModel::new(|_, index| match index {
            0 => Ok(questions(&["guard-q"])),
            _ => Err(ModelError::other(
                "a rejected question answer must not reach the provider",
            )),
        });
        let collector = EventCollector::new();
        let abort = adam_definitions::context::CancelToken::new();
        let mut config = request_input_config(
            RunMode::Conversation,
            vec![question_tool()],
            &model,
            &collector,
        );
        config.abort = Some(abort.clone());
        let recording = collector.emit_fn();
        let cancellation = abort.clone();
        config.handle_event = Some(StdArc::new(move |event, messages| {
            if matches!(&event, StreamEventBody::MessageReceived(data) if data.message == "Red") {
                cancellation.cancel();
            }
            recording(event, messages)
        }));
        let harness = ToolLoopHarness::new(config);
        let context = test_context();
        let first = adam_context::scoped(
            context.clone(),
            harness.run_step(test_session(), Some(user_input("Ask a color"))),
        )
        .await
        .unwrap();
        assert_held(&first.session, &collector, "turn_0", 0);
        collector.clear();
        // An explicit incoming attribution must win even before normal preamble adoption.
        context.lock().set(
            &adam_context::keys::AUTH_KEY,
            Some(service_actor("opening-context")),
        );
        context.lock().set(
            &adam_context::keys::TURN_DELIVERY_IDS_KEY,
            vec!["opening-delivery".into(), "current-answer-delivery".into()],
        );
        let error = adam_context::scoped(
            context,
            harness.run_step(
                first.session,
                Some(StepInput {
                    message: Some(adam_protocol::UserContent::text("Red")),
                    message_auth: Some(incoming.clone()),
                    input_text: Some("Red".into()),
                    message_source_delivery_id: Some("channel:current-answer-delivery".into()),
                    ..Default::default()
                }),
            ),
        )
        .await
        .expect_err("successful boundary cancellation stops input resolution");
        assert!(
            crate::turn_cancellation::is_turn_cancellation(&error),
            "{error:?}"
        );
        assert_eq!(model.calls(), 1);
        assert_eq!(
            count(&collector, "input.resolved"),
            0,
            "the call never receives an answered resolution"
        );
        assert_eq!(count(&collector, "action.result"), 0);
        assert_eq!(count(&collector, "message.received"), 1);
        let Some(StreamEventBody::MessageReceived(event)) = collector.find("message.received")
        else {
            panic!("actual text event");
        };
        assert_eq!(event.message, "Red");
        assert_eq!(
            event.author_id,
            incoming.as_ref().map(|_| "accepted-current".to_owned())
        );
        assert!(event.parts.as_ref().is_some_and(|parts| parts.len() == 1));
        assert_eq!(event.turn_id, "turn_0");
    }
}

#[tokio::test]
async fn actual_text_answer_is_published_once_then_resolves_once_without_duplicate_preamble() {
    let model = ScriptedModel::new(|request, index| match index {
        0 => Ok(questions(&["text-q"])),
        1 => {
            assert_eq!(tool_results(request, "text-q"), 1);
            Ok(reply("Red accepted once.", FinishReason::Stop))
        }
        _ => Err(ModelError::other("answer model work must not repeat")),
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![question_tool()],
        &model,
        &collector,
    ));
    let first = harness
        .run_step(test_session(), Some(user_input("Ask a color")))
        .await
        .unwrap();
    assert_held(&first.session, &collector, "turn_0", 0);
    collector.clear();
    let answered = harness
        .run_step(
            first.session,
            Some(StepInput {
                message: Some(adam_protocol::UserContent::text("Red")),
                message_auth: Some(Some(service_actor("accepted-current"))),
                input_text: Some("Red".into()),
                message_source_delivery_id: Some("channel:current-answer-delivery".into()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let _ = settle(&harness, answered).await;
    assert_eq!(model.calls(), 2);
    assert_eq!(count(&collector, "message.received"), 1);
    assert_eq!(count(&collector, "input.resolved"), 1);
    assert_eq!(count(&collector, "turn.completed"), 1);
    assert_eq!(count(&collector, "session.waiting"), 1);
    let events = collector.events.lock();
    let position = |kind| {
        events
            .iter()
            .position(|event| event.event_type() == kind)
            .unwrap()
    };
    assert!(position("message.received") < position("input.resolved"));
    assert!(events.iter().any(|event| matches!(event, StreamEventBody::InputResolved(data)
        if data.resolutions.iter().any(|resolution| resolution.outcome == InputResolutionOutcome::Answered))));
}
