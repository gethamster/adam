use super::*;
use adam_context::{ContextContainer, SharedContext, scoped, share};
use adam_definitions::connection::{AuthorizationCallback, ConnectionPrincipal};
use adam_protocol::{ConnectionAuthorizationChallenge, JsonObject};
use serde_json::json;
use std::sync::Arc;

fn challenge() -> AuthorizationChallenge {
    AuthorizationChallenge {
        attempt_id: Some("native-attempt".into()),
        name: "weather".into(),
        instance_id: Some("instance".into()),
        principal: Some(ConnectionPrincipal::App),
        principal_identity: None,
        candidate_id: None,
        challenge: ConnectionAuthorizationChallenge::default(),
        hook_url: "https://agent.example/callback".into(),
        resume: Some(json!({"private":"resume"})),
    }
}
fn callback(challenge: &AuthorizationChallenge) -> crate::authorization::AuthorizationResult {
    crate::authorization::AuthorizationResult {
        attempt_id: challenge.attempt_id.clone(),
        instance_id: challenge.instance_id.clone(),
        principal: challenge.principal.clone(),
        hook_url: challenge.hook_url.clone(),
        resume: challenge.resume.clone(),
        callback: AuthorizationCallback {
            params: Default::default(),
            method: "GET".into(),
            body: None,
        },
    }
}
fn tools() -> HarnessToolMap {
    let mut tool = HarnessToolDefinition::new("weather", "Weather", JsonObject::new());
    tool.execute = Some(HarnessToolDefinition::execute_fn(|_, _| async {
        Ok(adam_definitions::tool::ToolOutcome::Value(json!("weather")))
    }));
    HarnessToolMap::from_iter([("weather".into(), tool)])
}
fn config(tools: HarnessToolMap) -> ToolLoopHarnessConfig {
    ToolLoopHarnessConfig::new(
        adam_protocol::RunMode::Conversation,
        tools,
        ToolLoopHarnessConfig::resolve_model_fn(|_, _| async {
            Ok(Arc::new(adam_model::mock::MockModel::text("unused")) as adam_model::SharedModel)
        }),
    )
}
fn original_requester() -> SessionAuthContext {
    serde_json::from_value(json!({"authenticator":"native","principalType":"user","principalId":"alice","issuer":"issuer","attributes":{"claim":"original"}})).unwrap()
}
fn capture_call(ctx: &SharedContext, trusted: bool) -> HarnessSession {
    crate::terminal_sign_in::prepare_terminal_sign_in_turn(&mut ctx.lock(), "turn-original");
    adam_context::with_context(ctx, || {
        let signal = crate::authorization::request_authorization(vec![challenge()]);
        if trusted {
            crate::tool_interrupts::stash_tool_interrupt(&mut ctx.lock(), "call-1", signal.clone());
        }
        let result = StepToolResult {
            tool_call_id: "call-1".into(),
            tool_name: "weather".into(),
            input: json!({"city":"Lisbon"}),
            output: crate::authorization::authorization_signal_to_json(&signal),
            provider_executed: false,
            preliminary: false,
        };
        capture(
            &HarnessSession {
                session_id: "session".into(),
                ..Default::default()
            },
            &[result],
            &tools(),
            &PendingInputBatchEvent {
                turn_id: "turn-original".into(),
                sequence: 4,
                step_index: 2,
            },
        )
        .unwrap()
    })
}
fn install_callback(
    ctx: &SharedContext,
    result: crate::authorization::AuthorizationResult,
    trusted: bool,
) {
    let mut ctx = ctx.lock();
    ctx.set(
        &crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY,
        vec![crate::authorization::NamedAuthorizationResult {
            name: "weather".into(),
            result: result.clone(),
        }],
    );
    if trusted {
        crate::authorization::install_completion_reporter(
            &mut ctx,
            vec![result],
            Arc::new(|_, _| Box::pin(async { Ok(()) })),
        );
    }
}
#[tokio::test]
async fn only_exact_native_matched_callbacks_resume_a_cold_original_call_scope() {
    let ctx = share(ContextContainer::new());
    ctx.lock().set(&AUTH_KEY, Some(original_requester()));
    let saved = capture_call(&ctx, true);
    let saved: HarnessSession =
        serde_json::from_value(serde_json::to_value(saved).unwrap()).unwrap();
    ctx.lock().set(&AUTH_KEY, None);
    install_callback(&ctx, callback(&challenge()), false);
    scoped(ctx.clone(), async {
        assert!(
            prepare(Some(&ctx), &saved, &config(tools()))
                .await
                .unwrap()
                .calls
                .is_empty(),
            "durable JSON result alone is not native admission"
        );
    })
    .await;
    let mut foreign = callback(&challenge());
    foreign.instance_id = Some("foreign".into());
    install_callback(&ctx, foreign, true);
    scoped(ctx.clone(), async {
        assert!(
            prepare(Some(&ctx), &saved, &config(tools()))
                .await
                .unwrap()
                .calls
                .is_empty()
        );
    })
    .await;
    install_callback(&ctx, callback(&challenge()), true);
    scoped(ctx.clone(), async {
        let prepared = prepare(Some(&ctx), &saved, &config(tools())).await.unwrap();
        assert_eq!(prepared.calls.len(), 1);
        assert_eq!(prepared.calls[0].input, json!({"city":"Lisbon"}));
        assert_eq!(prepared.origins["call-1"].turn_id, "turn-original");
        assert_eq!(
            prepared.contexts["call-1"].lock().get(&AUTH_KEY),
            Some(&Some(original_requester()))
        );
        assert!(
            prepare(Some(&ctx), &saved, &config(tools()))
                .await
                .unwrap()
                .calls
                .is_empty(),
            "parent callback input was moved only to the captured scopes"
        );
    })
    .await;
}
#[tokio::test]
async fn changed_definition_has_no_name_fallback_and_retired_calls_cannot_resume() {
    let ctx = share(ContextContainer::new());
    let saved = capture_call(&ctx, true);
    install_callback(&ctx, callback(&challenge()), true);
    scoped(ctx.clone(), async {
        let mut changed = tools();
        changed
            .get_mut("weather")
            .unwrap()
            .input_schema
            .insert("required".into(), json!(["changed"]));
        let prepared = prepare(Some(&ctx), &saved, &config(changed)).await.unwrap();
        assert_eq!(prepared.calls.len(), 1);
        assert!(prepared.tools.is_empty());
        let retired = retire_attempts(&saved, &["native-attempt".into()]).unwrap();
        assert!(read(&retired).unwrap().is_empty());
        assert!(retired.state_value(CALLS).is_none());
    })
    .await;
}
#[test]
fn output_brands_and_malformed_records_do_not_supply_call_authority() {
    let ctx = share(ContextContainer::new());
    assert!(capture_call(&ctx, false).state_value(CALLS).is_none());
    let malformed =
        HarnessSession::default().with_state_entry(CALLS, json!({"call-1":{"input":{}}}));
    assert!(read(&malformed).is_err());
}
#[tokio::test]
async fn cancellation_uses_rebound_execution_owner_preserves_historical_signin_and_waits_for_ack() {
    let ctx = share(ContextContainer::new());
    let mut session = HarnessSession {
        session_id: "session".into(),
        ..Default::default()
    };
    let mut selected = challenge();
    for (id, attempt, turn, scope) in [
        ("old", "old-attempt", "historical", "old-scope"),
        ("selected", "selected-attempt", "original", "selected-scope"),
    ] {
        let mut challenge = challenge();
        challenge.attempt_id = Some(attempt.into());
        challenge.name = scope.into();
        if id == "selected" {
            selected = challenge.clone();
        }
        session = adam_context::with_context(&ctx, || {
            crate::tool_interrupts::stash_tool_interrupt(
                &mut ctx.lock(),
                id,
                crate::authorization::request_authorization(vec![challenge.clone()]),
            );
            let result = StepToolResult {
                tool_call_id: id.into(),
                tool_name: "weather".into(),
                input: json!({"city":"Lisbon"}),
                output: JsonValue::Null,
                provider_executed: false,
                preliminary: false,
            };
            let origin = PendingInputBatchEvent {
                turn_id: turn.into(),
                sequence: 1,
                step_index: 0,
            };
            let captured = capture(&session, &[result], &tools(), &origin).unwrap();
            let state = crate::authorization::set_pending_authorization(
                captured.state.as_ref(),
                &[challenge.clone()],
            );
            captured.with_state(Some(
                crate::clear_context::remember_authorization_coordinates(
                    state,
                    &[challenge],
                    origin,
                )
                .unwrap(),
            ))
        });
    }
    install_callback(&ctx, callback(&selected), true);
    // The selected grant's scope, rather than the unrelated weather tool name, owns completion.
    ctx.lock().set(
        &crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY,
        vec![crate::authorization::NamedAuthorizationResult {
            name: selected.name.clone(),
            result: callback(&selected),
        }],
    );
    session = crate::emission_state::set_harness_emission_state(
        &session,
        &adam_context::emission_state::HarnessEmissionState {
            turn_id: "resumed".into(),
            sequence: 2,
            step_index: 0,
            ..Default::default()
        },
    );
    let session = scoped(ctx.clone(), async { rebind_ready(&session).unwrap() }).await;
    assert_eq!(
        read(&session).unwrap()["selected"].origin.turn_id,
        "original"
    );
    assert_eq!(
        read(&session).unwrap()["selected"].execution_owner.turn_id,
        "resumed"
    );
    let failing: crate::types::HarnessEmitFn = Arc::new(|_, _| {
        Box::pin(async {
            Err(HarnessError::boundary_hook(HarnessError::message(
                "sink failed",
            )))
        })
    });
    assert!(
        crate::clear_context::retire_cancelled_signins(&session, "resumed", &failing)
            .await
            .unwrap_err()
            .is_boundary_hook()
    );
    assert_eq!(read(&session).unwrap().len(), 2);
    assert_eq!(
        get_pending_authorization(session.state.as_ref())
            .unwrap()
            .challenges
            .len(),
        2
    );
    let events = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let observed = events.clone();
    let emit: crate::types::HarnessEmitFn = Arc::new(move |event, _| {
        observed.lock().push(event);
        Box::pin(async { Ok(()) })
    });
    let retired = crate::clear_context::retire_cancelled_signins(&session, "resumed", &emit)
        .await
        .unwrap();
    assert!(read(&retired).unwrap().contains_key("old"));
    assert!(!read(&retired).unwrap().contains_key("selected"));
    assert_eq!(
        get_pending_authorization(retired.state.as_ref())
            .unwrap()
            .challenges
            .iter()
            .map(|challenge| challenge.attempt_id.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("old-attempt")]
    );
    assert!(
        matches!(&events.lock()[0], adam_protocol::StreamEventBody::AuthorizationCompleted(data) if data.outcome == adam_protocol::AuthorizationOutcome::Failed && data.attempt_id.as_deref() == Some("selected-attempt") && data.turn_id == "original")
    );
    assert_eq!(events.lock().len(), 1);
    assert!(
        crate::clear_context::retire_cancelled_signins(&retired, "resumed", &emit)
            .await
            .is_ok()
    );
    assert_eq!(events.lock().len(), 1);
}
#[tokio::test]
async fn legacy_refusal_preserves_a_different_captured_attempt_and_its_original_requester() {
    let ctx = share(ContextContainer::new());
    ctx.lock().set(&AUTH_KEY, Some(original_requester()));
    let saved = capture_call(&ctx, true);
    let valid = crate::authorization::NamedAuthorizationResult {
        name: "weather".into(),
        result: callback(&challenge()),
    };
    let mut old = valid.clone();
    old.name = "legacy".into();
    old.result.attempt_id = Some("old-unknown".into());
    let reports = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = reports.clone();
    crate::authorization::install_completion_reporter(
        &mut ctx.lock(),
        vec![valid.result.clone(), old.result.clone()],
        Arc::new(move |result, outcome| {
            seen.lock().push((result, outcome));
            Box::pin(async { Ok(()) })
        }),
    );
    crate::authorization::require_captured_signin_calls(
        &mut ctx.lock(),
        vec![valid.clone(), old.clone()],
    );
    ctx.lock().set(
        &crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY,
        vec![valid.clone(), old.clone()],
    );
    ctx.lock().set(&AUTH_KEY, None);
    let mut config = config(tools());
    config.handle_event = Some(Arc::new(|_, _| Box::pin(async { Ok(()) })));
    let refused = scoped(ctx.clone(), async {
        refuse_missing_calls(&saved, None, &config)
            .await
            .unwrap()
            .unwrap()
    })
    .await;
    assert_eq!(refused.model_calls(), 0);
    assert!(refused.settled_turn.unwrap().is_error.unwrap());
    let pending = get_pending_authorization(refused.session.state.as_ref()).unwrap();
    assert_eq!(pending.challenges, vec![challenge()]);
    assert_eq!(
        pending.requesters.get("native-attempt"),
        Some(&Some(original_requester()))
    );
    assert!(read(&refused.session).unwrap().contains_key("call-1"));
    assert_eq!(reports.lock().len(), 1);
    assert_eq!(
        reports.lock()[0].0.attempt_id.as_deref(),
        Some("old-unknown")
    );
    assert!(reports.lock()[0].1.is_err());
    assert_eq!(
        ctx.lock()
            .get(&crate::authorization::PENDING_AUTHORIZATION_RESULT_KEY),
        Some(&vec![valid])
    );
}
