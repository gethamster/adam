//! A stored authorization event is not a full-handler acknowledgement.
use super::*;

const LOST_ACK: &str = "native sign-in authorization ACK lost";

struct LoseAuthorizedAck {
    calls: AtomicUsize,
    abort: Option<adam_definitions::context::CancelToken>,
}

fn failing_authorization_registry(failure: Arc<LoseAuthorizedAck>) -> RuntimeHookRegistry {
    let handler: HookHandler = Arc::new(move |event, _| {
        let failure = failure.clone();
        Box::pin(async move {
            if matches!(&event.body, StreamEventBody::AuthorizationCompleted(data)
                if data.outcome == adam_protocol::AuthorizationOutcome::Authorized)
                && failure.calls.fetch_add(1, Ordering::SeqCst) == 0
            {
                assert!(event.id().is_some(), "the actual stored event is stamped");
                if let Some(abort) = &failure.abort {
                    abort.cancel();
                }
                return Err(Box::new(adam_harness::HarnessError::boundary_hook(
                    adam_harness::HarnessError::message(LOST_ACK),
                )) as BoxError);
            }
            Ok(())
        })
    });
    create_runtime_hook_registry(&[ResolvedHookDefinition {
        slug: "signin-ack".into(),
        definition: Arc::new(HookDefinition {
            events: std::collections::BTreeMap::from([(
                HookEventKey::Event("authorization.completed"),
                handler,
            )]),
        }),
        source: ModuleSourceRef::new("hooks/signin-ack.rs", "hooks/signin-ack.rs"),
    }])
}

/// Runs callback publication and cancellation with the same real owner and sealed log scope.
async fn failed_publication_host(step: Step) -> (SessionResult<DurableStepResult>, Vec<JsonValue>) {
    let run_id = step.session_state.session_id.clone();
    let slot: Arc<Mutex<Option<SessionResult<DurableStepResult>>>> = Arc::new(Mutex::new(None));
    let step = Arc::new(step);
    let result = slot.clone();
    let (engine, outcome) = support::run_ctx(&run_id, move |ctx| {
        let (step, result) = (step.clone(), result.clone());
        async move {
            let workflow_ctx = ctx.clone();
            let captured = result.clone();
            let checkpoint = ctx
                .step("callback-publication", JsonValue::Null, move |_step, _| {
                    let (step, ctx, captured) =
                        (step.clone(), workflow_ctx.clone(), captured.clone());
                    async move {
                        let mut deps = TurnStepDependencies::new(ctx.writable(None));
                        deps.harness_step = Some(step.harness_step.clone());
                        deps.bundle_override = step.bundle_override.clone();
                        let input = TurnStepInput {
                            abort: step.abort.clone(),
                            steering: None,
                            input: step.input.clone(),
                            serialized_context: step.serialized_context.clone(),
                            session_state: step.session_state.clone(),
                        };
                        let outcome = Box::pin(run_session_step(&input, &deps, &ctx)).await;
                        // An error has no newer checkpoint: preserve the actual admitted input
                        // snapshot. Never reconstruct a call owner from the public event or JSON.
                        let checkpoint = match &outcome {
                            Ok(result) => (
                                result.fields.serialized_context.clone(),
                                result.fields.session_state.clone(),
                            ),
                            Err(_) => (input.serialized_context, input.session_state),
                        };
                        *captured.lock() = Some(outcome);
                        serde_json::to_value(checkpoint)
                            .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))
                    }
                })
                .await?;
            let (serialized_context, session_state): (JsonObject, DurableSessionState) =
                serde_json::from_value(checkpoint)
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let before = ctx
                .step("before-cancel-tail", JsonValue::Null, {
                    let writable = ctx.writable(None);
                    let private = ctx.writable(Some("eve.internal.inline-completion.v1"));
                    let context_session = serialized_context
                        .get(adam_context::keys::SESSION_ID_KEY.name())
                        .cloned();
                    let emission_turn = session_state.emission_state.turn_id.clone();
                    move |_, _| {
                        let writable = writable.clone();
                        let private = private.clone();
                        let context_session = context_session.clone();
                        let emission_turn = emission_turn.clone();
                        async move {
                            let page = private.read_chunks(0, 128).await.map_err(|error| {
                                adam_workflow::StepError::fatal(error.to_string())
                            })?;
                            let metadata = page.chunks.iter().map(|chunk| {
                                let value: JsonValue = serde_json::from_slice(chunk).unwrap();
                                json!({"record":value["record"], "run":value["binding"]["run_id"], "session":value["binding"]["session_id"], "turn":value["binding"]["current"]["turnId"]})
                            }).collect::<Vec<_>>();
                            assert!(emission_turn.is_empty(), "the ended turn cannot supply a cancellation owner");
                            assert_eq!(metadata.len(), 1, "the complete handler failure leaves only authorization.begin");
                            assert_eq!(metadata[0]["record"], "authorization.begin");
                            assert_eq!(metadata[0]["run"], private.run_id());
                            assert_eq!(metadata[0]["session"], context_session.unwrap());
                            assert!(metadata[0]["turn"].as_str().is_some_and(|turn| !turn.is_empty()));
                            let tail = writable.tail_index().await.map_err(|error| {
                                adam_workflow::StepError::fatal(error.to_string())
                            })?;
                            Ok(json!(tail))
                        }
                    }
                })
                .await?;
            let cancelled = adam_session::settle_cancelled_turn_step::settle_cancelled_turn_step(
                &ctx,
                &serialized_context,
                &session_state,
                &ctx.writable(None),
            )
            .await;
            assert!(
                cancelled.is_err(),
                "unacknowledged authorization publication cannot be guessed settled by cancellation"
            );
            let after = ctx
                .step("after-cancel-tail", JsonValue::Null, {
                    let writable = ctx.writable(None);
                    move |_, _| {
                        let writable = writable.clone();
                        async move {
                            let tail = writable.tail_index().await.map_err(|error| {
                                adam_workflow::StepError::fatal(error.to_string())
                            })?;
                            Ok(json!(tail))
                        }
                    }
                })
                .await?;
            assert_eq!(
                after, before,
                "refused cancellation must not publish a duplicate or contradictory settlement"
            );
            Ok(JsonValue::Null)
        }
    })
    .await;
    outcome.expect("native callback/publication/cancellation host completes");
    let mut events = Vec::new();
    let page = engine
        .store()
        .stream_chunks(&run_id, "default", 0, 10_000)
        .await
        .unwrap();
    for chunk in page.chunks {
        for line in String::from_utf8_lossy(&chunk)
            .lines()
            .filter(|line| !line.trim().is_empty())
        {
            events.push(serde_json::from_str(line).unwrap());
        }
    }
    let result = slot.lock().take().expect("actual callback step ran");
    (result, events)
}

#[tokio::test]
async fn signin_stored_authorized_without_full_handler_ack_never_executes_or_republishes_on_cancel()
{
    for cancel_at_failure in [false, true] {
        let audit = Arc::new(SignInAudit::default());
        let (first, _, runner) = first_step(audit.clone(), false, false).await;
        let (mut step, attempt) = callback(cold_checkpoint(first.fields).await, runner);
        let abort = adam_definitions::context::CancelToken::new();
        *audit.abort.lock() = Some(abort.clone());
        step.abort = Some(abort.clone());
        let observer = Arc::new(LoseAuthorizedAck {
            calls: AtomicUsize::new(0),
            abort: cancel_at_failure.then_some(abort),
        });
        step.bundle_override =
            Some(bundle_with_hook_registry(failing_authorization_registry(observer.clone())).await);
        let (result, events) = failed_publication_host(step).await;
        match &result {
            Err(error) => {
                assert!(
                    error.is_boundary_hook(),
                    "the original native publication boundary wins over cancellation"
                );
                assert!(error.to_string().contains(LOST_ACK));
            }
            Ok(result) => {
                assert_ne!(
                    result.action,
                    DurableStepAction::Cancelled,
                    "a committed authorization publication failure cannot become cancellation rollback"
                );
                assert!(events.iter().any(|event| {
                    event["type"] == "turn.failed"
                        && event["data"]["message"]
                            .as_str()
                            .is_some_and(|message| message.contains(LOST_ACK))
                }));
            }
        }
        assert_eq!(observer.calls.load(Ordering::SeqCst), 1);
        assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
        assert_eq!(audit.model_calls.load(Ordering::SeqCst), 1);
        assert!(audit.executions.lock().is_empty());
        let settlements = sign_in_events(&events, &attempt);
        assert_eq!(settlements.len(), 1);
        assert_eq!(settlements[0]["data"]["outcome"], "authorized");
        let public = serde_json::to_string(&events).unwrap();
        for private in [
            "private-signin-code",
            "private-signin-verifier",
            "private-signin-bearer",
        ] {
            assert!(!public.contains(private));
        }
    }
}
