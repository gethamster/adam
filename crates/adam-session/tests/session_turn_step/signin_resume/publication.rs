//! A stored authorization event is not a full-handler acknowledgement.
use super::*;
use adam_session::session::event_sink::SessionEventSinkExtensions;

const LOST_ACK: &str = "native sign-in authorization ACK lost";

struct LoseAuthorizedAck {
    calls: AtomicUsize,
    abort: Option<adam_definitions::context::CancelToken>,
}

impl SessionEventSinkExtensions for LoseAuthorizedAck {
    fn observe<'a>(
        &'a self,
        _ctx: &'a adam_context::SharedContext,
        event: &'a adam_protocol::StreamEvent,
        _messages: Option<&'a [adam_protocol::ModelMessage]>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            if matches!(&event.body, StreamEventBody::AuthorizationCompleted(data)
                if data.outcome == adam_protocol::AuthorizationOutcome::Authorized)
                && self.calls.fetch_add(1, Ordering::SeqCst) == 0
            {
                assert!(event.id().is_some(), "the actual stored event is stamped");
                if let Some(abort) = &self.abort {
                    abort.cancel();
                }
                return Err(adam_session::error::SessionError::from(
                    adam_harness::HarnessError::boundary_hook(adam_harness::HarnessError::message(
                        LOST_ACK,
                    )),
                ));
            }
            Ok(())
        })
    }
}

/// Runs callback publication and cancellation with the same real owner and sealed log scope.
async fn failed_publication_host(step: Step) -> (SessionResult<DurableStepResult>, Vec<JsonValue>) {
    let run_id = "signin-publication-lost-ack";
    let slot: Arc<Mutex<Option<SessionResult<DurableStepResult>>>> = Arc::new(Mutex::new(None));
    let step = Arc::new(step);
    let result = slot.clone();
    let (engine, outcome) = support::run_ctx(run_id, move |ctx| {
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
                        deps.extensions = step
                            .extensions
                            .clone()
                            .expect("actual sink observer installed");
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
        .stream_chunks(run_id, "default", 0, 10_000)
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
        step.extensions = Some(observer.clone());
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
