//! A cancelled native callback cannot publish or release credentials after its owner ends.
use super::*;

/// Keeps the actual stream store alive until the detached native executor has finished.
async fn cancelled_step_with_store(step: Step) -> (DurableStepResult, Arc<Engine>, String) {
    let run_id = "signin-resume-cancellation".to_string();
    let slot: Arc<Mutex<Option<DurableStepResult>>> = Arc::new(Mutex::new(None));
    let step = Arc::new(step);
    let result = slot.clone();
    let (engine, outcome) = support::run_ctx(&run_id, move |ctx| {
        let (step, result) = (step.clone(), result.clone());
        async move {
            let workflow_ctx = ctx.clone();
            let value = ctx
                .step(
                    "cancelled-signin-resume",
                    JsonValue::Null,
                    move |_step, _| {
                        let (step, ctx) = (step.clone(), workflow_ctx.clone());
                        async move {
                            let mut deps = TurnStepDependencies::new(ctx.writable(None));
                            deps.harness_step = Some(step.harness_step.clone());
                            let input = TurnStepInput {
                                abort: step.abort.clone(),
                                steering: None,
                                input: step.input.clone(),
                                serialized_context: step.serialized_context.clone(),
                                session_state: step.session_state.clone(),
                            };
                            let completed = Box::pin(run_session_step(&input, &deps, &ctx))
                                .await
                                .map_err(|error| {
                                adam_workflow::StepError::fatal(error.to_string())
                            })?;
                            assert_eq!(completed.action, DurableStepAction::Cancelled);
                            let public = ctx.writable(None);
                            let before = public.tail_index().await.map_err(|error| {
                                adam_workflow::StepError::fatal(error.to_string())
                            })?;
                            let Err(refused) = adam_session::settle_cancelled_turn_step::settle_cancelled_turn(
                                &completed.fields.serialized_context,
                                &completed.fields.session_state,
                                &public,
                            ).await else {
                                panic!("a public writer cannot replace the owning private publication journal");
                            };
                            assert!(refused.is_boundary_hook());
                            assert!(refused.to_string().contains("publication journal is unavailable"));
                            let after = public.tail_index().await.map_err(|error| {
                                adam_workflow::StepError::fatal(error.to_string())
                            })?;
                            assert_eq!(after, before, "the refused raw helper publishes no event");
                            serde_json::to_value(completed)
                                .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))
                        }
                    },
                )
                .await?;
            let mut completed: DurableStepResult = serde_json::from_value(value)
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            // This is the same owning WorkflowCtx/run/store that published the callback's
            // private completion log. The public writer alone cannot mint that authority.
            let settled = adam_session::settle_cancelled_turn_step::settle_cancelled_turn_step(
                &ctx,
                &completed.fields.serialized_context,
                &completed.fields.session_state,
                &ctx.writable(None),
            )
            .await
            .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            completed.fields.serialized_context = settled
                .transition
                .serialized_context
                .expect("settled context");
            completed.fields.session_state = settled
                .transition
                .session_state
                .expect("settled native checkpoint");
            *result.lock() = Some(completed);
            Ok(JsonValue::Null)
        }
    })
    .await;
    outcome.expect("cancelled host workflow and its owning settlement finish");
    let result = slot
        .lock()
        .take()
        .expect("actual Session step and journaled settlement ran");
    (result, engine, run_id)
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounds a native host barrier outside the durable workflow body"
)]
async fn reached_signin_barrier(barrier: &tokio::sync::Notify) {
    tokio::time::timeout(std::time::Duration::from_secs(20), barrier.notified())
        .await
        .expect("native sign-in barrier is reached");
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounds joining the native cancelled host outside the durable workflow body"
)]
async fn joined_cancelled_step(
    handle: tokio::task::JoinHandle<(DurableStepResult, Arc<Engine>, String)>,
) -> (DurableStepResult, Arc<Engine>, String) {
    tokio::time::timeout(std::time::Duration::from_secs(20), handle)
        .await
        .expect("cancellation returns without releasing the strategy")
        .expect("native host task finishes")
}

#[tokio::test]
async fn signin_cancellation_seals_late_completion_and_cold_callback_cannot_resume_the_call() {
    let audit = Arc::new(SignInAudit::default());
    let (first, _, runner) = first_step(audit.clone(), false, false).await;
    let (mut step, attempt) = callback(cold_checkpoint(first.fields).await, runner.clone());
    let abort = adam_definitions::context::CancelToken::new();
    *audit.abort.lock() = Some(abort.clone());
    audit.hold_completion.store(true, Ordering::SeqCst);
    step.abort = Some(abort.clone());
    let running = tokio::spawn(cancelled_step_with_store(step));
    reached_signin_barrier(&audit.completion_entered).await;
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert!(audit.executions.lock().is_empty());
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 1);
    abort.cancel();
    let (cancelled, engine, run_id) = joined_cancelled_step(running).await;
    assert_eq!(cancelled.action, DurableStepAction::Cancelled);
    assert!(audit.executions.lock().is_empty());
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 1);
    let fields = cancelled.fields;
    assert!(get_pending_authorization(fields.session_state.session_state()).is_none());
    // The cancelled Session invocation has returned and its reporter is sealed before the
    // provider is allowed to finish. A late token must not reach the original executor.
    audit.hold_completion.store(false, Ordering::SeqCst);
    audit.completion_release.notify_one();
    while audit.token_finished.load(Ordering::SeqCst) < 2 {
        reached_signin_barrier(&audit.token_returned).await;
    }
    assert!(audit.executions.lock().is_empty());
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert_eq!(
        audit.token_errors.lock().last().map(String::as_str),
        Some("Connection authorization could not be completed.")
    );
    let mut stored_events = Vec::new();
    for name in engine.store().list_streams(&run_id).await.unwrap() {
        let page = engine
            .store()
            .stream_chunks(&run_id, &name, 0, 10_000)
            .await
            .unwrap();
        for chunk in page.chunks {
            for line in String::from_utf8_lossy(&chunk)
                .lines()
                .filter(|line| !line.trim().is_empty())
            {
                stored_events.push(serde_json::from_str::<JsonValue>(line).unwrap());
            }
        }
    }
    assert!(
        !sign_in_events(&stored_events, &attempt)
            .iter()
            .any(|event| event["data"]["outcome"] == "authorized")
    );
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 1);
    let fields = cold_checkpoint(fields).await;
    *audit.abort.lock() = None;
    let mut late = Step::new(fields.serialized_context, fields.session_state, runner);
    late.input = Some(deliver(json!({"payloads":[{"authorizationCallback":{
        "attemptId":attempt,"connectionName":"weather_shared","callback":{"method":"GET","params":{"code":"private-signin-code"}}
    }}]})));
    let (result, events) = run(late).await;
    assert!(audit.executions.lock().is_empty());
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert_eq!(
        audit.model_calls.load(Ordering::SeqCst),
        2,
        "an explicit new Session step can call the provider without reviving cancelled work"
    );
    assert!(sign_in_events(&events, &attempt).is_empty());
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "actions.requested")
    );
    assert!(get_pending_authorization(result.fields.session_state.session_state()).is_none());
    assert_private(&events, &result);
}
