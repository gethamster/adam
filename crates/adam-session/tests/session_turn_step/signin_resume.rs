//! Sign-in resumes native model-selected calls, rather than asking the model to choose again.
use super::*;
#[path = "signin_resume/cancellation.rs"]
mod cancellation;
#[path = "signin_resume/publication.rs"]
mod publication;
use std::sync::atomic::AtomicBool;

use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionPrincipal, InteractiveAuthorizationDefinition,
    StartedAuthorization, TokenResult, ToolAuthOptions, define_interactive_authorization,
};
use adam_definitions::tool::ToolOutcome;
use adam_harness::authorization::{CALLBACK_BASE_URL_KEY, get_pending_authorization};
use adam_harness::{HarnessToolDefinition, HarnessToolMap, ToolLoopHarness, ToolLoopHarnessConfig};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_session::session::turn_step_types::DurableStepResultFields;
use adam_workflow::{
    Engine, EngineConfig, SqliteStore, StartOptions, WorkflowRegistry, WorldStore,
};

#[derive(Default)]
struct SignInAudit {
    model_calls: AtomicUsize,
    steering: AtomicBool,
    retry_after_refusal: AtomicBool,
    refusal_retryable: AtomicBool,
    refusal_reason: Mutex<Option<String>>,
    retry_result: Mutex<Option<String>>,
    authored_turns: Mutex<Vec<String>>,
    hold_completion: AtomicBool,
    completion_entered: tokio::sync::Notify,
    completion_release: tokio::sync::Notify,
    token_finished: AtomicUsize,
    token_returned: tokio::sync::Notify,
    token_errors: Mutex<Vec<String>>,
    abort: Mutex<Option<adam_definitions::context::CancelToken>>,
    starts: AtomicUsize,
    completions: AtomicUsize,
    sibling_effects: AtomicUsize,
    executions: Mutex<Vec<(String, JsonValue, SessionAuthContext)>>,
    completion_principals: Mutex<Vec<ConnectionPrincipal>>,
    milestones: Mutex<Vec<String>>,
}

fn requester() -> SessionAuthContext {
    serde_json::from_value(json!({
        "authenticator":"native-signin-resume", "issuer":"https://issuer.example",
        "principalId":"alice", "principalType":"user", "subject":"private-alice-subject",
        "attributes":{"privateClaim":"private-alice-claim"}
    }))
    .expect("native requester")
}

fn provider(audit: Arc<SignInAudit>, refused: bool) -> Arc<dyn Authorization> {
    let started = audit.clone();
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("Weather".into()),
        connector: Some("native-weather".into()),
        evict: None,
        get_token: Arc::new(|_| {
            Box::pin(async { Err(ConnectionAuthError::required("weather_shared")) })
        }),
        start_authorization: Arc::new(move |request, _| {
            assert_eq!(request.principal.user_id(), Some("alice"));
            started.starts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: serde_json::from_value(json!({"url":"https://idp.example/signin"}))
                        .unwrap(),
                    resume: Some(json!({"verifier":"private-signin-verifier"})),
                })
            })
        }),
        complete_authorization: Arc::new(move |request| {
            audit.completions.fetch_add(1, Ordering::SeqCst);
            audit
                .milestones
                .lock()
                .push("complete-authorization".into());
            audit.completion_principals.lock().push(request.principal);
            assert_eq!(
                request.resume,
                Some(json!({"verifier":"private-signin-verifier"}))
            );
            assert_eq!(
                request.callback.params.get("code").map(String::as_str),
                Some("private-signin-code")
            );
            let completing = audit.clone();
            Box::pin(async move {
                if completing.hold_completion.load(Ordering::SeqCst) {
                    completing.completion_entered.notify_one();
                    completing.completion_release.notified().await;
                }
                if refused {
                    Err(ConnectionAuthError::Failed(
                        adam_protocol::ConnectionAuthorizationFailedError::new(
                            "weather_shared",
                            Some("private-provider-cause: callback private-signin-code, private-signin-bearer; https://private-idp.example/callback?verifier=private-signin-verifier".into()),
                            Some(completing.refusal_reason.lock().clone().unwrap_or_else(|| "invalid_grant".into())),
                            Some(completing.refusal_retryable.load(Ordering::SeqCst)),
                        ),
                    ))
                } else {
                    Ok(TokenResult {
                        token: "private-signin-bearer".into(),
                        expires_at: None,
                        provider_subject: None,
                    })
                }
            })
        }),
    })
}

/// The test seam only installs the real harness; it never invokes a protected executor itself.
fn native_runner(audit: Arc<SignInAudit>, shared: bool, refused: bool) -> HarnessStepRunner {
    let provider = provider(audit.clone(), refused);
    script_call(move |mut call| {
        let (audit, provider) = (audit.clone(), provider.clone());
        async move {
            let mut tools = HarnessToolMap::new();
            for name in if shared {
                vec!["weather", "forecast"]
            } else {
                vec!["weather"]
            } {
                let mut tool = HarnessToolDefinition::new(name, "Read weather", serde_json::from_value(json!({
                    "type":"object", "properties":{"city":{"type":"string"}}, "required":["city"]
                })).unwrap());
                let (provider, observed, name) =
                    (provider.clone(), audit.clone(), name.to_string());
                let auth_scope = name.clone();
                tool.execute = Some(adam_harness::tool_auth::create_tool_execute_with_auth(
                    &auth_scope,
                    Arc::new(move |input, ctx| {
                        let (provider, observed, name) =
                            (provider.clone(), observed.clone(), name.clone());
                        Box::pin(async move {
                            assert_eq!(ctx.session().auth.current, Some(requester()));
                            observed
                                .authored_turns
                                .lock()
                                .push(ctx.session().turn.id.clone());
                            let token = ctx
                                .get_token(
                                    provider,
                                    Some(ToolAuthOptions {
                                        auth_key: Some("weather_shared".into()),
                                        ..Default::default()
                                    }),
                                )
                                .await;
                            let token = token.map_err(|error| {
                                observed.token_errors.lock().push(error.to_string());
                                adam_definitions::tool::ToolError::Authorization(error)
                            });
                            observed.token_finished.fetch_add(1, Ordering::SeqCst);
                            observed.token_returned.notify_one();
                            let token = token?;
                            assert_eq!(token.token, "private-signin-bearer");
                            observed.milestones.lock().push(format!("execute-{name}"));
                            observed.executions.lock().push((
                                name.clone(),
                                input.clone(),
                                requester(),
                            ));
                            Ok(ToolOutcome::Value(
                                json!({"tool":name,"city":input["city"],"weather":"sunny"}),
                            ))
                        })
                    }),
                ));
                tools.insert(tool.name.clone(), tool);
            }
            if shared {
                let observed = audit.clone();
                let mut sibling = HarnessToolDefinition::new(
                    "completed_sibling",
                    "Complete independently",
                    Default::default(),
                );
                sibling.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
                    let observed = observed.clone();
                    async move {
                        observed.sibling_effects.fetch_add(1, Ordering::SeqCst);
                        Ok(ToolOutcome::Value(json!("sibling finished")))
                    }
                }));
                tools.insert(sibling.name.clone(), sibling);
            }
            call.session.agent.tools = tools
                .values()
                .map(|tool| adam_harness::types::SessionToolDefinition {
                    name: tool.name.clone(),
                    description: tool.description.clone(),
                    input_schema: Some(tool.input_schema.clone()),
                    ..Default::default()
                })
                .collect();
            call.session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
                model: support::bundle::model_reference("signin-resume/mock"),
                reasoning: None,
            });
            call.session.compaction.threshold = 100_000;
            let observed = audit.clone();
            let model: adam_model::SharedModel = Arc::new(MockModel::respond(move |request| {
                let index = observed.model_calls.fetch_add(1, Ordering::SeqCst);
                observed.milestones.lock().push(format!("provider-{index}"));
                if index == 0 {
                    let mut calls = vec![MockModelToolCall {
                        id: Some("call-weather".into()),
                        ..MockModelToolCall::new("weather", json!({"city":"Lisbon"}))
                    }];
                    if shared {
                        calls.push(MockModelToolCall {
                            id: Some("call-forecast".into()),
                            ..MockModelToolCall::new("forecast", json!({"city":"Porto"}))
                        });
                        calls.push(MockModelToolCall {
                            id: Some("call-sibling".into()),
                            ..MockModelToolCall::new("completed_sibling", json!({}))
                        });
                    }
                    MockModelResponse {
                        tool_calls: calls,
                        ..Default::default()
                    }
                } else if observed.steering.load(Ordering::SeqCst) {
                    assert!(observed.executions.lock().is_empty());
                    MockModelResponse::from("Hello.")
                } else {
                    assert!(
                        request
                            .tool_results
                            .iter()
                            .any(|result| result.id == "call-weather"),
                        "original call must settle before the next model request"
                    );
                    if shared {
                        assert!(
                            request
                                .tool_results
                                .iter()
                                .any(|result| result.id == "call-forecast")
                        );
                        assert_eq!(observed.sibling_effects.load(Ordering::SeqCst), 1);
                    }
                    if observed.retry_after_refusal.load(Ordering::SeqCst) {
                        if index == 1 {
                            return MockModelResponse {
                                tool_calls: vec![MockModelToolCall {
                                    id: Some("call-weather-retry".into()),
                                    ..MockModelToolCall::new("weather", json!({"city":"Lisbon"}))
                                }],
                                ..Default::default()
                            };
                        }
                        let retry = request
                            .tool_results
                            .iter()
                            .find(|result| result.id == "call-weather-retry")
                            .expect(
                                "the actual retry call settles before the next provider request",
                            );
                        assert!(retry.is_error);
                        let output = retry.output.to_string();
                        assert!(output.contains("already failed in this turn"), "{output}");
                        *observed.retry_result.lock() = Some(output);
                    }
                    MockModelResponse::from("Weather request finished.")
                }
            }));
            let mut config = ToolLoopHarnessConfig::new(
                RunMode::Conversation,
                tools,
                ToolLoopHarnessConfig::resolve_model_fn(move |_, _| {
                    let model = model.clone();
                    async move { Ok(model) }
                }),
            );
            config.handle_event = Some(call.handle_event);
            config.history_view = Some(call.history_view);
            config.abort = audit.abort.lock().clone();
            Box::pin(ToolLoopHarness::new(config).run_step(call.session, call.input))
                .await
                .map_err(|error| Box::new(error) as BoxError)
        }
    })
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounds the actual Session host fixture outside its durable workflow body"
)]
async fn run(step: Step) -> (DurableStepResult, Vec<JsonValue>) {
    let (result, events) = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        turn_step_with_events(step),
    )
    .await
    .expect("native sign-in journey must settle");
    (result.expect("actual Session step succeeds"), events)
}

async fn cold_checkpoint(fields: DurableStepResultFields) -> DurableStepResultFields {
    let input = serde_json::to_value(fields).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("signin-call.sqlite");
    let registry = WorkflowRegistry::new();
    registry.register_fn("signin-call-checkpoint", |ctx, input| {
        Box::pin(async move {
            ctx.step(
                "parked-call",
                input,
                |_step, value| async move { Ok(value) },
            )
            .await
        })
    });
    let store = Arc::new(SqliteStore::open(&path).await.unwrap());
    let engine = Engine::new(
        store.clone() as Arc<dyn WorldStore>,
        registry,
        EngineConfig::for_deployment("signin-call-checkpoint"),
    );
    let run = engine
        .start(
            "signin-call-checkpoint",
            input.clone(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    engine.drive(&run_id).await.unwrap();
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);
    let reopened = SqliteStore::open(&path).await.unwrap();
    let rows = reopened.list_steps(&run_id).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].output.as_ref(), Some(&input));
    let fields = serde_json::from_value(rows[0].output.clone().unwrap()).unwrap();
    reopened.pool().close().await;
    fields
}

async fn first_step(
    audit: Arc<SignInAudit>,
    shared: bool,
    refused: bool,
) -> (DurableStepResult, Vec<JsonValue>, HarnessStepRunner) {
    let runner = native_runner(audit, shared, refused);
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert(
        "eve.auth".into(),
        serde_json::to_value(requester()).unwrap(),
    );
    context.insert(
        CALLBACK_BASE_URL_KEY.name().into(),
        json!("https://app.example"),
    );
    let mut initial = stub_session();
    initial.session_id = context
        .get(adam_context::keys::SESSION_ID_KEY.name())
        .and_then(JsonValue::as_str)
        .expect("the native context owns the session identity")
        .to_owned();
    let mut step = Step::new(context, durable_state(&initial), runner.clone());
    step.input = Some(deliver(
        json!({"auth":requester(),"payloads":[{"message":"Read the weather."}]}),
    ));
    let (result, events) = run(step).await;
    (result, events, runner)
}

fn callback(fields: DurableStepResultFields, runner: HarnessStepRunner) -> (Step, String) {
    let pending = get_pending_authorization(fields.session_state.session_state())
        .expect("actual call parked for sign-in");
    assert_eq!(
        pending.challenges.len(),
        1,
        "shared calls use one native attempt"
    );
    let challenge = &pending.challenges[0];
    let attempt = challenge.attempt_id.clone().unwrap();
    let mut step = Step::new(fields.serialized_context, fields.session_state, runner);
    step.input = Some(deliver(json!({"payloads":[{"authorizationCallback":{
        "attemptId":attempt,"connectionName":challenge.name,"callback":{"method":"GET","params":{"code":"private-signin-code"}}
    }}]})));
    (step, attempt)
}

fn sign_in_events<'a>(events: &'a [JsonValue], attempt: &str) -> Vec<&'a JsonValue> {
    events
        .iter()
        .filter(|event| {
            event["type"] == "authorization.completed" && event["data"]["attemptId"] == attempt
        })
        .collect()
}

// The owning host reads all namespaces: this includes the private CompletionLog records as
// well as public event details and the actual model history.
fn assert_private(events: &[JsonValue], result: &DurableStepResult) {
    let public = serde_json::to_string(&(
        events,
        &result.fields.session_state.snapshot.session.history,
    ))
    .unwrap();
    for private in [
        "private-signin-code",
        "private-signin-verifier",
        "private-signin-bearer",
        "private-alice-claim",
        "private-alice-subject",
        "private-provider-cause",
        "https://private-idp.example",
    ] {
        assert!(
            !public.contains(private),
            "private sign-in data leaked: {private}"
        );
    }
}

#[tokio::test]
async fn signin_success_cold_resumes_the_original_call_before_the_next_model_request_once() {
    let audit = Arc::new(SignInAudit::default());
    let (first, initial_events, runner) = first_step(audit.clone(), false, false).await;
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 1);
    assert!(audit.executions.lock().is_empty());
    let fields = cold_checkpoint(first.fields).await;
    let (step, attempt) = callback(fields, runner.clone());
    let (resumed, events) = run(step).await;
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert_eq!(
        *audit.executions.lock(),
        vec![("weather".into(), json!({"city":"Lisbon"}), requester())]
    );
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(sign_in_events(&events, &attempt).len(), 1);
    assert_eq!(
        sign_in_events(&events, &attempt)[0]["data"]["outcome"],
        "authorized"
    );
    let completed = events
        .iter()
        .position(|event| event["type"] == "authorization.completed")
        .unwrap();
    let result = events
        .iter()
        .position(|event| event["type"] == "action.result")
        .unwrap();
    assert!(completed < result);
    let requested = initial_events
        .iter()
        .find(|event| event["type"] == "actions.requested")
        .expect("original request");
    for coordinate in ["turnId", "sequence", "stepIndex"] {
        assert_eq!(
            events[result]["data"][coordinate], requested["data"][coordinate],
            "captured call owns its result coordinate {coordinate}"
        );
    }
    assert!(
        !events[completed..result]
            .iter()
            .any(|event| event["type"] == "step.started")
    );
    assert_eq!(
        initial_events
            .iter()
            .chain(&events)
            .filter(|event| event["type"] == "actions.requested")
            .count(),
        1
    );
    assert_eq!(
        audit.completion_principals.lock()[0].user_id(),
        Some("alice")
    );
    assert_private(&events, &resumed);
    let mut replay = Step::new(
        resumed.fields.serialized_context,
        resumed.fields.session_state,
        runner,
    );
    replay.input = Some(deliver(json!({"payloads":[{"authorizationCallback":{
        "attemptId":attempt,"connectionName":"weather_shared","callback":{"method":"GET","params":{"code":"private-signin-code"}}
    }}]})));
    let (replayed, replay_events) = run(replay).await;
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert_eq!(audit.executions.lock().len(), 1);
    assert_eq!(
        audit.model_calls.load(Ordering::SeqCst),
        3,
        "an explicit new Session step can call the provider without replaying accepted work"
    );
    assert!(sign_in_events(&replay_events, &attempt).is_empty());
    assert!(
        !replay_events
            .iter()
            .any(|event| event["type"] == "actions.requested")
    );
    assert!(get_pending_authorization(replayed.fields.session_state.session_state()).is_none());
    assert_private(&replay_events, &replayed);
}

#[tokio::test]
async fn signin_rejected_completion_reports_failed_and_never_authorized_or_executes_the_call() {
    let audit = Arc::new(SignInAudit::default());
    let (first, initial_events, runner) = first_step(audit.clone(), false, true).await;
    let original_turn = initial_events
        .iter()
        .find(|event| event["type"] == "authorization.required")
        .expect("original native publication")["data"]["turnId"]
        .as_str()
        .unwrap()
        .to_string();
    audit.retry_after_refusal.store(true, Ordering::SeqCst);
    let (mut step, attempt) = callback(cold_checkpoint(first.fields).await, runner);
    step.model_calls_per_step = 2;
    let (resumed, events) = run(step).await;
    let completed = sign_in_events(&events, &attempt);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["outcome"], "failed");
    assert_eq!(completed[0]["data"]["reason"], "invalid_grant");
    let execution_turn = completed[0]["data"]["turnId"].as_str().unwrap().to_string();
    assert_ne!(original_turn, execution_turn);
    assert_eq!(
        audit.starts.load(Ordering::SeqCst),
        1,
        "terminal failure cannot start the same grant again in the rebound execution turn"
    );
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert!(audit.executions.lock().is_empty());
    assert!(
        audit
            .token_errors
            .lock()
            .iter()
            .any(|error| error == "Connection authorization could not be completed.")
    );
    assert!(
        audit
            .token_errors
            .lock()
            .iter()
            .all(|error| !error.contains("private-provider-cause")
                && !error.contains("https://private-idp.example"))
    );
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 3);
    assert!(
        audit
            .retry_result
            .lock()
            .as_ref()
            .unwrap()
            .contains("already failed in this turn")
    );
    assert_eq!(
        *audit.authored_turns.lock(),
        vec![
            original_turn.clone(),
            original_turn.clone(),
            execution_turn.clone()
        ],
        "the resumed authored callback keeps its original context, while a fresh call belongs to the current execution turn"
    );
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "authorization.required")
    );
    let original_result = events
        .iter()
        .find(|event| {
            event["type"] == "action.result" && event["data"]["result"]["callId"] == "call-weather"
        })
        .unwrap();
    assert_eq!(original_result["data"]["turnId"], original_turn);
    let retry_result = events
        .iter()
        .find(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["callId"] == "call-weather-retry"
        })
        .unwrap();
    assert_eq!(retry_result["data"]["turnId"], execution_turn);
    assert!(events.iter().any(
        |event| event["type"] == "turn.completed" && event["data"]["turnId"] == execution_turn
    ));
    let history =
        serde_json::to_string(&resumed.fields.session_state.snapshot.session.history).unwrap();
    assert!(history.contains("Read the weather."));
    assert!(history.contains("already failed in this turn"));
    assert_private(&events, &resumed);
}

#[tokio::test]
async fn signin_retryable_completion_failure_can_request_a_new_attempt_in_the_current_turn() {
    let audit = Arc::new(SignInAudit::default());
    audit.refusal_retryable.store(true, Ordering::SeqCst);
    let (first, _, runner) = first_step(audit.clone(), false, true).await;
    audit.retry_after_refusal.store(true, Ordering::SeqCst);
    let (mut step, attempt) = callback(cold_checkpoint(first.fields).await, runner);
    step.model_calls_per_step = 2;
    let (resumed, events) = run(step).await;
    let completed = sign_in_events(&events, &attempt);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["outcome"], "failed");
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert_eq!(audit.starts.load(Ordering::SeqCst), 2);
    assert!(audit.executions.lock().is_empty());
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "authorization.required")
            .count(),
        1
    );
    let pending = get_pending_authorization(resumed.fields.session_state.session_state())
        .expect("the retryable grant remains eligible for a new sign-in");
    assert_eq!(pending.challenges.len(), 1);
    assert_ne!(
        pending.challenges[0].attempt_id.as_deref(),
        Some(attempt.as_str())
    );
    assert!(
        audit
            .token_errors
            .lock()
            .iter()
            .all(|error| !error.contains("already failed in this turn"))
    );
    assert_private(&events, &resumed);
}

#[tokio::test]
async fn signin_shared_attempt_settles_once_resumes_both_original_calls_and_keeps_completed_sibling()
 {
    let audit = Arc::new(SignInAudit::default());
    let (first, _, runner) = first_step(audit.clone(), true, false).await;
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(audit.sibling_effects.load(Ordering::SeqCst), 1);
    assert!(audit.executions.lock().is_empty());
    let (step, attempt) = callback(cold_checkpoint(first.fields).await, runner);
    let (resumed, events) = run(step).await;
    assert_eq!(audit.starts.load(Ordering::SeqCst), 1);
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert_eq!(sign_in_events(&events, &attempt).len(), 1);
    let mut calls = audit.executions.lock().clone();
    calls.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        calls,
        vec![
            ("forecast".into(), json!({"city":"Porto"}), requester()),
            ("weather".into(), json!({"city":"Lisbon"}), requester())
        ]
    );
    assert_eq!(audit.sibling_effects.load(Ordering::SeqCst), 1);
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 2);
    assert_private(&events, &resumed);
}

#[tokio::test]
async fn signin_steering_retires_the_captured_call_so_a_late_callback_cannot_execute_it() {
    let audit = Arc::new(SignInAudit::default());
    let (first, _, runner) = first_step(audit.clone(), false, false).await;
    let pending = get_pending_authorization(first.fields.session_state.session_state()).unwrap();
    let challenge = pending.challenges[0].clone();
    audit.steering.store(true, Ordering::SeqCst);
    let mut steer = Step::new(
        first.fields.serialized_context,
        first.fields.session_state,
        runner.clone(),
    );
    steer.input = Some(deliver(
        json!({"auth":requester(),"payloads":[{"message":"Never mind; just say hello."}]}),
    ));
    let (steered, _) = run(steer).await;
    assert!(audit.executions.lock().is_empty());
    let models_after_steer = audit.model_calls.load(Ordering::SeqCst);
    let mut late = Step::new(
        steered.fields.serialized_context,
        steered.fields.session_state,
        runner,
    );
    late.input = Some(deliver(json!({"payloads":[{"authorizationCallback":{
        "attemptId":challenge.attempt_id,"connectionName":challenge.name,"callback":{"method":"GET","params":{"code":"private-signin-code"}}
    }}]})));
    let (result, events) = run(late).await;
    assert_eq!(audit.completions.load(Ordering::SeqCst), 0);
    assert!(audit.executions.lock().is_empty());
    assert_eq!(
        audit.model_calls.load(Ordering::SeqCst),
        models_after_steer + 1,
        "an explicit new Session step can request the provider without replaying the retired call"
    );
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "authorization.completed")
    );
    assert_private(&events, &result);
}

#[tokio::test]
async fn signin_challenge_only_legacy_callback_cannot_choose_or_execute_a_call() {
    let audit = Arc::new(SignInAudit::default());
    let challenge = serde_json::from_value(json!({
        "attemptId":"legacy-challenge-only", "name":"weather_shared",
        "challenge":{"url":"https://idp.example/signin"},
        "hookUrl":"https://app.example/callback",
        "principal":{"type":"user","id":"alice","issuer":"https://issuer.example"},
    }))
    .expect("old native sign-in challenge");
    let mut legacy_context = ContextContainer::new();
    legacy_context.set(&AUTH_KEY, Some(requester()));
    let state = adam_context::with_context(&adam_context::share(legacy_context), || {
        adam_harness::authorization::set_pending_authorization(None, &[challenge])
    });
    let legacy = set_harness_emission_state(
        &stub_session().with_state(Some(state)),
        &emission(1, true, 0, ""),
    );
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert(
        "eve.auth".into(),
        serde_json::to_value(requester()).unwrap(),
    );
    context.insert(
        CALLBACK_BASE_URL_KEY.name().into(),
        json!("https://app.example"),
    );
    let mut step = Step::new(
        context,
        durable_state(&legacy),
        native_runner(audit.clone(), false, false),
    );
    step.input = Some(deliver(json!({"payloads":[{"authorizationCallback":{
        "attemptId":"legacy-challenge-only", "connectionName":"weather_shared",
        "callback":{"method":"GET","params":{"code":"private-signin-code"}},
    }}]})));
    let (result, events) = run(step).await;
    let completed = sign_in_events(&events, "legacy-challenge-only");
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["outcome"], "failed");
    assert_eq!(
        audit.model_calls.load(Ordering::SeqCst),
        0,
        "a callback cannot ask the model to manufacture a replacement call"
    );
    assert_eq!(audit.completions.load(Ordering::SeqCst), 0);
    assert!(audit.executions.lock().is_empty());
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "actions.requested")
    );
    assert_private(&events, &result);
}

#[tokio::test]
async fn shared_signin_access_denied_declines_once_without_executing_either_stopped_call() {
    let audit = Arc::new(SignInAudit::default());
    *audit.refusal_reason.lock() = Some("access_denied".into());
    let (first, _, runner) = first_step(audit.clone(), true, true).await;
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(audit.sibling_effects.load(Ordering::SeqCst), 1);
    let (step, attempt) = callback(cold_checkpoint(first.fields).await, runner);
    let (resumed, events) = run(step).await;
    let completed = sign_in_events(&events, &attempt);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["outcome"], "declined");
    assert_eq!(completed[0]["data"]["reason"], "access_denied");
    assert_eq!(audit.starts.load(Ordering::SeqCst), 1);
    assert_eq!(audit.completions.load(Ordering::SeqCst), 1);
    assert!(audit.executions.lock().is_empty());
    assert_eq!(audit.sibling_effects.load(Ordering::SeqCst), 1);
    assert_eq!(audit.model_calls.load(Ordering::SeqCst), 2);
    assert_private(&events, &resumed);
}
