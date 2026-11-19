//! Normal sign-in resumes the private requester after SQLite and a different speaker.
use super::*;
use adam_context::keys::SESSION_KEY;
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionPrincipal, InteractiveAuthorizationDefinition,
    StartedAuthorization, TokenResult, define_interactive_authorization,
};
use adam_definitions::tool::ToolOutcome;
use adam_harness::authorization::{CALLBACK_BASE_URL_KEY, get_pending_authorization};
use adam_harness::execute_tool::{HarnessToolDefinition, ToolExecuteOptions};
use adam_harness::model_call::NormalizedToolOutcome;
use adam_workflow::{
    Engine, EngineConfig, RunStatus, SqliteStore, StartOptions, WorkflowRegistry, WorldStore,
};

#[expect(
    clippy::disallowed_methods,
    reason = "bounds the native workflow fixture outside its durable body"
)]
async fn bounded_step(step: Step) -> SessionResult<DurableStepResult> {
    tokio::time::timeout(std::time::Duration::from_secs(20), turn_step(step))
        .await
        .expect("native sign-in step must settle")
}

fn requester(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "authenticator":"trusted-signin-fixture", "issuer":"https://issuer.example",
        "principalId":id, "principalType":"user", "subject":format!("private-subject-{id}"),
        "attributes":{"privateClaim":format!("private-claim-{id}"),"roles":["author"]}
    }))
    .unwrap()
}

/// A real durable workflow step is persisted, its pool closed, and reopened without runtime Arcs.
async fn cold_checkpoint(value: JsonValue) -> JsonValue {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("signin.sqlite");
    let registry = WorkflowRegistry::new();
    registry.register_fn("signin-checkpoint", |ctx, input| {
        Box::pin(async move {
            ctx.step(
                "pending-signin",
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
        EngineConfig::for_deployment("signin-fixture"),
    );
    let run = engine
        .start("signin-checkpoint", value.clone(), StartOptions::default())
        .await
        .unwrap();
    let id = run.run_id().to_owned();
    engine.drive(&id).await.unwrap();
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);
    let reopened = SqliteStore::open(&path).await.unwrap();
    let steps = reopened.list_steps(&id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].output.as_ref(), Some(&value));
    let result = steps[0].output.clone().unwrap();
    reopened.pool().close().await;
    result
}

fn provider(log: Arc<Mutex<Vec<(&'static str, ConnectionPrincipal)>>>) -> Arc<dyn Authorization> {
    let started = log.clone();
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("native sign-in".into()),
        connector: None,
        evict: None,
        get_token: Arc::new(|_| {
            Box::pin(async { Err(ConnectionAuthError::required("protected")) })
        }),
        start_authorization: Arc::new(move |request, _| {
            started.lock().push(("start", request.principal));
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: serde_json::from_value(json!({"url":"https://idp.example/signin"}))
                        .unwrap(),
                    resume: Some(json!({"verifier":"private-verifier"})),
                })
            })
        }),
        complete_authorization: Arc::new(move |request| {
            log.lock().push(("complete", request.principal));
            assert_eq!(request.resume, Some(json!({"verifier":"private-verifier"})));
            assert_eq!(
                request.callback.params.get("code").map(String::as_str),
                Some("private-code")
            );
            Box::pin(async {
                Ok(TokenResult {
                    token: "fixture-bearer".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}

struct AppAuthorization(Arc<dyn Authorization>);
impl Authorization for AppAuthorization {
    fn credential_owner(&self) -> adam_definitions::connection::CredentialOwner {
        adam_definitions::connection::CredentialOwner::App
    }
    fn get_token(
        &self,
        request: adam_definitions::connection::TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        self.0.get_token(request)
    }
    fn interactive(&self) -> Option<&dyn adam_definitions::connection::InteractiveAuthorization> {
        Some(self)
    }
}
impl adam_definitions::connection::InteractiveAuthorization for AppAuthorization {
    fn start_authorization(
        &self,
        request: adam_definitions::connection::TokenRequest,
        callback_url: String,
    ) -> BoxFuture<'_, Result<StartedAuthorization, ConnectionAuthError>> {
        self.0
            .interactive()
            .unwrap()
            .start_authorization(request, callback_url)
    }
    fn complete_authorization(
        &self,
        request: adam_definitions::connection::CompleteAuthorizationRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        self.0
            .interactive()
            .unwrap()
            .complete_authorization(request)
    }
}

fn protected_tool(
    provider: Arc<dyn Authorization>,
    expected: Option<SessionAuthContext>,
) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new("protected", "", Default::default());
    tool.execute = Some(adam_harness::tool_auth::create_tool_execute_with_auth(
        "protected",
        Arc::new(move |_, ctx| {
            let provider = provider.clone();
            let expected = expected.clone();
            Box::pin(async move {
                assert_eq!(ctx.session().auth.current, expected);
                assert_eq!(live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()), expected);
                ctx.get_token(provider, None)
                    .await
                    .map_err(adam_definitions::tool::ToolError::Authorization)?;
                Ok(ToolOutcome::Value(json!({"authorized":true})))
            })
        }),
    ));
    tool
}

async fn protected_call(
    provider: Arc<dyn Authorization>,
    expected: Option<SessionAuthContext>,
) -> NormalizedToolOutcome {
    let tool = protected_tool(provider, expected);
    let wrapped = adam_harness::tools::wrap_tool_execute(
        &tool,
        &adam_harness::background_tools::create_background_tool_call_batch(),
    )
    .unwrap();
    wrapped(
        json!({}),
        ToolExecuteOptions {
            completion_lease: None,
            tool_call_id: "signin-call".into(),
            abort: Default::default(),
            messages: vec![],
        },
    )
    .await
    .unwrap()
}

async fn native_park(
    provider: Arc<dyn Authorization>,
    caller: Option<SessionAuthContext>,
) -> HarnessSession {
    let mut context =
        adam_context::deserialize_context(serialized_context(RunMode::Conversation).await)
            .await
            .unwrap();
    context.set(&AUTH_KEY, caller.clone());
    context.set(&CALLBACK_BASE_URL_KEY, "https://app.example".into());
    adam_connections::install_tool_authorization_factory(&mut context);
    let mut session =
        set_harness_emission_state(&stub_session(), &emission(1, true, 0, "alice-turn"));
    session.session_id = context.get(&SESSION_ID_KEY).cloned().unwrap();
    session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
        model: support::bundle::model_reference("authorization/mock"),
        reasoning: None,
    });
    session.compaction.threshold = 100_000;
    let tool = protected_tool(provider, caller);
    session.agent.tools = vec![adam_harness::types::SessionToolDefinition {
        name: tool.name.clone(),
        input_schema: Some(tool.input_schema.clone()),
        ..Default::default()
    }];
    let context = adam_context::share(context);
    let projection =
        adam_context::session_provider::derive_session(&context, session.state.as_ref()).unwrap();
    context.lock().set_virtual_context(&SESSION_KEY, projection);
    let model: adam_model::SharedModel = Arc::new(adam_model::mock::MockModel::respond(|_| {
        adam_model::mock::MockModelResponse {
            tool_calls: vec![adam_model::mock::MockModelToolCall {
                id: Some("signin-call".into()),
                ..adam_model::mock::MockModelToolCall::new("protected", json!({}))
            }],
            ..Default::default()
        }
    }));
    let mut config = adam_harness::ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        adam_harness::HarnessToolMap::from_iter([("protected".into(), tool)]),
        adam_harness::ToolLoopHarnessConfig::resolve_model_fn(move |_, _| {
            let model = model.clone();
            async move { Ok(model) }
        }),
    );
    config.handle_event = Some(Arc::new(|_, _| Box::pin(async { Ok(()) })));
    adam_context::scoped(
        context,
        Box::pin(adam_harness::ToolLoopHarness::new(config).run_step(session, None)),
    )
    .await
    .expect("the actual selected call parks for sign-in")
    .session
}

#[tokio::test]
async fn normal_signin_cold_callback_restores_full_requester_and_real_provider_then_accepts_bob() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let provider = provider(log.clone());
    let session = native_park(provider.clone(), Some(requester("alice"))).await;
    let pending = get_pending_authorization(session.state.as_ref()).unwrap();
    let attempt = pending.challenges[0].attempt_id.clone().unwrap();
    let scope = pending.challenges[0].name.clone();
    let cold = cold_checkpoint(serde_json::to_value(durable_state(&session)).unwrap()).await;
    let mut bob_context = serialized_context(RunMode::Conversation).await;
    bob_context.insert(
        "eve.auth".into(),
        serde_json::to_value(requester("alice")).unwrap(),
    );
    let mut bob = Step::new(
        bob_context,
        serde_json::from_value(cold).unwrap(),
        script(|session, _| {
            assert_eq!(
                live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                Some(requester("alice"))
            );
            assert!(get_pending_authorization(session.state.as_ref()).is_some());
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("heard Bob")),
                session,
            ))
        }),
    );
    bob.input = Some(deliver(
        json!({"auth":requester("bob"), "payloads":[{"message":"Bob speaks while sign-in waits"}]}),
    ));
    let bob = bounded_step(bob).await.unwrap();
    assert_eq!(
        bob.fields.serialized_context["eve.auth"],
        serde_json::to_value(requester("alice")).unwrap()
    );
    // The owner guard already keeps Bob from replacing Alice. A legitimate same-principal
    // claims refresh can still replace ambient claims while the old sign-in is pending.
    let mut refreshed = requester("alice");
    refreshed.attributes.insert(
        "privateClaim".into(),
        adam_protocol::AuthAttributeValue::One("later-refreshed-claim".into()),
    );
    let expected_refresh = refreshed.clone();
    let mut refresh = Step::new(
        bob.fields.serialized_context,
        bob.fields.session_state,
        script(move |session, _| {
            assert_eq!(
                live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                Some(expected_refresh.clone())
            );
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("refreshed claims")),
                session,
            ))
        }),
    );
    refresh.input = Some(deliver(
        json!({"auth":refreshed, "payloads":[{"message":"Alice refreshes her claims"}]}),
    ));
    let refresh = bounded_step(refresh).await.unwrap();
    let cold = cold_checkpoint(serde_json::to_value(refresh.fields).unwrap()).await;
    let fields: adam_session::session::turn_step_types::DurableStepResultFields =
        serde_json::from_value(cold).unwrap();
    let callback_provider = provider.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let callback_calls = calls.clone();
    let mut callback = Step::new(
        fields.serialized_context,
        fields.session_state,
        Arc::new(move |call| {
            let provider = callback_provider.clone();
            let callback_calls = callback_calls.clone();
            Box::pin(async move {
                callback_calls.fetch_add(1, Ordering::SeqCst);
                assert!(call.input.is_none());
                assert_eq!(
                    live(|ctx| adam_context::serialize_context(ctx).unwrap()["eve.auth"].clone()),
                    serde_json::to_value(requester("alice")).unwrap(),
                    "durable auth before protected call"
                );
                assert!(
                    matches!(protected_call(provider, Some(requester("alice"))).await, NormalizedToolOutcome::Value(value) if value == json!({"authorized":true}))
                );
                assert!(get_pending_authorization(call.session.state.as_ref()).is_none());
                assert_eq!(
                    live(|ctx| adam_context::serialize_context(ctx).unwrap()["eve.auth"].clone()),
                    serde_json::to_value(requester("alice")).unwrap(),
                    "durable auth after protected call"
                );
                // The scripted model seam must settle the turn as the real harness epilogue does.
                let mut settled = adam_harness::emission_state::get_harness_emission_state(
                    call.session.state.as_ref(),
                );
                settled.turn_id.clear();
                let session = set_harness_emission_state(&call.session, &settled);
                Ok(StepResult::new(
                    StepNext::Done(StepDone::output("signed in")),
                    session,
                ))
            })
        }),
    );
    callback.input = Some(deliver(
        json!({"payloads":[{"authorizationCallback":{"attemptId":attempt,"connectionName":scope,"callback":{"method":"GET","params":{"code":"private-code"}}}}]}),
    ));
    let audit = AuthorizationResumeAudit::default();
    let (resumed, events) =
        bounded_authorization_resume(callback, &audit, &Mutex::new(Vec::new())).await;
    let resumed = resumed.unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "exact callback actually resumes execution"
    );
    assert_eq!(
        resumed.fields.serialized_context["eve.auth"],
        serde_json::to_value(requester("alice")).unwrap()
    );
    let public = serde_json::to_string(&(
        events,
        &resumed.fields.session_state.snapshot.session.history,
    ))
    .unwrap();
    for private in [
        "private-claim-alice",
        "private-subject-alice",
        "private-verifier",
        "private-code",
        "requesters",
    ] {
        assert!(
            !public.contains(private),
            "private sign-in state leaked: {private}"
        );
    }
    {
        let seen = log.lock();
        assert_eq!(seen.len(), 2);
        for (_, principal) in seen.iter() {
            assert_eq!(
                principal,
                &ConnectionPrincipal::User {
                    id: "alice".into(),
                    issuer: requester("alice").issuer,
                    attributes: Some(requester("alice").attributes)
                }
            );
        }
    }
    let mut next = Step::new(
        resumed.fields.serialized_context,
        resumed.fields.session_state,
        script(|session, _| {
            assert_eq!(
                live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                Some(requester("bob"))
            );
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("healthy Bob input")),
                session,
            ))
        }),
    );
    next.input = Some(deliver(
        json!({"auth":requester("bob"),"payloads":[{"message":"Bob's next turn"}]}),
    ));
    bounded_step(next).await.unwrap();
}

#[tokio::test]
async fn callback_restores_native_anonymous_without_replacing_current_message_owner() {
    // Candidate/stale/legacy snapshot exclusions remain in the owning matcher unit control;
    // missing executable legacy state has its separate actual Session refusal case.
    for with_message in [false, true] {
        let log = Arc::new(Mutex::new(Vec::new()));
        let provider: Arc<dyn Authorization> = Arc::new(AppAuthorization(provider(log.clone())));
        let parked = native_park(provider.clone(), None).await;
        let pending = get_pending_authorization(parked.state.as_ref()).unwrap();
        let challenge = pending.challenges[0].clone();
        let attempt = challenge.attempt_id.clone().unwrap();
        assert_eq!(pending.requesters.get(&attempt), Some(&None));
        let mut context = serialized_context(RunMode::Conversation).await;
        context.insert(
            "eve.auth".into(),
            serde_json::to_value(requester("bob")).unwrap(),
        );
        let callback_provider = provider.clone();
        let mut step = Step::new(
            context,
            durable_state(&parked),
            script_call(move |call| {
                let provider = callback_provider.clone();
                async move {
                    let model: adam_model::SharedModel =
                        Arc::new(adam_model::mock::MockModel::text("signed in"));
                    let mut config = adam_harness::ToolLoopHarnessConfig::new(
                        RunMode::Conversation,
                        adam_harness::HarnessToolMap::from_iter([(
                            "protected".into(),
                            protected_tool(provider, None),
                        )]),
                        adam_harness::ToolLoopHarnessConfig::resolve_model_fn(move |_, _| {
                            let model = model.clone();
                            async move { Ok(model) }
                        }),
                    );
                    config.handle_event = Some(call.handle_event);
                    config.history_view = Some(call.history_view);
                    Box::pin(
                        adam_harness::ToolLoopHarness::new(config)
                            .run_step(call.session, call.input),
                    )
                    .await
                    .map_err(|error| Box::new(error) as BoxError)
                }
            }),
        );
        let mut payloads = vec![
            json!({"authorizationCallback":{"attemptId":attempt,"connectionName":challenge.name,"callback":{"method":"GET","params":{"code":"private-code"}}}}),
        ];
        if with_message {
            payloads.push(json!({"message":"current conversational input"}));
        }
        step.input = Some(deliver(json!({"payloads":payloads})));
        let audit = AuthorizationResumeAudit::default();
        let (resumed, events) =
            bounded_authorization_resume(step, &audit, &Mutex::new(Vec::new())).await;
        let resumed = resumed.unwrap();
        let expected = with_message.then(|| requester("bob"));
        assert_eq!(
            resumed.fields.serialized_context["eve.auth"],
            serde_json::to_value(expected).unwrap()
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "action.result"
                    && event["data"]["result"]["callId"] == "signin-call")
                .count(),
            1,
            "the genuinely anonymous captured call settles exactly once"
        );
        assert_eq!(
            log.lock()
                .iter()
                .filter(|(kind, principal)| *kind == "complete"
                    && *principal == ConnectionPrincipal::App)
                .count(),
            1
        );
    }
}
