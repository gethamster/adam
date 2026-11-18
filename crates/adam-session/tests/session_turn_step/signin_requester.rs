//! Normal sign-in resumes the private requester after SQLite and a different speaker.
use super::*;
use adam_context::keys::{SESSION_KEY, Session};
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionPrincipal, InteractiveAuthorizationDefinition,
    StartedAuthorization, TokenResult, define_interactive_authorization,
};
use adam_definitions::tool::ToolOutcome;
use adam_harness::authorization::{
    CALLBACK_BASE_URL_KEY, get_pending_authorization, set_pending_authorization,
};
use adam_harness::execute_tool::{HarnessToolDefinition, ToolExecuteOptions};
use adam_harness::model_call::NormalizedToolOutcome;
use adam_protocol::{SessionAuth, SessionTurn};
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

async fn protected_call(
    provider: Arc<dyn Authorization>,
    expected: Option<SessionAuthContext>,
) -> NormalizedToolOutcome {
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

#[tokio::test]
async fn normal_signin_cold_callback_restores_full_requester_and_real_provider_then_accepts_bob() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let provider = provider(log.clone());
    let mut context =
        adam_context::deserialize_context(serialized_context(RunMode::Conversation).await)
            .await
            .unwrap();
    context.set(&AUTH_KEY, Some(requester("alice")));
    context.set(&CALLBACK_BASE_URL_KEY, "https://app.example".into());
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(requester("alice")),
                initiator: None,
            },
            parent: None,
            session_id: "sess-test".into(),
            turn: SessionTurn {
                id: "alice-turn".into(),
                sequence: 1,
            },
        },
    );
    adam_connections::install_tool_authorization_factory(&mut context);
    let (pending_state, attempt, scope) =
        adam_context::scoped(adam_context::share(context), async {
            let pending = protected_call(provider.clone(), Some(requester("alice"))).await;
            assert!(matches!(pending, NormalizedToolOutcome::Value(_)));
            let signal = adam_harness::tool_interrupts::read_ambient_tool_interrupt("signin-call")
                .expect("real provider sign-in interrupt");
            let attempt = signal.challenges[0].attempt_id.clone().unwrap();
            (
                set_pending_authorization(None, &signal.challenges),
                attempt,
                signal.challenges[0].name.clone(),
            )
        })
        .await;
    let session = set_harness_emission_state(
        &stub_session().with_state(Some(pending_state)),
        &emission(1, true, 0, ""),
    );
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
async fn callback_restores_explicit_anonymous_but_never_invents_legacy_or_candidate_requester() {
    for (captured, candidate, with_message, expected) in [
        (true, false, false, None),
        (false, false, false, Some(requester("bob"))),
        (true, true, false, Some(requester("bob"))),
        (true, false, true, Some(requester("bob"))),
    ] {
        let mut parked = session_parked_for_tool_authorization("");
        let mut state = parked.state.take().unwrap();
        let pending = state
            .get_mut(adam_harness::authorization::PENDING_AUTHORIZATION_KEY)
            .unwrap();
        if captured {
            pending["requesters"] = json!({"authorization-preamble-attempt":null});
        }
        if candidate {
            pending["challenges"][0]["candidateId"] = json!("candidate-bob");
        }
        parked.state = Some(state);
        let mut context = serialized_context(RunMode::Conversation).await;
        context.insert(
            "eve.auth".into(),
            serde_json::to_value(requester("bob")).unwrap(),
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut step = Step::new(
            context,
            durable_state(&parked),
            script(move |session, _| {
                observed.fetch_add(1, Ordering::SeqCst);
                assert_eq!(live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()), expected);
                Ok(StepResult::new(
                    StepNext::Done(StepDone::output("callback accepted")),
                    session,
                ))
            }),
        );
        let mut payloads = vec![
            json!({"authorizationCallback":{"attemptId":"authorization-preamble-attempt","connectionName":"statuspage","callback":{"method":"GET","params":{}}}}),
        ];
        if with_message {
            payloads.push(json!({"message":"current conversational input"}));
        }
        step.input = Some(deliver(json!({"payloads":payloads})));
        bounded_step(step).await.unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "control executes its matched continuation"
        );
    }
}
