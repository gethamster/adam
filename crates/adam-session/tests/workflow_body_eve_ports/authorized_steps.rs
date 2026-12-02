use super::*;
use adam_definitions::connection::ToolAuthOptions;
use adam_workflow::{Engine, EngineConfig, EventData, HookOptions, HookPurpose, SqliteStore};
use std::sync::atomic::{AtomicUsize, Ordering};
#[path = "authorization_service.rs"]
mod service;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const BODY: &str = "workflow//adam-session-tests//authorized-step-service";
const RUN: &str = "authorized-step-service";
fn input() -> WorkflowToolRunInput {
    let mut input = base_input(BODY);
    input.session.auth.current = Some(serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","principalId":"owner-human","principalType":"user"})).unwrap());
    input
}
async fn start(
    world: &World,
    provider: &service::Provider,
    uses: Arc<AtomicUsize>,
    abort: CancelToken,
) {
    adam_session::workflow_callback_url::install_deployment_origin("https://agent.example");
    let providers = [provider.provider("first"), provider.provider("second")];
    register_workflow(
        BODY,
        Arc::new(move |_, ctx| {
            let (providers, uses) = (providers.clone(), uses.clone());
            Box::pin(async move {
                for (name, provider) in ["first", "second"].into_iter().zip(providers) {
                    let (original, uses) = (ctx.clone(), uses.clone());
                    let result = ctx
                        .step(
                            name,
                            Value::Null,
                            Arc::new(move |_| {
                                let (ctx, provider, uses) =
                                    (original.clone(), provider.clone(), uses.clone());
                                Box::pin(async move {
                                    let options = Some(ToolAuthOptions {
                                        auth_key: Some(name.into()),
                                        ..Default::default()
                                    });
                                    match ctx.get_token(provider.clone(), options.clone()).await {
                                        Ok(token) => {
                                            assert_eq!(
                                                token.token,
                                                "private-workflow-service-bearer"
                                            );
                                            uses.fetch_add(1, Ordering::SeqCst);
                                            Ok(Value::Null)
                                        }
                                        Err(error) => {
                                            // Catching the completion boundary cannot reveal its virtual token.
                                            assert!(
                                                ctx.get_token(provider, options).await.is_err()
                                            );
                                            Err(error.into())
                                        }
                                    }
                                })
                            }),
                        )
                        .await;
                    if let Err(error) = result {
                        let original = ctx.clone();
                        let retry = ctx.step("caught-credential-failure", Value::Null, Arc::new(move |_| {
                        let ctx = original.clone();
                        Box::pin(async move {
                            ctx.get_token(Arc::new(adam_definitions::connection::StaticAuthorization { credential_owner:adam_definitions::connection::CredentialOwner::App,display_name:None,connector:None,evict:None,get_token:Arc::new(|_| panic!("a caught uncertain operation must not reopen credentials"))}),None).await?;
                            Ok(Value::Null)
                        })
                    })).await;
                        assert!(retry.is_err());
                        return Ok(ToolOutcome::Value(json!({"refused":error.to_string()})));
                    }
                }
                Ok(ToolOutcome::Value(json!({"done":true})))
            })
        }),
    );
    start_ctx(&world.engine, "step-service-owner", |ctx| async move {
        let hook = ctx.create_hook(HookOptions {
            token: Some("owner".into()),
            ..Default::default()
        });
        while hook.next().await.is_ok() {}
        Ok(Value::Null)
    })
    .await;
    world.drive_frozen("step-service-owner", 10).await;
    let input = input();
    start_ctx(&world.engine, RUN, move |ctx| {
        let (input, abort) = (input.clone(), abort.clone());
        async move {
            let result = execute_workflow_body(&ctx, &input, abort).await;
            match result.outcome {
                WorkflowToolRunOutcome::Completed { output } => Ok(output),
                other => Err(WorkflowError::failed(format!("{other:?}"))),
            }
        }
    })
    .await;
}
async fn reports(world: &World) -> Vec<Value> {
    adam_workflow::store::load_all_events(world.engine.store().as_ref(), "step-service-owner")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.data {
            EventData::HookReceived { payload, .. } => Some(payload),
            _ => None,
        })
        .collect()
}
async fn ack(world: &World, report: &Value) {
    world
        .engine
        .resume_hook(report["replyTo"].as_str().unwrap(), Value::Null)
        .await
        .unwrap();
}
fn data(report: &Value) -> &Value {
    &report["request"]["event"]["event"]["data"]
}
async fn callback(world: &World, report: &Value, name: Option<&str>) {
    let required = data(report);
    let url = url::Url::parse(required["webhookUrl"].as_str().unwrap()).unwrap();
    let field = format!(
        "token={}",
        url.path_segments().unwrap().next_back().unwrap()
    );
    let token = url::form_urlencoded::parse(field.as_bytes())
        .next()
        .unwrap()
        .1
        .into_owned();
    world.engine.resume_hook_for_purpose(&token, json!({"kind":"authorization-callback","payloads":[{"authorizationCallback":{"attemptId":required["attemptId"],"connectionName":name.map(Value::from).unwrap_or_else(||required["name"].clone()),"callback":{"method":"GET","params":{"code":"private-workflow-code"}}}}]}), &[HookPurpose::ConnectionAuthorization]).await.unwrap();
}
async fn sqlite_world(
    path: &std::path::Path,
    registry: adam_workflow::WorkflowRegistry,
    clock: Arc<adam_workflow::ManualClock>,
) -> World {
    let store = Arc::new(SqliteStore::open(path).await.unwrap());
    let store = support::observed_store::ObservedStore::new(store);
    let shared: adam_workflow::store::SharedStore = store.clone();
    let engine = Engine::with_clock(
        shared,
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("adam-session-tests")
        },
        clock.clone(),
    );
    World {
        engine,
        clock,
        store,
    }
}

#[tokio::test]
async fn two_http_exchanges_survive_cold_reopen_and_owner_ack_precedes_bearer_use() {
    let _serial = SERIAL.lock().await;
    let provider = service::Provider::start().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflow.sqlite");
    let clock = Arc::new(adam_workflow::ManualClock::new(chrono::Utc::now()));
    let world = sqlite_world(&path, Default::default(), clock.clone()).await;
    let uses = Arc::new(AtomicUsize::new(0));
    start(&world, &provider, uses.clone(), CancelToken::new()).await;
    world.drive(RUN, 40).await;
    let required = reports(&world).await.pop().unwrap();
    ack(&world, &required).await;
    callback(&world, &required, Some("foreign-scope")).await;
    world.drive(RUN, 20).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 0);
    callback(&world, &required, None).await;
    world.drive(RUN, 40).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 1);
    assert_eq!(uses.load(Ordering::SeqCst), 0);
    let completed = reports(&world).await.pop().unwrap();
    assert_eq!(data(&completed)["outcome"], "authorized");
    let registry = world.engine.registry().clone();
    drop(world);
    let world = sqlite_world(&path, registry, clock).await;
    world.drive(RUN, 40).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 1);
    assert_eq!(uses.load(Ordering::SeqCst), 0);
    ack(&world, &completed).await;
    world.drive(RUN, 40).await;
    assert_eq!(uses.load(Ordering::SeqCst), 1);
    let second = reports(&world).await.pop().unwrap();
    assert_eq!(data(&second)["name"], "second");
    ack(&world, &second).await;
    callback(&world, &second, None).await;
    world.drive(RUN, 40).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 2);
    assert_eq!(uses.load(Ordering::SeqCst), 1);
    ack(&world, &reports(&world).await.pop().unwrap()).await;
    assert!(matches!(
        world.drive(RUN, 40).await,
        ExecutionOutcome::Terminal(RunStatus::Completed)
    ));
    assert_eq!(uses.load(Ordering::SeqCst), 2);
    let public = serde_json::to_string(&reports(&world).await).unwrap();
    assert!(
        !public.contains("private-workflow-service-bearer")
            && !public.contains("private-workflow-code")
    );
    let streams = world.engine.store().list_streams(RUN).await.unwrap();
    for name in streams {
        if name.contains("eve.internal.workflow-") {
            let page = world
                .engine
                .store()
                .stream_chunks(RUN, &name, 0, 100)
                .await
                .unwrap();
            assert!(!format!("{:?}", page.chunks).contains("private-workflow-service-bearer"));
        }
    }
    eprintln!("http_provider_exchanges=2 cold_sqlite_reopens=1 bearer_uses_after_owner_ack=2");
}

#[tokio::test]
async fn lost_reservation_ack_refuses_before_exchange() {
    let _serial = SERIAL.lock().await;
    uncertain_marker("Started", true, 0).await;
}
#[tokio::test]
async fn lost_completion_ack_never_releases_or_reexchanges_a_bearer() {
    let _serial = SERIAL.lock().await;
    uncertain_marker("Completed", true, 1).await;
}
async fn uncertain_marker(kind: &'static str, after: bool, exchanges: usize) {
    let provider = service::Provider::start().await;
    let world = World::new();
    let uses = Arc::new(AtomicUsize::new(0));
    start(&world, &provider, uses.clone(), CancelToken::new()).await;
    world.drive(RUN, 40).await;
    let required = reports(&world).await.pop().expect("native required report");
    ack(&world, &required).await;
    let fault = move |entry: &support::observed_store::Observed| {
        entry
            .token
            .as_deref()
            .is_some_and(|name| name.contains("eve.internal.workflow-authorization."))
            && entry
                .payload
                .as_ref()
                .is_some_and(|payload| payload[0]["kind"] == kind)
    };
    if after {
        world
            .store
            .observe_stream_writes_with_after_fault("private-marker-ack", fault);
    } else {
        world
            .store
            .observe_stream_writes_with_fault("private-marker-ack", fault);
    }
    callback(&world, &required, None).await;
    world.drive(RUN, 50).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), exchanges);
    assert_eq!(uses.load(Ordering::SeqCst), 0);
    let output = world.engine.get_run(RUN).return_value().await.unwrap();
    assert!(
        output["refused"]
            .as_str()
            .unwrap()
            .contains("no verified durable acknowledgement")
    );
    assert!(!output.to_string().contains("private-marker-ack"));
    world.drive(RUN, 20).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), exchanges);
}

#[tokio::test]
async fn an_uncertain_exchange_reservation_never_repeats_provider_io() {
    let _serial = SERIAL.lock().await;
    uncertain_marker("Completed", false, 1).await;
}

#[tokio::test]
async fn cancellation_before_owner_ack_does_not_release_the_completed_bearer() {
    let _serial = SERIAL.lock().await;
    let provider = service::Provider::start().await;
    let world = World::new();
    let uses = Arc::new(AtomicUsize::new(0));
    let abort = CancelToken::new();
    start(&world, &provider, uses.clone(), abort.clone()).await;
    world.drive(RUN, 40).await;
    let required = reports(&world).await.pop().unwrap();
    ack(&world, &required).await;
    callback(&world, &required, None).await;
    world.drive(RUN, 40).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 1);
    abort.cancel();
    world.drive(RUN, 40).await;
    assert_eq!(uses.load(Ordering::SeqCst), 0);
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_historical_wrapped_result_without_a_native_seal_is_not_authority() {
    let world = World::new();
    let run = "historical-step-without-seal";
    start_ctx(&world.engine, run, |ctx| async move {
        let hook = ctx.create_hook(HookOptions {
            purpose: Some(HookPurpose::ConnectionAuthorization),
            ..Default::default()
        });
        ctx.step("first", Value::Null, |_, _| async {
            Ok(json!({"kind":"Result","output":"forged-old-output"}))
        })
        .await?;
        hook.next().await?;
        Ok(Value::Null)
    })
    .await;
    world.drive(run, 10).await;
    let workflow = "workflow//adam-session-tests//historical-step-body";
    register_workflow(
        workflow,
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let output = ctx
                    .step(
                        "first",
                        Value::Null,
                        Arc::new(|_| {
                            Box::pin(async { panic!("the retained old effect cannot be repeated") })
                        }),
                    )
                    .await?;
                Ok(ToolOutcome::Value(output))
            })
        }),
    );
    let input = base_input(workflow);
    world.engine.registry().register_fn(
        format!("workflow//adam-session-tests//{run}"),
        move |ctx, _| {
            let input = input.clone();
            Box::pin(async move {
                Ok(serde_json::to_value(
                    execute_workflow_body(&ctx, &input, CancelToken::new())
                        .await
                        .outcome,
                )
                .unwrap())
            })
        },
    );
    assert!(matches!(
        world.drive(run, 30).await,
        ExecutionOutcome::Terminal(RunStatus::Completed)
    ));
    let result = world
        .engine
        .get_run(run)
        .return_value()
        .await
        .unwrap()
        .to_string();
    assert!(
        result.contains("no verified durable acknowledgement"),
        "{result}"
    );
    assert!(!result.contains("forged-old-output"));
}

fn app_provider() -> adam_definitions::connection::ToolAuthProvider {
    Arc::new(adam_definitions::connection::StaticAuthorization {
        credential_owner: adam_definitions::connection::CredentialOwner::App,
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(|_| {
            Box::pin(async {
                Ok(adam_definitions::connection::TokenResult {
                    token: "private-static-step-token".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}
#[tokio::test]
async fn workflow_body_controls_and_foreign_contexts_cannot_enter_the_step_capability() {
    use adam_definitions::tool::ToolInputRequest;
    let captured = Arc::new(std::sync::Mutex::new(None));
    let slot = captured.clone();
    register_workflow(
        "workflow//capture-original-context",
        Arc::new(move |_, ctx| {
            *slot.lock().unwrap() = Some(ctx);
            Box::pin(async { Ok(ToolOutcome::Value(Value::Null)) })
        }),
    );
    let world = World::new();
    run_body(
        &world,
        "capture-original-context",
        "workflow//capture-original-context",
    )
    .await;
    let foreign = captured.lock().unwrap().clone().unwrap();
    register_workflow(
        "workflow//step-context-boundary",
        Arc::new(move |_, ctx| {
            let foreign = foreign.clone();
            Box::pin(async move {
                assert!(ctx.get_token(app_provider(), None).await.is_err());
                assert!(
                    ctx.require_auth(app_provider(), None)
                        .to_string()
                        .contains("require ctx.step")
                );
                let original = ctx.clone();
                ctx.step(
                    "context-boundary",
                    Value::Null,
                    Arc::new(move |_| {
                        let (ctx, foreign) = (original.clone(), foreign.clone());
                        Box::pin(async move {
                            assert!(foreign.get_token(app_provider(), None).await.is_err());
                            assert!(ctx.sleep(1).await.is_err());
                            assert!(ctx.create_webhook(WebhookOptions::default()).is_err());
                            assert!(
                                ctx.ask(ToolInputRequest {
                                    prompt: "cannot publish".into(),
                                    allow_freeform: None,
                                    display: None,
                                    options: None
                                })
                                .await
                                .is_err()
                            );
                            assert!(ctx.agents().is_empty());
                            let detached = ctx.clone();
                            assert!(
                                tokio::spawn(async move {
                                    detached.get_token(app_provider(), None).await
                                })
                                .await
                                .unwrap()
                                .is_err()
                            );
                            let nested = ctx.clone();
                            ctx.step(
                                "composed",
                                Value::Null,
                                Arc::new(move |_| {
                                    let ctx = nested.clone();
                                    Box::pin(async move {
                                        let token = ctx.get_token(app_provider(), None).await?;
                                        assert_eq!(token.token, "private-static-step-token");
                                        Ok(Value::Null)
                                    })
                                }),
                            )
                            .await
                        })
                    }),
                )
                .await?;
                Ok(ToolOutcome::Value(Value::Null))
            })
        }),
    );
    run_body(
        &world,
        "step-context-boundary",
        "workflow//step-context-boundary",
    )
    .await;
}

#[tokio::test]
async fn rejected_provider_relookup_fails_without_a_second_exchange_or_challenge() {
    let _serial = SERIAL.lock().await;
    let provider = service::Provider::start().await;
    let world = World::new();
    let uses = Arc::new(AtomicUsize::new(0));
    start(&world, &provider, uses.clone(), CancelToken::new()).await;
    world.drive(RUN, 40).await;
    let required = reports(&world).await.pop().unwrap();
    ack(&world, &required).await;
    callback(&world, &required, None).await;
    world.drive(RUN, 40).await;
    provider.reject_lookups.store(true, Ordering::SeqCst);
    ack(&world, &reports(&world).await.pop().unwrap()).await;
    assert!(matches!(
        world.drive(RUN, 40).await,
        ExecutionOutcome::Terminal(RunStatus::Completed)
    ));
    assert_eq!(uses.load(Ordering::SeqCst), 0);
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 1);
    assert_eq!(reports(&world).await.len(), 2);
    assert!(
        world
            .engine
            .get_run(RUN)
            .return_value()
            .await
            .unwrap()
            .get("refused")
            .is_some()
    );
}

#[tokio::test]
async fn provider_denial_keeps_its_declined_outcome_and_safe_reason() {
    let _serial = SERIAL.lock().await;
    let provider = service::Provider::start().await;
    provider.deny_exchange.store(true, Ordering::SeqCst);
    let world = World::new();
    let uses = Arc::new(AtomicUsize::new(0));
    start(&world, &provider, uses.clone(), CancelToken::new()).await;
    world.drive(RUN, 40).await;
    let required = reports(&world).await.pop().unwrap();
    ack(&world, &required).await;
    callback(&world, &required, None).await;
    world.drive(RUN, 40).await;
    let report = reports(&world).await.pop().unwrap();
    assert_eq!(data(&report)["outcome"], "declined");
    assert_eq!(data(&report)["reason"], "access_denied");
    assert!(
        !report
            .to_string()
            .contains("private-provider-denial-message")
    );
    ack(&world, &report).await;
    world.drive(RUN, 40).await;
    assert_eq!(provider.exchanges.load(Ordering::SeqCst), 1);
    assert_eq!(uses.load(Ordering::SeqCst), 0);
}

/// Runs one authored step whose first completion fails to save, and returns the body's output
/// and how many times the step body ran. With `credentials`, the step asks for an app token.
async fn completion_fault_retry(run: &'static str, credentials: bool) -> (String, usize) {
    let world = World::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let workflow: &'static str = if credentials {
        "workflow//adam-session-tests//completion-fault-credentials"
    } else {
        "workflow//adam-session-tests//completion-fault-plain"
    };
    let counter = runs.clone();
    register_workflow(
        workflow,
        Arc::new(move |_, ctx| {
            let counter = counter.clone();
            Box::pin(async move {
                let original = ctx.clone();
                let output = ctx
                    .step(
                        "work",
                        Value::Null,
                        Arc::new(move |_| {
                            let (ctx, counter) = (original.clone(), counter.clone());
                            Box::pin(async move {
                                counter.fetch_add(1, Ordering::SeqCst);
                                if credentials {
                                    ctx.get_token(app_provider(), None).await?;
                                }
                                Ok(json!("work-done"))
                            })
                        }),
                    )
                    .await?;
                Ok(ToolOutcome::Value(output))
            })
        }),
    );
    let mut input = base_input(workflow);
    input.session.auth.current = input_auth();
    world.engine.registry().register_fn(
        format!("workflow//adam-session-tests//{run}"),
        move |ctx, _| {
            let input = input.clone();
            Box::pin(async move {
                Ok(serde_json::to_value(
                    execute_workflow_body(&ctx, &input, CancelToken::new())
                        .await
                        .outcome,
                )
                .unwrap())
            })
        },
    );
    // The first step completion of this run fails to save, as a transient storage error.
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    world
        .store
        .fail_when("transient completion write", move |entry| {
            entry.kind == "step_completed"
                && entry.run_id.as_deref() == Some(run)
                && !failed.swap(true, Ordering::SeqCst)
        });
    world
        .engine
        .start(
            &format!("workflow//adam-session-tests//{run}"),
            Value::Null,
            adam_workflow::StartOptions {
                run_id: Some(run.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    world.drive(run, 60).await;
    let output = world
        .engine
        .get_run(run)
        .return_value()
        .await
        .unwrap()
        .to_string();
    (output, runs.load(Ordering::SeqCst))
}

fn input_auth() -> Option<adam_protocol::SessionAuthContext> {
    input().session.auth.current
}

#[tokio::test]
async fn a_credential_free_step_runs_again_after_its_completion_failed_to_save() {
    let _serial = SERIAL.lock().await;
    let (output, runs) = completion_fault_retry("completion-fault-plain", false).await;
    assert!(output.contains("work-done"), "{output}");
    assert_eq!(runs, 2, "the step body is at-least-once");
}

#[tokio::test]
async fn a_step_that_used_credentials_is_never_retried_after_its_completion_failed_to_save() {
    let _serial = SERIAL.lock().await;
    let (output, runs) = completion_fault_retry("completion-fault-credentials", true).await;
    assert!(
        output.contains("no verified durable acknowledgement"),
        "{output}"
    );
    assert!(!output.contains("work-done"));
    assert_eq!(runs, 1, "credentials are never reopened");
}
