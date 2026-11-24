use super::*;
#[tokio::test]
async fn authorization_without_its_owner_fails_before_waiting_for_a_callback() {
    use adam_definitions::connection::{
        ConnectionAuthError, InteractiveAuthorizationDefinition, StartedAuthorization,
        ToolAuthOptions, define_interactive_authorization,
    };
    let workflow_id = "workflow//adam-session-tests//authorization-owner-unavailable";
    adam_session::workflow_callback_url::install_deployment_origin("https://agent.example");
    register_workflow(
        workflow_id,
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let provider = define_interactive_authorization(
                    InteractiveAuthorizationDefinition {
                        display_name: Some("Owner boundary".into()),
                        connector: Some("owner-boundary".into()),
                        evict: None,
                        get_token: Arc::new(|_| {
                            Box::pin(async { Err(ConnectionAuthError::required("owner-boundary")) })
                        }),
                        start_authorization: Arc::new(|_, _| {
                            Box::pin(async {
                                Ok(StartedAuthorization {challenge:serde_json::from_value(json!({"url":"https://idp.invalid/private-owner-challenge"})).unwrap(), resume:None})
                            })
                        }),
                        complete_authorization: Arc::new(|_| {
                            Box::pin(async {
                                panic!("an absent owner cannot authorize a provider exchange")
                            })
                        }),
                    },
                );
                let original = ctx.clone();
                let result = ctx
                    .step(
                        "credential",
                        Value::Null,
                        Arc::new(move |_| {
                            let (ctx, provider) = (original.clone(), provider.clone());
                            Box::pin(async move {
                                ctx.get_token(
                                    provider,
                                    Some(ToolAuthOptions {
                                        auth_key: Some("owner-boundary".into()),
                                        ..Default::default()
                                    }),
                                )
                                .await?;
                                panic!("an absent owner cannot release a bearer")
                            })
                        }),
                    )
                    .await;
                let error =
                    result.expect_err("a sign-in cannot wait after its owner is unavailable");
                Ok(ToolOutcome::Value(json!({"error":error.to_string()})))
            })
        }),
    );
    let world = World::new();
    let mut input = base_input(workflow_id);
    input.session.auth.current = Some(serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","principalId":"owner-human","principalType":"user"})).unwrap());
    let output = run_body_input(&world, "authorization-owner-unavailable", input).await;
    assert_eq!(
        output["error"],
        "Workflow authorization could not be acknowledged by its owner."
    );
}

#[tokio::test]
async fn required_owner_delivery_reconciles_a_lost_commit_ack_and_completion_refuses_owner_exit() {
    use adam_definitions::connection::{
        ConnectionAuthError, InteractiveAuthorizationDefinition, StartedAuthorization, TokenResult,
        ToolAuthOptions, define_interactive_authorization,
    };
    use adam_workflow::{EventData, HookOptions, HookPurpose};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let world = World::new();
    start_ctx(&world.engine, "authorization-owner", |ctx| async move {
        let hook = ctx.create_hook(HookOptions {
            token: Some("owner".into()),
            ..Default::default()
        });
        while hook.next().await.is_ok() {}
        Ok(Value::Null)
    })
    .await;
    world.drive_frozen("authorization-owner", 10).await;
    let failures = Arc::new(AtomicUsize::new(0));
    let fault = failures.clone();
    world
        .store
        .fail_after_when("private-owner-delivery-error", move |event| {
            event.kind == "hook_received"
                && event.token.as_deref() == Some("owner")
                && fault.fetch_add(1, Ordering::SeqCst) == 0
        });
    let workflow_id = "workflow//adam-session-tests//authorization-owner-exit";
    adam_session::workflow_callback_url::install_deployment_origin("https://agent.example");
    register_workflow(
        workflow_id,
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let provider =
                    define_interactive_authorization(InteractiveAuthorizationDefinition {
                        display_name: Some("Owner boundary".into()),
                        connector: Some("owner-boundary".into()),
                        evict: None,
                        get_token: Arc::new(|_| {
                            Box::pin(async { Err(ConnectionAuthError::required("owner-boundary")) })
                        }),
                        start_authorization: Arc::new(|_, _| {
                            Box::pin(async {
                                Ok(StartedAuthorization {
                                    challenge: serde_json::from_value(
                                        json!({"url":"https://idp.invalid/owner"}),
                                    )
                                    .unwrap(),
                                    resume: None,
                                })
                            })
                        }),
                        complete_authorization: Arc::new(|_| {
                            Box::pin(async {
                                Ok(TokenResult {
                                    token: "private-owner-fixture-bearer".into(),
                                    expires_at: None,
                                    provider_subject: None,
                                })
                            })
                        }),
                    });
                let original = ctx.clone();
                let result = ctx
                    .step(
                        "credential",
                        Value::Null,
                        Arc::new(move |_| {
                            let (ctx, provider) = (original.clone(), provider.clone());
                            Box::pin(async move {
                                let options = Some(ToolAuthOptions {
                                    auth_key: Some("owner-boundary".into()),
                                    ..Default::default()
                                });
                                let error = ctx
                                    .get_token(provider.clone(), options.clone())
                                    .await
                                    .expect_err("no bearer before owner ACK");
                                assert!(
                                    ctx.get_token(provider, options).await.is_err(),
                                    "caught error cannot expose a cached bearer"
                                );
                                Err(error.into())
                            })
                        }),
                    )
                    .await;
                let error = result.expect_err("owner exit must fail outside the native step");
                Ok(ToolOutcome::Value(json!({"error":error.to_string()})))
            })
        }),
    );
    let mut input = base_input(workflow_id);
    input.session.auth.current=Some(serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","principalId":"owner-human","principalType":"user"})).unwrap());
    start_ctx(&world.engine, "authorization-owner-exit", move |ctx| {
        let input = input.clone();
        async move {
            let result = execute_workflow_body(&ctx, &input, CancelToken::new()).await;
            match result.outcome {
                WorkflowToolRunOutcome::Completed { output } => Ok(output),
                _ => Err(WorkflowError::failed("unexpected workflow outcome")),
            }
        }
    })
    .await;
    assert!(matches!(
        world.drive("authorization-owner-exit", 50).await,
        ExecutionOutcome::Parked { .. }
    ));
    let events =
        adam_workflow::store::load_all_events(world.engine.store().as_ref(), "authorization-owner")
            .await
            .unwrap();
    let deliveries: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.data {
            EventData::HookReceived { payload, .. } => Some(payload.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        deliveries.len(),
        1,
        "the retry must preserve one actual owner delivery"
    );
    assert!(failures.load(Ordering::SeqCst) >= 1);
    let report = &deliveries[0];
    let required = &report["request"]["event"]["event"]["data"];
    let url = url::Url::parse(required["webhookUrl"].as_str().unwrap()).unwrap();
    let field = format!(
        "token={}",
        url.path_segments().unwrap().next_back().unwrap()
    );
    let callback_token = url::form_urlencoded::parse(field.as_bytes())
        .next()
        .unwrap()
        .1
        .into_owned();
    world
        .engine
        .resume_hook(report["replyTo"].as_str().unwrap(), Value::Null)
        .await
        .unwrap();
    world
        .engine
        .cancel_run("authorization-owner", None)
        .await
        .unwrap();
    world.engine.resume_hook_for_purpose(&callback_token,json!({"kind":"authorization-callback","payloads":[{"authorizationCallback":{"attemptId":required["attemptId"],"connectionName":required["name"],"callback":{"method":"GET","params":{"code":"private-owner-fixture-callback"}}}}]}),&[HookPurpose::ConnectionAuthorization]).await.unwrap();
    assert!(matches!(
        world.drive("authorization-owner-exit", 100).await,
        ExecutionOutcome::Terminal(RunStatus::Completed)
    ));
    let output = world
        .engine
        .get_run("authorization-owner-exit")
        .return_value()
        .await
        .unwrap();
    assert_eq!(
        output["error"],
        "Workflow authorization could not be acknowledged by its owner."
    );
    assert!(!output.to_string().contains("private-owner-fixture"));
}
