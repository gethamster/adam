//! Approved execution and token lookup retain the requester, independently of the answerer.
use super::*;
use adam_context::ContextReaderExt;
use adam_definitions::approval::ApprovalStatus;
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionPrincipal, CredentialOwner, TokenRequest,
    TokenResult,
};
use adam_harness::tool_auth::create_tool_execute_with_auth;

type Identities = Arc<Mutex<Vec<(String, Option<SessionAuthContext>)>>>;
struct CredentialProbe(Arc<Mutex<Vec<ConnectionPrincipal>>>);
impl Authorization for CredentialProbe {
    fn credential_owner(&self) -> CredentialOwner {
        CredentialOwner::User
    }
    fn get_token(
        &self,
        request: TokenRequest,
    ) -> adam_definitions::BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        self.0.lock().unwrap().push(request.principal);
        Box::pin(async {
            Ok(TokenResult {
                token: "fixture-only-token".into(),
                expires_at: None,
                provider_subject: None,
            })
        })
    }
}
fn config(
    executions: &Identities,
    policies: &Identities,
    credentials: &Arc<Mutex<Vec<ConnectionPrincipal>>>,
) -> ToolLoopHarnessConfig {
    let count = Arc::new(AtomicUsize::new(0));
    let model = Arc::new(MockModel::respond(move |_| {
        let index = count.fetch_add(1, Ordering::SeqCst);
        let names: &[&str] = match index {
            0 => &["first", "second"],
            2 => &["healthy"],
            _ => return MockModelResponse::from("Finished"),
        };
        MockModelResponse {
            text: None,
            usage: None,
            tool_calls: names
                .iter()
                .map(|name| MockModelToolCall {
                    name: (*name).into(),
                    id: Some(format!("call-{name}")),
                    input: Some(json!({})),
                })
                .collect(),
        }
    }));
    let resolve: ResolveModelFn = Arc::new(move |_, _| {
        let model = model.clone() as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    });
    let provider = Arc::new(CredentialProbe(credentials.clone()));
    let mut tools = HarnessToolMap::new();
    for name in ["first", "second", "healthy"] {
        let mut tool = HarnessToolDefinition::new(name, name, JsonObject::new());
        if name != "healthy" {
            let policies = policies.clone();
            tool.approval = Some(Approval::Configured {
                request: Arc::new(move |ctx| {
                    let policies = policies.clone();
                    Box::pin(async move {
                        if adam_context::approval_recheck::is_approval_recheck() {
                            policies
                                .lock()
                                .unwrap()
                                .push((name.into(), ctx.session.session().auth.current.clone()));
                            Ok(ApprovalStatus::Approved { reason: None })
                        } else {
                            Ok(ApprovalStatus::UserApproval)
                        }
                    })
                }),
                response: Some(Arc::new(|ctx| {
                    assert_eq!(ctx.responder, actor("bob"));
                    Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
                })),
            });
        }
        let executions = executions.clone();
        let provider = provider.clone();
        tool.execute = Some(create_tool_execute_with_auth(
            name,
            Arc::new(move |_, ctx| {
                let executions = executions.clone();
                let provider = provider.clone();
                Box::pin(async move {
                    let before = ctx.session().auth.current.clone();
                    tokio::task::yield_now().await;
                    let token = ctx.get_token(provider, None).await;
                    if before.is_some() {
                        token.map_err(adam_definitions::tool::ToolError::Authorization)?;
                    } else {
                        assert!(
                            matches!(token, Err(ConnectionAuthError::Failed(error)) if error.reason.as_deref()==Some("principal_required"))
                        );
                    }
                    assert_eq!(ctx.session().auth.current, before);
                    let ambient = adam_context::load_context()
                        .unwrap()
                        .lock()
                        .get(&AUTH_KEY)
                        .cloned()
                        .flatten();
                    assert_eq!(ambient, before, "callback and ambient principal agree");
                    executions.lock().unwrap().push((name.into(), before));
                    Ok(ToolOutcome::Value(json!({"done":name})))
                })
            }),
        ));
        tools.insert(name.into(), tool);
    }
    let mut config = ToolLoopHarnessConfig::new(RunMode::Conversation, tools, resolve);
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    config
}
async fn run(
    config: &ToolLoopHarnessConfig,
    session: HarnessSession,
    caller: Option<SessionAuthContext>,
    input: Option<StepInput>,
) -> HarnessSession {
    let context = context(&session.session_id, caller, "receiving-turn");
    adam_connections::tool_auth::install_tool_authorization_factory(&mut context.lock());
    let harness = ToolLoopHarness::new(config.clone());
    let mut result = adam_context::scoped(context.clone(), harness.run_step(session, input))
        .await
        .unwrap();
    for _ in 0..8 {
        if !result.next.is_continue() {
            return result.session;
        }
        result = adam_context::scoped(context.clone(), harness.run_step(result.session, None))
            .await
            .unwrap();
    }
    panic!("bounded requester drive");
}
#[tokio::test]
async fn approved_inline_and_real_credentials_use_original_requester_after_cold_reopen_then_accept_bob_turn()
 {
    for requester in [Some(actor("alice")), None] {
        let effects = Identities::default();
        let policies = Identities::default();
        let credentials = Arc::new(Mutex::new(Vec::new()));
        let config = config(&effects, &policies, &credentials);
        let session = create_session(
            &CreateSessionInput {
                session_id: "requester-inline".into(),
                continuation_token: "requester-inline".into(),
                ..Default::default()
            },
            &turn_agent(),
        )
        .unwrap();
        let session = run(
            &config,
            session,
            requester.clone(),
            Some(StepInput {
                message: Some("Prepare both calls".into()),
                ..Default::default()
            }),
        )
        .await;
        let session = checkpoint_and_reopen(session).await;
        let response = StepInput {
            attributed_input_responses: Some(
                get_pending_input_batches(session.state.as_ref())
                    .into_iter()
                    .flat_map(|batch| batch.requests)
                    .map(|request| AttributedInputResponse {
                        auth: Some(actor("bob")),
                        source_delivery_id: None,
                        response: InputResponse {
                            request_id: request.request_id,
                            option_id: Some("approve".into()),
                            text: None,
                        },
                    })
                    .collect(),
            ),
            ..Default::default()
        };
        let session = run(&config, session, Some(actor("bob")), Some(response)).await;
        assert_eq!(effects.lock().unwrap().len(), 2);
        assert!(
            effects
                .lock()
                .unwrap()
                .iter()
                .all(|(_, principal)| *principal == requester)
        );
        assert_eq!(policies.lock().unwrap().len(), 2);
        assert!(
            policies
                .lock()
                .unwrap()
                .iter()
                .all(|(_, principal)| *principal == requester)
        );
        if let Some(auth) = &requester {
            let expected = ConnectionPrincipal::User {
                id: auth.principal_id.clone(),
                issuer: auth.issuer.clone(),
                attributes: Some(auth.attributes.clone()),
            };
            assert_eq!(
                credentials.lock().unwrap().as_slice(),
                &[expected.clone(), expected]
            );
        } else {
            assert!(
                credentials.lock().unwrap().is_empty(),
                "anonymous approval cannot borrow Bob's credentials"
            );
        }
        assert!(get_pending_input_batches(session.state.as_ref()).is_empty());
        let _session = run(
            &config,
            checkpoint_and_reopen(session).await,
            Some(actor("bob")),
            Some(StepInput {
                message: Some("Healthy Bob input".into()),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(
            effects.lock().unwrap().last(),
            Some(&("healthy".into(), Some(actor("bob"))))
        );
        assert_eq!(
            credentials.lock().unwrap().len(),
            if requester.is_some() { 3 } else { 1 }
        );
    }
}

#[tokio::test]
async fn approved_executor_signin_keeps_alice_snapshot_when_owning_step_is_bob() {
    let effects = Identities::default();
    let policies = Identities::default();
    let credentials = Arc::new(Mutex::new(Vec::new()));
    let mut config = config(&effects, &policies, &credentials);
    config.tools.get_mut("first").unwrap().execute = Some(Arc::new(|_, _| {
        Box::pin(async {
            let ambient = adam_context::current_context().unwrap();
            assert_eq!(
                ambient.lock().get(&AUTH_KEY).cloned().flatten(),
                Some(actor("alice"))
            );
            Ok(ToolOutcome::Authorization(adam_harness::authorization::request_authorization(vec![
            serde_json::from_value(json!({
                "attemptId":"approved-signin", "name":"protected-provider", "challenge":{"url":"https://idp.example"},
                "hookUrl":"https://app.example/callback", "principal":{"type":"app"}
            })).unwrap()
        ])))
        })
    }));
    let session = create_session(
        &CreateSessionInput {
            session_id: "approved-signin-requester".into(),
            continuation_token: "approved-signin-requester".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let parked = run(
        &config,
        session,
        Some(actor("alice")),
        Some(StepInput {
            message: Some("prepare".into()),
            ..Default::default()
        }),
    )
    .await;
    let parked = checkpoint_and_reopen(parked).await;
    let responses = get_pending_input_batches(parked.state.as_ref())
        .into_iter()
        .flat_map(|batch| batch.requests)
        .map(|request| AttributedInputResponse {
            auth: Some(actor("bob")),
            source_delivery_id: None,
            response: InputResponse {
                request_id: request.request_id,
                option_id: Some("approve".into()),
                text: None,
            },
        })
        .collect();
    let interrupted = run(
        &config,
        parked,
        Some(actor("bob")),
        Some(StepInput {
            attributed_input_responses: Some(responses),
            ..Default::default()
        }),
    )
    .await;
    let cold = checkpoint_and_reopen(interrupted).await;
    let pending =
        adam_harness::authorization::get_pending_authorization(cold.state.as_ref()).unwrap();
    assert_eq!(
        pending.requesters.get("approved-signin"),
        Some(&Some(actor("alice")))
    );
    assert_eq!(
        effects.lock().unwrap().as_slice(),
        &[("second".into(), Some(actor("alice")))]
    );
}
