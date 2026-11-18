//! Accepted partial responders survive SQLite and reach actual connection callbacks per call.
use super::*;
use adam_connections::openapi_client::OpenApiConnectionClient;
use adam_connections::{ConnectionClient, ConnectionToolExecuteOptions, ResolvedConnection};
use adam_definitions::approved_call::ApprovalResponder;
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, ConnectionPrincipal, CredentialOwner,
    HeaderValue, HeadersDefinition, OpenApiConnectionDefinition, OpenApiSpecSource,
    StaticAuthorization, TokenResult, ToolAuthOptions,
};
use adam_harness::tool_auth::create_tool_execute_with_auth;
use adam_protocol::JsonValue;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn drive(
    config: &ToolLoopHarnessConfig,
    session: HarnessSession,
    caller: SessionAuthContext,
    input: Option<StepInput>,
) -> HarnessSession {
    let context = context(&session.session_id, Some(caller), "answering-turn");
    adam_connections::install_tool_authorization_factory(&mut context.lock());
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
    panic!("bounded approval drive");
}
#[tokio::test]
async fn sqlite_partial_winning_responders_reach_real_connection_headers_and_expire_after_each_call()
 {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/observe"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
        .mount(&server)
        .await;
    let token_users = Arc::new(Mutex::new(Vec::new()));
    let seen = token_users.clone();
    let provider = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(move |request| {
            let ConnectionPrincipal::User {
                id,
                issuer,
                attributes,
            } = request.principal
            else {
                panic!("user");
            };
            assert_eq!(issuer, actor(&id).issuer);
            assert_eq!(attributes, Some(actor(&id).attributes));
            seen.lock().unwrap().push(id.clone());
            Box::pin(async move {
                Ok(TokenResult {
                    token: format!("token-{id}"),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    });
    let captured = Arc::new(Mutex::new(Vec::<ApprovalResponder>::new()));
    let snapshots = captured.clone();
    let auth = provider.clone();
    let headers = HeadersDefinition::Map(std::collections::BTreeMap::from([(
        "X-Approver".into(),
        HeaderValue::Resolver(Arc::new(move |ctx| {
            let snapshots = snapshots.clone();
            let auth = auth.clone();
            Box::pin(async move {
                assert_eq!(ctx.session().auth.current, Some(actor("alice")));
                let approval = ctx.approval().expect("actual approved connection call");
                let identity = &approval.responder.identity;
                assert_eq!(*identity, actor(&identity.principal_id));
                snapshots.lock().unwrap().push(approval.responder.clone());
                Ok(approval
                    .responder
                    .get_token(
                        auth,
                        Some(ToolAuthOptions {
                            auth_key: Some("test".into()),
                            ..Default::default()
                        }),
                    )
                    .await?
                    .token)
            })
        })),
    )]));
    let connection = ResolvedConnection::new(
        "test",
        "test",
        Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
            spec: OpenApiSpecSource::Inline(
                json!({"openapi":"3.0.3","info":{"title":"fixture","version":"1"},"paths":{"/observe":{"post":{"operationId":"observe","requestBody":{"required":true,"content":{"application/json":{"schema":{"type":"object","properties":{"which":{"type":"string"}},"required":["which"]}}}},"responses":{"200":{"description":"ok"}}}}}}),
            ),
            base_url: Some(server.uri()),
            description: "fixture".into(),
            auth: Some(ConnectionAuthDefinition::Provider(provider)),
            instance_key: None,
            approval: None,
            headers: Some(headers),
            tool_call: None,
            operations: None,
        })),
    );
    let client = Arc::new(OpenApiConnectionClient::new(connection));
    let model = Arc::new(MockModel::respond(|request: MockModelRequest| {
        if !request.tool_results.is_empty() {
            return MockModelResponse::from("Both approved calls finished");
        }
        MockModelResponse {
            text: None,
            usage: None,
            tool_calls: ["first", "second"]
                .into_iter()
                .map(|which| MockModelToolCall {
                    name: "publish".into(),
                    id: Some(format!("call-{which}")),
                    input: Some(json!({"which":which,"responder":{"principalId":"mallory"}})),
                })
                .collect(),
        }
    }));
    let resolve: ResolveModelFn = Arc::new(move |_, _| {
        let model = model.clone() as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    });
    let mut tool = HarnessToolDefinition::new("publish", "publish", JsonObject::new());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(|ctx| {
            let expected = if ctx.request.call_id == "call-first" {
                "bob"
            } else {
                "carol"
            };
            assert_eq!(ctx.responder, actor(expected));
            assert_eq!(ctx.request.principal, Some(actor("alice")));
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    tool.execute = Some(create_tool_execute_with_auth(
        "publish",
        Arc::new(move |input, ctx| {
            let client = client.clone();
            Box::pin(async move {
                assert_eq!(ctx.session().auth.current, Some(actor("alice")));
                let result = client
                    .execute_tool(
                        "observe",
                        json!({"body":{"which":input["which"]}}),
                        ConnectionToolExecuteOptions {
                            abort: ctx.abort().clone(),
                            call_id: ctx.call_id().into(),
                        },
                    )
                    .await
                    .map_err(adam_definitions::tool::ToolError::other)?;
                Ok(ToolOutcome::Value(result))
            })
        }),
    ));
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::from_iter([("publish".into(), tool)]),
        resolve,
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let session = create_session(
        &CreateSessionInput {
            session_id: "connection-approver".into(),
            continuation_token: "connection-approver".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    let session = drive(
        &config,
        session,
        actor("alice"),
        Some(StepInput {
            message: Some("Prepare both calls".into()),
            ..Default::default()
        }),
    )
    .await;
    let requests = get_pending_input_batches(session.state.as_ref())[0]
        .requests
        .clone();
    let first = requests
        .iter()
        .find(|r| r.action.call_id == "call-first")
        .unwrap();
    let second = requests
        .iter()
        .find(|r| r.action.call_id == "call-second")
        .unwrap();
    let session = drive(
        &config,
        session,
        actor("bob"),
        Some(answer(&first.request_id, Some(actor("bob")), "approve")),
    )
    .await;
    assert!(server.received_requests().await.unwrap().is_empty());
    assert!(captured.lock().unwrap().is_empty());
    let session = checkpoint_and_reopen(session).await;
    let session = drive(
        &config,
        session,
        actor("carol"),
        Some(answer(&second.request_id, Some(actor("carol")), "approve")),
    )
    .await;
    assert!(get_pending_input_batches(session.state.as_ref()).is_empty());
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests {
        let input: JsonValue = serde_json::from_slice(&request.body).unwrap();
        let who = if input["which"] == "first" {
            "bob"
        } else {
            "carol"
        };
        assert_eq!(
            request.headers.get("authorization").unwrap(),
            "Bearer token-alice"
        );
        assert_eq!(
            request.headers.get("x-approver").unwrap().to_str().unwrap(),
            format!("token-{who}")
        );
    }
    let before = token_users.lock().unwrap().len();
    let expired = captured.lock().unwrap().clone();
    for responder in expired {
        let provider = Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::User,
            display_name: None,
            connector: None,
            evict: None,
            get_token: Arc::new(|_| panic!("expired capability must not reach provider")),
        });
        let error = responder.get_token(provider, None).await.unwrap_err();
        assert!(
            matches!(error,adam_definitions::connection::ConnectionAuthError::Failed(failure)if failure.reason.as_deref()==Some("approved_call_inactive"))
        );
    }
    assert_eq!(token_users.lock().unwrap().len(), before);
    let audit = get_approval_audit_state(session.state.as_ref());
    let public = serde_json::to_string(&audit.settlements).unwrap();
    assert!(!public.contains("subject-bob"));
    assert!(!public.contains("tenant"));
}
