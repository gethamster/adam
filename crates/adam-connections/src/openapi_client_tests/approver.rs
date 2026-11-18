//! Native OpenAPI argument/header approval and noninteractive credential boundaries.
use super::*;
use adam_context::ContextReaderExt;
use adam_context::approved_call::{APPROVED_CALL_BINDING_KEY, ApprovedCallBinding};
use adam_definitions::connection::{ConnectionAuthError, ConnectionPrincipal, ToolAuthOptions};
use adam_protocol::SessionAuthContext;
use parking_lot::Mutex;
fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"private":id},"authenticator":"verified","issuer":format!("issuer-{id}"),"principalId":id,"principalType":"user"})).unwrap()
}
fn scoped_call(
    responder: SessionAuthContext,
) -> (adam_context::SharedContext, Arc<ApprovedCallBinding>) {
    let mut context = session_context();
    context.set(&AUTH_KEY, Some(actor("alice")));
    let mut session = context.get(&SESSION_KEY).unwrap().clone();
    session.auth.current = Some(actor("alice"));
    context.set_virtual_context(&SESSION_KEY, session);
    let binding = Arc::new(ApprovedCallBinding::new("call-1".into(), responder));
    context.set_virtual_context(&APPROVED_CALL_BINDING_KEY, binding.clone());
    (share(context), binding)
}
fn provider(required: bool, seen: Arc<Mutex<Vec<String>>>) -> Arc<StaticAuthorization> {
    Arc::new(StaticAuthorization {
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
            seen.lock().push(id.clone());
            Box::pin(async move {
                if required && id != "alice" {
                    return Err(ConnectionAuthError::required("provider"));
                }
                Ok(TokenResult {
                    token: format!("token-{id}"),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}
fn header(provider: Arc<StaticAuthorization>) -> HeadersDefinition {
    HeadersDefinition::Resolver(Arc::new(move |ctx| {
        let provider = provider.clone();
        Box::pin(async move {
            assert_eq!(ctx.session().auth.current, Some(actor("alice")));
            let approval = ctx.approval().unwrap();
            assert_eq!(approval.responder.identity, actor("bob"));
            let token = approval
                .responder
                .get_token(
                    provider,
                    Some(ToolAuthOptions {
                        auth_key: Some("test".into()),
                        ..Default::default()
                    }),
                )
                .await?;
            Ok(BTreeMap::from([("X-Approver".into(), token.token)]))
        })
    }))
}
fn argument(provider: Arc<StaticAuthorization>) -> ConnectionToolCallDefinition {
    ConnectionToolCallDefinition {
        provided_arguments: Some(BTreeMap::from([(
            "teamId".into(),
            ProvidedArgumentValue::Resolver(Arc::new(move |ctx| {
                let provider = provider.clone();
                Box::pin(async move {
                    assert_eq!(ctx.session.session().auth.current, Some(actor("alice")));
                    let approval = ctx.session.approval().unwrap();
                    let token = approval
                        .responder
                        .get_token(
                            provider,
                            Some(ToolAuthOptions {
                                auth_key: Some("test".into()),
                                ..Default::default()
                            }),
                        )
                        .await?;
                    Ok(json!(token.token))
                })
            })),
        )])),
    }
}
#[tokio::test]
async fn approved_openapi_callbacks_use_bob_credentials_while_primary_bearer_stays_alice() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/projects/p1"))
        .and(query_param("teamId", "token-bob"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
        .mount(&server)
        .await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let provider = provider(false, seen.clone());
    let client = client(ConnectionOverrides {
        base_url: Some(Some(server.uri())),
        auth: Some(ConnectionAuthDefinition::Provider(provider.clone())),
        headers: Some(header(provider.clone())),
        tool_call: Some(argument(provider)),
        ..Default::default()
    });
    let (context, binding) = scoped_call(actor("bob"));
    let _owner = binding.start(Default::default());
    adam_context::scoped(
        context,
        client.execute_tool(
            "getProject",
            json!({"id":"p1","teamId":"forged"}),
            execute_options(),
        ),
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].headers.get("authorization").unwrap(),
        "Bearer token-alice"
    );
    assert_eq!(requests[0].headers.get("x-approver").unwrap(), "token-bob");
    assert_eq!(
        seen.lock().iter().filter(|id| id.as_str() == "bob").count(),
        1
    );
}
#[tokio::test]
async fn required_openapi_approver_lookup_stays_noninteractive_in_headers_and_provided_arguments() {
    for arguments in [false, true] {
        let server = MockServer::start().await;
        let provider = provider(true, Arc::default());
        let client = client(ConnectionOverrides {
            base_url: Some(Some(server.uri())),
            auth: Some(ConnectionAuthDefinition::Provider(provider.clone())),
            headers: (!arguments).then(|| header(provider.clone())),
            tool_call: arguments.then(|| argument(provider)),
            ..Default::default()
        });
        let (context, binding) = scoped_call(actor("bob"));
        let _owner = binding.start(Default::default());
        let result = adam_context::scoped(
            context.clone(),
            client.execute_tool("getProject", json!({"id":"p1"}), execute_options()),
        )
        .await;
        assert!(
            matches!(&result,Err(ConnectionToolError::Authorization(ConnectionAuthError::Failed(error)))if error.reason.as_deref()==Some("approver_authorization_required") && !error.retryable),
            "{result:?}"
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        assert!(
            context
                .lock()
                .get(&adam_harness::tool_interrupts::PENDING_TOOL_INTERRUPTS_KEY)
                .is_none()
        );
        assert!(
            context
                .lock()
                .get(&adam_harness::authorization::PENDING_AUTHORIZATION_RESULT_KEY)
                .is_none()
        );
    }
}
#[tokio::test]
async fn anonymous_approver_never_borrows_requester_user_credentials() {
    let server = MockServer::start().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let provider = provider(false, seen.clone());
    let client = client(ConnectionOverrides {
        base_url: Some(Some(server.uri())),
        tool_call: Some(argument(provider)),
        ..Default::default()
    });
    let mut anonymous = actor("anonymous");
    anonymous.principal_type = "anonymous".into();
    let (context, binding) = scoped_call(anonymous);
    let _owner = binding.start(Default::default());
    let result = adam_context::scoped(
        context,
        client.execute_tool("getProject", json!({"id":"p1"}), execute_options()),
    )
    .await;
    assert!(
        matches!(result,Err(ConnectionToolError::Authorization(ConnectionAuthError::Failed(error)))if error.reason.as_deref()==Some("principal_required"))
    );
    assert!(seen.lock().is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
}
