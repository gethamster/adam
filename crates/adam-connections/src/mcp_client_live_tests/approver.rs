//! Actual MCP HTTP/SSE callbacks carry one immutable approved call, never metadata authority.
use super::*;
use adam_context::approved_call::{APPROVED_CALL_BINDING_KEY, ApprovedCallBinding};
use adam_definitions::connection::{ConnectionAuthError, ConnectionPrincipal};

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"private":format!("private-{id}")},"authenticator":"verified","issuer":format!("issuer-{id}"),"principalId":id,"principalType":"user"})).unwrap()
}
fn approved_context(
    id: &str,
    responder: &str,
) -> (adam_context::SharedContext, Arc<ApprovedCallBinding>) {
    let mut context = session_container(Some(actor("alice")));
    let binding = Arc::new(ApprovedCallBinding::new(id.into(), actor(responder)));
    context.set_virtual_context(&APPROVED_CALL_BINDING_KEY, binding.clone());
    (share(context), binding)
}
fn provider(
    required: bool,
    seen: Arc<Mutex<Vec<ConnectionPrincipal>>>,
) -> Arc<StaticAuthorization> {
    Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(move |request| {
            let principal = request.principal.clone();
            seen.lock().push(principal.clone());
            Box::pin(async move {
                let ConnectionPrincipal::User { id, .. } = principal else {
                    panic!("user provider received app");
                };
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
fn call_headers(
    provider: Arc<StaticAuthorization>,
    seen: Arc<Mutex<Vec<Option<String>>>>,
) -> HeadersDefinition {
    HeadersDefinition::Resolver(Arc::new(move |ctx| {
        assert_eq!(ctx.session().auth.current, Some(actor("alice")));
        let provider = provider.clone();
        let seen = seen.clone();
        Box::pin(async move {
            let token = match ctx.approval() {
                Some(approval) => {
                    let id = approval.responder.identity.principal_id.clone();
                    assert_eq!(approval.responder.identity, actor(&id));
                    seen.lock().push(Some(id));
                    Some(
                        approval
                            .responder
                            .get_token(
                                provider,
                                Some(adam_definitions::connection::ToolAuthOptions {
                                    auth_key: Some("test".into()),
                                    ..Default::default()
                                }),
                            )
                            .await?,
                    )
                }
                None => {
                    seen.lock().push(None);
                    None
                }
            };
            Ok(token
                .map(|token| BTreeMap::from([("X-Approver".into(), token.token)]))
                .unwrap_or_default())
        })
    }))
}
fn call_arguments(provider: Arc<StaticAuthorization>) -> ConnectionToolCallDefinition {
    ConnectionToolCallDefinition {
        provided_arguments: Some(BTreeMap::from([(
            "approvedBy".into(),
            ProvidedArgumentValue::Resolver(Arc::new(move |ctx| {
                let provider = provider.clone();
                Box::pin(async move {
                    assert_eq!(ctx.session.session().auth.current, Some(actor("alice")));
                    let approval = ctx.session.approval().expect("actual call approval");
                    let token = approval
                        .responder
                        .get_token(
                            provider,
                            Some(adam_definitions::connection::ToolAuthOptions {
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
async fn approved_mcp_http_and_sse_keep_primary_bearer_requester_and_share_per_call_approver_bookkeeping()
 {
    for legacy in [false, true] {
        let server = McpTestServer::start(ServerConfig {
            reject_streamable: legacy.then_some(404),
            sse: legacy,
            handler: handler(lookup_tool(), ok_call),
        })
        .await;
        let tokens = Arc::new(Mutex::new(Vec::new()));
        let headers = Arc::new(Mutex::new(Vec::new()));
        let auth = provider(false, tokens.clone());
        let client = McpConnectionClient::new(make_connection(
            &server.url,
            Overrides {
                auth: Some(ConnectionAuthDefinition::Provider(auth.clone())),
                headers: Some(call_headers(auth.clone(), headers.clone())),
                tool_call: Some(call_arguments(auth)),
                ..Default::default()
            },
        ));
        let (context, binding) = approved_context("call-bob", "bob");
        let owner = binding.start(Default::default());
        adam_context::scoped(context.clone(), async {
            client.get_tool_metadata().await.unwrap();
            assert!(headers.lock().iter().all(Option::is_none));
            client
                .execute_tool("do_thing", json!({}), execute_options("call-bob"))
                .await
                .unwrap();
        })
        .await;
        let requests = server.requests();
        let calls: Vec<_> = requests
            .iter()
            .filter(|r| r.rpc_method() == Some("tools/call"))
            .collect();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].headers.get("authorization").map(String::as_str),
            Some("Bearer token-alice")
        );
        assert_eq!(
            calls[0].headers.get("x-approver").map(String::as_str),
            Some("token-bob")
        );
        assert_eq!(
            calls[0].body["params"]["arguments"]["approvedBy"],
            "token-bob"
        );
        assert!(!calls[0].body.to_string().contains("private-bob"));
        assert!(!calls[0].body.to_string().contains("approvedCall"));
        assert!(
            requests
                .iter()
                .filter(|r| r.rpc_method() != Some("tools/call"))
                .all(|r| !r.headers.contains_key("x-approver"))
        );
        assert_eq!(
            tokens
                .lock()
                .iter()
                .filter(|p| matches!(p,ConnectionPrincipal::User{id,..}if id=="bob"))
                .count(),
            1,
            "argument/header share principal-keyed token cache"
        );
        assert!(adam_harness::authorization::get_pending_authorization(None).is_none());
        client.close().await;
        drop(owner);
    }
}
#[tokio::test]
async fn required_mcp_approver_credentials_fail_noninteractively_through_arguments_and_headers() {
    for arguments in [false, true] {
        for legacy in [false, true] {
            let server = McpTestServer::start(ServerConfig {
                reject_streamable: legacy.then_some(404),
                sse: legacy,
                handler: handler(lookup_tool(), ok_call),
            })
            .await;
            let tokens = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::new(Mutex::new(Vec::new()));
            let auth = provider(true, tokens.clone());
            let client = McpConnectionClient::new(make_connection(
                &server.url,
                Overrides {
                    auth: Some(ConnectionAuthDefinition::Provider(auth.clone())),
                    headers: (!arguments).then(|| call_headers(auth.clone(), seen)),
                    tool_call: arguments.then(|| call_arguments(auth)),
                    ..Default::default()
                },
            ));
            let (context, binding) = approved_context("call-required", "bob");
            let _owner = binding.start(Default::default());
            let result = adam_context::scoped(
                context.clone(),
                client.execute_tool("do_thing", json!({}), execute_options("call-required")),
            )
            .await;
            assert!(
                matches!(&result,Err(ConnectionToolError::Authorization(ConnectionAuthError::Failed(error))) if error.reason.as_deref()==Some("approver_authorization_required") && !error.retryable),
                "{result:?}"
            );
            assert!(
                !server
                    .requests()
                    .iter()
                    .any(|r| r.rpc_method() == Some("tools/call"))
            );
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
            client.close().await;
        }
    }
}
#[tokio::test]
async fn mcp_mrtr_rounds_keep_the_same_private_approval_without_wire_extensions() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), |params| {
            if params.get("requestState").is_none() {
                RpcReply::Result(json!({"resultType":"input_required","requestState":"continue"}))
            } else {
                ok_call(params)
            }
        }),
    })
    .await;
    let auth = provider(false, Arc::default());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(auth.clone())),
            headers: Some(call_headers(auth, seen)),
            ..Default::default()
        },
    ));
    let (context, binding) = approved_context("mrtr", "bob");
    let _owner = binding.start(Default::default());
    adam_context::scoped(
        context,
        client.execute_tool("do_thing", json!({}), execute_options("mrtr")),
    )
    .await
    .unwrap();
    let requests = server.requests();
    let calls: Vec<_> = requests
        .iter()
        .filter(|r| r.rpc_method() == Some("tools/call"))
        .collect();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|r| r.headers.get("x-approver").map(String::as_str) == Some("token-bob"))
    );
    assert_eq!(calls[1].body["params"]["requestState"], "continue");
    client.close().await;
}

#[tokio::test]
async fn cancelled_mcp_header_lookup_cannot_send_or_borrow_the_next_calls_approver() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let auth = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: None,
        connector: None,
        evict: None,
        get_token: {
            let entered = entered.clone();
            let release = release.clone();
            Arc::new(move |request| {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    let ConnectionPrincipal::User { id, .. } = request.principal else {
                        panic!("user");
                    };
                    if id == "bob" {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(TokenResult {
                        token: format!("token-{id}"),
                        expires_at: None,
                        provider_subject: None,
                    })
                })
            })
        },
    });
    let client = Arc::new(McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(auth.clone())),
            headers: Some(call_headers(auth, Arc::default())),
            ..Default::default()
        },
    )));
    let (context, binding) = approved_context("cancelled-bob", "bob");
    let abort = adam_definitions::context::CancelToken::new();
    let owner = binding.start(abort.clone());
    let task = {
        let client = client.clone();
        tokio::spawn(adam_context::scoped(context, async move {
            client
                .execute_tool("do_thing", json!({}), execute_options("cancelled-bob"))
                .await
        }))
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    abort.cancel();
    drop(owner);
    task.abort();
    let _ = task.await;
    release.notify_waiters();
    let (context, binding) = approved_context("next-carol", "carol");
    let _owner = binding.start(Default::default());
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        adam_context::scoped(
            context,
            client.execute_tool("do_thing", json!({}), execute_options("next-carol")),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let requests = server.requests();
    let calls: Vec<_> = requests
        .iter()
        .filter(|r| r.rpc_method() == Some("tools/call"))
        .collect();
    assert_eq!(
        calls.len(),
        1,
        "cancelled old request must never reach remote effect"
    );
    assert_eq!(
        calls[0].headers.get("authorization").map(String::as_str),
        Some("Bearer token-alice")
    );
    assert_eq!(
        calls[0].headers.get("x-approver").map(String::as_str),
        Some("token-carol")
    );
    client.close().await;
}

#[tokio::test]
async fn concurrent_mcp_calls_on_one_client_keep_distinct_approvers_and_session_bindings() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let auth = provider(false, Arc::default());
    let client = Arc::new(McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(auth.clone())),
            headers: Some(call_headers(auth.clone(), Arc::default())),
            tool_call: Some(call_arguments(auth)),
            ..Default::default()
        },
    )));
    let mut tasks = Vec::new();
    for who in ["bob", "carol"] {
        let (context, binding) = approved_context(who, who);
        let owner = binding.start(Default::default());
        let client = client.clone();
        tasks.push(tokio::spawn(adam_context::scoped(context, async move {
            let _owner = owner;
            client
                .execute_tool("do_thing", json!({"which":who}), execute_options(who))
                .await
                .unwrap();
        })));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let requests = server.requests();
    let calls: Vec<_> = requests
        .iter()
        .filter(|r| r.rpc_method() == Some("tools/call"))
        .collect();
    assert_eq!(calls.len(), 2);
    for call in calls {
        let who = call.body["params"]["arguments"]["which"].as_str().unwrap();
        let token = format!("token-{who}");
        assert_eq!(
            call.headers.get("authorization").map(String::as_str),
            Some("Bearer token-alice")
        );
        assert_eq!(call.headers.get("x-approver"), Some(&token));
        assert_eq!(call.body["params"]["arguments"]["approvedBy"], token);
    }
    client.close().await;
}

#[tokio::test]
async fn mcp_401_refresh_keeps_approver_and_requester_credential_caches_separate() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let requests = Arc::new(AtomicUsize::new(0));
    let calls = requests.clone();
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), move |params| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                RpcReply::Status(401)
            } else {
                ok_call(params)
            }
        }),
    })
    .await;
    let alice = Arc::new(AtomicUsize::new(0));
    let bob = Arc::new(AtomicUsize::new(0));
    let (a, b) = (alice.clone(), bob.clone());
    let auth = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(move |request| {
            let ConnectionPrincipal::User { id, .. } = request.principal else {
                panic!("user");
            };
            let token = if id == "alice" {
                format!("token-alice-{}", a.fetch_add(1, Ordering::SeqCst) + 1)
            } else {
                b.fetch_add(1, Ordering::SeqCst);
                "token-bob".into()
            };
            Box::pin(async move {
                Ok(TokenResult {
                    token,
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    });
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(auth.clone())),
            headers: Some(call_headers(auth, Arc::default())),
            ..Default::default()
        },
    ));
    let (context, binding) = approved_context("refresh", "bob");
    let _owner = binding.start(Default::default());
    adam_context::scoped(
        context,
        client.execute_tool("do_thing", json!({}), execute_options("refresh")),
    )
    .await
    .unwrap();
    let requests = server.requests();
    let calls: Vec<_> = requests
        .iter()
        .filter(|r| r.rpc_method() == Some("tools/call"))
        .collect();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].headers.get("authorization").unwrap(),
        "Bearer token-alice-1"
    );
    assert_eq!(
        calls[1].headers.get("authorization").unwrap(),
        "Bearer token-alice-2"
    );
    assert!(
        calls
            .iter()
            .all(|r| r.headers.get("x-approver").map(String::as_str) == Some("token-bob"))
    );
    assert_eq!(bob.load(Ordering::SeqCst), 1);
    assert_eq!(alice.load(Ordering::SeqCst), 2);
    client.close().await;
}
