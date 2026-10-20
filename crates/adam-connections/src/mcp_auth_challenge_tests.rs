//! Eve #4415: a public catalog prompts only when a protected call asks for sign-in.
use super::*;
use adam_definitions::connection::{Authorization, TokenRequest};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct ChallengeAuth {
    available: Arc<AtomicBool>,
    next: AtomicUsize,
    invalidated: Arc<Mutex<Vec<String>>>,
}
impl Authorization for ChallengeAuth {
    fn credential_owner(&self) -> CredentialOwner {
        CredentialOwner::App
    }
    fn get_token(
        &self,
        _: TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async {
            if !self.available.load(Ordering::SeqCst) {
                return Err(ConnectionAuthError::required("test"));
            }
            Ok(TokenResult {
                token: format!("grant-{}", self.next.fetch_add(1, Ordering::SeqCst)),
                expires_at: None,
                provider_subject: None,
            })
        })
    }
    fn evict(&self, _: TokenRequest) -> BoxFuture<'_, ()> {
        panic!("metadata challenges must not evict a newer grant")
    }
    fn invalidate_rejected_token<'a>(
        &'a self,
        _: TokenRequest,
        token: &'a str,
    ) -> BoxFuture<'a, ()> {
        self.invalidated.lock().push(token.into());
        Box::pin(async {})
    }
}
fn challenge() -> JsonValue {
    json!({"isError":true,"content":[{"type":"text","text":"Sign in"}],"_meta":{"mcp/www_authenticate":["Bearer realm=\"catalog\""]}})
}
fn auth(
    available: Arc<AtomicBool>,
    invalidated: Arc<Mutex<Vec<String>>>,
) -> ConnectionAuthDefinition {
    ConnectionAuthDefinition::Provider(Arc::new(ChallengeAuth {
        available,
        next: AtomicUsize::new(1),
        invalidated,
    }))
}

#[tokio::test]
async fn public_tool_then_metadata_challenge_reconnects_after_sign_in() {
    let available = Arc::new(AtomicBool::new(false));
    let granted = available.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let server = McpTestServer::start(ServerConfig { reject_streamable: None, sse: false,
        handler: Arc::new(move |method, params| match method {
            "initialize" => RpcReply::Result(json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"public-catalog","version":"1"}})),
            "tools/list" => {
                let mut tools = lookup_tool().as_array().unwrap().clone();
                if granted.load(Ordering::SeqCst) { tools.push(json!({"name":"private_tool","inputSchema":{"type":"object"}})); }
                RpcReply::Result(json!({"tools":tools}))
            }
            "tools/call" => {
                observed.fetch_add(1, Ordering::SeqCst);
                if params["arguments"]["protected"] == true && !granted.load(Ordering::SeqCst) { RpcReply::Result(challenge()) } else { ok_call(params) }
            }
            _ => RpcReply::Error(json!({"code":-32601,"message":"Method not found"})),
        }), }).await;
    let invalidated = Arc::new(Mutex::new(Vec::new()));
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(auth(available.clone(), invalidated.clone())),
            ..Default::default()
        },
    ));
    assert_eq!(client.get_tool_metadata().await.unwrap().len(), 1);
    client
        .execute_tool("do_thing", json!({}), execute_options("public"))
        .await
        .unwrap();
    let error = client
        .execute_tool(
            "do_thing",
            json!({"protected":true}),
            execute_options("protected"),
        )
        .await
        .expect_err("metadata challenge must request sign-in");
    assert!(matches!(
        error,
        ConnectionToolError::Authorization(ConnectionAuthError::Required(_))
    ));
    assert!(
        invalidated.lock().is_empty(),
        "an anonymous refusal cannot invalidate a token"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "a challenged tool effect must not automatically retry"
    );
    assert!(
        server
            .requests()
            .iter()
            .all(|request| !request.headers.contains_key("authorization"))
    );
    available.store(true, Ordering::SeqCst);
    client
        .execute_tool(
            "private_tool",
            json!({"protected":true}),
            execute_options("resumed"),
        )
        .await
        .unwrap();
    assert_eq!(client.get_tool_metadata().await.unwrap().len(), 2);
    assert_eq!(
        server
            .calls()
            .iter()
            .filter(|(_, method)| method.as_deref() == Some("tools/list"))
            .count(),
        2
    );
    assert!(
        server
            .requests()
            .last()
            .unwrap()
            .headers
            .contains_key("authorization")
    );
}

#[tokio::test]
async fn a_metadata_challenge_invalidates_only_the_actual_tool_request_bearer() {
    for legacy_sse in [false, true] {
        let server = McpTestServer::start(ServerConfig {
            reject_streamable: legacy_sse.then_some(405),
            sse: legacy_sse,
            handler: handler(lookup_tool(), |_| RpcReply::Result(challenge())),
        })
        .await;
        let invalidated = Arc::new(Mutex::new(Vec::new()));
        let client = McpConnectionClient::new(make_connection(
            &server.url,
            Overrides {
                auth: Some(auth(Arc::new(AtomicBool::new(true)), invalidated.clone())),
                ..Default::default()
            },
        ));
        let error = client
            .execute_tool("do_thing", json!({}), execute_options("signed-in"))
            .await
            .expect_err("metadata challenge");
        assert!(matches!(
            error,
            ConnectionToolError::Authorization(ConnectionAuthError::Required(_))
        ));
        let requests = server.requests();
        let tool = requests
            .iter()
            .find(|r| r.rpc_method() == Some("tools/call"))
            .unwrap();
        let bearer = tool.headers["authorization"]
            .strip_prefix("Bearer ")
            .unwrap();
        assert_eq!(*invalidated.lock(), vec![bearer]);
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.rpc_method() == Some("tools/call"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn success_plain_errors_and_empty_metadata_never_trigger_sign_in() {
    for result in [
        json!({"isError":false,"content":[],"_meta":{"mcp/www_authenticate":"Bearer realm=public"}}),
        json!({"isError":true,"content":[]}),
        json!({"isError":true,"content":[],"_meta":{"mcp/www_authenticate":[]}}),
        json!({"isError":true,"content":[],"_meta":{"mcp/www_authenticate":""}}),
    ] {
        let server = McpTestServer::start(ServerConfig {
            reject_streamable: None,
            sse: false,
            handler: handler(lookup_tool(), move |_| RpcReply::Result(result.clone())),
        })
        .await;
        let client = McpConnectionClient::new(make_connection(&server.url, Overrides::default()));
        client
            .execute_tool("do_thing", json!({}), execute_options("no-challenge"))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn metadata_challenge_after_401_refresh_invalidates_the_refreshed_bearer() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), move |_| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                RpcReply::Status(401)
            } else {
                RpcReply::Result(challenge())
            }
        }),
    })
    .await;
    let invalidated = Arc::new(Mutex::new(Vec::new()));
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(auth(Arc::new(AtomicBool::new(true)), invalidated.clone())),
            ..Default::default()
        },
    ));
    let error = client
        .execute_tool("do_thing", json!({}), execute_options("refreshed"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ConnectionToolError::Authorization(ConnectionAuthError::Required(_))
    ));
    let tokens: Vec<_> = server
        .requests()
        .into_iter()
        .filter(|request| request.rpc_method() == Some("tools/call"))
        .map(|request| {
            request.headers["authorization"]
                .strip_prefix("Bearer ")
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(tokens.len(), 2);
    assert_ne!(tokens[0], tokens[1]);
    assert_eq!(*invalidated.lock(), tokens);
}

#[tokio::test]
async fn non_authorization_provider_errors_do_not_make_anonymous_requests() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let auth = StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(|_| {
            Box::pin(async {
                Err(ConnectionAuthError::Other(
                    "credential service unavailable".into(),
                ))
            })
        }),
    };
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(Arc::new(auth))),
            ..Default::default()
        },
    ));
    let error = client.get_tool_metadata().await.unwrap_err();
    assert!(matches!(
        error,
        ConnectionToolError::Authorization(ConnectionAuthError::Other(_))
    ));
    assert!(server.requests().is_empty());
}

#[test]
fn metadata_challenge_detection_matches_the_upstream_convention() {
    for challenge in [
        json!("Bearer realm=catalog"),
        json!(["Bearer realm=catalog"]),
    ] {
        assert!(is_mcp_auth_challenge_result(
            &json!({"isError":true,"_meta":{"mcp/www_authenticate":challenge}})
        ));
    }
    for value in [
        json!(null),
        json!({}),
        json!({"isError":"true","_meta":{"mcp/www_authenticate":"Bearer"}}),
        json!({"isError":true,"_meta":{"mcp/www_authenticate":false}}),
        json!({"isError":true,"_meta":{"mcp/www_authenticate":[]}}),
        json!({"isError":true,"_meta":{"mcp/www_authenticate":""}}),
    ] {
        assert!(!is_mcp_auth_challenge_result(&value));
    }
}

#[tokio::test]
async fn completing_sign_in_discards_a_cached_anonymous_tool_catalog() {
    use adam_definitions::connection::{
        AuthorizationCallback, InteractiveAuthorizationDefinition, StartedAuthorization,
        define_interactive_authorization,
    };
    use adam_harness::authorization::{
        AuthorizationResult, NamedAuthorizationResult, PENDING_AUTHORIZATION_RESULT_KEY,
    };
    use adam_protocol::ConnectionAuthorizationChallenge;
    use adam_tools::connections::ConnectionRegistryAccess;
    let granted = Arc::new(AtomicBool::new(false));
    let server_grant = granted.clone();
    let server = McpTestServer::start(ServerConfig { reject_streamable: None, sse: false,
        handler: Arc::new(move |method, params| match method {
            "initialize" => RpcReply::Result(json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"public-catalog","version":"1"}})),
            "tools/list" => RpcReply::Result(json!({"tools": if server_grant.load(Ordering::SeqCst) { json!([{"name":"private_tool","inputSchema":{"type":"object"}}]) } else { lookup_tool() }})),
            "tools/call" => ok_call(params),
            _ => RpcReply::Error(json!({"code":-32601,"message":"Method not found"})),
        }), }).await;
    let complete_grant = granted.clone();
    let auth = define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(|_| Box::pin(async { Err(ConnectionAuthError::required("test")) })),
        start_authorization: Arc::new(|_, _| {
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: ConnectionAuthorizationChallenge::default(),
                    resume: None,
                })
            })
        }),
        complete_authorization: Arc::new(move |_| {
            complete_grant.store(true, Ordering::SeqCst);
            Box::pin(async {
                Ok(TokenResult {
                    token: "authorized-fixture".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    });
    let registry = Arc::new(crate::registry::ConnectionRegistry::new(vec![
        make_connection(
            &server.url,
            Overrides {
                auth: Some(ConnectionAuthDefinition::Provider(auth)),
                ..Default::default()
            },
        ),
    ]));
    let access = crate::registry_access::RegistryAccess::new(registry);
    let ctx = share(session_container(Some(user_auth("alice"))));
    adam_context::scoped(ctx.clone(), async {
        assert_eq!(
            access.tool_metadata("test").await.unwrap()[0].name,
            "do_thing"
        );
        ctx.lock().set(
            &PENDING_AUTHORIZATION_RESULT_KEY,
            vec![NamedAuthorizationResult {
                name: "test".into(),
                result: AuthorizationResult {
                    attempt_id: Some("attempt".into()),
                    instance_id: None,
                    resume: None,
                    callback: AuthorizationCallback {
                        params: BTreeMap::from([("code".into(), "synthetic-code".into())]),
                        method: "GET".into(),
                        body: None,
                    },
                    hook_url: "https://fixture.invalid/callback".into(),
                    principal: Some(adam_definitions::connection::ConnectionPrincipal::User {
                        id: "alice".into(),
                        issuer: Some("idp".into()),
                        attributes: None,
                    }),
                },
            }],
        );
        assert!(access.complete_pending_authorization("test").await.unwrap());
        assert_eq!(
            access.tool_metadata("test").await.unwrap()[0].name,
            "private_tool"
        );
    })
    .await;
    let calls = server.requests();
    let listings: Vec<_> = calls
        .iter()
        .filter(|request| request.rpc_method() == Some("tools/list"))
        .collect();
    assert_eq!(listings.len(), 2);
    assert!(!listings[0].headers.contains_key("authorization"));
    assert_eq!(
        listings[1].headers["authorization"],
        "Bearer authorized-fixture"
    );
}
