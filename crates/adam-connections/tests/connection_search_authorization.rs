//! Port of `execution/tools/connection-search-authorization.integration.test.ts`: the real
//! connection registry behind `connection_search`, with a private MCP connection whose provider
//! explicitly challenges anonymous discovery over loopback HTTP, alongside a public OpenAPI
//! connection with an inline spec.
//!
//! eve's `contextStorage.run(context, …)` becomes a context scope carrying the registry (as the
//! framework tools see it), the session id, the callback base URL and the requester's auth.
//!
//! The bottom of this file also ports three `execution/tools/connection-search.test.ts` cases
//! that exercise the connection registry's own authorization completion rather than the tool:
//! "does not pass a parked callback to a newly resolved connection instance" and both
//! "completes connection auth through the shared token cache" cases. eve drives those with a
//! fake registry whose mocked `loadTools` calls `resolveHeaders` directly; `ScriptedRegistry`
//! below is the same idea against the real completion path (`scoped_authorization.rs` +
//! `adam-harness`'s pending-callback consumption), with `tool_metadata` calling the real
//! [`resolve_scoped_token`] instead of a fake header check.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_connections::registry::ConnectionRegistry;
use adam_connections::registry_access::{RegistryAccess, connection_summary, scoped_for};
use adam_connections::resolved::ResolvedConnection;
use adam_connections::scoped_authorization::{
    ScopedAuthorization, complete_scoped_authorization, resolve_scoped_token,
    start_scoped_authorization,
};
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY};
use adam_context::{ContextContainer, SharedContext, scoped, share};
use adam_definitions::approval::Approval;
use adam_definitions::connection::{
    Authorization, AuthorizationCallback, ConnectionAuthDefinition, ConnectionAuthError,
    ConnectionDefinition, ConnectionPrincipal, InteractiveAuthorizationDefinition,
    McpClientConnectionDefinition, OpenApiConnectionDefinition, OpenApiSpecSource,
    StartedAuthorization, TokenResult, define_interactive_authorization,
};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_definitions::{BoxFuture, connection::ConnectionToolMetadata};
use adam_harness::authorization::{
    AuthorizationResult, CALLBACK_BASE_URL_KEY, NamedAuthorizationResult,
    PENDING_AUTHORIZATION_RESULT_KEY,
};
use adam_protocol::{ConnectionAuthorizationChallenge, JsonValue, SessionAuthContext};
use adam_tools::connections::{
    CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall,
    ConnectionToolError, StartedAuthorization as ToolStartedAuthorization,
};
use adam_tools::tools::connection_search::{ConnectionSearchInput, execute_connection_search};
use parking_lot::Mutex;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

struct State {
    context: SharedContext,
    get_token: Arc<AtomicUsize>,
    start_authorization: Arc<AtomicUsize>,
    registry: Arc<ConnectionRegistry>,
    server: MockServer,
}

async fn setup() -> State {
    // Missing local credentials do not prove that a server requires sign-in. Drive the
    // actual modern HTTP rejection instead of depending on DNS for private.example.
    let server = MockServer::start().await;
    Mock::given(method("POST")).and(path("/mcp"))
        .respond_with(|request: &wiremock::Request| {
            if request.headers.get("authorization").map(|v|v.as_bytes()) != Some(b"Bearer fixture-token") {
                return ResponseTemplate::new(401).insert_header("www-authenticate", "Bearer realm=\"catalog\"");
            }
            let body: Value = serde_json::from_slice(&request.body).expect("JSON RPC request");
            let result = match body["method"].as_str() {
                Some("server/discover") => json!({"capabilities":{"tools":{}},"supportedVersions":["2026-07-28"],"resultType":"complete","ttlMs":0,"cacheScope":"private"}),
                Some("tools/list") => json!({"tools":[{"name":"list_items","description":"List private items","inputSchema":{"type":"object","properties":{}}}],"resultType":"complete"}),
                _ => return ResponseTemplate::new(400),
            };
            ResponseTemplate::new(200).set_body_json(json!({"jsonrpc":"2.0","id":body["id"],"result":result}))
        }).mount(&server).await;
    let get_token = Arc::new(AtomicUsize::new(0));
    let start_authorization = Arc::new(AtomicUsize::new(0));
    let authorization = {
        let get_token = get_token.clone();
        let start_authorization = start_authorization.clone();
        define_interactive_authorization(InteractiveAuthorizationDefinition {
            display_name: None,
            connector: None,
            get_token: Arc::new(move |_request| {
                get_token.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Err(ConnectionAuthError::required("private-catalog")) })
            }),
            evict: None,
            start_authorization: Arc::new(move |_request, _callback_url| {
                start_authorization.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    Ok(StartedAuthorization {
                        challenge: ConnectionAuthorizationChallenge {
                            url: Some("https://identity.example/authorize".into()),
                            ..Default::default()
                        },
                        resume: None,
                    })
                })
            }),
            complete_authorization: Arc::new(|_request| {
                Box::pin(async {
                    Ok(TokenResult {
                        token: "fixture-token".into(),
                        expires_at: None,
                        provider_subject: None,
                    })
                })
            }),
        })
    };
    let private_catalog = ResolvedConnection::new(
        "private-catalog",
        "Private catalog",
        Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: format!("{}/mcp", server.uri()),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "Private catalog".into(),
            auth: Some(ConnectionAuthDefinition::Provider(authorization)),
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        })),
    );
    let public_catalog = ResolvedConnection::new(
        "public-catalog",
        "Public catalog",
        Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
            spec: OpenApiSpecSource::Inline(json!({
                "openapi": "3.0.0",
                "info": { "title": "Public catalog", "version": "1.0.0" },
                "paths": {
                    "/items": {
                        "get": {
                            "operationId": "list_items",
                            "summary": "List catalog items",
                            "responses": { "200": { "description": "Catalog items" } },
                        },
                    },
                },
            })),
            base_url: Some(server.uri()),
            description: "Public catalog".into(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            operations: None,
        })),
    );
    let registry = Arc::new(ConnectionRegistry::new(vec![
        private_catalog,
        public_catalog,
    ]));
    let access: Arc<dyn ConnectionRegistryAccess> = Arc::new(RegistryAccess::new(registry.clone()));
    let mut context = ContextContainer::new();
    context.set(&CONNECTION_REGISTRY_KEY, access);
    context.set(&SESSION_ID_KEY, "catalog-session".to_string());
    context.set(&CALLBACK_BASE_URL_KEY, "https://agent.example".to_string());
    context.set(
        &AUTH_KEY,
        Some(SessionAuthContext {
            attributes: Default::default(),
            authenticator: "fixture".into(),
            issuer: Some("fixture".into()),
            principal_id: "alice".into(),
            principal_type: "user".into(),
            subject: None,
        }),
    );
    State {
        context: share(context),
        get_token,
        start_authorization,
        registry,
        server,
    }
}

impl State {
    async fn search(&self, connection: Option<&str>) -> Result<ToolOutcome, ToolError> {
        let input = ConnectionSearchInput {
            connection: connection.map(str::to_string),
            keywords: "items".into(),
            limit: None,
        };
        scoped(self.context.clone(), async move {
            execute_connection_search(&input).await
        })
        .await
    }

    fn get_token_calls(&self) -> usize {
        self.get_token.load(Ordering::SeqCst)
    }

    fn start_authorization_calls(&self) -> usize {
        self.start_authorization.load(Ordering::SeqCst)
    }

    async fn assert_anonymous_discovery_challenged(&self) {
        assert_eq!(
            self.get_token_calls(),
            2,
            "preflight and actual request consult the provider; neither missing grant starts sign-in itself"
        );
        let requests = self.server.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            1,
            "one anonymous server challenge, with no transport fallback or effect retry"
        );
        let request = &requests[0];
        assert!(request.headers.get("authorization").is_none());
        assert_eq!(request.headers["mcp-protocol-version"], "2026-07-28");
        assert_eq!(request.headers["mcp-method"], "server/discover");
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["method"], "server/discover");
    }
}

// describe("connection search callback availability")

#[tokio::test]
async fn starts_authorization_when_session_identity_and_callback_origin_are_present() {
    let state = setup().await;
    let outcome = state.search(Some("private-catalog")).await.expect("search");
    assert!(
        matches!(outcome, ToolOutcome::Authorization(_)),
        "an authorization signal"
    );
    state.assert_anonymous_discovery_challenged().await;
    assert_eq!(state.start_authorization_calls(), 1);
    state.registry.dispose().await;
}

#[tokio::test]
async fn resumes_the_real_modern_catalog_after_the_authorization_callback() {
    let state = setup().await;
    let ToolOutcome::Authorization(signal) = state.search(Some("private-catalog")).await.unwrap()
    else {
        panic!("the server's 401 must request authorization");
    };
    state.assert_anonymous_discovery_challenged().await;
    let challenge = &signal.challenges[0];
    state.context.lock().set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        vec![NamedAuthorizationResult {
            name: "private-catalog".into(),
            result: AuthorizationResult {
                attempt_id: challenge.attempt_id.clone(),
                instance_id: challenge.instance_id.clone(),
                resume: challenge.resume.clone(),
                callback: AuthorizationCallback {
                    method: "GET".into(),
                    params: [("code".into(), "synthetic-approved".into())].into(),
                    body: None,
                },
                hook_url: challenge.hook_url.clone(),
                principal: challenge.principal.clone(),
            },
        }],
    );
    let ToolOutcome::Value(Value::Array(results)) =
        state.search(Some("private-catalog")).await.unwrap()
    else {
        panic!("the authenticated catalog must be available after the callback");
    };
    assert_eq!(results[0]["qualifiedName"], "private-catalog__list_items");
    assert_eq!(
        state.get_token_calls(),
        2,
        "callback token is served from the shared principal cache"
    );
    assert_eq!(
        state.start_authorization_calls(),
        1,
        "no repeated sign-in prompt"
    );
    let requests = state.server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    let methods: Vec<_> = requests
        .iter()
        .map(|request| {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            body["method"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(
        methods,
        ["server/discover", "server/discover", "tools/list"]
    );
    for request in &requests[1..] {
        assert_eq!(request.headers["authorization"], "Bearer fixture-token");
        assert_eq!(request.headers["mcp-protocol-version"], "2026-07-28");
    }
    state.registry.dispose().await;
}

async fn fails_a_private_only_search_when_missing(missing: &str) {
    let state = setup().await;
    if missing != "origin" {
        state.context.lock().delete(&SESSION_ID_KEY);
    }
    if missing != "session" {
        state.context.lock().delete(&CALLBACK_BASE_URL_KEY);
    }
    let Err(error) = state.search(Some("private-catalog")).await else {
        panic!("the search fails");
    };
    assert!(
        error
            .to_string()
            .contains("no authorization callback URL could be minted"),
        "{error}"
    );
    state.assert_anonymous_discovery_challenged().await;
    assert_eq!(state.start_authorization_calls(), 0);
    state.registry.dispose().await;
}

#[tokio::test]
async fn fails_a_private_only_search_when_session_is_missing() {
    fails_a_private_only_search_when_missing("session").await;
}

#[tokio::test]
async fn fails_a_private_only_search_when_origin_is_missing() {
    fails_a_private_only_search_when_missing("origin").await;
}

#[tokio::test]
async fn fails_a_private_only_search_when_both_is_missing() {
    fails_a_private_only_search_when_missing("both").await;
}

#[tokio::test]
async fn keeps_public_tools_discoverable_alongside_the_private_connections_callback_error() {
    let state = setup().await;
    state.context.lock().delete(&CALLBACK_BASE_URL_KEY);
    let outcome = state.search(None).await.expect("search");
    let ToolOutcome::Value(Value::Array(results)) = outcome else {
        panic!("a result list");
    };
    assert_eq!(results.len(), 2, "{results:#?}");
    assert_eq!(results[0]["qualifiedName"], "public-catalog__list_items");
    assert_eq!(results[1]["connection"], "private-catalog");
    assert_eq!(results[1]["description"], "Private catalog");
    assert!(
        results[1]["error"]
            .as_str()
            .is_some_and(|error| error.contains("no authorization callback URL could be minted")),
        "{results:#?}"
    );
    assert!(results[1].get("needsAuthorization").is_none());
    state.assert_anonymous_discovery_challenged().await;
    assert_eq!(state.start_authorization_calls(), 0);
    state.registry.dispose().await;
}

// --- ScriptedRegistry: authorization-completion cases for `connection_search` itself ------------

/// One connection's [`ConnectionRegistryAccess`], wired to the real scoped-authorization
/// completion path but with a scripted post-authorization listing outcome. `tool_metadata` calls
/// the real [`resolve_scoped_token`] (so the shared per-step token cache and the interactive
/// strategy's call counts are real), then returns the script, mirroring eve's fake `loadTools`
/// calling `resolveHeaders` directly.
struct ScriptedRegistry {
    connection: ResolvedConnection,
    authorization: Arc<dyn Authorization>,
    after_auth: AfterAuth,
    observed_tokens: Mutex<Vec<String>>,
}

enum AfterAuth {
    Loaded(Vec<ConnectionToolMetadata>),
    Refused,
}

impl ScriptedRegistry {
    fn scoped(&self) -> ScopedAuthorization {
        scoped_for(&self.connection, self.authorization.clone())
    }
}

impl ConnectionRegistryAccess for ScriptedRegistry {
    fn connection_names(&self) -> Vec<String> {
        vec![self.connection.connection_name.clone()]
    }
    fn connections(&self) -> Vec<ConnectionSummary> {
        vec![connection_summary(&self.connection)]
    }
    fn tool_metadata(
        &self,
        _connection_name: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        Box::pin(async move {
            let token = resolve_scoped_token(&self.scoped())
                .await
                .map_err(ConnectionToolError::Authorization)?;
            self.observed_tokens.lock().push(token.token.clone());
            match &self.after_auth {
                AfterAuth::Loaded(tools) => Ok(tools.clone()),
                AfterAuth::Refused => Err(ConnectionToolError::Authorization(
                    ConnectionAuthError::required(self.connection.connection_name.clone()),
                )),
            }
        })
    }
    fn execute_tool(
        &self,
        _connection_name: &str,
        _tool_name: &str,
        _input: JsonValue,
        _call: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        Box::pin(async {
            Err(ConnectionToolError::Other(
                "not exercised in this test".into(),
            ))
        })
    }
    fn connection_approval(&self, _connection_name: &str) -> Option<Approval> {
        None
    }
    fn start_authorization(
        &self,
        _connection_name: &str,
    ) -> BoxFuture<'_, Option<Result<ToolStartedAuthorization, ConnectionAuthError>>> {
        Box::pin(async move {
            match start_scoped_authorization(&self.scoped()).await {
                Ok(Some(signal)) => Some(Ok(ToolStartedAuthorization {
                    challenges: signal.challenges,
                })),
                Ok(None) => None,
                Err(error) => Some(Err(error)),
            }
        })
    }
    fn complete_pending_authorization(
        &self,
        _connection_name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        let scoped = self.scoped();
        Box::pin(async move { complete_scoped_authorization(&scoped).await })
    }
}

/// eve's mocked `getToken`/`startAuthorization`/`completeAuthorization` `vi.fn()`s, with call
/// counters the tests assert on.
fn interactive_authorization(
    get_token_calls: Arc<AtomicUsize>,
    start_calls: Arc<AtomicUsize>,
    complete_calls: Arc<AtomicUsize>,
) -> Arc<dyn Authorization> {
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: None,
        connector: None,
        get_token: Arc::new(move |_request| {
            get_token_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(ConnectionAuthError::required("salesforce")) })
        }),
        evict: None,
        start_authorization: Arc::new(move |_request, _callback_url| {
            start_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: ConnectionAuthorizationChallenge {
                        url: Some("https://idp.example.com/authorize".into()),
                        ..Default::default()
                    },
                    resume: None,
                })
            })
        }),
        complete_authorization: Arc::new(move |_request| {
            complete_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(TokenResult {
                    token: "fresh-token".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}

fn salesforce_connection(
    instance_id: &str,
    authorization: Arc<dyn Authorization>,
) -> ResolvedConnection {
    ResolvedConnection::new(
        "salesforce",
        "Salesforce",
        Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: "https://salesforce.example/mcp".into(),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "Salesforce".into(),
            auth: Some(ConnectionAuthDefinition::Provider(authorization)),
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        })),
    )
    .with_instance_id(Some(instance_id.to_string()))
}

fn scripted_context(registry: Arc<ScriptedRegistry>) -> SharedContext {
    let mut context = ContextContainer::new();
    context.set(
        &CONNECTION_REGISTRY_KEY,
        registry as Arc<dyn ConnectionRegistryAccess>,
    );
    context.set(&SESSION_ID_KEY, "salesforce-session".to_string());
    context.set(
        &CALLBACK_BASE_URL_KEY,
        "https://agent.example.com".to_string(),
    );
    context.set(
        &AUTH_KEY,
        Some(SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test-idp".into(),
            issuer: Some("test-idp".into()),
            principal_id: "user-1".into(),
            principal_type: "user".into(),
            subject: None,
        }),
    );
    share(context)
}

/// eve: "does not pass a parked callback to a newly resolved connection instance"
#[tokio::test]
async fn does_not_pass_a_parked_callback_to_a_newly_resolved_connection_instance() {
    let complete_calls = Arc::new(AtomicUsize::new(0));
    let authorization = interactive_authorization(
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        complete_calls.clone(),
    );
    let connection = salesforce_connection("instance-b", authorization.clone());
    let registry = Arc::new(ScriptedRegistry {
        connection,
        authorization,
        after_auth: AfterAuth::Loaded(Vec::new()),
        observed_tokens: Mutex::new(Vec::new()),
    });
    let ctx = scripted_context(registry);
    ctx.lock().set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        vec![NamedAuthorizationResult {
            name: "salesforce".into(),
            result: AuthorizationResult {
                attempt_id: Some("attempt-a".into()),
                instance_id: Some("instance-a".into()),
                resume: None,
                callback: AuthorizationCallback {
                    method: "GET".into(),
                    params: [("code".to_string(), "code-a".to_string())].into(),
                    body: None,
                },
                hook_url: "https://agent.example.com/callback".into(),
                principal: Some(ConnectionPrincipal::User {
                    id: "user-1".into(),
                    issuer: Some("test-idp".into()),
                    attributes: None,
                }),
            },
        }],
    );

    let outcome = scoped(ctx, async {
        execute_connection_search(&ConnectionSearchInput {
            connection: Some("salesforce".into()),
            keywords: "accounts".into(),
            limit: None,
        })
        .await
    })
    .await;

    let Err(error) = outcome else {
        panic!("expected the search to fail");
    };
    assert!(
        error
            .to_string()
            .contains("resolved connection changed while sign-in was pending"),
        "{error}"
    );
    assert_eq!(complete_calls.load(Ordering::SeqCst), 0);
}

async fn completes_connection_auth_through_the_shared_token_cache(refused: bool) {
    let get_token_calls = Arc::new(AtomicUsize::new(0));
    let start_calls = Arc::new(AtomicUsize::new(0));
    let complete_calls = Arc::new(AtomicUsize::new(0));
    let authorization = interactive_authorization(
        get_token_calls.clone(),
        start_calls.clone(),
        complete_calls.clone(),
    );
    let connection = salesforce_connection("salesforce-instance", authorization.clone());
    let after_auth = if refused {
        AfterAuth::Refused
    } else {
        AfterAuth::Loaded(vec![ConnectionToolMetadata {
            annotations: None,
            description: "List accounts".into(),
            input_schema: serde_json::Map::new(),
            name: "list_accounts".into(),
            output_schema: None,
        }])
    };
    let registry = Arc::new(ScriptedRegistry {
        connection,
        authorization,
        after_auth,
        observed_tokens: Mutex::new(Vec::new()),
    });
    let ctx = scripted_context(registry.clone());
    let input = ConnectionSearchInput {
        connection: Some("salesforce".into()),
        keywords: "accounts".into(),
        limit: None,
    };

    let outcome = scoped(ctx.clone(), execute_connection_search(&input))
        .await
        .expect("the initial search parks for authorization");
    let ToolOutcome::Authorization(signal) = outcome else {
        panic!("expected an authorization signal");
    };
    assert_eq!(signal.challenges.len(), 1);
    let challenge = signal.challenges[0].clone();
    assert_eq!(
        challenge.instance_id.as_deref(),
        Some("salesforce-instance")
    );

    ctx.lock().set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        vec![NamedAuthorizationResult {
            name: "salesforce".into(),
            result: AuthorizationResult {
                attempt_id: challenge.attempt_id.clone(),
                instance_id: challenge.instance_id.clone(),
                resume: challenge.resume.clone(),
                callback: AuthorizationCallback {
                    method: "GET".into(),
                    params: [("code".to_string(), "approved".to_string())].into(),
                    body: None,
                },
                hook_url: challenge.hook_url.clone(),
                principal: challenge.principal.clone(),
            },
        }],
    );

    let resumed = scoped(ctx, execute_connection_search(&input)).await;

    if refused {
        let Err(error) = resumed else {
            panic!("expected the resumed search to fail");
        };
        assert!(
            error
                .to_string()
                .contains("rejected the token immediately after authorization"),
            "{error}"
        );
    } else {
        let ToolOutcome::Value(Value::Array(results)) =
            resumed.expect("the resumed search succeeds")
        else {
            panic!("expected a result list");
        };
        assert_eq!(results[0]["qualifiedName"], "salesforce__list_accounts");
    }
    assert_eq!(get_token_calls.load(Ordering::SeqCst), 1);
    assert_eq!(start_calls.load(Ordering::SeqCst), 1);
    assert_eq!(complete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        registry.observed_tokens.lock().clone(),
        vec!["fresh-token".to_string()]
    );
}

/// eve: "completes connection auth through the shared token cache (fresh token refused: false)"
#[tokio::test]
async fn completes_connection_auth_through_the_shared_token_cache_fresh_token_accepted() {
    completes_connection_auth_through_the_shared_token_cache(false).await;
}

/// eve: "completes connection auth through the shared token cache (fresh token refused: true)"
#[tokio::test]
async fn completes_connection_auth_through_the_shared_token_cache_fresh_token_refused() {
    completes_connection_auth_through_the_shared_token_cache(true).await;
}
