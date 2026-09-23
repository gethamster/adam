//! Port of `execution/tools/connection-search-authorization.integration.test.ts`: the real
//! connection registry behind `connection_search`, with a private MCP connection whose provider
//! requires sign-in and a public OpenAPI connection with an inline spec.
//!
//! eve's `contextStorage.run(context, …)` becomes a context scope carrying the registry (as the
//! framework tools see it), the session id, the callback base URL and the requester's auth.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_connections::registry::ConnectionRegistry;
use adam_connections::registry_access::RegistryAccess;
use adam_connections::resolved::ResolvedConnection;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY};
use adam_context::{ContextContainer, SharedContext, scoped, share};
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionAuthError, ConnectionDefinition,
    InteractiveAuthorizationDefinition, McpClientConnectionDefinition, OpenApiConnectionDefinition,
    OpenApiSpecSource, StartedAuthorization, TokenResult, define_interactive_authorization,
};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_harness::authorization::CALLBACK_BASE_URL_KEY;
use adam_protocol::{ConnectionAuthorizationChallenge, SessionAuthContext};
use adam_tools::connections::{CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess};
use adam_tools::tools::connection_search::{ConnectionSearchInput, execute_connection_search};
use serde_json::{Value, json};

struct State {
    context: SharedContext,
    get_token: Arc<AtomicUsize>,
    start_authorization: Arc<AtomicUsize>,
    registry: Arc<ConnectionRegistry>,
}

fn setup() -> State {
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
            url: "https://private.example/mcp".into(),
            protocol_version_discovery: None,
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
            base_url: Some("https://private.example".into()),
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
}

// describe("connection search callback availability")

#[tokio::test]
async fn starts_authorization_when_session_identity_and_callback_origin_are_present() {
    let state = setup();
    let outcome = state.search(Some("private-catalog")).await.expect("search");
    assert!(
        matches!(outcome, ToolOutcome::Authorization(_)),
        "an authorization signal"
    );
    assert_eq!(state.get_token_calls(), 1);
    assert_eq!(state.start_authorization_calls(), 1);
    state.registry.dispose().await;
}

async fn fails_a_private_only_search_when_missing(missing: &str) {
    let state = setup();
    if missing != "origin" {
        state.context.lock().delete(&SESSION_ID_KEY);
    }
    if missing != "session" {
        state.context.lock().delete(&CALLBACK_BASE_URL_KEY);
    }
    let error = state
        .search(Some("private-catalog"))
        .await
        .err()
        .expect("the search fails");
    assert!(
        error
            .to_string()
            .contains("no authorization callback URL could be minted"),
        "{error}"
    );
    assert_eq!(state.get_token_calls(), 1);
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
    let state = setup();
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
    assert_eq!(state.get_token_calls(), 1);
    assert_eq!(state.start_authorization_calls(), 0);
    state.registry.dispose().await;
}
