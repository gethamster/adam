use super::*;
use adam_definitions::{
    BoxError, BoxFuture,
    connection::{
        ConnectionAuthError, ConnectionPrincipal, StaticAuthorization, TokenRequest, TokenResult,
        ToolAuthOptions, ToolAuthProvider,
    },
    context::{CancelToken, SessionContext, SessionInfo},
    dynamic::{DynamicResolveContext, ResolveSessionInfo},
    extension::BoundExtensionConfig,
    extension_scope::ExtensionConfigScope,
    sandbox::RuntimeSandboxSession,
    skill::SkillHandle,
    tool::ToolExecution,
};
use std::sync::atomic::{AtomicUsize, Ordering};

fn configured(label: &'static str, calls: Arc<AtomicUsize>, required: bool) -> Config {
    let provider = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: Some(label.into()),
        connector: None,
        evict: None,
        get_token: Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if required {
                    return Err(ConnectionAuthError::required(label));
                }
                Ok(TokenResult {
                    token: label.into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    });
    Config::new(GitHubConfig::User(crate::GitHubUserConfig::new(
        provider,
        Arc::new(|_| Box::pin(async { Ok(true) })),
    )))
}

fn scope(namespace: &str, config: Config) -> ExtensionConfigScope {
    ExtensionConfigScope::default().with_mount(
        namespace.into(),
        crate::PACKAGE.package_name.into(),
        BoundExtensionConfig {
            package_name: crate::PACKAGE.package_name.into(),
            config_json: serde_json::to_value(&config).unwrap(),
            config: Arc::new(config),
        },
    )
}

async fn resolve(scope: &ExtensionConfigScope) -> DynamicToolResult {
    // Exercise the real generated native extension module, not a substitute definition.
    let module = crate::PACKAGE
        .nodes
        .iter()
        .flat_map(|node| node.modules)
        .find(|module| module.logical_path == "tools/github.rs")
        .unwrap();
    let adam_definitions::Export::DynamicTools(definition) = (module.export)() else {
        panic!("native Git resolver")
    };
    assert!(definition.rebind_missing_callbacks);
    assert_eq!(definition.event_names(), ["session.started"]);
    let handler = definition.handler(DynamicEvent::SessionStarted).unwrap();
    scope
        .call_future(|| {
            handler(
                JsonValue::Null,
                DynamicResolveContext {
                    abort: None,
                    model: None,
                    session: ResolveSessionInfo {
                        id: "test-session".into(),
                        auth: Default::default(),
                    },
                    channel: Default::default(),
                    conversation: None,
                    messages: vec![],
                },
            )
        })
        .await
        .unwrap()
}

struct Context {
    session: SessionInfo,
    abort: CancelToken,
    token_requests: parking_lot::Mutex<Vec<ToolAuthOptions>>,
}
impl Context {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            session: SessionInfo {
                id: "test-session".into(),
                auth: adam_protocol::SessionAuth {
                    current: Some(adam_protocol::SessionAuthContext {
                        principal_id: "caller".into(),
                        principal_type: "user".into(),
                        authenticator: "test".into(),
                        issuer: None,
                        subject: None,
                        attributes: Default::default(),
                    }),
                    initiator: None,
                },
                turn: adam_protocol::SessionTurn {
                    id: "turn".into(),
                    sequence: 0,
                },
                parent: None,
            },
            abort: CancelToken::new(),
            token_requests: Default::default(),
        })
    }
}
impl SessionContext for Context {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        panic!("auth-only sign-in must never acquire a sandbox or run a command")
    }
    fn get_skill(&self, _: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err("unused".into())
    }
}
impl ToolContext for Context {
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        "sign-in-call"
    }
    fn tool_name(&self) -> &str {
        "work__sign_in"
    }
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        let options = options.unwrap();
        let connection = options.connection.clone().unwrap();
        self.token_requests.lock().push(options);
        Box::pin(async move {
            provider
                .get_token(TokenRequest {
                    connection,
                    principal: ConnectionPrincipal::User {
                        id: "caller".into(),
                        issuer: None,
                        attributes: Some(Default::default()),
                    },
                })
                .await
        })
    }
    fn require_auth(&self, _: ToolAuthProvider, _: Option<ToolAuthOptions>) -> ToolError {
        panic!("get_token owns typed authorization")
    }
}

async fn execute_sign_in(
    result: DynamicToolResult,
    ctx: Arc<Context>,
) -> Result<ToolOutcome, ToolError> {
    let DynamicToolResult::Map(tools) = result else {
        panic!("configured tools")
    };
    assert_eq!(
        tools.keys().map(String::as_str).collect::<Vec<_>>(),
        ["gh", "sign_in"]
    );
    for tool in tools.values() {
        assert!(
            tool.durable_callbacks
                .as_ref()
                .unwrap()
                .execute
                .as_ref()
                .unwrap()
                .closure
                .is_empty(),
            "durable closures contain no tokens or config"
        );
    }
    let ToolExecution::Inline(execute) = &tools["sign_in"].execution else {
        panic!("inline")
    };
    execute(json!({}), ctx).await
}

#[tokio::test]
async fn native_session_resolver_keeps_parallel_mount_configuration_and_auth_only_sign_in() {
    let east_calls = Arc::new(AtomicUsize::new(0));
    let west_calls = Arc::new(AtomicUsize::new(0));
    let east = scope("east", configured("east-secret", east_calls.clone(), false));
    let west = scope("west", configured("west-secret", west_calls.clone(), false));
    let (east_tools, west_tools) = tokio::join!(resolve(&east), resolve(&west));
    assert!(Config::current().is_err(), "no ambient package fallback");
    let east_ctx = Context::new();
    let west_ctx = Context::new();
    for (tools, ctx) in [(east_tools, east_ctx.clone()), (west_tools, west_ctx)] {
        let ToolOutcome::Value(value) = execute_sign_in(tools, ctx).await.unwrap() else {
            panic!("value")
        };
        assert_eq!(value, json!({"signedIn":true}));
        assert!(!value.to_string().contains("secret"));
    }
    assert_eq!(east_calls.load(Ordering::SeqCst), 1);
    assert_eq!(west_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        east_ctx.token_requests.lock()[0].auth_key.as_deref(),
        Some("adam.git.user.746573742d73657373696f6e.776f726b5f5f")
    );
}

#[tokio::test]
async fn sign_in_preserves_typed_required_authorization_without_running_a_command() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mounted = scope("work", configured("test-provider", calls.clone(), true));
    let result = execute_sign_in(resolve(&mounted).await, Context::new()).await;
    assert!(matches!(
        result,
        Err(ToolError::Authorization(ConnectionAuthError::Required(_)))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unconfigured_native_mount_exposes_no_authenticated_tools() {
    assert!(matches!(
        resolve(&scope("empty", Config::default())).await,
        DynamicToolResult::None
    ));
}
