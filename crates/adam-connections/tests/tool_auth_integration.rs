//! Port of eve's `execution/tool-auth.integration.test.ts`: tool-hosted authorization through
//! the real [`create_tool_execute_with_auth`] wrapper with the connections-backed factory
//! installed, plus approval-response authorization bound to an explicit responder.
//!
//! eve's `createTestRuntime().runAsSession(...)` becomes a context scope carrying the session,
//! the seeded principal (`seedUserPrincipal`) and the callback base URL; `runtime.executeTool`
//! calls the wrapped executor with call id `call_test`, as eve's harness does.
//!
//! Adapted: "rejects no-provider token access at runtime" is unrepresentable. `ctx.get_token`
//! takes a `ToolAuthProvider` by type, so a call without a provider does not compile.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use adam_connections::scoped_authorization::{
    ScopedAuthorization, evict_scoped_token, resolve_scoped_token,
};
use adam_connections::tool_auth::install_tool_authorization_factory;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::authorization::AuthorizationSignal;
use adam_definitions::connection::{
    Authorization, AuthorizationCallback, CompleteAuthorizationFn, ConnectionAuthError,
    ConnectionPrincipal, CredentialOwner, EvictFn, GetTokenFn, InteractiveAuthorizationDefinition,
    StartAuthorizationFn, StartedAuthorization, StaticAuthorization, TokenResult, ToolAuthOptions,
    define_interactive_authorization,
};
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolContext, ToolError, ToolOutcome};
use adam_harness::authorization::{
    AuthorizationResult, CALLBACK_BASE_URL_KEY, NamedAuthorizationResult,
    PENDING_AUTHORIZATION_RESULT_KEY,
};
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_harness::tool_auth::{build_approval_response_auth, create_tool_execute_with_auth};
use adam_protocol::{
    AuthAttributeValue, ConnectionAuthorizationChallenge, ConnectionAuthorizationRequiredError,
    SessionAuth, SessionAuthContext, SessionTurn,
};
use futures::future::BoxFuture;
use serde_json::{Value, json};

// --- fixtures ---------------------------------------------------------------------------------

fn token_result(token: impl Into<String>) -> TokenResult {
    TokenResult {
        token: token.into(),
        expires_at: None,
        provider_subject: None,
    }
}

/// eve's `requiredError()`: a raw `ConnectionAuthorizationRequiredError` saying "auth required".
fn required_error() -> ConnectionAuthError {
    ConnectionAuthError::Required(ConnectionAuthorizationRequiredError::new(
        "strategy",
        Some("auth required".to_string()),
    ))
}

fn fixed_token(token: &'static str) -> GetTokenFn {
    Arc::new(move |_request| Box::pin(async move { Ok(token_result(token)) }))
}

fn counting_token(prefix: &'static str, calls: Arc<AtomicUsize>) -> GetTokenFn {
    Arc::new(move |_request| {
        let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { Ok(token_result(format!("{prefix}-{n}"))) })
    })
}

fn requires_auth() -> GetTokenFn {
    Arc::new(|_request| Box::pin(async { Err(required_error()) }))
}

fn start_with(challenge: ConnectionAuthorizationChallenge) -> StartAuthorizationFn {
    Arc::new(move |_request, _callback_url| {
        let challenge = challenge.clone();
        Box::pin(async move {
            Ok(StartedAuthorization {
                challenge,
                resume: Some(json!({ "nonce": "n1" })),
            })
        })
    })
}

fn idp_challenge(display_name: Option<&str>) -> ConnectionAuthorizationChallenge {
    ConnectionAuthorizationChallenge {
        url: Some("https://idp.example/auth".into()),
        display_name: display_name.map(str::to_string),
        ..Default::default()
    }
}

fn complete_with(token: &'static str, calls: Arc<AtomicUsize>) -> CompleteAuthorizationFn {
    Arc::new(move |_request| {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(token_result(token)) })
    })
}

struct Interactive {
    display_name: Option<&'static str>,
    connector: Option<&'static str>,
    get_token: GetTokenFn,
    evict: Option<EvictFn>,
    challenge: ConnectionAuthorizationChallenge,
    complete: CompleteAuthorizationFn,
}

impl Interactive {
    fn new(get_token: GetTokenFn) -> Self {
        Self {
            display_name: None,
            connector: None,
            get_token,
            evict: None,
            challenge: idp_challenge(None),
            complete: complete_with("after-signin", Arc::new(AtomicUsize::new(0))),
        }
    }
    fn build(self) -> Arc<dyn Authorization> {
        define_interactive_authorization(InteractiveAuthorizationDefinition {
            display_name: self.display_name.map(str::to_string),
            connector: self.connector.map(str::to_string),
            get_token: self.get_token,
            evict: self.evict,
            start_authorization: start_with(self.challenge),
            complete_authorization: self.complete,
        })
    }
}

fn plain(
    owner: CredentialOwner,
    connector: Option<&str>,
    get_token: GetTokenFn,
) -> Arc<dyn Authorization> {
    Arc::new(StaticAuthorization {
        credential_owner: owner,
        display_name: None,
        connector: connector.map(str::to_string),
        get_token,
        evict: None,
    })
}

fn recording_evict(evicted: Arc<Mutex<Vec<ConnectionPrincipal>>>) -> EvictFn {
    Arc::new(move |request| {
        evicted.lock().unwrap().push(request.principal);
        Box::pin(async {})
    })
}

fn user_auth(principal_id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test-idp".into(),
        issuer: Some("test-idp".into()),
        principal_id: principal_id.into(),
        principal_type: "user".into(),
        subject: None,
    }
}

fn test_user_principal() -> ConnectionPrincipal {
    ConnectionPrincipal::User {
        id: "user-1".into(),
        issuer: Some("test-idp".into()),
        attributes: None,
    }
}

fn session(session_id: &str) -> Session {
    Session {
        auth: SessionAuth {
            current: None,
            initiator: None,
        },
        parent: None,
        session_id: session_id.into(),
        turn: SessionTurn {
            id: "turn-1".into(),
            sequence: 0,
        },
    }
}

/// The scope eve's `runAsSession` opens, with the connections factory installed.
fn runtime_scope(session_id: &str) -> ContextContainer {
    let mut container = ContextContainer::new();
    container.set(&SESSION_KEY, session(session_id));
    container.set(&SESSION_ID_KEY, session_id.to_string());
    install_tool_authorization_factory(&mut container);
    container
}

/// `seedUserPrincipal()` plus the callback base URL most cases set.
fn user_scope(callback_base_url: Option<&str>) -> ContextContainer {
    let mut container = runtime_scope("session_auth");
    container.set(&AUTH_KEY, Some(user_auth("user-1")));
    if let Some(base) = callback_base_url {
        container.set(&CALLBACK_BASE_URL_KEY, base.to_string());
    }
    container
}

fn pending_callback(name: &str, attempt_id: &str) -> Vec<NamedAuthorizationResult> {
    vec![NamedAuthorizationResult {
        name: name.into(),
        result: AuthorizationResult {
            attempt_id: Some(attempt_id.into()),
            instance_id: None,
            resume: None,
            callback: AuthorizationCallback {
                params: [("code".to_string(), "abc".to_string())].into(),
                method: "GET".into(),
                body: None,
            },
            hook_url: "https://app.example/callback".into(),
            principal: Some(test_user_principal()),
        },
    }]
}

type Execute = Arc<
    dyn Fn(Arc<dyn ToolContext>) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;

/// `runtime.executeTool(tool, {})` inside `runtime.runAsSession(...)`.
async fn execute_tool(
    container: ContextContainer,
    name: &str,
    execute: Execute,
) -> Result<ToolOutcome, ToolError> {
    let wrapped = create_tool_execute_with_auth(name, Arc::new(move |_input, ctx| execute(ctx)));
    scoped(
        share(container),
        wrapped(
            json!({}),
            ToolExecuteOptions {
                completion_lease: None,
                tool_call_id: "call_test".into(),
                abort: CancelToken::default(),
                messages: Vec::new(),
            },
        ),
    )
    .await
}

fn value(outcome: Result<ToolOutcome, ToolError>) -> Value {
    match outcome {
        Ok(ToolOutcome::Value(value)) => value,
        Ok(ToolOutcome::Authorization(signal)) => panic!("unexpected park: {signal:?}"),
        Ok(ToolOutcome::Stream(_)) => panic!("unexpected stream"),
        Err(error) => panic!("unexpected error: {error}"),
    }
}

fn signal(outcome: Result<ToolOutcome, ToolError>) -> AuthorizationSignal {
    match outcome {
        Ok(ToolOutcome::Authorization(signal)) => signal,
        Ok(_) => panic!("expected an authorization signal"),
        Err(error) => panic!("expected an authorization signal, got error: {error}"),
    }
}

fn auth_error(outcome: Result<ToolOutcome, ToolError>) -> ConnectionAuthError {
    match outcome {
        Err(ToolError::Authorization(error)) => error,
        Err(error) => panic!("expected an authorization error, got {error}"),
        Ok(_) => panic!("expected an authorization error"),
    }
}

fn assert_terminal_failure(error: &ConnectionAuthError, reason: &str) {
    let ConnectionAuthError::Failed(failed) = error else {
        panic!("expected ConnectionAuthorizationFailedError, got {error:?}");
    };
    assert_eq!(failed.reason.as_deref(), Some(reason));
    assert!(!failed.retryable);
}

/// A tool that returns `ctx.get_token(provider, options)` as `{ token }`.
fn returns_token(provider: Arc<dyn Authorization>, options: Option<ToolAuthOptions>) -> Execute {
    Arc::new(move |ctx| {
        let provider = provider.clone();
        let options = options.clone();
        Box::pin(async move {
            let token = ctx
                .get_token(provider, options)
                .await
                .map_err(ToolError::Authorization)?;
            Ok(ToolOutcome::Value(json!({ "token": token.token })))
        })
    })
}

/// A tool that reads the token, then reports the service rejected it (`ctx.requireAuth`).
fn rejects_token(provider: Arc<dyn Authorization>) -> Execute {
    Arc::new(move |ctx| {
        let provider = provider.clone();
        Box::pin(async move {
            ctx.get_token(provider.clone(), None)
                .await
                .map_err(ToolError::Authorization)?;
            Err(ctx.require_auth(provider, None))
        })
    })
}

/// A tool that reads the token twice and returns both reads.
fn reads_twice(provider: Arc<dyn Authorization>) -> Execute {
    Arc::new(move |ctx| {
        let provider = provider.clone();
        Box::pin(async move {
            let first = ctx
                .get_token(provider.clone(), None)
                .await
                .map_err(ToolError::Authorization)?;
            let second = ctx
                .get_token(provider, None)
                .await
                .map_err(ToolError::Authorization)?;
            Ok(ToolOutcome::Value(
                json!({ "first": first.token, "second": second.token }),
            ))
        })
    })
}

fn auth_key(key: &str) -> Option<ToolAuthOptions> {
    Some(ToolAuthOptions {
        auth_key: Some(key.into()),
        ..Default::default()
    })
}

// --- approval response authorization ------------------------------------------------------------

#[tokio::test]
async fn keeps_distinct_connector_tokens_separate_within_one_response_policy() {
    let github = plain(
        CredentialOwner::User,
        Some("github/approver"),
        fixed_token("github-token"),
    );
    let linear = plain(
        CredentialOwner::User,
        Some("linear/approver"),
        fixed_token("linear-token"),
    );
    let mut responder = user_auth("bound-U1");
    responder.issuer = None;

    let tokens = scoped(share(runtime_scope("session_approval")), async move {
        let auth = build_approval_response_auth(&responder, "candidate-1");
        let github = auth.get_token(github, None).await.expect("github").token;
        let linear = auth.get_token(linear, None).await.expect("linear").token;
        (github, linear)
    })
    .await;

    assert_eq!(
        tokens,
        ("github-token".to_string(), "linear-token".to_string())
    );
}

#[tokio::test]
async fn resolves_user_tokens_for_the_explicitly_bound_responder_instead_of_ambient_auth() {
    let resolved: Arc<Mutex<Option<ConnectionPrincipal>>> = Arc::default();
    let provider = plain(CredentialOwner::User, None, {
        let resolved = resolved.clone();
        Arc::new(move |request| {
            *resolved.lock().unwrap() = Some(request.principal);
            Box::pin(async { Ok(token_result("bound-responder-token")) })
        })
    });
    let mut container = runtime_scope("session_approval");
    let mut ambient = user_auth("ambient-U2");
    ambient.issuer = None;
    container.set(&AUTH_KEY, Some(ambient));
    let responder = SessionAuthContext {
        attributes: [(
            "role".to_string(),
            AuthAttributeValue::Many(vec!["approver".into()]),
        )]
        .into(),
        authenticator: "test-idp".into(),
        issuer: Some("test-idp".into()),
        principal_id: "bound-U1".into(),
        principal_type: "user".into(),
        subject: Some("bound-subject-U1".into()),
    };

    let token = scoped(share(container), async move {
        build_approval_response_auth(&responder, "candidate-1")
            .get_token(provider, None)
            .await
    })
    .await
    .expect("token");

    assert_eq!(token.token, "bound-responder-token");
    let Some(ConnectionPrincipal::User {
        id,
        issuer,
        attributes,
    }) = resolved.lock().unwrap().clone()
    else {
        panic!("a user principal");
    };
    assert_eq!(id, "bound-U1");
    assert_eq!(issuer.as_deref(), Some("test-idp"));
    assert_eq!(
        attributes.and_then(|attributes| attributes.get("role").cloned()),
        Some(AuthAttributeValue::Many(vec!["approver".into()]))
    );
}

// --- tool-hosted authorization ------------------------------------------------------------------

#[tokio::test]
async fn resolves_and_caches_the_bearer_through_ctx_get_token_provider() {
    let calls = Arc::new(AtomicUsize::new(0));
    let auth = plain(
        CredentialOwner::App,
        None,
        counting_token("tok", calls.clone()),
    );

    let result = execute_tool(runtime_scope("session"), "list_groups", reads_twice(auth)).await;

    // Both reads return the same cached token; get_token ran once.
    assert_eq!(
        value(result),
        json!({ "first": "tok-1", "second": "tok-1" })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn exposes_the_tool_call_metadata_on_the_authored_context() {
    let result = execute_tool(
        runtime_scope("session"),
        "observe_call_metadata",
        Arc::new(|ctx| {
            Box::pin(async move {
                Ok(ToolOutcome::Value(
                    json!({ "callId": ctx.call_id(), "toolName": ctx.tool_name() }),
                ))
            })
        }),
    )
    .await;

    // The test harness dispatches every executeTool call as "call_test".
    assert_eq!(
        value(result),
        json!({ "callId": "call_test", "toolName": "observe_call_metadata" })
    );
}

#[tokio::test]
async fn resolves_and_caches_an_inline_provider_on_a_plain_tool() {
    let calls = Arc::new(AtomicUsize::new(0));
    let inline_auth = plain(
        CredentialOwner::App,
        None,
        counting_token("inline", calls.clone()),
    );

    let result = execute_tool(
        runtime_scope("session"),
        "sync_ticket",
        reads_twice(inline_auth),
    )
    .await;

    assert_eq!(
        value(result),
        json!({ "first": "inline-1", "second": "inline-1" })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn keeps_explicit_auth_keys_separate_for_anonymous_inline_providers() {
    let github = plain(CredentialOwner::App, None, fixed_token("github-token"));
    let linear = plain(CredentialOwner::App, None, fixed_token("linear-token"));

    let result = execute_tool(
        runtime_scope("session"),
        "sync_ticket",
        Arc::new(move |ctx| {
            let (github, linear) = (github.clone(), linear.clone());
            Box::pin(async move {
                let github = ctx
                    .get_token(github, auth_key("github"))
                    .await
                    .map_err(ToolError::Authorization)?;
                let linear = ctx
                    .get_token(linear, auth_key("linear"))
                    .await
                    .map_err(ToolError::Authorization)?;
                Ok(ToolOutcome::Value(
                    json!({ "github": github.token, "linear": linear.token }),
                ))
            })
        }),
    )
    .await;

    assert_eq!(
        value(result),
        json!({ "github": "github-token", "linear": "linear-token" })
    );
}

#[tokio::test]
async fn rejects_multiple_anonymous_inline_providers_without_explicit_auth_keys() {
    let github = plain(CredentialOwner::App, None, fixed_token("github-token"));
    let linear = plain(CredentialOwner::App, None, fixed_token("linear-token"));

    let result = execute_tool(
        runtime_scope("session"),
        "sync_ticket",
        Arc::new(move |ctx| {
            let (github, linear) = (github.clone(), linear.clone());
            Box::pin(async move {
                ctx.get_token(github, None)
                    .await
                    .map_err(ToolError::Authorization)?;
                ctx.get_token(linear, None)
                    .await
                    .map_err(ToolError::Authorization)?;
                Ok(ToolOutcome::Value(Value::Null))
            })
        }),
    )
    .await;

    let error = result.err().expect("rejected").to_string();
    assert!(error.contains("explicit auth keys"), "{error}");
}

#[tokio::test]
async fn parks_the_turn_with_a_challenge_for_an_inline_provider() {
    let inline_auth = Interactive {
        connector: Some("oauth/linear"),
        ..Interactive::new(requires_auth())
    }
    .build();
    let options = Some(ToolAuthOptions {
        display_name: Some("Linear".into()),
        ..Default::default()
    });

    let result = execute_tool(
        user_scope(Some("https://app.example")),
        "sync_ticket",
        returns_token(inline_auth, options),
    )
    .await;

    let signal = signal(result);
    assert_eq!(signal.challenges.len(), 1);
    assert_eq!(signal.challenges[0].name, "sync_ticket__oauth_linear");
    assert_eq!(
        signal.challenges[0].challenge.display_name.as_deref(),
        Some("Linear")
    );
    assert_eq!(
        signal.challenges[0].challenge.url.as_deref(),
        Some("https://idp.example/auth")
    );
}

#[tokio::test]
async fn uses_a_localhost_callback_url_for_a_vercel_connect_inline_provider() {
    let received: Arc<Mutex<Option<String>>> = Arc::default();
    let start: StartAuthorizationFn = {
        let received = received.clone();
        Arc::new(move |_request, callback_url| {
            *received.lock().unwrap() = Some(callback_url);
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: idp_challenge(None),
                    resume: None,
                })
            })
        })
    };
    let inline_auth = define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: None,
        connector: Some("mcp.notion.com/notion".into()),
        get_token: requires_auth(),
        evict: None,
        start_authorization: start,
        complete_authorization: complete_with("after-signin", Arc::default()),
    });

    let result = execute_tool(
        user_scope(Some("http://[::1]:2000")),
        "search_notion",
        returns_token(inline_auth, None),
    )
    .await;

    let signal = signal(result);
    let attempt_id = signal.challenges[0].attempt_id.clone().expect("attempt id");
    let received = received.lock().unwrap().clone();
    assert_eq!(
        received.as_deref(),
        Some(
            format!(
                "http://localhost:2000/eve/v1/connections/search_notion__mcp.notion.com_notion/callback/{attempt_id}/eve%3Ainbox%3Av1%3Aeve%3Asession%3Asession_auth%3Ainbox"
            )
            .as_str()
        )
    );
    assert_eq!(Some(signal.challenges[0].hook_url.clone()), received);
}

#[tokio::test]
async fn parks_the_turn_with_a_challenge_when_get_token_throws_required() {
    let auth = Interactive::new(requires_auth()).build();

    let result = execute_tool(
        user_scope(Some("https://app.example")),
        "list_groups",
        returns_token(auth, None),
    )
    .await;

    let signal = signal(result);
    assert_eq!(signal.challenges.len(), 1);
    assert_eq!(signal.challenges[0].name, "list_groups__inline_auth");
    assert_eq!(
        signal.challenges[0].challenge.url.as_deref(),
        Some("https://idp.example/auth")
    );
}

#[tokio::test]
async fn stamps_the_provider_display_name_onto_the_challenge_winning_over_the_strategys() {
    let auth = Interactive {
        display_name: Some("Salesforce"),
        challenge: idp_challenge(Some("Strategy Default")),
        ..Interactive::new(requires_auth())
    }
    .build();

    let result = execute_tool(
        user_scope(Some("https://app.example")),
        "sfdc_lookup",
        returns_token(auth, None),
    )
    .await;

    let signal = signal(result);
    // Identity stays the path-derived scope; only the presentation name changes.
    assert_eq!(signal.challenges[0].name, "sfdc_lookup__inline_auth");
    assert_eq!(
        signal.challenges[0].challenge.display_name.as_deref(),
        Some("Salesforce")
    );
    assert_eq!(
        signal.challenges[0].challenge.url.as_deref(),
        Some("https://idp.example/auth")
    );
}

#[tokio::test]
async fn keeps_the_strategy_stamped_display_name_when_the_definition_has_none() {
    let auth = Interactive {
        challenge: idp_challenge(Some("Salesforce")),
        ..Interactive::new(requires_auth())
    }
    .build();

    let result = execute_tool(
        user_scope(Some("https://app.example")),
        "sfdc_lookup",
        returns_token(auth, None),
    )
    .await;

    assert_eq!(
        signal(result).challenges[0]
            .challenge
            .display_name
            .as_deref(),
        Some("Salesforce")
    );
}

#[tokio::test]
async fn parks_the_turn_when_the_tool_calls_ctx_require_auth_provider() {
    let auth = Interactive::new(fixed_token("unused")).build();

    let result = execute_tool(
        user_scope(Some("https://app.example")),
        "gated_tool",
        Arc::new(move |ctx| {
            let auth = auth.clone();
            Box::pin(async move { Err(ctx.require_auth(auth, None)) })
        }),
    )
    .await;

    signal(result);
}

#[tokio::test]
async fn completes_the_callback_on_resume_and_serves_the_minted_token() {
    let complete_calls = Arc::new(AtomicUsize::new(0));
    // Without a cached token this strategy would require auth; the resume path must satisfy
    // get_token from the freshly minted token cached by complete_authorization.
    let auth = Interactive {
        complete: complete_with("minted", complete_calls.clone()),
        ..Interactive::new(requires_auth())
    }
    .build();
    let mut container = user_scope(Some("https://app.example"));
    container.set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        pending_callback("list_groups__inline_auth", "attempt-list-groups"),
    );

    let result = execute_tool(container, "list_groups", returns_token(auth, None)).await;

    assert_eq!(complete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(value(result), json!({ "token": "minted" }));
}

#[tokio::test]
async fn completes_an_inline_provider_callback_on_resume_and_serves_the_minted_token() {
    let complete_calls = Arc::new(AtomicUsize::new(0));
    let inline_auth = Interactive {
        connector: Some("oauth/linear"),
        complete: complete_with("inline-minted", complete_calls.clone()),
        ..Interactive::new(requires_auth())
    }
    .build();
    let mut container = user_scope(Some("https://app.example"));
    container.set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        pending_callback("sync_ticket__oauth_linear", "attempt-sync-ticket"),
    );

    let result = execute_tool(container, "sync_ticket", returns_token(inline_auth, None)).await;

    assert_eq!(complete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(value(result), json!({ "token": "inline-minted" }));
}

#[tokio::test]
async fn maps_inline_ctx_require_auth_auth_to_eviction_and_a_fresh_challenge() {
    let evicted: Arc<Mutex<Vec<ConnectionPrincipal>>> = Arc::default();
    let inline_auth = Interactive {
        connector: Some("oauth/github"),
        evict: Some(recording_evict(evicted.clone())),
        complete: complete_with("fresh", Arc::default()),
        ..Interactive::new(fixed_token("stale"))
    }
    .build();

    let result = execute_tool(
        user_scope(Some("https://app.example")),
        "sync_ticket",
        rejects_token(inline_auth),
    )
    .await;

    let evicted = evicted.lock().unwrap().clone();
    assert_eq!(evicted.len(), 1);
    assert!(matches!(evicted[0], ConnectionPrincipal::User { .. }));
    let signal = signal(result);
    assert_eq!(signal.challenges[0].name, "sync_ticket__oauth_github");
    assert_eq!(
        signal.challenges[0].challenge.url.as_deref(),
        Some("https://idp.example/auth")
    );
}

#[tokio::test]
async fn fails_terminally_when_the_token_is_rejected_immediately_after_sign_in() {
    let auth = Interactive {
        complete: complete_with("rejected", Arc::default()),
        ..Interactive::new(fixed_token("rejected"))
    }
    .build();
    let mut container = user_scope(Some("https://app.example"));
    container.set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        pending_callback("list_groups__inline_auth", "attempt-list-groups"),
    );

    // The token resolves, but the downstream service rejects it: the tool re-signals Required
    // the same turn it signed in.
    let result = execute_tool(container, "list_groups", rejects_token(auth)).await;

    assert_terminal_failure(&auth_error(result), "token_rejected_after_authorization");
}

#[tokio::test]
async fn fails_terminally_when_an_inline_provider_token_is_rejected_immediately_after_sign_in() {
    let inline_auth = Interactive {
        connector: Some("oauth/github"),
        complete: complete_with("rejected", Arc::default()),
        ..Interactive::new(fixed_token("rejected"))
    }
    .build();
    let mut container = user_scope(Some("https://app.example"));
    container.set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        pending_callback("sync_ticket__oauth_github", "attempt-sync-ticket"),
    );

    let result = execute_tool(container, "sync_ticket", rejects_token(inline_auth)).await;

    assert_terminal_failure(&auth_error(result), "token_rejected_after_authorization");
}

#[tokio::test]
async fn evict_scoped_token_drops_the_cached_bearer_so_the_next_resolve_re_fetches() {
    let calls = Arc::new(AtomicUsize::new(0));
    let auth = plain(
        CredentialOwner::User,
        None,
        counting_token("tok", calls.clone()),
    );
    let scoped_auth = ScopedAuthorization::new("list_groups", auth);

    let tokens = scoped(share(user_scope(None)), async move {
        // The first resolve caches tok-1; eviction drops it so the next resolve re-fetches
        // (tok-2); the resolve after that is served from cache.
        let first = resolve_scoped_token(&scoped_auth).await.expect("first");
        evict_scoped_token(&scoped_auth).await;
        let second = resolve_scoped_token(&scoped_auth).await.expect("second");
        let third = resolve_scoped_token(&scoped_auth).await.expect("third");
        (first.token, second.token, third.token)
    })
    .await;

    assert_eq!(
        tokens,
        (
            "tok-1".to_string(),
            "tok-2".to_string(),
            "tok-2".to_string()
        )
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn evict_scoped_token_cascades_to_the_strategys_own_evict_with_the_resolved_principal() {
    let evicted: Arc<Mutex<Vec<ConnectionPrincipal>>> = Arc::default();
    // A Connect-backed strategy would purge its in-process token cache for this principal;
    // this one records the call.
    let auth: Arc<dyn Authorization> = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: None,
        connector: None,
        get_token: fixed_token("tok"),
        evict: Some(recording_evict(evicted.clone())),
    });
    let scoped_auth = ScopedAuthorization::new("list_groups", auth);

    scoped(share(user_scope(None)), async move {
        resolve_scoped_token(&scoped_auth).await.expect("token");
        evict_scoped_token(&scoped_auth).await;
    })
    .await;

    let evicted = evicted.lock().unwrap().clone();
    assert_eq!(evicted.len(), 1);
    assert!(matches!(evicted[0], ConnectionPrincipal::User { .. }));
}

#[tokio::test]
async fn fails_classified_not_raw_required_for_interactive_auth_when_no_callback_url_can_be_minted()
{
    let auth = Interactive::new(requires_auth()).build();

    // No callback base URL: no hook URL, so no park signal. The interactive path must not leak
    // the raw Required into the model; it surfaces a classified, terminal failure.
    let result = execute_tool(user_scope(None), "list_groups", returns_token(auth, None)).await;

    assert_terminal_failure(&auth_error(result), "authorization_callback_unavailable");
}

#[tokio::test]
async fn rethrows_raw_required_for_a_non_interactive_strategy() {
    let auth = plain(CredentialOwner::User, None, requires_auth());

    // Non-interactive strategies have no consent flow to park on, so the model sees the
    // original failure.
    let result = execute_tool(
        user_scope(Some("https://app.example")),
        "list_keys",
        returns_token(auth, None),
    )
    .await;

    let error = auth_error(result);
    assert!(
        matches!(error, ConnectionAuthError::Required(_)),
        "{error:?}"
    );
    assert_eq!(error.to_string(), "auth required");
}
