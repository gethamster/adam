//! Transliterated from `runtime/connections/scoped-authorization.test.ts`, plus the
//! `define_interactive_authorization` cases from
//! `runtime/connections/define-interactive-authorization.test.ts`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY};
use adam_context::{ContextContainer, share, with_context};
use adam_definitions::connection::{
    AuthorizationCallback, CompleteAuthorizationFn, ConnectionAuthorizationContext,
    CredentialOwner, EvictFn, GetTokenFn, InteractiveAuthorizationDefinition, StartAuthorizationFn,
    StartedAuthorization, StaticAuthorization, define_interactive_authorization,
};
use adam_harness::authorization::{
    AUTHORIZATION_HOOK_KEY, CALLBACK_BASE_URL_KEY, NamedAuthorizationResult,
    PENDING_AUTHORIZATION_RESULT_KEY,
};
use adam_protocol::SessionAuthContext;

use super::*;

fn token(value: &'static str) -> GetTokenFn {
    Arc::new(move |_request| {
        Box::pin(async move {
            Ok(TokenResult {
                token: value.into(),
                expires_at: None,
                provider_subject: None,
            })
        })
    })
}

fn start_fn() -> StartAuthorizationFn {
    Arc::new(|_request, _callback_url| {
        Box::pin(async {
            Ok(StartedAuthorization {
                challenge: ConnectionAuthorizationChallenge {
                    url: Some("https://idp.example/auth".into()),
                    ..Default::default()
                },
                resume: None,
            })
        })
    })
}

fn complete_fn() -> CompleteAuthorizationFn {
    Arc::new(|_request| {
        Box::pin(async {
            Ok(TokenResult {
                token: "fresh".into(),
                expires_at: None,
                provider_subject: None,
            })
        })
    })
}

/// The eve fixture: a user-scoped interactive strategy, optionally with a display name and a
/// connector marker.
fn interactive_auth(display_name: Option<&str>, connector: Option<&str>) -> Arc<dyn Authorization> {
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: display_name.map(str::to_string),
        connector: connector.map(str::to_string),
        get_token: token("tok"),
        evict: None,
        start_authorization: start_fn(),
        complete_authorization: complete_fn(),
    })
}

fn non_interactive_auth(owner: CredentialOwner) -> Arc<dyn Authorization> {
    Arc::new(StaticAuthorization {
        credential_owner: owner,
        display_name: None,
        connector: None,
        get_token: token("tok"),
        evict: None,
    })
}

fn user_auth() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "jwt-hmac".into(),
        issuer: Some("idp".into()),
        principal_id: "u1".into(),
        principal_type: "user".into(),
        subject: None,
    }
}

fn turn_context() -> ContextContainer {
    let mut container = ContextContainer::new();
    container.set(&AUTH_KEY, Some(user_auth()));
    container.set(&SESSION_ID_KEY, "session-1".to_string());
    container.set(
        &CALLBACK_BASE_URL_KEY,
        "https://agent.example.com".to_string(),
    );
    container
}

fn scoped(authorization: Arc<dyn Authorization>) -> ScopedAuthorization {
    ScopedAuthorization {
        bound_responder: None,
        principal_binding: Default::default(),
        instance_id: Some("connection:linear".into()),
        scope: "linear".into(),
        authorization,
        connection: ConnectionAuthorizationContext {
            url: "https://mcp.linear.app/mcp".into(),
        },
    }
}

// --- define_interactive_authorization ---
//
// Port of `runtime/connections/define-interactive-authorization.test.ts`. "sets principalType to
// user" is `sets_the_credential_owner_to_user` below: adam's `credential_owner()` is the typed
// equivalent of eve's `principalType`, always `CredentialOwner::User` for an interactive
// strategy. Not ported: "infers resume type from startAuthorization to completeAuthorization" —
// a TypeScript generic-inference-only case with no runtime behavior; Rust's own type system
// already enforces `startAuthorization`/`completeAuthorization` resume-type consistency at
// compile time through `InteractiveAuthorizationDefinition`'s field types.

#[test]
fn sets_the_credential_owner_to_user() {
    let auth = interactive_auth(None, None);
    assert_eq!(auth.credential_owner(), CredentialOwner::User);
    assert!(auth.interactive().is_some());
}

#[test]
fn preserves_all_callback_references() {
    let get_token = token("tok");
    let start_authorization = start_fn();
    let complete_authorization = complete_fn();
    let definition = InteractiveAuthorizationDefinition {
        display_name: None,
        connector: None,
        get_token: get_token.clone(),
        evict: None,
        start_authorization: start_authorization.clone(),
        complete_authorization: complete_authorization.clone(),
    };
    assert!(Arc::ptr_eq(&definition.get_token, &get_token));
    assert!(Arc::ptr_eq(
        &definition.start_authorization,
        &start_authorization
    ));
    assert!(Arc::ptr_eq(
        &definition.complete_authorization,
        &complete_authorization
    ));
}

#[tokio::test]
async fn preserves_every_callback() {
    let auth = interactive_auth(None, None);
    let request = TokenRequest {
        principal: ConnectionPrincipal::App,
        connection: ConnectionAuthorizationContext::default(),
    };
    assert_eq!(
        auth.get_token(request.clone())
            .await
            .expect("a token")
            .token,
        "tok"
    );
    let interactive = auth.interactive().expect("interactive");
    assert_eq!(
        interactive
            .start_authorization(request.clone(), "https://agent.example/cb".into())
            .await
            .expect("started")
            .challenge
            .url
            .as_deref(),
        Some("https://idp.example/auth")
    );
    assert_eq!(
        interactive
            .complete_authorization(CompleteAuthorizationRequest {
                principal: ConnectionPrincipal::App,
                connection: ConnectionAuthorizationContext::default(),
                callback_url: "https://agent.example/cb".into(),
                resume: None,
                callback: AuthorizationCallback::default(),
            })
            .await
            .expect("completed")
            .token,
        "fresh"
    );
}

// --- stamp_challenge_display_name ---

#[test]
fn prefers_the_definition_level_display_name_over_the_strategys() {
    let challenge = ConnectionAuthorizationChallenge {
        display_name: Some("Strategy Default".into()),
        url: Some("https://idp.example/auth".into()),
        ..Default::default()
    };
    let stamped = stamp_challenge_display_name(
        challenge,
        interactive_auth(Some("Salesforce"), None).as_ref(),
    );
    assert_eq!(stamped.display_name.as_deref(), Some("Salesforce"));
    assert_eq!(stamped.url.as_deref(), Some("https://idp.example/auth"));
}

#[test]
fn keeps_the_strategy_stamped_display_name_when_the_definition_has_none() {
    let challenge = ConnectionAuthorizationChallenge {
        display_name: Some("Salesforce".into()),
        url: Some("https://idp.example/auth".into()),
        ..Default::default()
    };
    assert_eq!(
        stamp_challenge_display_name(challenge.clone(), interactive_auth(None, None).as_ref()),
        challenge
    );
}

#[test]
fn returns_the_same_challenge_when_nothing_resolves() {
    let challenge = ConnectionAuthorizationChallenge {
        url: Some("https://idp.example/auth".into()),
        ..Default::default()
    };
    assert_eq!(
        stamp_challenge_display_name(challenge.clone(), interactive_auth(None, None).as_ref()),
        challenge
    );
}

// --- resolve_authorization_callback_url ---

#[test]
fn uses_localhost_for_a_connector_callback_on_a_loopback_literal() {
    for (callback_url, expected) in [
        (
            "http://127.0.0.1:2000/eve/v1/connections/notion/callback/wrun_123%3Aauth",
            "http://localhost:2000/eve/v1/connections/notion/callback/wrun_123%3Aauth",
        ),
        (
            "http://[::1]:2000/eve/v1/connections/notion/callback/wrun_123%3Aauth",
            "http://localhost:2000/eve/v1/connections/notion/callback/wrun_123%3Aauth",
        ),
    ] {
        assert_eq!(
            resolve_authorization_callback_url(
                interactive_auth(None, Some("mcp.notion.com/notion")).as_ref(),
                callback_url
            ),
            expected,
            "{callback_url}"
        );
    }
}

#[test]
fn preserves_a_custom_authorization_callback_url() {
    let callback_url = "http://127.0.0.1:2000/callback";
    assert_eq!(
        resolve_authorization_callback_url(interactive_auth(None, None).as_ref(), callback_url),
        callback_url
    );
}

#[test]
fn preserves_an_https_connector_callback_url() {
    let callback_url = "https://agent.example.com/callback";
    assert_eq!(
        resolve_authorization_callback_url(
            interactive_auth(None, Some("mcp.notion.com/notion")).as_ref(),
            callback_url
        ),
        callback_url
    );
}

// --- resolve_scoped_token ---

#[tokio::test]
async fn caches_a_resolved_token_per_scope_and_principal() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    CALLS.store(0, Ordering::SeqCst);
    let authorization: Arc<dyn Authorization> = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: Arc::new(|_request| {
            CALLS.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(TokenResult {
                    token: "tok".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    });
    let input = scoped(authorization);
    let ctx = share(turn_context());

    let first = adam_context::scoped(ctx.clone(), resolve_scoped_token(&input))
        .await
        .expect("a token");
    let second = adam_context::scoped(ctx.clone(), resolve_scoped_token(&input))
        .await
        .expect("a token");

    assert_eq!(first.token, second.token);
    assert_eq!(CALLS.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resolves_a_token_outside_a_runtime_scope() {
    let token = resolve_scoped_token(&scoped(non_interactive_auth(CredentialOwner::App)))
        .await
        .expect("a token");
    assert_eq!(token.token, "tok");
}

#[tokio::test]
async fn a_user_scoped_strategy_fails_fast_without_a_principal() {
    let error = resolve_scoped_token(&scoped(non_interactive_auth(CredentialOwner::User)))
        .await
        .expect_err("rejected");
    assert!(error.to_string().contains("user-scoped"), "{error}");
}

// --- evict_scoped_token ---

#[tokio::test]
async fn eviction_drops_the_step_cache_and_cascades_to_the_strategy() {
    static EVICTIONS: AtomicUsize = AtomicUsize::new(0);
    EVICTIONS.store(0, Ordering::SeqCst);
    let evict: EvictFn = Arc::new(|_request| {
        EVICTIONS.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {})
    });
    let authorization: Arc<dyn Authorization> = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: token("tok"),
        evict: Some(evict),
    });
    let input = scoped(authorization);
    let ctx = share(turn_context());

    adam_context::scoped(ctx.clone(), resolve_scoped_token(&input))
        .await
        .expect("a token");
    assert!(
        crate::authorization_tokens::read_cached_token(&ctx.lock(), "connection:linear", "app", 0)
            .is_some()
    );

    adam_context::scoped(ctx.clone(), evict_scoped_token(&input)).await;
    assert!(
        crate::authorization_tokens::read_cached_token(&ctx.lock(), "connection:linear", "app", 0)
            .is_none()
    );
    assert_eq!(EVICTIONS.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn eviction_is_a_no_op_outside_a_runtime_scope() {
    evict_scoped_token(&scoped(non_interactive_auth(CredentialOwner::App))).await;
}

// --- start_scoped_authorization ---

#[tokio::test]
async fn returns_no_signal_for_a_non_interactive_strategy() {
    let ctx = share(turn_context());
    let signal = adam_context::scoped(
        ctx,
        start_scoped_authorization(&scoped(non_interactive_auth(CredentialOwner::App))),
    )
    .await
    .expect("resolved");
    assert!(signal.is_none());
}

#[tokio::test]
async fn returns_no_signal_when_no_callback_url_can_be_minted() {
    // No callback base URL in context: `create_authorization_attempt` cannot mint a hook URL.
    let ctx = share(ContextContainer::new());
    let signal = adam_context::scoped(
        ctx,
        start_scoped_authorization(&scoped(interactive_auth(None, None))),
    )
    .await
    .expect("resolved");
    assert!(signal.is_none());
}

#[tokio::test]
async fn builds_a_challenge_pinned_to_the_resolved_instance() {
    let ctx = share(turn_context());
    let signal = adam_context::scoped(
        ctx,
        start_scoped_authorization(&scoped(interactive_auth(Some("Linear"), None))),
    )
    .await
    .expect("resolved")
    .expect("a signal");

    assert_eq!(signal.challenges.len(), 1);
    let challenge = &signal.challenges[0];
    assert_eq!(challenge.name, "linear");
    assert_eq!(challenge.instance_id.as_deref(), Some("connection:linear"));
    assert!(challenge.attempt_id.is_some());
    assert_eq!(
        challenge.challenge.url.as_deref(),
        Some("https://idp.example/auth")
    );
    assert_eq!(challenge.challenge.display_name.as_deref(), Some("Linear"));
    assert!(
        challenge
            .hook_url
            .starts_with("https://agent.example.com/eve/v1/connections/linear/callback/"),
        "{}",
        challenge.hook_url
    );
    assert!(matches!(
        challenge.principal,
        Some(ConnectionPrincipal::User { .. })
    ));
    let identity = challenge
        .principal_identity
        .as_ref()
        .expect("verified recipient");
    assert_eq!(identity.principal_id, "u1");
    assert_eq!(identity.authenticator, "jwt-hmac");
    assert_eq!(identity.principal_type, "user");
    assert_eq!(identity.issuer.as_deref(), Some("idp"));
    let serialized = serde_json::to_value(identity).unwrap();
    assert!(serialized.get("attributes").is_none());
}

#[tokio::test]
async fn uses_a_runtime_owned_hook_token_when_one_is_bound() {
    let mut container = turn_context();
    container.set(&AUTHORIZATION_HOOK_KEY, "hook-token".to_string());
    let ctx = share(container);
    let signal = adam_context::scoped(
        ctx,
        start_scoped_authorization(&scoped(interactive_auth(None, None))),
    )
    .await
    .expect("resolved")
    .expect("a signal");
    assert!(
        signal.challenges[0].hook_url.ends_with("/hook-token"),
        "{}",
        signal.challenges[0].hook_url
    );
}

// --- complete_scoped_authorization ---

fn named_result(name: &str, instance_id: Option<&str>) -> NamedAuthorizationResult {
    NamedAuthorizationResult {
        name: name.into(),
        result: adam_harness::authorization::AuthorizationResult {
            attempt_id: Some("attempt-1".into()),
            instance_id: instance_id.map(str::to_string),
            resume: None,
            callback: AuthorizationCallback {
                params: std::collections::BTreeMap::from([("code".to_string(), "abc".to_string())]),
                method: "GET".into(),
                body: None,
            },
            hook_url: "https://agent.example.com/hook".into(),
            // The same principal the turn context resolves, so the completed token lands under
            // the cache key `resolve_scoped_token` reads back.
            principal: Some(ConnectionPrincipal::User {
                id: "u1".into(),
                issuer: Some("idp".into()),
                attributes: None,
            }),
        },
    }
}

#[tokio::test]
async fn completes_a_callback_that_arrived_this_turn() {
    let mut container = turn_context();
    container.set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        vec![named_result("linear", Some("connection:linear"))],
    );
    let ctx = share(container);
    let input = scoped(interactive_auth(None, None));

    let completed = adam_context::scoped(ctx.clone(), complete_scoped_authorization(&input))
        .await
        .expect("completed");
    assert!(completed);
    assert_eq!(
        crate::authorization_tokens::read_cached_token(
            &ctx.lock(),
            "connection:linear",
            &ConnectionPrincipal::User {
                id: "u1".into(),
                issuer: Some("idp".into()),
                attributes: None,
            }
            .key(),
            0
        )
        .map(|token| token.token),
        Some("fresh".to_string())
    );
}

#[tokio::test]
async fn completing_is_a_no_op_without_a_callback_or_an_interactive_strategy() {
    let ctx = share(turn_context());
    assert!(
        !adam_context::scoped(
            ctx.clone(),
            complete_scoped_authorization(&scoped(interactive_auth(None, None)))
        )
        .await
        .expect("completed")
    );
    assert!(
        !adam_context::scoped(
            ctx,
            complete_scoped_authorization(&scoped(non_interactive_auth(CredentialOwner::App)))
        )
        .await
        .expect("completed")
    );
}

// --- the execution boundary and the just-authorized loop guard ---

#[tokio::test]
async fn require_auth_reports_the_scope() {
    let execution = AuthorizationExecution::default();
    let error = execution.require_auth(scoped(interactive_auth(None, None)));
    assert!(matches!(error, ConnectionAuthError::Required(_)));
    assert!(error.to_string().contains("linear"), "{error}");
}

#[tokio::test]
async fn handle_error_mints_the_challenge_for_a_required_error() {
    let ctx = share(turn_context());
    let execution = AuthorizationExecution::default();
    let input = scoped(interactive_auth(None, None));
    let error = execution.require_auth(input.clone());

    let signal = adam_context::scoped(ctx, async { execution.handle_error(error, None).await })
        .await
        .expect("a signal");
    assert_eq!(signal.challenges[0].name, "linear");
}

#[tokio::test]
async fn a_scope_authorized_this_turn_fails_terminally_on_the_next_challenge() {
    let mut container = turn_context();
    container.set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        vec![named_result("linear", Some("connection:linear"))],
    );
    let ctx = share(container);
    let execution = AuthorizationExecution::default();
    let input = scoped(interactive_auth(None, None));

    let error = adam_context::scoped(ctx, async {
        execution.complete(&input).await.expect("completed");
        let error = execution.require_auth(input.clone());
        execution
            .handle_error(error, None)
            .await
            .expect_err("terminal")
    })
    .await;

    let ConnectionAuthError::Failed(failed) = &error else {
        panic!("a failed error, got {error:?}");
    };
    assert_eq!(
        failed.reason.as_deref(),
        Some("token_rejected_after_authorization")
    );
    assert!(!failed.retryable);
}

#[tokio::test]
async fn handle_error_rethrows_an_error_it_did_not_record() {
    let execution = AuthorizationExecution::default();
    let error = execution
        .handle_error(
            crate::errors::connection_authorization_required("other", Default::default()),
            None,
        )
        .await
        .expect_err("rethrown");
    assert!(matches!(error, ConnectionAuthError::Required(_)));
    assert!(error.to_string().contains("other"), "{error}");
}

#[tokio::test]
async fn a_non_interactive_strategy_rethrows_the_original_required_error() {
    let ctx = share(turn_context());
    let execution = AuthorizationExecution::default();
    let input = scoped(non_interactive_auth(CredentialOwner::App));
    let error = execution.require_auth(input);

    let rethrown = adam_context::scoped(ctx, async { execution.handle_error(error, None).await })
        .await
        .expect_err("rethrown");
    assert!(matches!(rethrown, ConnectionAuthError::Required(_)));
}

#[tokio::test]
async fn run_converts_a_recorded_required_error_into_a_park_signal() {
    let ctx = share(turn_context());
    let execution = Arc::new(AuthorizationExecution::default());
    let input = scoped(interactive_auth(None, None));

    let outcome = adam_context::scoped(ctx, {
        let execution = Arc::clone(&execution);
        async move {
            let error = execution.require_auth(input);
            execution
                .run(Box::pin(
                    async move { Err(ToolError::Authorization(error)) },
                ))
                .await
        }
    })
    .await
    .expect("an outcome");

    let ToolOutcome::Authorization(signal) = outcome else {
        panic!("an authorization signal");
    };
    assert_eq!(signal.challenges[0].name, "linear");
}

#[tokio::test]
async fn run_passes_a_successful_outcome_through() {
    let execution = AuthorizationExecution::default();
    let outcome = execution
        .run(Box::pin(async {
            Ok(ToolOutcome::Value(serde_json::json!({ "ok": true })))
        }))
        .await
        .expect("an outcome");
    assert!(matches!(outcome, ToolOutcome::Value(_)));
}

#[tokio::test]
async fn run_passes_an_unrelated_error_through() {
    let execution = AuthorizationExecution::default();
    let Err(error) = execution
        .run(Box::pin(async { Err(ToolError::message("boom")) }))
        .await
    else {
        panic!("rethrown");
    };
    assert!(error.to_string().contains("boom"), "{error}");
}

#[tokio::test]
async fn get_token_completes_a_pending_callback_before_resolving() {
    let mut container = turn_context();
    container.set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        vec![named_result("linear", Some("connection:linear"))],
    );
    let ctx = share(container);
    let execution = AuthorizationExecution::default();
    let input = scoped(interactive_auth(None, None));

    let token = adam_context::scoped(ctx, async { execution.get_token(input).await })
        .await
        .expect("a token");
    assert_eq!(
        token.token, "fresh",
        "the freshly completed token wins over the strategy's cached one"
    );
}

#[test]
fn the_cache_scope_prefers_the_resolved_instance() {
    let mut input = scoped(interactive_auth(None, None));
    assert_eq!(input.cache_scope(), "connection:linear");
    input.instance_id = None;
    assert_eq!(input.cache_scope(), "linear");
}

#[test]
fn a_scoped_required_error_is_recognizable() {
    let error: BoxError = Box::new(ScopedAuthorizationRequiredError {
        scoped: scoped(interactive_auth(None, None)),
        just_authorized: false,
        cause: None,
    });
    assert!(is_scoped_authorization_required_error(&error));
    assert_eq!(error.to_string(), "Authorization required.");
    let other: BoxError = "boom".into();
    assert!(!is_scoped_authorization_required_error(&other));
}

#[test]
fn with_context_is_available_for_synchronous_probes() {
    let ctx = share(turn_context());
    assert!(with_context(&ctx, || adam_context::current_context().is_some()));
}

#[tokio::test]
async fn a_late_401_cannot_invalidate_a_newer_cached_token() {
    let evictions = Arc::new(AtomicUsize::new(0));
    let count = evictions.clone();
    let authorization = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: token("fresh"),
        evict: Some(Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        })),
    });
    let scoped = ScopedAuthorization::new("test", authorization);
    let ctx = share(ContextContainer::new());
    adam_context::scoped(ctx, async {
        assert_eq!(resolve_scoped_token(&scoped).await.unwrap().token, "fresh");
        invalidate_rejected_scoped_token(&scoped, "old").await;
        assert_eq!(resolve_scoped_token(&scoped).await.unwrap().token, "fresh");
    })
    .await;
    assert_eq!(evictions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn standalone_required_evicts_without_starting_flow_and_does_not_change_normal_signin() {
    let starts = Arc::new(AtomicUsize::new(0));
    let evictions = Arc::new(AtomicUsize::new(0));
    let completions = Arc::new(AtomicUsize::new(0));
    let provider = define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("Standalone boundary".into()),
        connector: None,
        get_token: token("unused-existing-token"),
        evict: Some({
            let evictions = evictions.clone();
            Arc::new(move |_| {
                evictions.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            })
        }),
        start_authorization: {
            let starts = starts.clone();
            Arc::new(move |_, _| {
                starts.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    Ok(StartedAuthorization {
                        challenge: Default::default(),
                        resume: None,
                    })
                })
            })
        },
        complete_authorization: {
            let completions = completions.clone();
            Arc::new(move |_| {
                completions.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { panic!("standalone cannot complete interactive consent") })
            })
        },
    });
    let mut container = turn_context();
    install_standalone_authorization(&mut container);
    let mut input = scoped(provider.clone());
    input.scope = "standalone-boundary".into();
    input.instance_id = Some("connection:standalone-boundary".into());
    let outcome = adam_context::scoped(share(container), async move {
        let execution = AuthorizationExecution::default();
        let error = execution.require_auth(input);
        execution
            .run(Box::pin(
                async move { Err(ToolError::Authorization(error)) },
            ))
            .await
    })
    .await;
    assert!(
        matches!(outcome, Err(ToolError::Authorization(ConnectionAuthError::Required(ref required))) if required.connection_name == "standalone-boundary")
    );
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    assert_eq!(completions.load(Ordering::SeqCst), 0);
    assert_eq!(evictions.load(Ordering::SeqCst), 1);
    let mut input = scoped(provider);
    input.scope = "standalone-boundary".into();
    input.instance_id = Some("connection:standalone-boundary".into());
    let normal = adam_context::scoped(share(turn_context()), start_scoped_authorization(&input))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(normal.challenges[0].name, "standalone-boundary");
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[derive(Default)]
struct SignInScopeCalls {
    starts: AtomicUsize,
    completes: AtomicUsize,
    reports: AtomicUsize,
}

fn counted_signin_provider(calls: Arc<SignInScopeCalls>) -> Arc<dyn Authorization> {
    let started = calls.clone();
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("Shared native sign-in".into()),
        connector: Some("shared-native-signin".into()),
        get_token: token("old"),
        evict: None,
        start_authorization: Arc::new(move |_, _| {
            started.starts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: ConnectionAuthorizationChallenge {
                        url: Some("https://idp.example/native-signin".into()),
                        ..Default::default()
                    },
                    resume: Some(serde_json::json!({"privateVerifier":"verifier"})),
                })
            })
        }),
        complete_authorization: Arc::new(move |request| {
            calls.completes.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                request.callback.params.get("code").map(String::as_str),
                Some("native-code")
            );
            Box::pin(async {
                Ok(TokenResult {
                    token: "native-fresh-token".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}

fn callback_for_signal(signal: &AuthorizationSignal) -> NamedAuthorizationResult {
    let challenge = &signal.challenges[0];
    NamedAuthorizationResult {
        name: challenge.name.clone(),
        result: adam_harness::authorization::AuthorizationResult {
            attempt_id: challenge.attempt_id.clone(),
            instance_id: challenge.instance_id.clone(),
            resume: challenge.resume.clone(),
            callback: AuthorizationCallback {
                method: "GET".into(),
                params: std::collections::BTreeMap::from([("code".into(), "native-code".into())]),
                body: None,
            },
            hook_url: challenge.hook_url.clone(),
            principal: challenge.principal.clone(),
        },
    }
}

#[tokio::test]
async fn native_signin_scope_shares_exact_start_completion_and_report_across_caller_forks() {
    let calls = Arc::new(SignInScopeCalls::default());
    let input = scoped(counted_signin_provider(calls.clone()));
    let mut container = turn_context();
    install_signin_scope(&mut container);
    let left = share(container.fork());
    let right = share(container.fork());
    let (left_signal, right_signal) = tokio::join!(
        adam_context::scoped(left, start_scoped_authorization(&input)),
        adam_context::scoped(right, start_scoped_authorization(&input)),
    );
    let signal = left_signal.unwrap().unwrap();
    assert_eq!(right_signal.unwrap().unwrap(), signal);
    assert_eq!(calls.starts.load(Ordering::SeqCst), 1);
    let callback = callback_for_signal(&signal);
    container.set(&PENDING_AUTHORIZATION_RESULT_KEY, vec![callback.clone()]);
    let reports = calls.clone();
    let expected = callback.result.clone();
    adam_harness::authorization::install_completion_reporter(
        &mut container,
        vec![callback.result],
        Arc::new(move |result, outcome| {
            assert_eq!(result, expected);
            assert!(outcome.is_ok());
            reports.reports.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }),
    );
    let left = share(container.fork());
    let right = share(container.fork());
    let (first, second) = tokio::join!(
        adam_context::scoped(left.clone(), complete_scoped_authorization(&input)),
        adam_context::scoped(right.clone(), complete_scoped_authorization(&input)),
    );
    assert!(first.unwrap());
    assert!(second.unwrap());
    assert_eq!(calls.completes.load(Ordering::SeqCst), 1);
    assert_eq!(calls.reports.load(Ordering::SeqCst), 1);
    for context in [left, right] {
        let value = adam_context::scoped(context, resolve_scoped_token(&input))
            .await
            .unwrap();
        assert_eq!(value.token, "native-fresh-token");
    }
}

#[tokio::test]
async fn native_signin_scope_keeps_other_principals_issuers_instances_and_provider_capabilities_separate()
 {
    for different in ["principal", "issuer", "instance", "provider"] {
        let calls = Arc::new(SignInScopeCalls::default());
        let first = scoped(counted_signin_provider(calls.clone()));
        let mut second = first.clone();
        let mut container = turn_context();
        install_signin_scope(&mut container);
        let mut other = container.fork();
        match different {
            "principal" => {
                let mut auth = user_auth();
                auth.principal_id = "u2".into();
                other.set(&AUTH_KEY, Some(auth));
            }
            "issuer" => {
                let mut auth = user_auth();
                auth.issuer = Some("other-idp".into());
                other.set(&AUTH_KEY, Some(auth));
            }
            "instance" => second.instance_id = Some("connection:other-linear".into()),
            "provider" => second.authorization = counted_signin_provider(calls.clone()),
            _ => unreachable!(),
        }
        let left = share(container.fork());
        let right = share(other.fork());
        let first_signal = adam_context::scoped(left, start_scoped_authorization(&first))
            .await
            .unwrap()
            .unwrap();
        let second_signal = adam_context::scoped(right, start_scoped_authorization(&second))
            .await
            .unwrap()
            .unwrap();
        assert_ne!(
            first_signal.challenges[0].attempt_id, second_signal.challenges[0].attempt_id,
            "{different}"
        );
        assert_eq!(calls.starts.load(Ordering::SeqCst), 2, "{different}");
        let first_callback = callback_for_signal(&first_signal);
        let second_callback = callback_for_signal(&second_signal);
        let matched = vec![
            first_callback.result.clone(),
            second_callback.result.clone(),
        ];
        let reports = calls.clone();
        let reporter: adam_harness::authorization::AuthorizationCompletionReporter =
            Arc::new(move |result, outcome| {
                assert!(matched.contains(&result));
                assert!(outcome.is_ok());
                reports.reports.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            });
        container.set(
            &PENDING_AUTHORIZATION_RESULT_KEY,
            vec![first_callback.clone()],
        );
        other.set(
            &PENDING_AUTHORIZATION_RESULT_KEY,
            vec![second_callback.clone()],
        );
        adam_harness::authorization::install_completion_reporter(
            &mut container,
            vec![first_callback.result],
            reporter.clone(),
        );
        adam_harness::authorization::install_completion_reporter(
            &mut other,
            vec![second_callback.result],
            reporter,
        );
        assert!(
            adam_context::scoped(share(container), complete_scoped_authorization(&first))
                .await
                .unwrap()
        );
        assert!(
            adam_context::scoped(share(other), complete_scoped_authorization(&second))
                .await
                .unwrap()
        );
        assert_eq!(calls.completes.load(Ordering::SeqCst), 2, "{different}");
        assert_eq!(calls.reports.load(Ordering::SeqCst), 2, "{different}");
    }
}

#[tokio::test]
async fn native_signin_report_failure_keeps_original_boundary_and_caches_only_a_safe_failure() {
    let calls = Arc::new(SignInScopeCalls::default());
    let input = scoped(counted_signin_provider(calls.clone()));
    let mut container = turn_context();
    install_signin_scope(&mut container);
    let mut callback = named_result("linear", Some("connection:linear"));
    callback
        .result
        .callback
        .params
        .insert("code".into(), "native-code".into());
    container.set(&PENDING_AUTHORIZATION_RESULT_KEY, vec![callback.clone()]);
    let original = adam_harness::HarnessError::boundary_hook(adam_harness::HarnessError::message(
        "private sink failure",
    ));
    let failure = original.clone();
    let reports = calls.clone();
    adam_harness::authorization::install_completion_reporter(
        &mut container,
        vec![callback.result.clone()],
        Arc::new(move |_, _| {
            reports.reports.fetch_add(1, Ordering::SeqCst);
            let failure = failure.clone();
            Box::pin(async move { Err(failure) })
        }),
    );
    let context = share(container);
    let report = with_context(
        &context,
        adam_harness::authorization::current_completion_report,
    )
    .unwrap();
    for _ in 0..2 {
        context
            .lock()
            .set(&PENDING_AUTHORIZATION_RESULT_KEY, vec![callback.clone()]);
        let error = adam_context::scoped(context.clone(), complete_scoped_authorization(&input))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            ConnectionAuthError::Other("Authorization completion could not be reported.".into())
        );
        assert!(!error.to_string().contains("private sink failure"));
        assert!(!error.to_string().contains("native-fresh-token"));
        assert!(
            crate::authorization_tokens::read_cached_token(
                &context.lock(),
                "connection:linear",
                &callback.result.principal.clone().unwrap().key(),
                0
            )
            .is_none()
        );
    }
    assert_eq!(calls.completes.load(Ordering::SeqCst), 1);
    assert_eq!(calls.reports.load(Ordering::SeqCst), 1);
    let retained = adam_harness::authorization::check_completion_report(Some(&report)).unwrap_err();
    assert!(retained.is_boundary_hook());
    assert_eq!(retained.to_string(), original.to_string());
    assert!(
        retained
            .chain()
            .any(|error| error.to_string() == "private sink failure")
    );
}
