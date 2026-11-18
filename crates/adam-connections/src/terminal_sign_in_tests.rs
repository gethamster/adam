//! Terminal normal sign-in observations survive step serialization without caching credentials.
use super::*;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::connection::{
    InteractiveAuthorizationDefinition, StartedAuthorization, define_interactive_authorization,
};
use adam_harness::authorization::{
    AuthorizationResult, CALLBACK_BASE_URL_KEY, NamedAuthorizationResult,
    PENDING_AUTHORIZATION_RESULT_KEY,
};
use adam_harness::terminal_sign_in::prepare_terminal_sign_in_turn;
use adam_protocol::{SessionAuth, SessionTurn};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Calls {
    starts: AtomicUsize,
    completes: AtomicUsize,
    evicts: AtomicUsize,
}
fn auth(id: &str, issuer: &str) -> SessionAuthContext {
    serde_json::from_value(serde_json::json!({"attributes":{"private":"fixture-claim"},"authenticator":"verified","principalId":id,"principalType":"user","issuer":issuer,"subject":"fixture-subject"})).unwrap()
}
fn container(turn: &str) -> ContextContainer {
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, Some(auth("alice", "issuer-a")));
    ctx.set(&SESSION_ID_KEY, "terminal-signin-session".into());
    ctx.set(&CALLBACK_BASE_URL_KEY, "https://app.example".into());
    set_turn(&mut ctx, turn);
    ctx
}
fn set_turn(ctx: &mut ContextContainer, turn: &str) {
    let caller = ctx.get(&AUTH_KEY).cloned().flatten();
    ctx.set_virtual_context(
        &SESSION_KEY,
        Session {
            session_id: "terminal-signin-session".into(),
            auth: SessionAuth {
                current: caller,
                initiator: None,
            },
            parent: None,
            turn: SessionTurn {
                id: turn.into(),
                sequence: 1,
            },
        },
    );
    prepare_terminal_sign_in_turn(ctx, turn);
}
fn provider(grant: Option<&str>, retryable: bool, calls: Arc<Calls>) -> Arc<dyn Authorization> {
    let started = calls.clone();
    let completed = calls.clone();
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: None,
        connector: grant.map(str::to_string),
        get_token: Arc::new(|_| Box::pin(async { Err(ConnectionAuthError::required("provider")) })),
        evict: Some(Arc::new(move |_| {
            calls.evicts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        })),
        start_authorization: Arc::new(move |_, _| {
            started.starts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: ConnectionAuthorizationChallenge {
                        url: Some("https://idp.example".into()),
                        ..Default::default()
                    },
                    resume: None,
                })
            })
        }),
        complete_authorization: Arc::new(move |_| {
            completed.completes.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Err(connection_authorization_failed(
                    "provider",
                    ConnectionAuthorizationFailedErrorOptions {
                        message: Some("provider-message-must-not-be-journaled".into()),
                        reason: Some("invalid_grant".into()),
                        retryable: Some(retryable),
                    },
                ))
            })
        }),
    })
}
async fn ask(input: &ScopedAuthorization) -> Result<AuthorizationSignal, ConnectionAuthError> {
    handle_authorization_error(
        ScopedAuthorizationRequiredError {
            scoped: input.clone(),
            just_authorized: false,
            cause: None,
        },
        true,
    )
    .await
}
fn failure_reason(error: ConnectionAuthError) -> Option<String> {
    let ConnectionAuthError::Failed(failed) = error else {
        panic!("expected a typed terminal failure")
    };
    assert!(!failed.retryable);
    failed.reason
}
async fn fail_callback(input: &ScopedAuthorization) {
    let signal = start_scoped_authorization(input).await.unwrap().unwrap();
    let challenge = &signal.challenges[0];
    current_context().unwrap().lock().set(
        &PENDING_AUTHORIZATION_RESULT_KEY,
        vec![NamedAuthorizationResult {
            name: input.scope.clone(),
            result: AuthorizationResult {
                attempt_id: challenge.attempt_id.clone(),
                instance_id: input.instance_id.clone(),
                resume: None,
                callback: adam_definitions::connection::AuthorizationCallback {
                    params: Default::default(),
                    method: "GET".into(),
                    body: None,
                },
                hook_url: challenge.hook_url.clone(),
                principal: challenge.principal.clone(),
            },
        }],
    );
    assert!(complete_scoped_authorization(input).await.is_err());
}

#[tokio::test]
async fn terminal_callback_reason_survives_cold_context_and_suppresses_same_grant_alias_without_eviction()
 {
    let calls = Arc::new(Calls::default());
    let authorization = provider(Some("shared-grant"), false, calls.clone());
    let first = ScopedAuthorization::new("first_tool", authorization.clone());
    let ctx = share(container("opening-turn"));
    scoped(ctx.clone(), fail_callback(&first)).await;
    let saved = adam_context::serialize_context(&ctx.lock()).unwrap();
    let private = serde_json::to_string(&saved).unwrap();
    assert!(!private.contains("provider-message-must-not-be-journaled"));
    assert!(!private.contains("fixture-bearer"));
    let mut restored = adam_context::deserialize_context(saved).await.unwrap();
    set_turn(&mut restored, "opening-turn");
    let alias = ScopedAuthorization::new("another_tool", authorization);
    scoped(share(restored), async {
        assert_eq!(
            failure_reason(ask(&alias).await.unwrap_err()),
            Some("invalid_grant".into())
        );
        assert_eq!(
            failure_reason(start_scoped_authorization(&alias).await.unwrap_err()),
            Some("invalid_grant".into())
        );
    })
    .await;
    assert_eq!(calls.starts.load(Ordering::SeqCst), 1);
    assert_eq!(calls.completes.load(Ordering::SeqCst), 1);
    assert_eq!(calls.evicts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn retryable_callback_and_other_grants_principals_issuers_instances_remain_eligible() {
    let transient = Arc::new(Calls::default());
    let retry = ScopedAuthorization::new("retry", provider(None, true, transient.clone()));
    scoped(share(container("opening-turn")), async {
        fail_callback(&retry).await;
        assert!(ask(&retry).await.is_ok());
    })
    .await;
    assert_eq!(transient.starts.load(Ordering::SeqCst), 2);
    let calls = Arc::new(Calls::default());
    let first =
        ScopedAuthorization::new("same_name", provider(Some("grant-a"), false, calls.clone()));
    let ctx = share(container("opening-turn"));
    scoped(ctx.clone(), async {
        fail_callback(&first).await;
        let grant_b =
            ScopedAuthorization::new("same_name", provider(Some("grant-b"), false, calls.clone()));
        assert!(ask(&grant_b).await.is_ok());
        ctx.lock().set(&AUTH_KEY, Some(auth("bob", "issuer-a")));
        assert!(ask(&first).await.is_ok());
        ctx.lock().set(&AUTH_KEY, Some(auth("alice", "issuer-b")));
        assert!(ask(&first).await.is_ok());
        ctx.lock().set(&AUTH_KEY, Some(auth("alice", "issuer-a")));
        assert!(
            ask(&first).await.is_err(),
            "same issuer/principal still suppressed"
        );
    })
    .await;
    assert_eq!(calls.starts.load(Ordering::SeqCst), 4);
    let calls = Arc::new(Calls::default());
    scoped(share(container("opening-turn")), async {
        let mut first =
            ScopedAuthorization::new("connection", provider(None, false, calls.clone()));
        first.instance_id = Some("instance-a".into());
        fail_callback(&first).await;
        let mut other = first.clone();
        other.instance_id = Some("instance-b".into());
        assert!(ask(&other).await.is_ok());
        assert!(ask(&first).await.is_err());
    })
    .await;
    assert_eq!(calls.starts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn later_turn_replaces_parent_memo_while_delayed_original_fork_keeps_its_own_reasons() {
    let calls = Arc::new(Calls::default());
    let input = ScopedAuthorization::new("provider", provider(None, false, calls.clone()));
    let parent = share(container("old-turn"));
    let old_fork = share(parent.lock().fork());
    scoped(old_fork.clone(), fail_callback(&input)).await;
    set_turn(&mut parent.lock(), "new-turn");
    scoped(parent.clone(), async {
        assert!(ask(&input).await.is_ok());
    })
    .await;
    scoped(old_fork, async {
        assert_eq!(
            failure_reason(ask(&input).await.unwrap_err()),
            Some("invalid_grant".into())
        );
    })
    .await;
    scoped(parent.clone(), async {
        assert!(ask(&input).await.is_ok());
    })
    .await;
    assert_eq!(calls.starts.load(Ordering::SeqCst), 3);
    let serialized = adam_context::serialize_context(&parent.lock()).unwrap();
    assert!(
        !serde_json::to_string(&serialized)
            .unwrap()
            .contains("invalid_grant"),
        "old fork did not mutate parent's new turn memo"
    );
}

#[tokio::test]
async fn direct_noninteractive_approver_failure_does_not_poison_normal_signin() {
    let calls = Arc::new(Calls::default());
    let definition = InteractiveAuthorizationDefinition {
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(|_| {
            Box::pin(async {
                Err(connection_authorization_failed(
                    "approver",
                    ConnectionAuthorizationFailedErrorOptions {
                        reason: Some("invalid_grant".into()),
                        retryable: Some(false),
                        ..Default::default()
                    },
                ))
            })
        }),
        start_authorization: Arc::new(|_, _| {
            Box::pin(async { unreachable!("approver must never prompt") })
        }),
        complete_authorization: Arc::new(|_| {
            Box::pin(async { unreachable!("approver must never complete sign-in") })
        }),
    };
    let approver = define_interactive_authorization(definition);
    scoped(share(container("opening-turn")), async {
        let capability =
            crate::authorization_context::AuthorizationContext::with_principal_snapshot(
                "tool",
                Some(auth("alice", "issuer-a")),
            );
        let bob = auth("bob", "issuer-a");
        assert!(
            capability
                .get_responder_token(bob.clone(), approver, None)
                .await
                .is_err()
        );
        assert!(adam_harness::authorization::get_authorization_results().is_empty());
        assert!(
            !serde_json::to_string(
                &adam_context::serialize_context(&current_context().unwrap().lock()).unwrap()
            )
            .unwrap()
            .contains("invalid_grant")
        );
        let mut input =
            ScopedAuthorization::new("tool__inline_auth", provider(None, false, calls.clone()));
        input.bound_responder = Some(bob);
        input.principal_binding = PrincipalBinding::Frozen;
        assert!(ask(&input).await.is_ok());
    })
    .await;
    assert_eq!(calls.starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn normal_terminal_failure_cannot_poison_explicit_framework_candidate_or_receive_its_failure()
{
    use adam_harness::tool_auth::ToolAuthorizationFactory;
    let calls_a = Arc::new(Calls::default());
    let grant_a = provider(Some("grant-a"), false, calls_a.clone());
    let calls_b = Arc::new(Calls::default());
    let grant_b = provider(Some("grant-b"), false, calls_b.clone());
    scoped(share(container("opening-turn")), async {
        fail_callback(&ScopedAuthorization::new("normal", grant_a.clone())).await;
        let factory = crate::tool_auth::ToolAuthorizationFactoryImpl;
        let candidate = factory.create("approval-candidate-a", Some(auth("alice", "issuer-a")));
        let required = candidate.get_token(grant_a, None).await.unwrap_err();
        let error: BoxError = Box::new(required);
        let signal = candidate
            .handle_error(&error)
            .await
            .expect("normal terminal memo does not suppress candidate");
        assert_eq!(signal.challenges.len(), 1);
        assert_eq!(calls_a.starts.load(Ordering::SeqCst), 2);
        let candidate = factory.create("approval-candidate-b", Some(auth("alice", "issuer-a")));
        let required = candidate
            .get_token(grant_b.clone(), None)
            .await
            .unwrap_err();
        let error: BoxError = Box::new(required);
        let signal = candidate.handle_error(&error).await.unwrap();
        let challenge = &signal.challenges[0];
        current_context().unwrap().lock().set(
            &PENDING_AUTHORIZATION_RESULT_KEY,
            vec![NamedAuthorizationResult {
                name: challenge.name.clone(),
                result: AuthorizationResult {
                    attempt_id: challenge.attempt_id.clone(),
                    instance_id: None,
                    resume: None,
                    callback: adam_definitions::connection::AuthorizationCallback {
                        params: Default::default(),
                        method: "GET".into(),
                        body: None,
                    },
                    hook_url: challenge.hook_url.clone(),
                    principal: challenge.principal.clone(),
                },
            }],
        );
        assert_eq!(
            failure_reason(
                candidate
                    .get_token(grant_b.clone(), None)
                    .await
                    .unwrap_err()
            ),
            Some("invalid_grant".into())
        );
        assert!(
            ask(&ScopedAuthorization::new("normal", grant_b))
                .await
                .is_ok(),
            "candidate failure never enters the normal turn memo"
        );
        assert_eq!(calls_b.starts.load(Ordering::SeqCst), 2);
    })
    .await;
}
