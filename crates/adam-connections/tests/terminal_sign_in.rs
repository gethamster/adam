//! Actual authored tool boundary suppresses a terminal normal sign-in after a durable context
//! round trip, while the next native turn can mint a new attempt for the original requester.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_connections::install_tool_authorization_factory;
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
use adam_context::{ContextContainer, ContextReaderExt, scoped, share};
use adam_definitions::connection::{
    ConnectionAuthError, ConnectionPrincipal, InteractiveAuthorizationDefinition,
    StartedAuthorization, define_interactive_authorization,
};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_harness::authorization::CALLBACK_BASE_URL_KEY;
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_harness::tool_auth::create_tool_execute_with_auth;
use adam_protocol::{SessionAuth, SessionAuthContext, SessionTurn};
use serde_json::json;

fn alice() -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"private":"opening-claim"},"authenticator":"verified","principalId":"alice","principalType":"user","issuer":"issuer-a","subject":"opening-subject"})).unwrap()
}
fn session(turn: &str) -> Session {
    Session {
        session_id: "normal-tool-terminal-signin".into(),
        auth: SessionAuth {
            current: Some(alice()),
            initiator: Some(alice()),
        },
        parent: None,
        turn: SessionTurn {
            id: turn.into(),
            sequence: 1,
        },
    }
}
fn reason(error: ToolError) -> Option<String> {
    let ToolError::Authorization(ConnectionAuthError::Failed(failed)) = error else {
        panic!("typed authorization failure expected")
    };
    assert!(!failed.retryable);
    failed.reason
}

#[tokio::test]
async fn actual_tool_boundary_remembers_terminal_grant_failure_across_cold_context_then_allows_new_turn()
 {
    let failed = Arc::new(AtomicBool::new(true));
    let starts = Arc::new(AtomicUsize::new(0));
    let failed_mode = failed.clone();
    let prompts = starts.clone();
    let provider = define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: None,
        connector: Some("same-grant".into()),
        evict: None,
        get_token: Arc::new(move |request| {
            assert_eq!(
                request.principal,
                ConnectionPrincipal::User {
                    id: "alice".into(),
                    issuer: alice().issuer,
                    attributes: Some(alice().attributes)
                }
            );
            let terminal = failed_mode.load(Ordering::SeqCst);
            Box::pin(async move {
                if terminal {
                    Err(ConnectionAuthError::Failed(
                        adam_protocol::ConnectionAuthorizationFailedError::new(
                            "provider",
                            Some("private provider diagnostic".into()),
                            Some("invalid_grant".into()),
                            Some(false),
                        ),
                    ))
                } else {
                    Err(ConnectionAuthError::required("provider"))
                }
            })
        }),
        start_authorization: Arc::new(move |request, _| {
            assert!(
                matches!(request.principal,ConnectionPrincipal::User {ref id,..} if id=="alice")
            );
            prompts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: serde_json::from_value(json!({"url":"https://idp.example"}))
                        .unwrap(),
                    resume: None,
                })
            })
        }),
        complete_authorization: Arc::new(|_| {
            Box::pin(async { unreachable!("this fixture completes no callback") })
        }),
    });
    let tool = move |name: &str| {
        let provider = provider.clone();
        create_tool_execute_with_auth(
            name,
            Arc::new(move |_, ctx| {
                let provider = provider.clone();
                Box::pin(async move {
                    assert_eq!(ctx.session().auth.current, Some(alice()));
                    ctx.get_token(provider, None)
                        .await
                        .map_err(ToolError::Authorization)?;
                    Ok(ToolOutcome::Value(json!({"ok":true})))
                })
            }),
        )
    };
    let options = || ToolExecuteOptions {
        completion_lease: None,
        tool_call_id: "original-call".into(),
        abort: Default::default(),
        messages: vec![],
    };
    let mut context = ContextContainer::new();
    context.set(&AUTH_KEY, Some(alice()));
    context.set(&SESSION_ID_KEY, "normal-tool-terminal-signin".into());
    context.set(&CALLBACK_BASE_URL_KEY, "https://app.example".into());
    context.set_virtual_context(&SESSION_KEY, session("original-turn"));
    install_tool_authorization_factory(&mut context);
    let ctx = share(context);
    let error = scoped(ctx.clone(), tool("first_tool")(json!({}), options()))
        .await
        .err()
        .unwrap();
    assert_eq!(reason(error), Some("invalid_grant".into()));
    failed.store(false, Ordering::SeqCst);
    let saved = adam_context::serialize_context(&ctx.lock()).unwrap();
    assert!(
        !serde_json::to_string(&saved)
            .unwrap()
            .contains("private provider diagnostic")
    );
    drop(ctx);
    let mut reopened = adam_context::deserialize_context(saved).await.unwrap();
    reopened.set_virtual_context(&SESSION_KEY, session("original-turn"));
    install_tool_authorization_factory(&mut reopened);
    let ctx = share(reopened);
    let error = scoped(ctx.clone(), tool("another_tool")(json!({}), options()))
        .await
        .err()
        .unwrap();
    assert_eq!(reason(error), Some("invalid_grant".into()));
    assert_eq!(
        starts.load(Ordering::SeqCst),
        0,
        "same grant must not prompt through another tool scope"
    );
    ctx.lock()
        .set_virtual_context(&SESSION_KEY, session("next-turn"));
    let result = scoped(ctx.clone(), tool("another_tool")(json!({}), options()))
        .await
        .unwrap();
    let ToolOutcome::Authorization(signal) = result else {
        panic!("new native turn is eligible for sign-in")
    };
    assert_eq!(signal.challenges.len(), 1);
    assert!(signal.challenges[0].attempt_id.is_some());
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        ctx.lock().get(&AUTH_KEY).cloned().flatten(),
        Some(alice()),
        "sign-in memo never changes requester auth"
    );
}
