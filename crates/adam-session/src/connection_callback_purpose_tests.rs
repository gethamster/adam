use super::*;
use std::collections::BTreeMap;

use adam_channel::http::ChannelRequest;
use adam_connections::callback_route::handle_connection_callback_request;
use adam_workflow::{EngineConfig, HookOptions, MemoryStore, WorkflowRegistry};
use http::{Method, StatusCode};
use serde_json::json;

async fn pending(
    purpose: Option<HookPurpose>,
    system: bool,
    webhook: bool,
    real_inbox: bool,
    count: usize,
) -> (Arc<Engine>, String, String) {
    let registry = WorkflowRegistry::new();
    registry.register_fn("callback-purpose", move |ctx, _| {
        Box::pin(async move {
            let mut messages = Vec::new();
            if real_inbox {
                let inbox = crate::session_inbox::SessionInbox::new(ctx, "actual-session");
                inbox
                    .claim_session_hook(&adam_protocol::inbox::session_command_hook_token(
                        "actual-session",
                    ))
                    .await
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                for _ in 0..count {
                    messages.push(
                        inbox
                            .next()
                            .await
                            .map_err(|error| {
                                adam_workflow::WorkflowError::failed(error.to_string())
                            })?
                            .unwrap(),
                    );
                }
            } else {
                let hook = ctx.create_hook(HookOptions {
                    // A token spelling like a session inbox never confers its purpose.
                    token: Some("eve:inbox:v1:looks-like-session".into()),
                    purpose,
                    is_system: system,
                    is_webhook: webhook,
                    ..Default::default()
                });
                for _ in 0..count {
                    messages.push(hook.next().await?);
                }
            }
            Ok(json!(messages))
        })
    });
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("connection-callback-purpose")
        },
    );
    let run = engine
        .start("callback-purpose", json!(null), Default::default())
        .await
        .unwrap();
    let run_id = run.run_id().to_string();
    engine.execute_once(&run_id).await.unwrap();
    let token = engine
        .store()
        .list_hooks(&run_id)
        .await
        .unwrap()
        .remove(0)
        .token;
    (engine, run_id, token)
}

async fn callback(
    engine: Arc<Engine>,
    token: &str,
    name: &str,
    attempt: &str,
) -> adam_channel::http::ChannelResponse {
    handle_connection_callback_request(
        ChannelRequest::new(
            Method::GET,
            "https://app.example/callback?code=synthetic&state=accepted"
                .parse()
                .unwrap(),
        ),
        &BTreeMap::from([
            ("name".into(), name.into()),
            ("attemptId".into(), attempt.into()),
            ("token".into(), token.into()),
        ]),
        SessionResumeAuthorizationCallback::new(engine),
    )
    .await
}

#[tokio::test]
async fn connection_callback_rejects_ordinary_and_wrong_purpose_before_effects() {
    for (purpose, system, webhook) in [
        (None, false, false),
        (Some(HookPurpose::RemoteReply), false, false),
        (None, true, false),
        (Some(HookPurpose::ConnectionAuthorization), false, true),
        (Some(HookPurpose::SessionInbox), false, false),
    ] {
        let (engine, run_id, token) = pending(purpose, system, webhook, false, 1).await;
        let before = engine.store().list_events(&run_id, 0, 100).await.unwrap();
        assert_eq!(
            callback(engine.clone(), &token, "account", "attempt")
                .await
                .status,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            before,
            engine.store().list_events(&run_id, 0, 100).await.unwrap()
        );
    }
}

#[tokio::test]
async fn connection_callback_targets_only_its_native_inbox_or_sign_in_attempts_in_order() {
    for real_inbox in [false, true] {
        let (engine, run_id, token) = pending(
            Some(HookPurpose::ConnectionAuthorization),
            false,
            false,
            real_inbox,
            2,
        )
        .await;
        for (name, attempt) in [
            ("first-account", "first-attempt"),
            ("second-account", "second-attempt"),
        ] {
            assert_eq!(
                callback(engine.clone(), &token, name, attempt).await.status,
                StatusCode::OK
            );
        }
        engine.execute_once(&run_id).await.unwrap();
        let messages = engine.get_run(&run_id).return_value().await.unwrap();
        for (index, (name, attempt)) in [
            ("first-account", "first-attempt"),
            ("second-account", "second-attempt"),
        ]
        .into_iter()
        .enumerate()
        {
            let callback = &messages[index]["payloads"][0]["authorizationCallback"];
            assert_eq!(callback["connectionName"], name);
            assert_eq!(callback["attemptId"], attempt);
            assert_eq!(callback["callback"]["params"]["code"], "synthetic");
        }
    }
}
