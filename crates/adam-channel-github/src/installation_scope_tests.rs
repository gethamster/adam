//! Full webhook boundary scenarios from Chat #1043, exercised through native routes.

use super::*;

#[test]
fn environment_scope_is_explicit_validated_and_overridden_by_typed_configuration() {
    struct UnreadableEnv;
    impl crate::env::ChannelEnv for UnreadableEnv {
        fn var(&self, _: &str) -> Option<String> {
            panic!("explicit scope must not read the environment")
        }
    }
    let explicit = GitHubChannelConfig {
        installation_id: Some(55),
        ..Default::default()
    }
    .with_installation_scope_from_environment(&UnreadableEnv)
    .unwrap();
    assert_eq!(explicit.installation_id, Some(55));
    for raw in ["55", " 0055 "] {
        let config = GitHubChannelConfig::default()
            .with_installation_scope_from_environment(
                &MapEnv::new().with("GITHUB_INSTALLATION_ID", raw),
            )
            .unwrap();
        assert_eq!(config.installation_id, Some(55));
    }
    for raw in ["abc-secret", "-1", "0", "55.5", "9007199254740992"] {
        let error = GitHubChannelConfig::default()
            .with_installation_scope_from_environment(
                &MapEnv::new().with("GITHUB_INSTALLATION_ID", raw),
            )
            .err()
            .expect("invalid scope must fail closed");
        assert!(!error.to_string().contains(raw), "scope input leaked");
    }
    for env in [
        MapEnv::new(),
        MapEnv::new().with("GITHUB_INSTALLATION_ID", "  "),
    ] {
        assert!(
            GitHubChannelConfig::default()
                .with_installation_scope_from_environment(&env)
                .unwrap()
                .installation_id
                .is_none()
        );
    }
}

fn installation_channel(custom: bool, installation_id: Option<i64>) -> Channel {
    github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        installation_id,
        bot_name: Some(GitHubBotName::value("bot")),
        credentials: Some(GitHubChannelCredentials {
            webhook_verifier: custom.then(|| accepting_verifier(Arc::default())),
            ..secret_credentials()
        }),
        // Capture native comment dispatch without pulling unrelated PR enrichment over HTTP.
        on_comment: Some(Arc::new(|_, _| {
            Box::pin(async { Ok(Some(GitHubInboundResult::default())) })
        })),
        ..Default::default()
    })
}

fn scoped_payload(event: &str, installation: Option<Value>) -> Value {
    let mut payload = comment_payload("@bot act");
    if event == "pull_request_review_comment" {
        payload.as_object_mut().unwrap().remove("issue");
        payload["pull_request"] = json!({"number": 7});
    }
    match installation {
        Some(value) => payload["installation"] = value,
        None => {
            payload.as_object_mut().unwrap().remove("installation");
        }
    }
    payload
}

#[tokio::test]
async fn fixed_scope_preserves_absent_ids_and_accepts_only_the_matching_numeric_id() {
    for custom in [false, true] {
        for event in ["issue_comment", "pull_request_review_comment"] {
            let channel = installation_channel(custom, Some(55));
            for installation in [
                None,
                Some(Value::Null),
                Some(json!({})),
                Some(json!({"id": null})),
                Some(json!({"id": 55})),
                Some(json!({"id": 55.0})),
            ] {
                let payload = scoped_payload(event, installation.clone());
                let (response, runtime) = fire_post(
                    &channel,
                    request_with(
                        event,
                        &payload,
                        Some(if custom {
                            "invalid-but-custom-verified".into()
                        } else {
                            sign_github_webhook_body(&payload.to_string(), SECRET)
                        }),
                    ),
                )
                .await;
                assert_eq!(response.status, StatusCode::OK, "{event}: {installation:?}");
                assert_eq!(runtime.sends().len(), 1, "{event}: {installation:?}");
            }
            for id in [json!(56), json!("55"), json!(55.5), json!(0), json!(-1)] {
                let payload = scoped_payload(event, Some(json!({"id": id})));
                let (response, runtime) =
                    fire_post(&channel, signed_request(event, &payload)).await;
                assert_eq!(response.status, StatusCode::NOT_FOUND);
                assert!(runtime.sends().is_empty());
            }
            // A rejected delivery cannot claim a continuation or block the next valid one.
            let payload = scoped_payload(event, Some(json!({"id": 55})));
            let (response, runtime) = fire_post(&channel, signed_request(event, &payload)).await;
            assert_eq!(response.status, StatusCode::OK);
            assert_eq!(runtime.sends().len(), 1);
        }
    }
}

#[tokio::test]
async fn unscoped_webhooks_never_persist_invalid_installation_identity() {
    let channel = installation_channel(false, None);
    for id in [
        json!("55"),
        json!(0),
        json!(-1),
        json!(55.5),
        json!(9_007_199_254_740_992_i64),
    ] {
        let payload = scoped_payload("issue_comment", Some(json!({"id": id})));
        let (response, runtime) =
            fire_post(&channel, signed_request("issue_comment", &payload)).await;
        assert_eq!(response.status, StatusCode::OK);
        let sends = runtime.sends();
        assert_eq!(sends.len(), 1);
        assert!(
            sends[0].1["payload"]["state"]["installationId"].is_null(),
            "{id}"
        );
    }
}

#[tokio::test]
async fn scope_is_checked_after_verification_and_on_the_verified_replacement_body() {
    let foreign = scoped_payload("issue_comment", Some(json!({"id": 56})));
    for custom in [false, true] {
        let channel = github_channel(GitHubChannelConfig {
            installation_id: Some(55),
            api: Some(empty_env_api(None)),
            credentials: Some(GitHubChannelCredentials {
                webhook_verifier: custom.then(|| {
                    Arc::new(|_, _| {
                        Box::pin(async { Ok(GitHubWebhookVerifierOutcome::Rejected) })
                            as crate::BoxFuture<'static, _>
                    }) as crate::verify::GitHubWebhookVerifier
                }),
                ..secret_credentials()
            }),
            ..Default::default()
        });
        let (response, runtime) = fire_post(
            &channel,
            request_with("issue_comment", &foreign, Some("sha256=invalid".into())),
        )
        .await;
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        assert!(runtime.sends().is_empty());
    }
    let replacement = foreign.to_string();
    let config = GitHubChannelConfig {
        installation_id: Some(55),
        api: Some(empty_env_api(None)),
        credentials: Some(GitHubChannelCredentials {
            webhook_verifier: Some(Arc::new(move |_, _| {
                let replacement = replacement.clone();
                Box::pin(async { Ok(GitHubWebhookVerifierOutcome::AcceptedWithBody(replacement)) })
            })),
            ..Default::default()
        }),
        ..Default::default()
    };
    // The raw body is local, but the custom verifier's authenticated replacement is foreign.
    let channel = github_channel(config.clone());
    let local = scoped_payload("issue_comment", Some(json!({"id": 55})));
    let (response, runtime) = fire_post(&channel, signed_request("issue_comment", &local)).await;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn fixed_scope_acknowledges_foreign_events_that_have_no_dispatch_handler() {
    for custom in [false, true] {
        let channel = installation_channel(custom, Some(55));
        for event in [
            "ping",
            "issue_comment",
            "pull_request_review_comment",
            "issues",
            "pull_request",
        ] {
            let mut payload = scoped_payload(event, Some(json!({"id":56})));
            payload["action"] = json!("edited");
            payload["issue"] = json!({"number": 5});
            payload["pull_request"] = json!({"number": 7});
            let (response, runtime) = fire_post(&channel, signed_request(event, &payload)).await;
            assert_eq!(response.status, StatusCode::OK, "{event}");
            assert!(runtime.sends().is_empty());
        }
    }
}

#[tokio::test]
async fn native_opt_in_hooks_retain_the_fixed_installation_boundary() {
    let called = Arc::new(AtomicUsize::new(0));
    let hook_calls = called.clone();
    let channel = github_channel(GitHubChannelConfig {
        installation_id: Some(55),
        api: Some(empty_env_api(None)),
        credentials: Some(secret_credentials()),
        on_issue: Some(Arc::new(move |_, _| {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(None) })
        })),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "opened",
        "installation": {"id": 56},
        "issue": {"number": 5, "title": "foreign"},
    }));
    let (response, runtime) = fire_post(&channel, signed_request("issues", &payload)).await;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert_eq!(called.load(Ordering::SeqCst), 0);
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn environment_scope_filters_signed_routes_without_implicit_global_changes() {
    let env = MapEnv::new().with("GITHUB_INSTALLATION_ID", "55");
    let channel = github_channel(
        GitHubChannelConfig {
            bot_name: Some(GitHubBotName::value("bot")),
            credentials: Some(secret_credentials()),
            api: Some(empty_env_api(None)),
            ..Default::default()
        }
        .with_installation_scope_from_environment(&env)
        .unwrap(),
    );
    let payload = scoped_payload("issue_comment", Some(json!({"id":56})));
    let (response, runtime) = fire_post(&channel, signed_request("issue_comment", &payload)).await;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn installation_scope_preserves_existing_signed_form_encoded_webhooks() {
    let channel = installation_channel(false, Some(55));
    for id in [55, 56] {
        let payload = scoped_payload("issue_comment", Some(json!({"id": id})));
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("payload", &payload.to_string())
            .finish();
        let request = signed_request("issue_comment", &payload)
            .with_header("content-type", "application/x-www-form-urlencoded")
            .with_header(
                "x-hub-signature-256",
                &sign_github_webhook_body(&body, SECRET),
            )
            .with_body(body.into_bytes());
        let (response, runtime) = fire_post(&channel, request).await;
        assert_eq!(
            response.status,
            if id == 55 {
                StatusCode::OK
            } else {
                StatusCode::NOT_FOUND
            }
        );
        assert_eq!(runtime.sends().len(), usize::from(id == 55));
    }
}
