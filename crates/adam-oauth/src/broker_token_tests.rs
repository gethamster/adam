//! Token-vault serving, refresh and broker projection regressions.
use super::*;

#[tokio::test]
async fn serves_a_live_credential_from_the_vault() {
    let harness = harness().await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                expires_at: Some(NOW + 3_600_000),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    let token = harness
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await
        .expect("a token");
    assert_eq!(token.token, "at-1");
}

#[tokio::test]
async fn refreshes_an_expired_credential() {
    let harness = harness().await;
    mount_token(
        &harness.server,
        json!({ "access_token": "at-2", "token_type": "Bearer", "expires_in": 3600 }),
    )
    .await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                refresh_token: Some("rt-1".into()),
                authorization_server: Some(AuthorizationServerBinding {
                    issuer: harness.server.uri(),
                    token_endpoint: format!("{}/token", harness.server.uri()),
                }),
                expires_at: Some(NOW - 1),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");

    let token = harness
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await
        .expect("a token");
    assert_eq!(token.token, "at-2");

    let stored = harness
        .vault
        .get("linear", &principal().key())
        .await
        .expect("read")
        .expect("a token");
    assert_eq!(
        stored.refresh_token.as_deref(),
        Some("rt-1"),
        "a provider that does not rotate the refresh token keeps the original"
    );
}

#[tokio::test]
async fn refreshes_once_for_concurrent_callers() {
    let harness = Arc::new(harness().await);
    let exchanges = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = Arc::clone(&exchanges);
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(move |_request: &Request| {
            let index = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            ResponseTemplate::new(200).set_body_json(json!({
                "access_token": format!("at-{index}"),
                "token_type": "Bearer",
                "expires_in": 3600,
            }))
        })
        .mount(&harness.server)
        .await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-0".into(),
                refresh_token: Some("rt-1".into()),
                authorization_server: Some(AuthorizationServerBinding {
                    issuer: harness.server.uri(),
                    token_endpoint: format!("{}/token", harness.server.uri()),
                }),
                expires_at: Some(NOW - 1),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");

    let mut handles = Vec::new();
    for _ in 0..6 {
        let harness = Arc::clone(&harness);
        handles.push(tokio::spawn(async move {
            harness
                .broker
                .resolve_token(&principal())
                .await
                .expect("a token")
                .expect("a token")
                .access_token
        }));
    }
    let mut tokens = Vec::new();
    for handle in handles {
        tokens.push(handle.await.expect("joined"));
    }

    assert_eq!(exchanges.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(tokens.iter().all(|token| token == "at-1"), "{tokens:?}");
}

#[tokio::test]
async fn reports_required_when_an_expired_credential_has_no_refresh_token() {
    let harness = harness().await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                expires_at: Some(NOW - 1),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    assert!(
        harness
            .broker
            .resolve_token(&principal())
            .await
            .expect("resolved")
            .is_none()
    );
}

#[tokio::test]
async fn keeps_two_principals_apart() {
    let harness = harness().await;
    let other = ConnectionPrincipal::User {
        id: "u2".into(),
        issuer: Some("idp".into()),
        attributes: None,
    };
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "u1-token".into(),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    assert_eq!(
        harness
            .broker
            .resolve_token(&principal())
            .await
            .expect("resolved")
            .map(|token| token.access_token),
        Some("u1-token".to_string())
    );
    assert!(
        harness
            .broker
            .resolve_token(&other)
            .await
            .expect("resolved")
            .is_none()
    );
}

#[tokio::test]
async fn evicts_only_the_named_principal() {
    let harness = harness().await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    harness
        .broker
        .evict(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await;
    assert!(
        harness
            .vault
            .get("linear", &principal().key())
            .await
            .expect("read")
            .is_none()
    );
}

// --- the Authorization contract ---

#[tokio::test]
async fn is_an_interactive_user_scoped_strategy() {
    let harness = harness().await;
    assert_eq!(harness.broker.credential_owner(), CredentialOwner::User);
    assert_eq!(harness.broker.display_name(), Some("Linear"));
    assert!(harness.broker.interactive().is_some());
}

#[tokio::test]
async fn drives_the_whole_flow_through_the_authorization_trait() {
    let harness = harness().await;
    let started = harness
        .broker
        .start_authorization(
            TokenRequest {
                principal: principal(),
                connection: ConnectionAuthorizationContext::default(),
            },
            HOOK_URL.to_string(),
        )
        .await
        .expect("started");
    let resume = started.resume.clone().expect("a resume value");
    let state = serde_json::from_value::<BrokerResume>(resume.clone())
        .expect("a resume value")
        .state;

    mount_token(
        &harness.server,
        json!({ "access_token": "at-1", "token_type": "Bearer", "expires_in": 3600 }),
    )
    .await;

    let token = harness
        .broker
        .complete_authorization(CompleteAuthorizationRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
            callback_url: HOOK_URL.into(),
            resume: Some(resume),
            callback: AuthorizationCallback {
                params: callback(&[("code", "abc"), ("state", &state)]),
                method: "GET".into(),
                body: None,
            },
        })
        .await
        .expect("completed");
    assert_eq!(token.token, "at-1");

    let served = harness
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await
        .expect("a token");
    assert_eq!(served.token, "at-1");
}

// --- helpers ---

#[test]
fn projects_a_raw_token_response() {
    let token = stored_token_from_response(
        &json!({
            "access_token": "at",
            "refresh_token": "rt",
            "expires_in": 60,
            "scope": "read",
            "token_type": "Bearer",
        }),
        1_000,
    )
    .expect("a token");
    assert_eq!(token.access_token, "at");
    assert_eq!(token.refresh_token.as_deref(), Some("rt"));
    assert_eq!(token.expires_at, Some(61_000));
    assert_eq!(token.scope.as_deref(), Some("read"));
}

#[test]
fn rejects_a_token_response_without_an_access_token() {
    let error =
        stored_token_from_response(&json!({ "token_type": "Bearer" }), 0).expect_err("rejected");
    assert!(error.to_string().contains("no access_token"), "{error}");
}

#[test]
fn formats_an_iso_8601_expiry() {
    assert_eq!(to_iso8601(0), "1970-01-01T00:00:00.000Z");
}

#[test]
fn derives_the_redirect_from_the_public_url() {
    assert_eq!(
        BrokerConfig::new("linear", "https://agent.example/").redirect_uri(),
        "https://agent.example/eve/v1/oauth/callback"
    );
}
