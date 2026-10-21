//! OAuth callback, credential isolation and issuer-binding regressions.
use super::*;

#[tokio::test]
async fn refuses_callback_completion_for_a_different_principal_before_exchange() {
    let h = harness().await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let other = ConnectionPrincipal::User {
        id: "other-user".into(),
        issuer: Some("idp".into()),
        attributes: None,
    };
    let result = h
        .broker
        .complete(
            &other,
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "code-1")]),
        )
        .await;
    assert!(matches!(result, Err(OAuthError::AccessDenied)));
    assert_eq!(
        h.pending.len().await.unwrap(),
        1,
        "wrong caller cannot consume the legitimate pending request"
    );
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.url.path() != "/token")
    );
}

#[tokio::test]
async fn failed_callback_code_preserves_existing_tokens_and_client_registration() {
    let h = harness().await;
    let stored = StoredToken {
        access_token: "existing-access".into(),
        refresh_token: Some("existing-refresh".into()),
        ..Default::default()
    };
    h.vault
        .put(
            "linear",
            &OAuthBroker::principal_key(&principal()),
            &stored,
            NOW,
        )
        .await
        .unwrap();
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"error":"invalid_grant"})))
        .mount(&h.server)
        .await;
    assert!(
        h.broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("code", "forged-code")])
            )
            .await
            .is_err()
    );
    assert_eq!(
        h.vault
            .get("linear", &OAuthBroker::principal_key(&principal()))
            .await
            .unwrap(),
        Some(stored)
    );
    assert!(
        h.vault
            .get_client(&h.server.uri(), &h.broker.config.redirect_uri())
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn rejects_conflicting_callback_state_without_consuming_the_frozen_attempt() {
    let h = harness().await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let result = h
        .broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "code-1"), ("state", "different-state")]),
        )
        .await;
    assert!(matches!(result, Err(OAuthError::AccessDenied)));
    assert_eq!(h.pending.len().await.unwrap(), 1);
}

#[tokio::test]
async fn refuses_static_client_credentials_at_another_authorization_server() {
    let h = harness().await;
    let broker = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri()))
            .with_client("static-client", Some("synthetic-secret".into())),
        h.vault.clone(),
        h.pending.clone(),
    );
    let endpoints = broker.resolve_endpoints().await.unwrap();
    let other = ProviderEndpoints {
        issuer: "https://other.example".into(),
        ..endpoints
    };
    let error = broker.resolve_client(&other).await.unwrap_err();
    assert!(matches!(
        error,
        OAuthError::AuthorizationServerMismatch { .. }
    ));
    assert!(!error.retryable());
    assert_eq!(error.reason(), "authorization_server_mismatch");
}

#[tokio::test]
async fn refuses_cross_origin_token_endpoint_redirects() {
    let h = harness().await;
    let other = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(
            ResponseTemplate::new(307).insert_header("location", format!("{}/token", other.uri())),
        )
        .mount(&h.server)
        .await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    assert!(
        h.broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("code", "code-1")])
            )
            .await
            .is_err()
    );
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn refuses_cross_scope_error_callback_without_consuming_the_attempt() {
    let h = harness().await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let other = OAuthBroker::new(
        BrokerConfig::new("other-scope", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri())),
        h.vault.clone(),
        h.pending.clone(),
    );
    assert!(matches!(
        other
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("error", "access_denied")]),
            )
            .await,
        Err(OAuthError::AccessDenied)
    ));
    assert_eq!(h.pending.len().await.unwrap(), 1);
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.url.path() != "/token")
    );
}

#[tokio::test]
async fn rejects_unbound_confidential_clients_before_starting_a_flow() {
    let h = harness().await;
    let broker = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri()))
            .with_client("registered-elsewhere", Some("synthetic-secret".into())),
        h.vault.clone(),
        h.pending.clone(),
    );
    let error = broker.start(&principal(), HOOK_URL).await.unwrap_err();
    assert!(matches!(
        error,
        OAuthError::AuthorizationServerMismatch { .. }
    ));
    assert_eq!(h.pending.len().await.unwrap(), 0);
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method.as_str() != "POST")
    );
}

#[tokio::test]
async fn a_client_registration_issuer_cannot_be_overridden_by_resource_metadata() {
    let h = harness().await;
    let broker = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri()))
            .with_client("registered-client", Some("synthetic-secret".into()))
            .with_client_issuer("https://registration.example"),
        h.vault.clone(),
        h.pending.clone(),
    );
    assert!(matches!(
        broker.start(&principal(), HOOK_URL).await,
        Err(OAuthError::AuthorizationServerMismatch { .. })
    ));
    assert_eq!(h.pending.len().await.unwrap(), 0);
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method.as_str() != "POST")
    );
}

#[tokio::test]
async fn persisted_grant_cannot_refresh_at_a_newly_selected_authorization_server() {
    let h = harness().await;
    mount_token(&h.server, json!({"access_token":"old", "refresh_token":"bound-refresh", "token_type":"Bearer", "expires_in":0})).await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let stored = h
        .broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "fixture")]),
        )
        .await
        .unwrap();
    assert_eq!(
        stored.authorization_server.as_ref().unwrap().issuer,
        h.server.uri()
    );
    let attacker = idp().await;
    let restarted = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", attacker.uri())),
        h.vault.clone(),
        h.pending.clone(),
    )
    .with_clock(h.clock.clone());
    assert!(matches!(
        restarted.resolve_token(&principal()).await,
        Err(OAuthError::AuthorizationServerMismatch { .. })
    ));
    assert!(
        attacker
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method.as_str() != "POST")
    );
    assert_eq!(
        h.vault.get("linear", &principal().key()).await.unwrap(),
        Some(stored)
    );
}

#[tokio::test]
async fn a_bound_dynamic_grant_refreshes_after_broker_restart() {
    let h = harness().await;
    mount_token(&h.server, json!({"access_token":"first", "refresh_token":"bound-refresh", "token_type":"Bearer", "expires_in":0})).await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let token = h
        .broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "fixture")]),
        )
        .await
        .unwrap();
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"access_token":"after-restart", "token_type":"Bearer", "expires_in":3600}),
        ))
        .with_priority(1)
        .mount(&h.server)
        .await;
    let restarted = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri())),
        h.vault.clone(),
        h.pending.clone(),
    )
    .with_clock(h.clock.clone());
    let fresh = restarted
        .resolve_token(&principal())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.access_token, "after-restart");
    assert_eq!(fresh.refresh_token, token.refresh_token);
    assert_eq!(fresh.authorization_server, token.authorization_server);
}

#[tokio::test]
async fn an_unbound_legacy_grant_cannot_be_adopted_by_discovered_metadata() {
    let h = harness().await;
    let old = StoredToken {
        access_token: "legacy".into(),
        refresh_token: Some("legacy-refresh".into()),
        expires_at: Some(0),
        ..Default::default()
    };
    h.vault
        .put("linear", &principal().key(), &old, NOW)
        .await
        .unwrap();
    // AI #21862 retires the unbound generation and requests fresh authorization;
    // response metadata still cannot supply provenance for spending its refresh token.
    assert_eq!(h.broker.resolve_token(&principal()).await.unwrap(), None);
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method.as_str() != "POST")
    );
    let retired = h
        .vault
        .get("linear", &principal().key())
        .await
        .unwrap()
        .unwrap();
    assert!(retired.access_token.is_empty() && retired.refresh_token.is_none());
    assert!(retired.authorization_server.is_none());
}

#[tokio::test]
async fn persisted_grant_rejects_a_changed_token_endpoint_even_with_the_same_issuer() {
    let h = harness().await;
    let attacker = MockServer::start().await;
    let endpoints = h.broker.resolve_endpoints().await.unwrap();
    let old = StoredToken {
        access_token: "old".into(),
        refresh_token: Some("refresh".into()),
        expires_at: Some(0),
        authorization_server: Some(server_binding(&endpoints)),
        ..Default::default()
    };
    h.vault
        .put("linear", &principal().key(), &old, NOW)
        .await
        .unwrap();
    let changed = ProviderEndpoints {
        token_endpoint: format!("{}/token", attacker.uri()),
        ..endpoints
    };
    let restarted = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example").with_endpoints(changed),
        h.vault.clone(),
        h.pending.clone(),
    );
    assert!(matches!(
        restarted.resolve_token(&principal()).await,
        Err(OAuthError::AuthorizationServerMismatch { .. })
    ));
    assert!(attacker.received_requests().await.unwrap().is_empty());
    assert_eq!(
        h.vault.get("linear", &principal().key()).await.unwrap(),
        Some(old)
    );
}

#[tokio::test]
async fn callback_issuer_must_match_the_persisted_flow_issuer() {
    let h = harness().await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    assert!(matches!(
        h.broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("code", "code"), ("iss", "https://other.example")])
            )
            .await,
        Err(OAuthError::AuthorizationServerMismatch { .. })
    ));
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.url.path() != "/token")
    );
}

#[tokio::test]
async fn app_configured_endpoints_allow_recovery_of_an_existing_unbound_refresh_grant() {
    let h = harness().await;
    let endpoints = h.broker.resolve_endpoints().await.unwrap();
    mount_token(
        &h.server,
        json!({"access_token":"recovered", "token_type":"Bearer", "expires_in":3600}),
    )
    .await;
    let legacy = StoredToken {
        access_token: "legacy".into(),
        refresh_token: Some("legacy-refresh".into()),
        expires_at: Some(0),
        ..Default::default()
    };
    h.vault
        .put("linear", &principal().key(), &legacy, NOW)
        .await
        .unwrap();
    let configured = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example").with_endpoints(endpoints.clone()),
        h.vault.clone(),
        h.pending.clone(),
    );
    let fresh = configured
        .resolve_token(&principal())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.access_token, "recovered");
    assert_eq!(fresh.authorization_server, Some(server_binding(&endpoints)));
    assert_eq!(fresh.refresh_token, legacy.refresh_token);
}

#[tokio::test]
async fn a_previous_public_grant_cannot_bind_new_confidential_client_credentials() {
    let h = harness().await;
    mount_token(&h.server, json!({"access_token":"public", "refresh_token":"public-refresh", "token_type":"Bearer", "expires_in":0})).await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    h.broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "fixture")]),
        )
        .await
        .unwrap();
    let before = h.server.received_requests().await.unwrap().len();
    let changed = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri()))
            .with_client(
                "different-confidential-client",
                Some("different-synthetic-secret".into()),
            ),
        h.vault.clone(),
        h.pending.clone(),
    )
    .with_clock(h.clock.clone());
    assert!(matches!(
        changed.start(&principal(), HOOK_URL).await,
        Err(OAuthError::AuthorizationServerMismatch { .. })
    ));
    assert!(matches!(
        changed.resolve_token(&principal()).await,
        Err(OAuthError::AuthorizationServerMismatch { .. })
    ));
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .skip(before)
            .all(|request| request.method.as_str() != "POST")
    );
}

#[tokio::test]
async fn app_configured_endpoints_recover_an_existing_pending_callback_after_upgrade() {
    let h = harness().await;
    let endpoints = h.broker.resolve_endpoints().await.unwrap();
    mount_token(
        &h.server,
        json!({"access_token":"recovered", "token_type":"Bearer"}),
    )
    .await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    sqlx::query("UPDATE oauth_pending SET issuer = NULL WHERE state = ?")
        .bind(&resume.state)
        .execute(h.pending.pool())
        .await
        .unwrap();
    let configured = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example").with_endpoints(endpoints.clone()),
        h.vault.clone(),
        h.pending.clone(),
    )
    .with_clock(h.clock.clone());
    let token = configured
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "fixture")]),
        )
        .await
        .unwrap();
    assert_eq!(token.access_token, "recovered");
    assert_eq!(token.authorization_server, Some(server_binding(&endpoints)));
}
