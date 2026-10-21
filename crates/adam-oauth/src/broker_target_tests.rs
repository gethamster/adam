//! Response-selected endpoints must not expand the configured local OAuth origin.
use super::*;

async fn advertise_endpoint(h: &Harness, field: &str, destination: &str) {
    let uri = h.server.uri();
    let mut metadata = json!({
        "issuer": uri,
        "authorization_endpoint": format!("{uri}/authorize"),
        "token_endpoint": format!("{uri}/token"),
        "registration_endpoint": format!("{uri}/register"),
    });
    metadata[field] = destination.into();
    Mock::given(method("GET"))
        .and(path("/.well-known/oauth-authorization-server"))
        .respond_with(ResponseTemplate::new(200).set_body_json(metadata))
        .with_priority(1)
        .mount(&h.server)
        .await;
}

#[tokio::test]
async fn metadata_cannot_send_registration_to_another_private_origin() {
    let h = harness().await;
    let other = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"client_id":"foreign"})))
        .mount(&other)
        .await;
    advertise_endpoint(
        &h,
        "registration_endpoint",
        &format!("{}/register", other.uri()),
    )
    .await;
    let endpoints = h.broker.resolve_endpoints().await.unwrap();
    assert_eq!(
        endpoints.registration_endpoint,
        Some(format!("{}/register", other.uri()))
    );
    let result = h.broker.resolve_client(&endpoints).await;
    assert!(
        result.is_err(),
        "metadata must not authorize a private destination"
    );
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn metadata_cannot_send_code_and_pkce_to_another_private_origin() {
    let h = harness().await;
    let other = MockServer::start().await;
    mount_token(
        &other,
        json!({"access_token":"foreign", "token_type":"Bearer"}),
    )
    .await;
    advertise_endpoint(&h, "token_endpoint", &format!("{}/token", other.uri())).await;
    assert_eq!(
        h.broker.resolve_endpoints().await.unwrap().token_endpoint,
        format!("{}/token", other.uri())
    );
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let result = h
        .broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "synthetic-private-code")]),
        )
        .await;
    assert!(
        result.is_err(),
        "metadata must not send a grant to a private destination"
    );
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn metadata_cannot_send_refresh_token_to_another_private_origin() {
    let h = harness().await;
    let other = MockServer::start().await;
    mount_token(
        &other,
        json!({"access_token":"foreign", "token_type":"Bearer"}),
    )
    .await;
    advertise_endpoint(&h, "token_endpoint", &format!("{}/token", other.uri())).await;
    let endpoints = h.broker.resolve_endpoints().await.unwrap();
    assert_eq!(endpoints.token_endpoint, format!("{}/token", other.uri()));
    h.vault
        .put(
            "linear",
            &OAuthBroker::principal_key(&principal()),
            &StoredToken {
                access_token: "expired".into(),
                refresh_token: Some("synthetic-refresh".into()),
                expires_at: Some(NOW - 1),
                authorization_server: Some(server_binding(&endpoints)),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap();
    assert!(h.broker.resolve_token(&principal()).await.is_err());
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn cross_port_private_authorization_server_requires_explicit_origin() {
    let h = harness().await;
    let other = idp().await;
    Mock::given(method("GET"))
        .and(path("/.well-known/oauth-protected-resource/mcp"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"authorization_servers":[other.uri()]})),
        )
        .with_priority(1)
        .mount(&h.server)
        .await;
    assert!(h.broker.resolve_endpoints().await.is_err());
    assert!(other.received_requests().await.unwrap().is_empty());
    let broker = OAuthBroker::new(h.broker.config.clone(), h.vault.clone(), h.pending.clone())
        .with_http_transport(
            crate::OAuthHttpClient::new()
                .with_configured_origin(&other.uri())
                .unwrap(),
        );
    assert_eq!(
        broker.resolve_endpoints().await.unwrap().issuer,
        other.uri()
    );
    assert_eq!(other.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn explicit_private_origin_allows_grant_but_pending_does_not_restore_revoked_trust() {
    let h = harness().await;
    let other = MockServer::start().await;
    mount_token(
        &other,
        json!({"access_token":"local-access", "token_type":"Bearer"}),
    )
    .await;
    advertise_endpoint(&h, "token_endpoint", &format!("{}/token", other.uri())).await;
    let broker = OAuthBroker::new(h.broker.config.clone(), h.vault.clone(), h.pending.clone())
        .with_http_transport(
            crate::OAuthHttpClient::new()
                .with_configured_origin(&other.uri())
                .unwrap(),
        )
        .with_clock(h.clock.clone());
    let (_, resume) = broker.start(&principal(), HOOK_URL).await.unwrap();
    let params = callback(&[("code", "synthetic-code")]);
    assert_eq!(
        broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &params
            )
            .await
            .unwrap()
            .access_token,
        "local-access"
    );
    let (_, resume) = broker.start(&principal(), HOOK_URL).await.unwrap();
    let current = OAuthBroker::new(h.broker.config.clone(), h.vault.clone(), h.pending.clone())
        .with_clock(h.clock.clone());
    assert!(
        current
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &params
            )
            .await
            .is_err()
    );
    assert_eq!(
        other.received_requests().await.unwrap().len(),
        1,
        "pending target cannot recreate removed origin authority"
    );
}
