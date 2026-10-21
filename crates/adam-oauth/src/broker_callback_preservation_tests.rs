//! AI #22065 callback half: failure never invalidates an existing or concurrent grant.
use super::*;

#[tokio::test]
async fn rejected_code_preserves_existing_newer_or_absent_credential_without_retry() {
    for generation in [Some("existing"), Some("newer"), None] {
        let h = harness().await;
        let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
        let stored = generation.map(|value| StoredToken {
            access_token: value.into(),
            refresh_token: Some(format!("{value}-refresh")),
            authorization_server: expired_generation(&h.server.uri()).authorization_server,
            ..Default::default()
        });
        if let Some(token) = &stored {
            h.vault
                .put("linear", &principal().key(), token, NOW)
                .await
                .unwrap();
        }
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(json!({"error":"invalid_grant"})),
            )
            .mount(&h.server)
            .await;
        assert!(
            h.broker
                .complete(
                    &principal(),
                    Some(&serde_json::to_value(resume).unwrap()),
                    &callback(&[("code", "rejected-synthetic-code")])
                )
                .await
                .is_err()
        );
        assert_eq!(
            h.vault.get("linear", &principal().key()).await.unwrap(),
            stored
        );
        let requests = h.server.received_requests().await.unwrap();
        let posts: Vec<_> = requests
            .iter()
            .filter(|r| r.url.path() == "/token")
            .collect();
        assert_eq!(posts.len(), 1);
        assert!(String::from_utf8_lossy(&posts[0].body).contains("grant_type=authorization_code"));
        assert_eq!(
            h.pending.len().await.unwrap(),
            0,
            "failed code never starts a replacement attempt"
        );
        assert!(
            h.vault
                .get_client(&h.server.uri(), &h.broker.config.redirect_uri())
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn rejected_inflight_code_cannot_erase_tokens_saved_by_another_broker() {
    let h = harness().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = format!("http://{}", listener.local_addr().unwrap());
    let (started, seen) = tokio::sync::oneshot::channel();
    let (finish, release) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let grant = read_grant(&mut socket).await;
        started.send(()).unwrap();
        release.await.unwrap();
        reply(
            &mut socket,
            "400 Bad Request",
            r#"{"error":"invalid_grant"}"#,
        )
        .await;
        grant
    });
    let endpoints = ProviderEndpoints {
        issuer: h.server.uri(),
        authorization_endpoint: format!("{}/authorize", h.server.uri()),
        token_endpoint: format!("{target}/token"),
        ..Default::default()
    };
    let broker = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_endpoints(endpoints.clone())
            .with_client("client", None),
        h.vault.clone(),
        h.pending.clone(),
    )
    .with_clock(h.clock.clone());
    let (_, resume) = broker.start(&principal(), HOOK_URL).await.unwrap();
    let pending = tokio::spawn(async move {
        broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("code", "synthetic-old-code")]),
            )
            .await
    });
    bounded(seen).await.unwrap();
    let winner = StoredToken {
        access_token: "concurrent-new-access".into(),
        refresh_token: Some("concurrent-new-refresh".into()),
        authorization_server: Some(server_binding(&endpoints)),
        ..Default::default()
    };
    h.vault
        .put("linear", &principal().key(), &winner, NOW)
        .await
        .unwrap();
    finish.send(()).unwrap();
    assert!(bounded(pending).await.unwrap().is_err());
    let grant = bounded(server).await.unwrap();
    assert!(grant.contains("grant_type=authorization_code"));
    assert_eq!(
        h.vault.get("linear", &principal().key()).await.unwrap(),
        Some(winner)
    );
}
