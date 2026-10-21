//! Native follow-up: a successful old refresh cannot replace a later callback grant.
use super::*;

fn broker(h: &Harness, issuer: &str) -> OAuthBroker {
    OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_client("client", None)
            .with_endpoints(ProviderEndpoints {
                issuer: issuer.into(),
                authorization_endpoint: format!("{issuer}/authorize"),
                token_endpoint: format!("{issuer}/token"),
                ..Default::default()
            }),
        h.vault.clone(),
        h.pending.clone(),
    )
    .with_clock(h.clock.clone())
}

#[tokio::test]
async fn delayed_successful_refresh_preserves_another_brokers_completed_callback() {
    let h = harness().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let (started, seen) = tokio::sync::oneshot::channel();
    let (finish, release) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut refresh, _) = listener.accept().await.unwrap();
        let first = read_grant(&mut refresh).await;
        started.send(()).unwrap();
        let (mut code, _) = listener.accept().await.unwrap();
        let second = read_grant(&mut code).await;
        reply(&mut code, "200 OK", r#"{"access_token":"callback-winner","refresh_token":"callback-refresh","token_type":"Bearer","expires_in":3600}"#).await;
        release.await.unwrap();
        reply(&mut refresh, "200 OK", r#"{"access_token":"obsolete-refresh-success","refresh_token":"obsolete-rotation","token_type":"Bearer","expires_in":3600}"#).await;
        [first, second]
    });
    let config = BrokerConfig::new("linear", "https://agent.example")
        .with_client("client", None)
        .with_endpoints(ProviderEndpoints {
            issuer: issuer.clone(),
            authorization_endpoint: format!("{issuer}/authorize"),
            token_endpoint: format!("{issuer}/token"),
            ..Default::default()
        });
    let first = OAuthBroker::new(config.clone(), h.vault.clone(), h.pending.clone())
        .with_clock(h.clock.clone());
    let second =
        OAuthBroker::new(config, h.vault.clone(), h.pending.clone()).with_clock(h.clock.clone());
    let (_, resume) = second.start(&principal(), HOOK_URL).await.unwrap();
    h.vault
        .put(
            "linear",
            &principal().key(),
            &expired_generation(&issuer),
            NOW,
        )
        .await
        .unwrap();
    let refreshing = tokio::spawn(async move { first.resolve_token(&principal()).await });
    bounded(seen).await.unwrap();
    let winner = bounded(second.complete(
        &principal(),
        Some(&serde_json::to_value(resume).unwrap()),
        &callback(&[("code", "synthetic-callback-code")]),
    ))
    .await
    .unwrap();
    finish.send(()).unwrap();
    let result = bounded(refreshing).await.unwrap().unwrap();
    let requests = bounded(server).await.unwrap();
    assert_eq!(
        result,
        Some(winner.clone()),
        "old successful refresh must reread callback winner"
    );
    assert_eq!(
        h.vault.get("linear", &principal().key()).await.unwrap(),
        Some(winner)
    );
    assert!(
        requests[0].contains("grant_type=refresh_token")
            && requests[0].contains("refresh_token=old-refresh")
    );
    assert!(requests[1].contains("grant_type=authorization_code"));
}

#[tokio::test]
async fn delayed_success_cannot_resurrect_revoked_or_rebound_credentials_or_replay_refresh() {
    for scenario in [
        "deleted", "retired", "issuer", "endpoint", "unbound", "expired",
    ] {
        let h = harness().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let (started, seen) = tokio::sync::oneshot::channel();
        let (finish, release) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let grant = read_grant(&mut socket).await;
            started.send(()).unwrap();
            release.await.unwrap();
            reply(&mut socket, "200 OK", r#"{"access_token":"obsolete-success","refresh_token":"obsolete-rotation","token_type":"Bearer","expires_in":3600}"#).await;
            // The listener remains alive until the resolve finishes, so an accidental
            // second refresh would be observable as a stalled unexpected request.
            (listener, grant)
        });
        let original = expired_generation(&issuer);
        h.vault
            .put("linear", &principal().key(), &original, NOW)
            .await
            .unwrap();
        let b = broker(&h, &issuer);
        let refreshing = tokio::spawn(async move { b.resolve_token(&principal()).await });
        bounded(seen).await.unwrap();
        let replacement = match scenario {
            "deleted" => None,
            "retired" => Some(StoredToken {
                access_token: String::new(),
                refresh_token: None,
                ..original.clone()
            }),
            "issuer" => Some(StoredToken {
                access_token: "new".into(),
                expires_at: None,
                authorization_server: Some(AuthorizationServerBinding {
                    issuer: "https://other.example".into(),
                    token_endpoint: format!("{issuer}/token"),
                }),
                ..original.clone()
            }),
            "endpoint" => Some(StoredToken {
                access_token: "new".into(),
                expires_at: None,
                authorization_server: Some(AuthorizationServerBinding {
                    issuer: issuer.clone(),
                    token_endpoint: format!("{issuer}/other-token"),
                }),
                ..original.clone()
            }),
            "unbound" => Some(StoredToken {
                access_token: "new".into(),
                expires_at: None,
                authorization_server: None,
                ..original.clone()
            }),
            "expired" => Some(StoredToken {
                access_token: "new-expired".into(),
                refresh_token: Some("new-refresh".into()),
                ..original.clone()
            }),
            _ => unreachable!(),
        };
        if let Some(token) = &replacement {
            h.vault
                .put("linear", &principal().key(), token, NOW)
                .await
                .unwrap();
        } else {
            assert!(h.vault.delete("linear", &principal().key()).await.unwrap());
        }
        finish.send(()).unwrap();
        let result = bounded(refreshing).await.unwrap();
        let (listener, request) = bounded(server).await.unwrap();
        if matches!(scenario, "deleted" | "retired") {
            assert_eq!(result.unwrap(), None, "{scenario}");
        } else {
            assert!(result.is_err(), "must fence {scenario}: {result:?}");
        }
        assert_eq!(
            h.vault.get("linear", &principal().key()).await.unwrap(),
            replacement,
            "{scenario}"
        );
        assert!(request.contains("refresh_token=old-refresh"));
        // No transport request remains queued after the resolve completed.
        let mut accept = Box::pin(listener.accept());
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(
                accept.as_mut().poll(cx).is_pending()
            ))
            .await
        );
    }
}
