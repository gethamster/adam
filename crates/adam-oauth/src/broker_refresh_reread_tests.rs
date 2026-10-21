//! A refreshed generation may be retried once; a changed issuer never may be used.
use super::*;

#[derive(Clone, Copy)]
enum Replacement {
    ExpiredWinner,
    RejectedWinner,
    ForeignIssuer,
    ForeignEndpoint,
    Unbound,
}

#[tokio::test]
async fn expired_winner_is_reread_once_and_foreign_binding_is_never_retried() {
    for case in [
        Replacement::ExpiredWinner,
        Replacement::RejectedWinner,
        Replacement::ForeignIssuer,
        Replacement::ForeignEndpoint,
        Replacement::Unbound,
    ] {
        let h = harness().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let (started, seen) = tokio::sync::oneshot::channel();
        let (finish, release) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            let mut grants = vec![read_grant(&mut first).await];
            started.send(()).unwrap();
            release.await.unwrap();
            reply(
                &mut first,
                "400 Bad Request",
                r#"{"error":"invalid_grant"}"#,
            )
            .await;
            if matches!(
                case,
                Replacement::ExpiredWinner | Replacement::RejectedWinner
            ) {
                let (mut second, _) = listener.accept().await.unwrap();
                grants.push(read_grant(&mut second).await);
                if matches!(case, Replacement::RejectedWinner) {
                    reply(
                        &mut second,
                        "400 Bad Request",
                        r#"{"error":"invalid_grant"}"#,
                    )
                    .await;
                } else {
                    reply(&mut second,"200 OK",r#"{"access_token":"final-access","token_type":"Bearer","expires_in":3600}"#).await;
                }
            }
            grants
        });
        let config = BrokerConfig::new("linear", "https://agent.example")
            .with_client("client", None)
            .with_endpoints(ProviderEndpoints {
                issuer: issuer.clone(),
                authorization_endpoint: format!("{issuer}/authorize"),
                token_endpoint: format!("{issuer}/token"),
                ..Default::default()
            });
        h.vault
            .put(
                "linear",
                &principal().key(),
                &expired_generation(&issuer),
                NOW,
            )
            .await
            .unwrap();
        let broker = OAuthBroker::new(config, h.vault.clone(), h.pending.clone())
            .with_clock(h.clock.clone());
        let task = tokio::spawn(async move { broker.resolve_token(&principal()).await });
        bounded(seen).await.unwrap();
        let original_binding = expired_generation(&issuer).authorization_server;
        let binding = match case {
            Replacement::ForeignIssuer => Some(AuthorizationServerBinding {
                issuer: "https://other.example".into(),
                token_endpoint: "https://other.example/token".into(),
            }),
            Replacement::ForeignEndpoint => Some(AuthorizationServerBinding {
                issuer: issuer.clone(),
                token_endpoint: "https://other.example/token".into(),
            }),
            Replacement::Unbound => None,
            _ => original_binding,
        };
        // Reuse the access token deliberately: refresh token identity must also be compared.
        let replacement = StoredToken {
            refresh_token: Some("new-refresh".into()),
            authorization_server: binding,
            ..expired_generation(&issuer)
        };
        h.vault
            .put("linear", &principal().key(), &replacement, NOW)
            .await
            .unwrap();
        finish.send(()).unwrap();
        let result = bounded(task).await.unwrap();
        let grants = bounded(server).await.unwrap();
        assert!(grants[0].contains("refresh_token=old-refresh"));
        match case {
            Replacement::ExpiredWinner => {
                let token = result.unwrap().unwrap();
                assert_eq!(token.access_token, "final-access");
                assert_eq!(token.refresh_token.as_deref(), Some("new-refresh"));
                assert_eq!(grants.len(), 2);
                assert!(grants[1].contains("refresh_token=new-refresh"));
            }
            Replacement::RejectedWinner => {
                assert!(matches!(result, Err(OAuthError::Token(_))));
                assert_eq!(grants.len(), 2);
                assert!(grants[1].contains("refresh_token=new-refresh"));
                assert_eq!(
                    h.vault.get("linear", &principal().key()).await.unwrap(),
                    Some(replacement)
                );
            }
            _ => {
                assert!(matches!(
                    result,
                    Err(OAuthError::AuthorizationServerMismatch { .. })
                ));
                assert_eq!(grants.len(), 1);
                assert_eq!(
                    h.vault.get("linear", &principal().key()).await.unwrap(),
                    Some(replacement)
                );
            }
        }
    }
}
