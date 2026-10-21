//! Recovery metadata survives existing-format encrypted database reopen.
use super::*;

struct DatabaseDirectory(std::path::PathBuf);
impl Drop for DatabaseDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn legacy_row_retirement_reopens_and_keeps_issuer_fence_for_new_authorization() {
    for change_server in [false, true] {
        let h = harness().await;
        let other = idp().await;
        let root = std::env::temp_dir().join(format!(
            "adam-oauth-refresh-{}",
            crate::pkce::random_token(16)
        ));
        std::fs::create_dir(&root).unwrap();
        let _cleanup = DatabaseDirectory(root.clone());
        let db = root.join("oauth.sqlite");
        let pool = crate::db::open_database(db.to_str().unwrap())
            .await
            .unwrap();
        let key = VaultKey::derive("synthetic-reopen-key");
        let vault = Arc::new(TokenVault::new(pool.clone(), key.clone()));
        let pending = Arc::new(PendingStore::new(pool.clone()));
        // Exact pre-binding JSON fields: no new schema/version marker or issuer member.
        let (nonce,ciphertext)=key.seal(&json!({"accessToken":"old-access","refreshToken":"old-refresh","expiresAt":NOW-1,"tokenType":"Bearer"})).unwrap();
        sqlx::query("INSERT INTO oauth_tokens(scope,principal_key,nonce,ciphertext,expires_at,updated_at) VALUES(?,?,?,?,?,?)")
            .bind("linear").bind(principal().key()).bind(nonce).bind(ciphertext).bind((NOW-1)as i64).bind(NOW as i64).execute(&pool).await.unwrap();
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(json!({"error":"invalid_grant"})),
            )
            .mount(&h.server)
            .await;
        let configured = BrokerConfig::new("linear", "https://agent.example")
            .with_client("client", None)
            .with_endpoints(ProviderEndpoints {
                issuer: h.server.uri(),
                authorization_endpoint: format!("{}/authorize", h.server.uri()),
                token_endpoint: format!("{}/token", h.server.uri()),
                ..Default::default()
            });
        let broker = OAuthBroker::new(configured, vault.clone(), pending.clone())
            .with_clock(h.clock.clone());
        assert_eq!(broker.resolve_token(&principal()).await.unwrap(), None);
        drop((broker, vault, pending));
        pool.close().await;
        let pool = crate::db::open_database(db.to_str().unwrap())
            .await
            .unwrap();
        let vault = Arc::new(TokenVault::new(pool.clone(), key.clone()));
        let pending = Arc::new(PendingStore::new(pool.clone()));
        let retired = vault
            .get("linear", &principal().key())
            .await
            .unwrap()
            .unwrap();
        assert!(
            retired.access_token.is_empty()
                && retired.refresh_token.is_none()
                && retired.is_expired(NOW, 0)
        );
        assert_eq!(
            retired.authorization_server,
            expired_generation(&h.server.uri()).authorization_server
        );
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct OlderReader {
            access_token: String,
            refresh_token: Option<String>,
            expires_at: Option<u64>,
        }
        let (nonce, ciphertext): (Vec<u8>, Vec<u8>) = sqlx::query_as(
            "SELECT nonce,ciphertext FROM oauth_tokens WHERE scope=? AND principal_key=?",
        )
        .bind("linear")
        .bind(principal().key())
        .fetch_one(&pool)
        .await
        .unwrap();
        let legacy: OlderReader = key.open(&nonce, &ciphertext).unwrap();
        assert!(
            legacy.access_token.is_empty()
                && legacy.refresh_token.is_none()
                && legacy.expires_at == Some(0)
        );
        if change_server {
            Mock::given(method("GET"))
                .and(path("/.well-known/oauth-protected-resource/mcp"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"authorization_servers":[other.uri()]})),
                )
                .with_priority(1)
                .mount(&h.server)
                .await;
        }
        let config = BrokerConfig::new("linear", "https://agent.example")
            .with_client("client", None)
            .with_resource(format!("{}/mcp", h.server.uri()));
        let transport = crate::OAuthHttpClient::new()
            .with_configured_origin(&other.uri())
            .unwrap();
        let broker = OAuthBroker::new(config, vault.clone(), pending.clone())
            .with_http_transport(transport)
            .with_clock(h.clock.clone());
        assert_eq!(broker.resolve_token(&principal()).await.unwrap(), None);
        let started = broker.start(&principal(), HOOK_URL).await;
        if change_server {
            assert!(matches!(
                started,
                Err(OAuthError::AuthorizationServerMismatch { .. })
            ));
            assert_eq!(pending.len().await.unwrap(), 0);
            assert!(
                other
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .all(|r| r.method == "GET")
            );
        } else {
            let (_, resume) = started.unwrap();
            Mock::given(method("POST"))
                .and(path("/token"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(
                        json!({"access_token":"reopened-code","token_type":"Bearer"}),
                    ),
                )
                .with_priority(1)
                .mount(&h.server)
                .await;
            assert_eq!(
                broker
                    .complete(
                        &principal(),
                        Some(&serde_json::to_value(resume).unwrap()),
                        &callback(&[("code", "synthetic-new-code")])
                    )
                    .await
                    .unwrap()
                    .access_token,
                "reopened-code"
            );
        }
        drop((broker, vault, pending));
        pool.close().await;
    }
}

#[tokio::test]
async fn unbound_legacy_generation_requires_sign_in_without_refreshing_or_inventing_pin() {
    let h = harness().await;
    h.vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                authorization_server: None,
                ..expired_generation(&h.server.uri())
            },
            NOW,
        )
        .await
        .unwrap();
    assert_eq!(h.broker.resolve_token(&principal()).await.unwrap(), None);
    let retired = h
        .vault
        .get("linear", &principal().key())
        .await
        .unwrap()
        .unwrap();
    assert!(retired.access_token.is_empty() && retired.refresh_token.is_none());
    assert!(retired.authorization_server.is_none());
    h.broker.start(&principal(), HOOK_URL).await.unwrap();
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.url.path() != "/token")
    );
}
