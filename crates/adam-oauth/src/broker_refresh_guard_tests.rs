//! Exact post-CAS-loss recovery state; the SQL race itself is tested in vault_generation.
use super::*;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

#[tokio::test]
async fn same_generation_rewrite_after_lost_cas_is_not_spent_again() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"access_token":"must-not-refresh-old-grant","token_type":"Bearer","expires_in":3600}))).mount(&server).await;
    let pool = crate::db::open_in_memory().await.unwrap();
    let vault = Arc::new(TokenVault::new(
        pool.clone(),
        crate::VaultKey::derive("synthetic-key"),
    ));
    let pending = Arc::new(PendingStore::new(pool));
    let endpoints = ProviderEndpoints {
        issuer: server.uri(),
        authorization_endpoint: format!("{}/authorize", server.uri()),
        token_endpoint: format!("{}/token", server.uri()),
        ..Default::default()
    };
    let binding = server_binding(&endpoints);
    let rejected = StoredToken {
        access_token: "rejected-access".into(),
        refresh_token: Some("rejected-refresh".into()),
        expires_at: Some(0),
        authorization_server: Some(binding.clone()),
        ..Default::default()
    };
    vault.put("scope", "user", &rejected, 1).await.unwrap();
    // A concurrent rewrite creates a new encrypted row but the same credential identity.
    // Exercise expired and nominally-live rewrites: neither may reuse rejected material.
    for expiry in [0, u64::MAX] {
        vault
            .put(
                "scope",
                "user",
                &StoredToken {
                    expires_at: Some(expiry),
                    ..rejected.clone()
                },
                2,
            )
            .await
            .unwrap();
        let broker = OAuthBroker::new(
            BrokerConfig::new("scope", "https://agent.example")
                .with_endpoints(endpoints.clone())
                .with_client("client", None),
            vault.clone(),
            pending.clone(),
        );
        assert_eq!(
            broker
                .resolve_refresh_generation("user", Some(binding.clone()), Some(rejected.clone()))
                .await
                .unwrap(),
            None
        );
        let stored = vault.get("scope", "user").await.unwrap().unwrap();
        assert!(stored.access_token.is_empty() && stored.refresh_token.is_none());
        assert_eq!(stored.authorization_server, Some(binding.clone()));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
