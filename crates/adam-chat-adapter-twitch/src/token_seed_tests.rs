//! Chat #1005's configured-refresh binding, with explicit recovery of native legacy records.
use crate::{LegacyUserTokenResolution, TwitchAdapter, TwitchAdapterConfig, TwitchError};
use adam_chat_adapter::{Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, StateAdapter};
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_string_contains, method, path},
};

fn config(server: &MockServer, seed: &str) -> TwitchAdapterConfig {
    TwitchAdapterConfig {
        client_id: "client-test".into(),
        client_secret: "secret-test".into(),
        webhook_secret: "event-secret-test".into(),
        bot_user_id: "7".into(),
        user_name: "helper".into(),
        api_url: Some(server.uri() + "/helix"),
        auth_url: Some(server.uri() + "/oauth2"),
        user_access_token: None,
        refresh_token: Some(seed.into()),
        encryption_key: None,
    }
}
async fn initialized(
    config: TwitchAdapterConfig,
    state: Arc<dyn StateAdapter>,
) -> Arc<TwitchAdapter> {
    let adapter = Arc::new(TwitchAdapter::new(config).unwrap());
    adapter
        .initialize(Chat::new(ChatConfig {
            user_name: "helper".into(),
            adapters: [("twitch".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
            state,
            concurrency: Concurrency::Sequential,
        }))
        .await
        .unwrap();
    adapter
}
fn legacy(refresh: &str) -> Value {
    json!({"access_token":"cached-test","expires_at":chrono::Utc::now().timestamp()+3600,"refresh_token":refresh})
}
fn seed(value: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

#[tokio::test]
async fn new_records_bind_the_configured_seed_and_a_new_seed_never_reuses_old_tokens() {
    let server = MockServer::start().await;
    let state = Arc::new(MemoryState::new());
    for (refresh, access) in [
        ("first-seed", "first-access"),
        ("second-seed", "second-access"),
    ] {
        Mock::given(method("POST"))
            .and(path("/oauth2/token"))
            .and(body_string_contains(format!("refresh_token={refresh}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"access_token":access,"expires_in":3600,"refresh_token":"rotated-test"}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let adapter = initialized(config(&server, refresh), state.clone()).await;
        assert_eq!(adapter.token(true, None).await.unwrap(), access);
        assert_eq!(
            state.get(&adapter.token_key(true)).await.unwrap().unwrap()["seed"],
            seed(refresh)
        );
    }
}

#[tokio::test]
async fn exact_legacy_refresh_proof_is_bound_atomically_without_changing_the_namespace() {
    let server = MockServer::start().await;
    let state = Arc::new(MemoryState::new());
    let adapter = initialized(config(&server, "initial-test"), state.clone()).await;
    let key = adapter.token_key(true);
    state.set(&key, legacy("initial-test")).await.unwrap();
    assert_eq!(adapter.token(true, None).await.unwrap(), "cached-test");
    assert_eq!(
        state.get(&key).await.unwrap().unwrap()["seed"],
        seed("initial-test")
    );
    assert!(adapter.inspect_legacy_user_token().await.unwrap().is_none());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn unproven_rotated_legacy_tokens_are_held_intact_until_explicit_host_reconciliation() {
    let server = MockServer::start().await;
    let state = Arc::new(MemoryState::new());
    let adapter = initialized(config(&server, "initial-test"), state.clone()).await;
    let key = adapter.token_key(true);
    let original = legacy("rotated-test");
    state.set(&key, original.clone()).await.unwrap();
    assert!(matches!(
        adapter.token(true, None).await,
        Err(TwitchError::LegacyTokenReconciliationRequired)
    ));
    assert_eq!(state.get(&key).await.unwrap(), Some(original.clone()));
    let record = adapter.inspect_legacy_user_token().await.unwrap().unwrap();
    assert_eq!(record.fingerprint().len(), 64);
    adapter
        .reconcile_legacy_user_token(record, LegacyUserTokenResolution::Adopt)
        .await
        .unwrap();
    assert_eq!(adapter.token(true, None).await.unwrap(), "cached-test");
    assert_eq!(
        state.get(&key).await.unwrap().unwrap()["refresh_token"],
        "rotated-test"
    );
    state.set(&key, original).await.unwrap();
    let record = adapter.inspect_legacy_user_token().await.unwrap().unwrap();
    adapter
        .reconcile_legacy_user_token(record, LegacyUserTokenResolution::Discard)
        .await
        .unwrap();
    assert!(state.get(&key).await.unwrap().is_none());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn host_reconciliation_rejects_changed_heads_exact_scopes_seeds_and_state_owners() {
    let server = MockServer::start().await;
    let state = Arc::new(MemoryState::new());
    let adapter = initialized(config(&server, "initial-test"), state.clone()).await;
    let key = adapter.token_key(true);
    state.set(&key, legacy("rotated-test")).await.unwrap();
    let stale = adapter.inspect_legacy_user_token().await.unwrap().unwrap();
    let latest = legacy("newer-rotation");
    state.set(&key, latest.clone()).await.unwrap();
    assert!(matches!(
        adapter
            .reconcile_legacy_user_token(stale, LegacyUserTokenResolution::Discard)
            .await,
        Err(TwitchError::TokenRecordChanged)
    ));
    assert_eq!(state.get(&key).await.unwrap(), Some(latest.clone()));
    for kind in ["issuer", "client", "bot", "seed", "state", "encryption"] {
        let record = adapter.inspect_legacy_user_token().await.unwrap().unwrap();
        let mut other = config(&server, "initial-test");
        let other_state = if kind == "state" {
            Arc::new(MemoryState::new())
        } else {
            state.clone()
        };
        match kind {
            "issuer" => other.auth_url = Some(server.uri() + "/another-issuer"),
            "client" => other.client_id = "another-client".into(),
            "bot" => other.bot_user_id = "99".into(),
            "seed" => other.refresh_token = Some("another-seed".into()),
            "encryption" => other.encryption_key = Some([7; 32]),
            _ => {}
        }
        let other = initialized(other, other_state.clone()).await;
        if kind == "state" {
            other_state
                .set(&other.token_key(true), latest.clone())
                .await
                .unwrap();
        }
        assert!(matches!(
            other
                .reconcile_legacy_user_token(record, LegacyUserTokenResolution::Adopt)
                .await,
            Err(TwitchError::InvalidTokenReconciliationScope)
        ));
        assert_eq!(state.get(&key).await.unwrap(), Some(latest.clone()));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn static_tokens_follow_current_configuration_and_leave_managed_records_intact() {
    use adam_chat_adapter::AdapterPostableMessage;
    use wiremock::matchers::header;
    let server = MockServer::start().await;
    let state = Arc::new(MemoryState::new());
    let original = legacy("rotated-managed-token");
    for access in ["static-one", "static-two"] {
        Mock::given(method("POST"))
            .and(path("/helix/whispers"))
            .and(header("authorization", format!("Bearer {access}")))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let mut cfg = config(&server, "");
        cfg.refresh_token = None;
        cfg.user_access_token = Some(access.into());
        let adapter = initialized(cfg, state.clone()).await;
        let key = adapter.token_key(true);
        state.set(&key, original.clone()).await.unwrap();
        adapter
            .post_message(
                "twitch:whisper:8",
                AdapterPostableMessage::markdown("hello"),
            )
            .await
            .unwrap();
        assert_eq!(state.get(&key).await.unwrap(), Some(original.clone()));
        assert!(adapter.user_token.lock().await.is_none());
        assert!(matches!(
            adapter.token(true, Some(access)).await,
            Err(TwitchError::Authentication)
        ));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn using_a_fresh_in_memory_token_does_not_roll_back_a_newer_durable_rotation() {
    let server = MockServer::start().await;
    let state = Arc::new(MemoryState::new());
    Mock::given(method("POST")).and(path("/oauth2/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token":"first-access","expires_in":3600,"refresh_token":"first-rotation"})))
        .expect(1).mount(&server).await;
    let adapter = initialized(config(&server, "initial-test"), state.clone()).await;
    assert_eq!(adapter.token(true, None).await.unwrap(), "first-access");
    let latest = json!({"access_token":"latest-access","refresh_token":"latest-rotation","expires_at":chrono::Utc::now().timestamp()+3600,"seed":seed("initial-test")});
    let key = adapter.token_key(true);
    state.set(&key, latest.clone()).await.unwrap();
    assert_eq!(adapter.token(true, None).await.unwrap(), "first-access");
    assert_eq!(state.get(&key).await.unwrap(), Some(latest));
    assert_eq!(
        adapter.token(true, Some("first-access")).await.unwrap(),
        "latest-access"
    );
}

#[tokio::test]
async fn missing_atomic_backend_support_never_emulates_adoption_with_a_separate_write() {
    use crate::token_test_state::TestState;
    let server = MockServer::start().await;
    let state = Arc::new(TestState::new(false));
    let adapter = initialized(config(&server, "initial-test"), state.clone()).await;
    let key = adapter.token_key(true);
    let original = legacy("initial-test");
    state.set(&key, original.clone()).await.unwrap();
    assert!(matches!(
        adapter.token(true, None).await,
        Err(TwitchError::State)
    ));
    let record = adapter.inspect_legacy_user_token().await.unwrap().unwrap();
    assert!(matches!(
        adapter
            .reconcile_legacy_user_token(record, LegacyUserTokenResolution::Adopt)
            .await,
        Err(TwitchError::State)
    ));
    assert_eq!(state.get(&key).await.unwrap(), Some(original));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_persistence_retains_the_rotated_secret_and_retries_before_use() {
    use crate::token_test_state::TestState;
    use std::sync::atomic::Ordering;
    let server = MockServer::start().await;
    let state = Arc::new(TestState::new(true));
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"access_token":"fresh-test","expires_in":3600,"refresh_token":"rotated-test"}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let adapter = initialized(config(&server, "initial-test"), state.clone()).await;
    state.fail_next_write.store(true, Ordering::SeqCst);
    assert!(matches!(
        adapter.token(true, None).await,
        Err(TwitchError::State)
    ));
    let key = adapter.token_key(true);
    assert!(state.get(&key).await.unwrap().is_none());
    assert_eq!(adapter.token(true, None).await.unwrap(), "fresh-test");
    let stored = state.get(&key).await.unwrap().unwrap();
    assert_eq!(stored["refresh_token"], "rotated-test");
    assert_eq!(stored["seed"], seed("initial-test"));
    assert!(stored.get("persistence_pending").is_none());
}

#[tokio::test]
async fn encrypted_legacy_records_support_proven_and_explicit_recovery_without_plaintext_writes() {
    use aes_gcm::{Aes256Gcm, KeyInit, aead::Aead};
    use base64::{Engine, engine::general_purpose::STANDARD};
    let server = MockServer::start().await;
    for refresh in ["initial-test", "rotated-test"] {
        let state = Arc::new(MemoryState::new());
        let mut cfg = config(&server, "initial-test");
        cfg.encryption_key = Some([7; 32]);
        let adapter = initialized(cfg, state.clone()).await;
        let nonce = [9; 12]; // Fixed test fixture only; production encoding uses OsRng.
        let encrypted = Aes256Gcm::new_from_slice(&[7; 32])
            .unwrap()
            .encrypt(
                (&nonce).into(),
                serde_json::to_vec(&legacy(refresh)).unwrap().as_ref(),
            )
            .unwrap();
        let key = adapter.token_key(true);
        state
            .set(
                &key,
                json!({"encrypted":STANDARD.encode([nonce.to_vec(),encrypted].concat())}),
            )
            .await
            .unwrap();
        if refresh == "rotated-test" {
            assert!(matches!(
                adapter.token(true, None).await,
                Err(TwitchError::LegacyTokenReconciliationRequired)
            ));
            let record = adapter.inspect_legacy_user_token().await.unwrap().unwrap();
            adapter
                .reconcile_legacy_user_token(record, LegacyUserTokenResolution::Adopt)
                .await
                .unwrap();
        }
        assert_eq!(adapter.token(true, None).await.unwrap(), "cached-test");
        let stored = state.get(&key).await.unwrap().unwrap();
        assert!(stored["encrypted"].is_string());
        assert!(
            !stored.to_string().contains("cached-test") && !stored.to_string().contains(refresh)
        );
        let mut cfg = config(&server, "initial-test");
        cfg.encryption_key = Some([7; 32]);
        let recovered = initialized(cfg, state).await;
        assert_eq!(recovered.token(true, None).await.unwrap(), "cached-test");
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
