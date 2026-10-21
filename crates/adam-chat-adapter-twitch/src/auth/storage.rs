//! Adapter-owned token storage and explicit, exact-head recovery of older native records.
use super::{Token, TwitchAdapter, TwitchError};
use adam_chat_adapter::StateAdapter;
use aes_gcm::{
    Aes256Gcm, KeyInit,
    aead::{Aead, OsRng, rand_core::RngCore},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// Host-selected resolution after proving credential lineage or establishing obsolescence.
/// This is a configuration capability, never a webhook or agent tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegacyUserTokenResolution {
    Adopt,
    Discard,
}

/// Opaque, nonserializable snapshot of one exact legacy record and its configured owner.
/// Deliberately not Debug/Clone: it contains credential-bearing state used only for CAS.
pub struct LegacyUserTokenRecord {
    issuer: String,
    client_id: String,
    bot_user_id: String,
    configured_seed: String,
    encryption_key: Option<[u8; 32]>,
    state: Arc<dyn StateAdapter>,
    expected: Value,
    token: Token,
    fingerprint: String,
}
impl LegacyUserTokenRecord {
    /// Noncredential record identity suitable for the host's audit evidence.
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
}

impl TwitchAdapter {
    pub(super) fn refresh_seed(&self) -> String {
        format!(
            "{:x}",
            Sha256::digest(
                self.config
                    .refresh_token
                    .as_deref()
                    .unwrap_or_default()
                    .as_bytes()
            )
        )
    }
    fn token_state(&self) -> Result<Arc<dyn StateAdapter>, TwitchError> {
        self.chat
            .lock()
            .clone()
            .map(|chat| chat.get_state())
            .ok_or(TwitchError::NotInitialized)
    }
    fn decode_token(&self, value: &Value) -> Result<Token, TwitchError> {
        let plain = if let Some(key) = &self.config.encryption_key {
            let encoded = value["encrypted"].as_str().ok_or(TwitchError::State)?;
            let data = STANDARD.decode(encoded).map_err(|_| TwitchError::State)?;
            if data.len() < 12 {
                return Err(TwitchError::State);
            }
            Aes256Gcm::new_from_slice(key)
                .map_err(|_| TwitchError::State)?
                .decrypt((&data[..12]).into(), &data[12..])
                .map_err(|_| TwitchError::State)?
        } else {
            serde_json::to_vec(value).map_err(|_| TwitchError::State)?
        };
        serde_json::from_slice(&plain).map_err(|_| TwitchError::State)
    }
    fn encode_token(&self, token: &Token) -> Result<Value, TwitchError> {
        if let Some(key) = &self.config.encryption_key {
            let mut nonce = [0; 12];
            OsRng.fill_bytes(&mut nonce);
            let data = serde_json::to_vec(token).map_err(|_| TwitchError::State)?;
            let encrypted = Aes256Gcm::new_from_slice(key)
                .map_err(|_| TwitchError::State)?
                .encrypt((&nonce).into(), data.as_ref())
                .map_err(|_| TwitchError::State)?;
            Ok(json!({"encrypted":STANDARD.encode([nonce.to_vec(),encrypted].concat())}))
        } else {
            serde_json::to_value(token).map_err(|_| TwitchError::State)
        }
    }
    async fn read_record(
        &self,
        state: &Arc<dyn StateAdapter>,
        user: bool,
    ) -> Result<Option<(Value, Token)>, TwitchError> {
        let record = state
            .get(&self.token_key(user))
            .await
            .map_err(|_| TwitchError::State)?;
        record
            .map(|value| self.decode_token(&value).map(|token| (value, token)))
            .transpose()
    }
    pub(super) async fn stored_token(&self, user: bool) -> Result<Option<Token>, TwitchError> {
        let Some(chat) = self.chat.lock().clone() else {
            return Ok(None);
        };
        let state = chat.get_state();
        let seed = self.refresh_seed();
        for _ in 0..3 {
            let Some((record, token)) = self.read_record(&state, user).await? else {
                return Ok(None);
            };
            if !user || token.seed.as_deref() == Some(seed.as_str()) {
                return Ok(Some(token));
            }
            if token.seed.is_some() {
                return Ok(None);
            }
            if self
                .config
                .refresh_token
                .as_deref()
                .filter(|value| !value.is_empty())
                != Some(token.refresh_token.as_str())
            {
                return Err(TwitchError::LegacyTokenReconciliationRequired);
            }
            let bound = Token {
                seed: Some(seed.clone()),
                ..token
            };
            if state
                .compare_exchange(
                    &self.token_key(true),
                    &record,
                    Some(self.encode_token(&bound)?),
                )
                .await
                .map_err(|_| TwitchError::State)?
            {
                return Ok(Some(bound));
            }
        }
        Err(TwitchError::TokenRecordChanged)
    }
    pub(super) async fn store_token(&self, user: bool, token: &Token) -> Result<(), TwitchError> {
        let Some(chat) = self.chat.lock().clone() else {
            return Ok(());
        };
        chat.get_state()
            .set(&self.token_key(user), self.encode_token(token)?)
            .await
            .map_err(|_| TwitchError::State)
    }

    /// Inspect a legacy record after quiescing and fencing every old adapter instance that
    /// could use or rewrite it. This does not establish lineage or change stored credentials.
    pub async fn inspect_legacy_user_token(
        &self,
    ) -> Result<Option<LegacyUserTokenRecord>, TwitchError> {
        let state = self.token_state()?;
        let Some((expected, token)) = self.read_record(&state, true).await? else {
            return Ok(None);
        };
        if token.seed.is_some() {
            return Ok(None);
        }
        let fingerprint = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&expected).map_err(|_| TwitchError::State)?)
        );
        Ok(Some(LegacyUserTokenRecord {
            issuer: self.auth_base.to_string(),
            client_id: self.config.client_id.clone(),
            bot_user_id: self.config.bot_user_id.clone(),
            configured_seed: self.refresh_seed(),
            encryption_key: self.config.encryption_key,
            state,
            expected,
            token,
            fingerprint,
        }))
    }

    /// Resolve only an inspected exact record. The trusted host must independently prove
    /// adoption lineage, or that discard is appropriate, and fence all previous instances
    /// before inspection. Scope/state/seed/head changes reject the operation. Backends without
    /// atomic compare-exchange fail closed; no separate get/set fallback exists.
    pub async fn reconcile_legacy_user_token(
        &self,
        record: LegacyUserTokenRecord,
        resolution: LegacyUserTokenResolution,
    ) -> Result<(), TwitchError> {
        let mut cached = self.user_token.lock().await;
        let state = self.token_state()?;
        if record.issuer != self.auth_base.as_str()
            || record.client_id != self.config.client_id
            || record.bot_user_id != self.config.bot_user_id
            || record.configured_seed != self.refresh_seed()
            || record.encryption_key != self.config.encryption_key
            || !Arc::ptr_eq(&record.state, &state)
        {
            return Err(TwitchError::InvalidTokenReconciliationScope);
        }
        let replacement = match resolution {
            LegacyUserTokenResolution::Adopt => Some(self.encode_token(&Token {
                seed: Some(self.refresh_seed()),
                ..record.token
            })?),
            LegacyUserTokenResolution::Discard => None,
        };
        if !state
            .compare_exchange(&self.token_key(true), &record.expected, replacement)
            .await
            .map_err(|_| TwitchError::State)?
        {
            return Err(TwitchError::TokenRecordChanged);
        }
        *cached = None;
        Ok(())
    }
}
