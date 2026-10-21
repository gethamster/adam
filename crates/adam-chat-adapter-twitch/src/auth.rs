use crate::adapter::{TwitchAdapter, TwitchError};
use aes_gcm::{
    Aes256Gcm, KeyInit,
    aead::{Aead, OsRng, rand_core::RngCore},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

fn valid_token(token: &str) -> bool {
    !token.is_empty() && token.len() <= 16_384 && token.bytes().all(|byte| byte.is_ascii_graphic())
}

/// Token exchanges occur outside workflow execution. Bound bytes and time before decoding;
/// neither provider JSON nor bearer material is ever reflected in errors.
#[allow(clippy::disallowed_methods)]
async fn read_grant(mut response: reqwest::Response) -> Result<Value, TwitchError> {
    const LIMIT: usize = 65_536;
    if response
        .content_length()
        .is_some_and(|size| size > LIMIT as u64)
    {
        return Err(TwitchError::InvalidResponse);
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), async move {
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| TwitchError::Transport)? {
            if chunk.len() > LIMIT.saturating_sub(body.len()) {
                return Err(TwitchError::InvalidResponse);
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| TwitchError::InvalidResponse)
    })
    .await
    .map_err(|_| TwitchError::Transport)?
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Token {
    access_token: String,
    expires_at: i64,
    #[serde(default)]
    refresh_token: String,
}

impl TwitchAdapter {
    pub(crate) fn token_key(&self, user: bool) -> String {
        // Include issuer, client and bot identity to prevent sharing a credential across installations.
        use sha2::{Digest, Sha256};
        let binding = format!(
            "{}:{}:{}:{user}",
            self.auth_base, self.config.client_id, self.config.bot_user_id
        );
        format!("twitch:token:{:x}", Sha256::digest(binding.as_bytes()))
    }

    async fn stored_token(&self, user: bool) -> Result<Option<Token>, TwitchError> {
        let chat = self.chat.lock().clone();
        let Some(chat) = chat else { return Ok(None) };
        let Some(value) = chat
            .get_state()
            .get(&self.token_key(user))
            .await
            .map_err(|_| TwitchError::State)?
        else {
            return Ok(None);
        };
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
            serde_json::to_vec(&value).map_err(|_| TwitchError::State)?
        };
        serde_json::from_slice(&plain)
            .map(Some)
            .map_err(|_| TwitchError::State)
    }

    async fn store_token(&self, user: bool, token: &Token) -> Result<(), TwitchError> {
        let chat = self.chat.lock().clone();
        let Some(chat) = chat else { return Ok(()) };
        let value = if let Some(key) = &self.config.encryption_key {
            let mut nonce = [0; 12];
            OsRng.fill_bytes(&mut nonce);
            let data = serde_json::to_vec(token).map_err(|_| TwitchError::State)?;
            let encrypted = Aes256Gcm::new_from_slice(key)
                .map_err(|_| TwitchError::State)?
                .encrypt((&nonce).into(), data.as_ref())
                .map_err(|_| TwitchError::State)?;
            json!({"encrypted":STANDARD.encode([nonce.to_vec(),encrypted].concat())})
        } else {
            serde_json::to_value(token).map_err(|_| TwitchError::State)?
        };
        chat.get_state()
            .set(&self.token_key(user), value)
            .await
            .map_err(|_| TwitchError::State)
    }

    pub(crate) async fn token(
        &self,
        user: bool,
        rejected: Option<&str>,
    ) -> Result<String, TwitchError> {
        if user && let Some(provider) = &self.user_access_token_provider {
            let token = provider().await?;
            if !valid_token(&token) {
                return Err(TwitchError::Authentication);
            }
            return Ok(token);
        }
        let mut cached = if user {
            self.user_token.lock().await
        } else {
            self.app_token.lock().await
        };
        let fresh = |token: &Token| {
            valid_token(&token.access_token)
                && Some(token.access_token.as_str()) != rejected
                && token.expires_at > chrono::Utc::now().timestamp() + 60
        };
        if let Some(token) = cached.as_ref().filter(|token| fresh(token)) {
            // Retry an earlier persistence failure before allowing another effect.
            self.store_token(user, token).await?;
            return Ok(token.access_token.clone());
        }
        if let Some(token) = self.stored_token(user).await? {
            let access = fresh(&token).then(|| token.access_token.clone());
            *cached = Some(token);
            if let Some(access) = access {
                return Ok(access);
            }
        }
        if user
            && rejected.is_none()
            && cached.is_none()
            && let Some(access) = self
                .config
                .user_access_token
                .as_ref()
                .filter(|s| !s.is_empty())
        {
            if !valid_token(access) {
                return Err(TwitchError::Authentication);
            }
            let token = Token {
                access_token: access.clone(),
                expires_at: i64::MAX,
                refresh_token: self.config.refresh_token.clone().unwrap_or_default(),
            };
            *cached = Some(token.clone());
            self.store_token(user, &token).await?;
            return Ok(access.clone());
        }
        let refresh = cached
            .as_ref()
            .map(|t| t.refresh_token.clone())
            .filter(|s| !s.is_empty())
            .or(self.config.refresh_token.clone());
        let mut form = vec![
            ("client_id", self.config.client_id.clone()),
            ("client_secret", self.config.client_secret.clone()),
            (
                "grant_type",
                if user {
                    "refresh_token"
                } else {
                    "client_credentials"
                }
                .into(),
            ),
        ];
        if user {
            form.push((
                "refresh_token",
                refresh
                    .clone()
                    .filter(|s| !s.is_empty())
                    .ok_or(TwitchError::MissingUserToken)?,
            ));
        }
        let response = self
            .client
            .post(
                self.auth_base
                    .join("token")
                    .map_err(|_| TwitchError::InvalidConfiguration)?,
            )
            .form(&form)
            .send()
            .await
            .map_err(|_| TwitchError::Transport)?;
        if !response.status().is_success() {
            return Err(TwitchError::Authentication);
        }
        let value = read_grant(response).await?;
        let token = Token {
            access_token: value["access_token"]
                .as_str()
                .filter(|s| valid_token(s))
                .ok_or(TwitchError::Authentication)?
                .into(),
            expires_at: chrono::Utc::now().timestamp().saturating_add(
                value["expires_in"]
                    .as_i64()
                    .filter(|s| *s > 0)
                    .unwrap_or(3600),
            ),
            refresh_token: value["refresh_token"]
                .as_str()
                .map(str::to_owned)
                .or(refresh)
                .unwrap_or_default(),
        };
        let access = token.access_token.clone();
        // Retain rotated refresh tokens even if persistence fails; never revert to an older token.
        *cached = Some(token.clone());
        self.store_token(user, &token).await?;
        Ok(access)
    }
}
