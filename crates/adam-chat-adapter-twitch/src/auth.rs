use crate::adapter::{TwitchAdapter, TwitchError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod storage;
pub use storage::{LegacyUserTokenRecord, LegacyUserTokenResolution};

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed: Option<String>,
    #[serde(skip)]
    persistence_pending: bool,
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
        if user
            && self
                .config
                .refresh_token
                .as_deref()
                .is_none_or(str::is_empty)
        {
            let access = self
                .config
                .user_access_token
                .as_deref()
                .filter(|access| valid_token(access))
                .ok_or(TwitchError::MissingUserToken)?;
            if Some(access) == rejected {
                return Err(TwitchError::Authentication);
            }
            return Ok(access.to_string());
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
            if token.persistence_pending {
                // Retry a failed write before effects; ordinary cache hits must not overwrite
                // a rotation already committed by another instance.
                let token = token.clone();
                return self.publish_token(user, &mut cached, token).await;
            }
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
                seed: Some(self.refresh_seed()),
                persistence_pending: true,
            };
            return self.publish_token(user, &mut cached, token).await;
        }
        let refresh = cached
            .as_ref()
            .map(|t| t.refresh_token.clone())
            .filter(|s| !s.is_empty())
            .or(self.config.refresh_token.clone());
        let token = match self.exchange_token(user, refresh).await {
            Ok(token) => token,
            Err(error) => {
                // A peer may have completed a rotation while this instance was awaiting the
                // provider. Re-read only this configured lineage and exclude rejected tokens.
                if user && let Some(token) = self.stored_token(true).await?.filter(fresh) {
                    let access = token.access_token.clone();
                    *cached = Some(token);
                    return Ok(access);
                }
                return Err(error);
            }
        };
        self.publish_token(user, &mut cached, token).await
    }

    fn grant_form(
        &self,
        user: bool,
        refresh: Option<&str>,
    ) -> Result<Vec<(&'static str, String)>, TwitchError> {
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
                    .filter(|value| !value.is_empty())
                    .ok_or(TwitchError::MissingUserToken)?
                    .to_string(),
            ));
        }
        Ok(form)
    }

    async fn exchange_token(
        &self,
        user: bool,
        refresh: Option<String>,
    ) -> Result<Token, TwitchError> {
        let response = self
            .client
            .post(
                self.auth_base
                    .join("token")
                    .map_err(|_| TwitchError::InvalidConfiguration)?,
            )
            .form(&self.grant_form(user, refresh.as_deref())?)
            .send()
            .await
            .map_err(|_| TwitchError::Transport)?;
        if !response.status().is_success() {
            return Err(TwitchError::Authentication);
        }
        let value = read_grant(response).await?;
        let rotated_refresh = match value.get("refresh_token") {
            None | Some(Value::Null) => refresh.unwrap_or_default(),
            Some(Value::String(value)) if valid_token(value) => value.clone(),
            _ => return Err(TwitchError::InvalidResponse),
        };
        Ok(Token {
            access_token: value["access_token"]
                .as_str()
                .filter(|value| valid_token(value))
                .ok_or(TwitchError::Authentication)?
                .into(),
            expires_at: chrono::Utc::now().timestamp().saturating_add(
                value["expires_in"]
                    .as_i64()
                    .filter(|value| *value > 0)
                    .unwrap_or(3600),
            ),
            refresh_token: rotated_refresh,
            seed: user.then(|| self.refresh_seed()),
            persistence_pending: true,
        })
    }

    async fn publish_token(
        &self,
        user: bool,
        cached: &mut Option<Token>,
        token: Token,
    ) -> Result<String, TwitchError> {
        let access = token.access_token.clone();
        // Preserve rotated secrets on write failure so the next call retries persistence.
        *cached = Some(token.clone());
        self.store_token(user, &token).await?;
        *cached = Some(Token {
            persistence_pending: false,
            ..token
        });
        Ok(access)
    }
}
