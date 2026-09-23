//! A resolved ChatGPT access token (`public/models/openai/chatgpt/token.ts`).

use std::time::Duration;

/// Tokens within this window of expiry are refreshed before use.
pub const TOKEN_REFRESH_WINDOW: Duration = Duration::from_secs(5 * 60);

/// A ChatGPT access token and the account it belongs to.
#[derive(Clone, PartialEq, Eq)]
pub struct ChatGptToken {
    pub token: String,
    pub account_id: Option<String>,
    pub account_label: Option<String>,
    /// Absolute expiry in milliseconds since the Unix epoch.
    pub expires_at: Option<u64>,
}

impl ChatGptToken {
    /// A token with no account metadata or expiry.
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            account_id: None,
            account_label: None,
            expires_at: None,
        }
    }
}

impl std::fmt::Debug for ChatGptToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatGptToken")
            .field("token", &"<redacted>")
            .field("account_id", &self.account_id)
            .field("account_label", &self.account_label)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// `isChatGptTokenFresh`: no expiry, or more than the refresh window away from it.
pub fn is_chatgpt_token_fresh(token: Option<&ChatGptToken>, now_ms: u64) -> bool {
    token.is_some_and(|token| {
        token.expires_at.is_none_or(|expires_at| {
            expires_at.saturating_sub(TOKEN_REFRESH_WINDOW.as_millis() as u64) > now_ms
        })
    })
}

/// A clock in milliseconds since the Unix epoch, injectable for tests.
pub type NowFn = std::sync::Arc<dyn Fn() -> u64 + Send + Sync>;

/// The system clock.
pub fn system_now() -> NowFn {
    std::sync::Arc::new(crate::model_auth::vercel::now_ms)
}
