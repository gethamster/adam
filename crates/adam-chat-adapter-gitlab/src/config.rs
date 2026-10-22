//! Environment-backed configuration for the native GitLab catalog and scaffold.
use crate::{GitLabAdapterConfig, GitLabError, GitLabWebhookVerification};

impl GitLabAdapterConfig {
    // Construction boundary only; workflow code uses the injected from_values resolver.
    #[allow(clippy::disallowed_methods)]
    pub fn from_env() -> Result<Self, GitLabError> {
        Self::from_values(|key| std::env::var(key).ok())
    }

    /// Also accepts a vault-backed resolver; secrets never enter generated source.
    pub fn from_values(values: impl Fn(&str) -> Option<String>) -> Result<Self, GitLabError> {
        let value = |key| values(key).filter(|value| !value.is_empty());
        let secret = value("GITLAB_WEBHOOK_SECRET");
        let signing = value("GITLAB_WEBHOOK_SIGNING_TOKEN");
        let verification = match (secret, signing) {
            (Some(secret), Some(signing)) => GitLabWebhookVerification::Tokens {
                secret,
                signing_key: GitLabWebhookVerification::decode_signing_token(&signing)?,
            },
            (Some(secret), None) => GitLabWebhookVerification::Secret(secret),
            (None, Some(signing)) => GitLabWebhookVerification::from_signing_token(&signing)?,
            (None, None) => return Err(GitLabError::InvalidConfiguration),
        };
        let bot_user_id = value("GITLAB_BOT_USER_ID")
            .map(|id| {
                if !id.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(GitLabError::InvalidConfiguration);
                }
                id.parse::<u64>()
                    .ok()
                    .filter(|id| (1..=9_007_199_254_740_991).contains(id))
                    .ok_or(GitLabError::InvalidConfiguration)
            })
            .transpose()?;
        Ok(Self {
            token: value("GITLAB_TOKEN").ok_or(GitLabError::InvalidConfiguration)?,
            api_url: value("GITLAB_API_URL"),
            user_name: value("GITLAB_BOT_USERNAME"),
            bot_user_id,
            verification,
        })
    }
}
