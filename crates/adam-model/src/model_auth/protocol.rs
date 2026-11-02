//! The development model-auth broker's wire contract
//! (`internal/model-auth/development-broker-protocol.ts`).

use serde::{Deserialize, Serialize};

/// The `adam dev` control-plane route a worker reads model credentials from.
pub const DEVELOPMENT_MODEL_CREDENTIAL_ROUTE: &str = "/eve/v1/dev/internal/model-credential";
/// SHA-256 (hex) of a token the provider rejected, asking the host to refresh it.
pub const DEVELOPMENT_MODEL_REJECTED_HEADER: &str = "x-eve-model-rejected-token-sha256";
/// Header carrying the per-session dev transport secret (`DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER`).
pub const DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER: &str = "x-eve-dev-workflow-transport";
/// Environment variable carrying that secret into a worker (`DEVELOPMENT_WORKFLOW_SECRET_ENV`).
pub const DEVELOPMENT_WORKFLOW_SECRET_ENV: &str = "EVE_DEV_WORKFLOW_TRANSPORT_SECRET";
/// Environment variable carrying the dev host's control-plane origin.
pub const DEVELOPMENT_CONTROL_URL_ENV: &str = "EVE_DEV_CONTROL_URL";
/// Environment flag set for processes that belong to an `adam dev` session (`EVE_DEV_ENV_FLAG`).
pub const EVE_DEV_ENV_FLAG: &str = "EVE_DEV";

/// Which credential a worker asks the broker for (`DevelopmentModelProvider`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DevelopmentModelProvider {
    Gateway,
    OpenAi,
    Anthropic,
    OpenRouter,
    Tuara,
    ChatGpt,
}

impl DevelopmentModelProvider {
    /// The `provider` query value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Gateway => "gateway",
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::OpenRouter => "openrouter",
            Self::Tuara => "tuara",
            Self::ChatGpt => "chatgpt",
        }
    }

    /// Parses a `provider` query value.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "gateway" => Self::Gateway,
            "openai" => Self::OpenAi,
            "anthropic" => Self::Anthropic,
            "openrouter" => Self::OpenRouter,
            "tuara" => Self::Tuara,
            "chatgpt" => Self::ChatGpt,
            _ => return None,
        })
    }
}

/// How a credential authenticates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CredentialKind {
    ApiKey,
    Oauth,
    Oidc,
}

/// A resolved model credential. Only transported over the authenticated local control plane;
/// never persisted, and its `Debug` form never prints the token.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DevelopmentModelCredential {
    pub kind: CredentialKind,
    pub token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_label: Option<String>,
}

impl DevelopmentModelCredential {
    /// A bare credential of `kind` carrying `token`.
    pub fn new(kind: CredentialKind, token: impl Into<String>) -> Self {
        Self {
            kind,
            token: token.into(),
            team_id: None,
            team_name: None,
            account_id: None,
            account_label: None,
        }
    }
}

impl std::fmt::Debug for DevelopmentModelCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DevelopmentModelCredential")
            .field("kind", &self.kind)
            .field("token", &"<redacted>")
            .field("team_id", &self.team_id)
            .field("team_name", &self.team_name)
            .field("account_id", &self.account_id)
            .field("account_label", &self.account_label)
            .finish()
    }
}

/// Hex SHA-256 of a token, as sent in [`DEVELOPMENT_MODEL_REJECTED_HEADER`].
pub fn token_sha256_hex(token: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(token.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_never_prints_the_token() {
        let credential = DevelopmentModelCredential::new(CredentialKind::Oauth, "secret-token");
        assert!(!format!("{credential:?}").contains("secret-token"));
        let json = serde_json::to_value(&credential).unwrap();
        assert_eq!(
            json,
            serde_json::json!({ "kind": "oauth", "token": "secret-token" })
        );
    }
}
