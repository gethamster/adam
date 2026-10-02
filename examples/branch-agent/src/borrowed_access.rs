//! Optional subscription access borrowed from Horde's credential owner. This adapter never
//! opens a Codex process, writes credentials, or spends a refresh token. Mount the owner file
//! (or its containing directory, to observe atomic replacements) read-only into Adam.

use std::fs::File;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;

use adam::BoxFuture;
use adam::agent::StaticModel;
use adam::model::model_auth::chatgpt::app_server::CodexAppServer;
use adam::model::model_auth::chatgpt::auth::{
    extract_codex_account_id_from_token, read_codex_jwt_expiration_ms,
};
use adam::model::model_auth::chatgpt::credential_store::{
    ChatGptCredentialStore, ChatGptStoredCredentials,
};
use adam::model::model_auth::chatgpt::oauth::ChatGptCredentials;
use adam::model::model_auth::chatgpt::token::{ChatGptToken, system_now};
use adam::model::model_auth::chatgpt::{CodexTokenBroker, install_default_codex_token_broker};
use adam::model::model_auth::{ModelAuthError, ModelAuthResult};
use serde::Deserialize;

const MAX_AUTH_BYTES: u64 = 64 * 1024;

#[allow(clippy::disallowed_methods)] // Host configuration, outside durable workflow bodies.
fn configured_provider() -> ModelAuthResult<String> {
    match std::env::var("ADAM_MODEL_PROVIDER").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("anthropic") => Ok("anthropic".into()),
        Ok("chatgpt") => Ok("chatgpt".into()),
        _ => Err(ModelAuthError::message(
            "ADAM_MODEL_PROVIDER must be anthropic or chatgpt.",
        )),
    }
}

/// Evaluated when Adam materializes the authored agent, including runtime compilation.
#[allow(clippy::disallowed_methods)] // Authored model materialization, not workflow execution.
pub fn authored_model() -> StaticModel {
    let provider = configured_provider().expect("Invalid Adam model provider configuration");
    let model = std::env::var("ADAM_MODEL_ID").unwrap_or_else(|_| {
        if provider == "chatgpt" {
            "gpt-6.1-sol"
        } else {
            "claude-sonnet-5"
        }
        .into()
    });
    if provider == "chatgpt" {
        adam::models::chatgpt(&model)
    } else {
        adam::models::anthropic(&model)
    }
}

/// Install before Adam's normal entry point. The deployment retains an installed broker.
#[allow(clippy::disallowed_methods)] // Process bootstrap, before the runtime starts.
pub fn install_from_env() -> ModelAuthResult<()> {
    if configured_provider()? != "chatgpt" {
        return Ok(());
    }
    // A development broker precedes the installed source; do not accidentally change owners.
    if std::env::var("EVE_DEV").ok().as_deref() == Some("1") {
        return Err(ModelAuthError::message(
            "Borrowed ChatGPT access requires the deployment runtime.",
        ));
    }
    let path = std::env::var_os("ADAM_CHATGPT_ACCESS_FILE")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| {
            ModelAuthError::message(
                "Set ADAM_CHATGPT_ACCESS_FILE to an absolute read-only owner credential path.",
            )
        })?;
    let source = BorrowedAccess { path };
    // Fail startup on missing, malformed, mismatched or expired owner access. Never log contents.
    source.read((system_now())())?;
    install_default_codex_token_broker(CodexTokenBroker::new(
        Arc::new(source),
        Arc::new(NoCredentialStore),
        system_now(),
    ));
    Ok(())
}

struct BorrowedAccess {
    path: PathBuf,
}

impl BorrowedAccess {
    fn read(&self, now_ms: u64) -> ModelAuthResult<ChatGptToken> {
        let file = File::open(&self.path).map_err(|_| {
            ModelAuthError::message("Borrowed ChatGPT credential file is unavailable.")
        })?;
        let metadata = file.metadata().map_err(|_| {
            ModelAuthError::message("Borrowed ChatGPT credential metadata is unavailable.")
        })?;
        if !metadata.is_file() || metadata.len() > MAX_AUTH_BYTES {
            return Err(ModelAuthError::message(
                "Borrowed ChatGPT credential file is invalid or too large.",
            ));
        }
        let mut bytes = Vec::new();
        file.take(MAX_AUTH_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| {
                ModelAuthError::message("Borrowed ChatGPT credential file cannot be read.")
            })?;
        parse_owner_access(&bytes, now_ms)
    }
}

impl CodexAppServer for BorrowedAccess {
    fn resolve_token(
        &self,
        force_refresh: bool,
        now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async move {
            if force_refresh {
                return Err(ModelAuthError::message(
                    "Borrowed ChatGPT access was rejected; the credential owner must update it.",
                ));
            }
            self.read(now_ms)
        })
    }
}

#[derive(Deserialize)]
struct OwnerAuth {
    auth_mode: String,
    tokens: OwnerTokens,
}
#[derive(Deserialize)]
struct OwnerTokens {
    access_token: String,
    account_id: String,
}

fn parse_owner_access(bytes: &[u8], now_ms: u64) -> ModelAuthResult<ChatGptToken> {
    let invalid = || ModelAuthError::message("Borrowed ChatGPT access metadata is invalid.");
    if bytes.len() as u64 > MAX_AUTH_BYTES {
        return Err(invalid());
    }
    // Deserialize only access fields; refresh/id tokens are deliberately ignored.
    let record: OwnerAuth = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if record.auth_mode != "chatgpt" || record.tokens.account_id.trim().is_empty() {
        return Err(invalid());
    }
    let token = record.tokens.access_token;
    let expires_at = read_codex_jwt_expiration_ms(Some(&token)).ok_or_else(invalid)?;
    if expires_at <= now_ms {
        return Err(ModelAuthError::message(
            "Borrowed ChatGPT access expired; the credential owner must update it.",
        ));
    }
    let account = extract_codex_account_id_from_token(Some(&token)).ok_or_else(invalid)?;
    if account != record.tokens.account_id {
        return Err(invalid());
    }
    Ok(ChatGptToken {
        token,
        account_id: Some(account),
        account_label: None,
        expires_at: Some(expires_at),
    })
}

/// No Adam-owned fallback, login write, or refresh is permitted for borrowed credentials.
struct NoCredentialStore;
impl ChatGptCredentialStore for NoCredentialStore {
    fn read(&self) -> BoxFuture<'_, ModelAuthResult<Option<ChatGptStoredCredentials>>> {
        Box::pin(async { Ok(None) })
    }
    fn resolve_token(&self, _: bool, _: u64) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async {
            Err(ModelAuthError::message(
                "Borrowed ChatGPT access has no credential fallback.",
            ))
        })
    }
    fn replace<'a>(&'a self, _: &'a ChatGptCredentials) -> BoxFuture<'a, ModelAuthResult<()>> {
        Box::pin(async {
            Err(ModelAuthError::message(
                "Borrowed ChatGPT credentials cannot be replaced by Adam.",
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam::model::model_auth::chatgpt::auth::create_unsigned_jwt;
    use serde_json::json;

    fn fixture(exp: u64, account: &str) -> Vec<u8> {
        let token = create_unsigned_jwt(
            &json!({"exp":exp,"https://api.openai.com/auth":{"chatgpt_account_id":"owner"}}),
        );
        serde_json::to_vec(&json!({"auth_mode":"chatgpt","tokens":{"access_token":token,"account_id":account,"refresh_token":"ignored-owner-only"}})).unwrap()
    }

    #[test]
    fn borrowed_access_parser_rejects_invalid_expired_and_mismatched_owner() {
        assert!(parse_owner_access(b"{}", 1000).is_err());
        assert!(parse_owner_access(&fixture(1, "owner"), 1000).is_err());
        assert!(parse_owner_access(&fixture(100, "another-account"), 1000).is_err());
        assert!(parse_owner_access(&vec![b' '; MAX_AUTH_BYTES as usize + 1], 1000).is_err());
        let token = parse_owner_access(&fixture(100, "owner"), 1000).unwrap();
        assert_eq!(token.account_id.as_deref(), Some("owner"));
        assert_eq!(token.expires_at, Some(100000));
        assert!(!format!("{token:?}").contains(&token.token));
    }

    #[tokio::test]
    async fn borrowed_access_never_refreshes_or_writes() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let original = fixture(100, "owner");
        std::fs::write(file.path(), &original).unwrap();
        let source = BorrowedAccess {
            path: file.path().to_path_buf(),
        };
        assert!(source.resolve_token(false, 1000).await.is_ok());
        assert!(source.resolve_token(false, 100000).await.is_err());
        assert!(source.resolve_token(true, 1000).await.is_err());
        assert!(NoCredentialStore.resolve_token(true, 1000).await.is_err());
        assert_eq!(std::fs::read(file.path()).unwrap(), original);
    }
}
