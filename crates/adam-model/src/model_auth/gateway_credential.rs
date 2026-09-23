//! Resolving the AI Gateway credential the selected connection names
//! (`internal/model-auth/gateway-credential.ts`).

use std::path::PathBuf;
use std::sync::Arc;

use super::api_key::resolve_model_api_key;
use super::env::{
    MODEL_CONNECTION_ENV, MODEL_TEAM_ENV, MODEL_TEAM_NAME_ENV, VERCEL_OIDC_TOKEN_ENV,
};
use super::protocol::{CredentialKind, DevelopmentModelCredential};
use super::store::{ModelKeyProvider, ModelSecrets, model_secrets};
use super::vercel::{VERCEL_OAUTH_ISSUER, resolve_vercel_session};
use super::vercel_cli::{
    CliKeyringReader, read_vercel_cli_connection, refresh_vercel_cli_connection,
};
use super::{ModelAuthEnv, ModelAuthError, ModelAuthResult};

/// Everything credential resolution reads: the environment, the machine secret store, the
/// Vercel CLI's keychain and the Vercel issuer.
#[derive(Clone)]
pub struct ModelAuthContext {
    pub env: ModelAuthEnv,
    pub secrets: Arc<ModelSecrets>,
    pub cli_keyring: Option<CliKeyringReader>,
    pub vercel_issuer: String,
}

impl std::fmt::Debug for ModelAuthContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ModelAuthContext(..)")
    }
}

impl ModelAuthContext {
    /// The process environment and the installed secret store.
    pub fn process() -> Self {
        Self::new(ModelAuthEnv::process(), model_secrets())
    }

    pub fn new(env: ModelAuthEnv, secrets: Arc<ModelSecrets>) -> Self {
        Self {
            env,
            secrets,
            cli_keyring: None,
            vercel_issuer: VERCEL_OAUTH_ISSUER.to_string(),
        }
    }

    fn home(&self) -> Option<PathBuf> {
        self.env.home_dir()
    }
}

/// `resolveGatewayModelCredential`: the selected Vercel account or CLI login, a saved gateway
/// key, the `AI_GATEWAY_API_KEY` environment key, and finally a Vercel OIDC token.
///
/// adam's `/login` saves a pasted gateway key in the OS keychain instead of `.env.local`; under
/// `adam dev` with no selection, that saved key ranks right after the environment key, where
/// eve would have found it in the env file.
pub async fn resolve_gateway_model_credential(
    ctx: &ModelAuthContext,
    rejected_token: Option<&str>,
) -> ModelAuthResult<DevelopmentModelCredential> {
    let env = &ctx.env;
    let selected = env.get(MODEL_CONNECTION_ENV);
    match selected.as_deref() {
        Some(selected @ ("vercel" | "vercel-cli")) => {
            let unavailable =
                || ModelAuthError::message("Vercel CLI credentials are unavailable. Run /login.");
            let (token, team_id, team_name) = if selected == "vercel" {
                let session = resolve_vercel_session(
                    &ctx.secrets,
                    ctx.home().as_deref(),
                    &ctx.vercel_issuer,
                    rejected_token,
                )
                .await?;
                (session.access_token, session.team_id, session.team_name)
            } else {
                if rejected_token.is_some() {
                    refresh_vercel_cli_connection().await?;
                }
                let home = ctx.home().ok_or_else(unavailable)?;
                let connection = read_vercel_cli_connection(&home, env, ctx.cli_keyring.as_ref())
                    .ok_or_else(unavailable)?;
                (
                    connection.token,
                    connection.team_id.clone(),
                    connection.team_id,
                )
            };
            let mut credential = DevelopmentModelCredential::new(CredentialKind::Oauth, token);
            credential.team_id = Some(env.get(MODEL_TEAM_ENV).unwrap_or(team_id));
            credential.team_name = Some(env.get(MODEL_TEAM_NAME_ENV).unwrap_or(team_name));
            Ok(credential)
        }
        Some("ai-gateway-key") => Ok(DevelopmentModelCredential::new(
            CredentialKind::ApiKey,
            resolve_model_api_key(ModelKeyProvider::AiGatewayKey, env, &ctx.secrets).await?,
        )),
        selected => {
            if selected != Some("ai-gateway-project") {
                if let Some(key) = env.non_blank(ModelKeyProvider::AiGatewayKey.env_var()) {
                    return Ok(DevelopmentModelCredential::new(CredentialKind::ApiKey, key));
                }
                if selected.is_none()
                    && env.is_dev()
                    && let Some(stored) = ctx
                        .secrets
                        .read_model_secret("ai-gateway-key")
                        .await?
                        .filter(|stored| !stored.trim().is_empty())
                {
                    return Ok(DevelopmentModelCredential::new(
                        CredentialKind::ApiKey,
                        stored,
                    ));
                }
            }
            let token = env.non_blank(VERCEL_OIDC_TOKEN_ENV).ok_or_else(|| {
                ModelAuthError::message(
                    "No AI Gateway credential is available. Set AI_GATEWAY_API_KEY or connect with /login.",
                )
            })?;
            Ok(DevelopmentModelCredential::new(CredentialKind::Oidc, token))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model_auth::store::MemoryModelSecretStore;

    fn ctx(env: &[(&str, &str)], store: Arc<MemoryModelSecretStore>) -> ModelAuthContext {
        ModelAuthContext::new(
            ModelAuthEnv::from_map(env.iter().copied()),
            Arc::new(ModelSecrets::new(store)),
        )
    }

    #[tokio::test]
    async fn ranks_the_environment_key_then_a_saved_key_then_oidc() {
        let store = Arc::new(MemoryModelSecretStore::new());
        let both = ctx(
            &[
                ("AI_GATEWAY_API_KEY", "env-key"),
                ("VERCEL_OIDC_TOKEN", "oidc"),
            ],
            store.clone(),
        );
        let credential = resolve_gateway_model_credential(&both, None).await.unwrap();
        assert_eq!(
            (credential.kind, credential.token.as_str()),
            (CredentialKind::ApiKey, "env-key")
        );

        store.insert("ai-gateway-key", "saved-key");
        let dev = ctx(
            &[("EVE_DEV", "1"), ("VERCEL_OIDC_TOKEN", "oidc")],
            store.clone(),
        );
        let credential = resolve_gateway_model_credential(&dev, None).await.unwrap();
        assert_eq!(credential.token, "saved-key");

        let production = ctx(&[("VERCEL_OIDC_TOKEN", "oidc")], store.clone());
        let credential = resolve_gateway_model_credential(&production, None)
            .await
            .unwrap();
        assert_eq!(
            (credential.kind, credential.token.as_str()),
            (CredentialKind::Oidc, "oidc")
        );

        let project = ctx(
            &[
                ("EVE_MODEL_CONNECTION", "ai-gateway-project"),
                ("AI_GATEWAY_API_KEY", "k"),
                ("VERCEL_OIDC_TOKEN", "oidc"),
            ],
            store,
        );
        let credential = resolve_gateway_model_credential(&project, None)
            .await
            .unwrap();
        assert_eq!(credential.kind, CredentialKind::Oidc);
    }

    #[tokio::test]
    async fn reports_a_missing_credential_without_a_token() {
        let error = resolve_gateway_model_credential(&ctx(&[], Arc::default()), None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("AI_GATEWAY_API_KEY"));
    }

    #[tokio::test]
    async fn uses_the_selected_vercel_account_and_team_overrides() {
        let store = Arc::new(MemoryModelSecretStore::new());
        let secrets = Arc::new(ModelSecrets::new(store));
        secrets
            .write_vercel_session(
                &crate::model_auth::store::VercelSession {
                    access_token: "account-token".into(),
                    refresh_token: "refresh".into(),
                    expires_at: crate::model_auth::vercel::now_ms() + 3_600_000,
                    team_id: "team_a".into(),
                    team_name: "alice".into(),
                },
                crate::model_auth::vercel::VERCEL_MODEL_CLIENT_ID,
            )
            .await
            .unwrap();
        let ctx = ModelAuthContext::new(
            ModelAuthEnv::from_map([
                ("EVE_MODEL_CONNECTION", "vercel"),
                ("EVE_MODEL_TEAM", "team_b"),
            ]),
            secrets,
        );
        let credential = resolve_gateway_model_credential(&ctx, None).await.unwrap();
        assert_eq!(credential.kind, CredentialKind::Oauth);
        assert_eq!(credential.token, "account-token");
        assert_eq!(credential.team_id.as_deref(), Some("team_b"));
        assert_eq!(credential.team_name.as_deref(), Some("alice"));
    }
}
