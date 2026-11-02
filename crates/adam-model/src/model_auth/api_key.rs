//! Resolving a provider API key (`internal/model-auth/api-key.ts`).

use super::env::{MODEL_CONNECTION_ENV, MODEL_KEY_SOURCE_ENV};
use super::store::{ModelKeyProvider, ModelSecrets, model_key_secret_name};
use super::{ModelAuthEnv, ModelAuthError, ModelAuthResult};

/// `resolveModelApiKey`: the environment key unless `/login` chose a saved key; under `adam dev`
/// a key saved by `/login` stands in for a missing environment key. Outside development the
/// machine secret store is never read.
pub async fn resolve_model_api_key(
    provider: ModelKeyProvider,
    env: &ModelAuthEnv,
    secrets: &ModelSecrets,
) -> ModelAuthResult<String> {
    let value = env.get(provider.env_var());
    let dev = env.is_dev();
    let source = if dev && env.get(MODEL_CONNECTION_ENV).as_deref() == Some(provider.connection()) {
        env.get(MODEL_KEY_SOURCE_ENV)
    } else {
        None
    };
    if let Some(value) = value.filter(|value| !value.trim().is_empty())
        && source.as_deref() != Some("secret")
    {
        return Ok(value);
    }
    if dev
        && source.as_deref() != Some("environment")
        && let Some(stored) = secrets
            .read_model_secret(model_key_secret_name(provider))
            .await?
            .filter(|stored| !stored.is_empty())
    {
        return Ok(stored);
    }
    if source.as_deref() == Some("secret") {
        return Err(ModelAuthError::message(
            "The selected saved API key is unavailable. Run /login to reconnect.",
        ));
    }
    Err(ModelAuthError::message(format!(
        "Set {}{}.",
        provider.env_var(),
        if dev {
            " or connect with /login"
        } else {
            " in the server environment"
        }
    )))
}

#[cfg(test)]
mod tests {
    //! The `resolveModelApiKey` cases of `internal/model-auth/transport.test.ts`.

    use std::sync::Arc;

    use super::*;
    use crate::model_auth::store::MemoryModelSecretStore;

    fn secrets() -> (Arc<MemoryModelSecretStore>, ModelSecrets) {
        let store = Arc::new(MemoryModelSecretStore::new());
        store.insert("openai-key", "stored-secret");
        store.insert("anthropic-key", "stored-secret");
        (store.clone(), ModelSecrets::new(store))
    }

    /// "uses explicit server keys without reading the machine secret store"
    #[tokio::test]
    async fn routers_resolve_their_selected_saved_key_separately_from_shell_keys() {
        let store = Arc::new(MemoryModelSecretStore::new());
        store.insert("openrouter-key", "saved-openrouter");
        store.insert("tuara-key", "saved-tuara");
        let secrets = ModelSecrets::new(store);
        for (provider, name) in [
            (ModelKeyProvider::OpenRouter, "openrouter"),
            (ModelKeyProvider::Tuara, "tuara"),
        ] {
            let env = ModelAuthEnv::from_map([
                ("EVE_DEV", "1"),
                ("EVE_MODEL_CONNECTION", name),
                ("EVE_MODEL_KEY_SOURCE", "secret"),
                ("OPENROUTER_API_KEY", "shell-openrouter"),
                ("TUARA_API_KEY", "shell-tuara"),
            ]);
            assert_eq!(
                resolve_model_api_key(provider, &env, &secrets)
                    .await
                    .unwrap(),
                format!("saved-{name}")
            );
        }
    }

    #[tokio::test]
    async fn uses_explicit_server_keys_without_reading_the_machine_secret_store() {
        let (store, secrets) = secrets();
        store.fail(true);
        let env = ModelAuthEnv::from_map([("OPENAI_API_KEY", "server-key")]);
        assert_eq!(
            resolve_model_api_key(ModelKeyProvider::OpenAi, &env, &secrets)
                .await
                .unwrap(),
            "server-key"
        );
    }

    /// "never falls back to machine credentials in production"
    #[tokio::test]
    async fn never_falls_back_to_machine_credentials_in_production() {
        let (store, secrets) = secrets();
        store.fail(true);
        let error = resolve_model_api_key(
            ModelKeyProvider::Anthropic,
            &ModelAuthEnv::from_map([("EVE_DEV", "")]),
            &secrets,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("server environment"), "{error}");
    }

    /// "honors a project key chosen in /login over a different shell key"
    #[tokio::test]
    async fn honors_a_project_key_chosen_in_login_over_a_different_shell_key() {
        let (_, secrets) = secrets();
        let env = ModelAuthEnv::from_map([
            ("EVE_DEV", "1"),
            ("EVE_MODEL_CONNECTION", "openai"),
            ("EVE_MODEL_KEY_SOURCE", "secret"),
            ("OPENAI_API_KEY", "different-shell-key"),
        ]);
        assert_eq!(
            resolve_model_api_key(ModelKeyProvider::OpenAi, &env, &secrets)
                .await
                .unwrap(),
            "stored-secret"
        );
    }

    /// "does not replace a missing environment connection with a stored key"
    #[tokio::test]
    async fn does_not_replace_a_missing_environment_connection_with_a_stored_key() {
        let (store, secrets) = secrets();
        store.fail(true);
        let env = ModelAuthEnv::from_map([
            ("EVE_DEV", "1"),
            ("EVE_MODEL_CONNECTION", "openai"),
            ("EVE_MODEL_KEY_SOURCE", "environment"),
        ]);
        let error = resolve_model_api_key(ModelKeyProvider::OpenAi, &env, &secrets)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("OPENAI_API_KEY"), "{error}");
    }

    #[tokio::test]
    async fn reads_a_saved_key_under_adam_dev() {
        let (_, secrets) = secrets();
        let env = ModelAuthEnv::from_map([("EVE_DEV", "1")]);
        assert_eq!(
            resolve_model_api_key(ModelKeyProvider::OpenAi, &env, &secrets)
                .await
                .unwrap(),
            "stored-secret"
        );
    }
}
