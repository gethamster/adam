//! Ports of eve `setup/flows/model-login.test.ts`.
//!
//! adam's `/login` offers eve's `chatgpt`, `ai-gateway-key`, `openai` and
//! `anthropic` connections plus the Claude subscription
//! (`crate::flows::model_login_connection`'s module doc); eve's `vercel`
//! account connection is adapted. Each test quotes the eve title it ports.
//!
//! The following eve titles are **adapted**: `run_model_login`
//! (`crate::flows::model_login`'s module doc) does not port eve's
//! `applyConnection` authored-model rewrite/activation step or any Vercel
//! CLI/team machinery, so these cases have no adam counterpart:
//!
//! - "selects Grok when switching from ChatGPT to %s" (authored-model rewrite)
//! - "reuses the CLI team without any prompts or project linking" (Vercel CLI team)
//! - "opens login without warning when a saved Vercel session belongs to another client" (Vercel session)
//! - "asks for an available model if the preferred model is unavailable" (authored-model rewrite)
//! - "preserves the project's team when the CLI has switched teams" (Vercel CLI team)
//! - "does not mistake a foreign %s model for an eve helper" (authored-model rewrite)
//! - "preserves an explicitly authored eve helper's compatible custom model" (authored-model rewrite)
//! - "reuses CLI validation and source inspection exactly once" (Vercel CLI + authored-model rewrite)
//! - "retains %s models from automatic credential validation" (authored-model rewrite)
//! - "overlaps Gateway catalog loading with OAuth and does not validate the returned team again" (Vercel OAuth + Gateway catalog)
//! - "waits for a single runtime activation before reporting a changed connection ready" (runtime activation)
//! - "does not save a connection when an overlapping catalog request fails" (Gateway catalog)
//! - "changes teams without recompiling an unchanged Gateway model" (Vercel team)

use std::path::Path;

use adam_oauth::vault::{StoredToken, TokenVault, VaultKey};
use adam_setup::credentials::{
    CredentialKeyring, FakeKeyring, GatewayKeyValidation, read_gateway_api_key_from_keyring,
};
use adam_setup::env::{FixedClock, MapEnv};
use adam_setup::flows::chatgpt_auth::{CHATGPT_VAULT_PRINCIPAL, CHATGPT_VAULT_SCOPE};
use adam_setup::flows::model_login::{ModelLoginInput, ModelLoginResult, run_model_login};
use adam_setup::prompter::PlainPrompter;
use adam_setup::provider_settings::{
    ProviderSelection, read_provider_selection, write_provider_selection,
};
use adam_setup::step::Signal;
use adam_setup::{SetupError, SetupResult};

async fn vault() -> TokenVault {
    let pool = adam_oauth::db::open_in_memory().await.expect("pool");
    TokenVault::new(pool, VaultKey::derive("test-secret"))
}

fn clock() -> FixedClock {
    FixedClock(chrono::DateTime::from_timestamp(1_800_000_000, 0).expect("timestamp"))
}

async fn seed_chatgpt_session(vault: &TokenVault) {
    let token = StoredToken {
        access_token: "chat-token".to_string(),
        ..StoredToken::default()
    };
    vault
        .put(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL, &token, 0)
        .await
        .expect("seed chatgpt session");
}

/// eve's mocked provider catalog (`mocks.models`).
fn models(
    _provider: adam_model::model_auth::available_models::DirectModelProvider,
    key: &str,
) -> Result<Vec<String>, String> {
    if key == "bad-key" {
        return Err("The provider could not validate this key. Check it and retry /login.".into());
    }
    Ok(vec![
        "gpt-5.6-luna-fast".to_string(),
        "claude-sonnet-5".to_string(),
    ])
}

fn valid(_key: &str) -> GatewayKeyValidation {
    GatewayKeyValidation::Valid
}

fn invalid(_key: &str) -> GatewayKeyValidation {
    GatewayKeyValidation::Invalid {
        message: "The AI Gateway rejected this key.".to_string(),
    }
}

/// A keychain that is locked: every write fails.
#[derive(Default)]
struct LockedKeyring;

impl CredentialKeyring for LockedKeyring {
    fn set_password(&self, _service: &str, _account: &str, _password: &str) -> SetupResult<()> {
        Err(SetupError::message(
            "Unlock the OS secret store and retry /login.",
        ))
    }
    fn get_password(&self, _service: &str, _account: &str) -> SetupResult<Option<String>> {
        Ok(None)
    }
    fn delete_password(&self, _service: &str, _account: &str) -> SetupResult<()> {
        Ok(())
    }
}

struct Harness {
    dir: tempfile::TempDir,
    vault: TokenVault,
    env: MapEnv,
}

impl Harness {
    async fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("tempdir"),
            vault: vault().await,
            env: MapEnv::new(),
        }
    }

    fn root(&self) -> &Path {
        self.dir.path()
    }

    async fn run(
        &self,
        prompter: &PlainPrompter,
        keyring: &dyn CredentialKeyring,
        automatic: bool,
        validator: fn(&str) -> GatewayKeyValidation,
    ) -> SetupResult<ModelLoginResult> {
        let signal = Signal::none();
        let clock = clock();
        run_model_login(ModelLoginInput {
            project_root: self.root(),
            prompter,
            automatic,
            signal: &signal,
            keyring,
            vault: &self.vault,
            clock: &clock,
            env: &self.env,
            validate_gateway_key: Some(validator),
            home: None,
            chatgpt: None,
            list_direct_models: Some(models),
        })
        .await
    }
}

/// eve: "connects %s and returns directly to chat" (the `ai-gateway-key`,
/// `openai` and `anthropic` rows).
#[tokio::test]
async fn connects_a_model_api_key_and_returns_directly_to_chat() {
    let harness = Harness::new().await;
    let keyring = FakeKeyring::new();
    let (prompter, out) = PlainPrompter::scripted(["gateway-key", "new-key"]);

    let result = harness
        .run(&prompter, &keyring, false, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Ready { reload: true });
    // One picker (its header and its submission line both name it).
    assert_eq!(out.contents().matches("Choose a connection").count(), 2);
    assert_eq!(
        read_provider_selection(harness.root()).await,
        Some(ProviderSelection::GatewayKey)
    );
    assert_eq!(
        read_gateway_api_key_from_keyring(&keyring, harness.root()).expect("read"),
        Some("new-key".to_string())
    );

    for (id, selection, secret) in [
        ("openai", ProviderSelection::OpenAi, "openai-key"),
        ("anthropic", ProviderSelection::Anthropic, "anthropic-key"),
        (
            "openrouter",
            ProviderSelection::OpenRouter,
            "openrouter-key",
        ),
        ("tuara", ProviderSelection::Tuara, "tuara-key"),
    ] {
        let harness = Harness::new().await;
        let keyring = FakeKeyring::new();
        let (prompter, out) = PlainPrompter::scripted([id, "new-key"]);
        let result = harness
            .run(&prompter, &keyring, false, valid)
            .await
            .expect("login");
        assert_eq!(result, ModelLoginResult::Ready { reload: true }, "{id}");
        assert_eq!(out.contents().matches("Choose a connection").count(), 2);
        assert_eq!(
            read_provider_selection(harness.root()).await,
            Some(selection)
        );
        // eve `writeModelSecret(`${selected}-key`, key)`; the gateway key is untouched.
        assert_eq!(
            keyring
                .get_password(
                    adam_setup::credentials::KEYRING_SERVICE,
                    &adam_setup::model_auth_store::model_secret_account(harness.root(), secret),
                )
                .expect("read"),
            Some("new-key".to_string())
        );
        assert_eq!(
            read_gateway_api_key_from_keyring(&keyring, harness.root()).expect("read"),
            None
        );
        assert_eq!(
            adam_setup::provider_settings::model_connection_environment(harness.root()),
            Some([
                ("EVE_MODEL_CONNECTION", Some(id.to_string())),
                ("EVE_MODEL_KEY_SOURCE", Some("secret".to_string())),
            ])
        );
        assert!(!out.contents().contains("new-key"));
    }
}

/// eve: "does not save a rejected key", for a direct provider key: the model
/// listing that validates it fails, nothing is saved and the picker returns.
#[tokio::test]
async fn does_not_save_a_rejected_provider_key() {
    let harness = Harness::new().await;
    let keyring = FakeKeyring::new();
    let (prompter, out) = PlainPrompter::scripted(["openai", "bad-key"]);

    let result = harness
        .run(&prompter, &keyring, false, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Cancelled);
    assert_eq!(read_provider_selection(harness.root()).await, None);
    assert_eq!(
        keyring
            .get_password(
                adam_setup::credentials::KEYRING_SERVICE,
                &adam_setup::model_auth_store::model_secret_account(harness.root(), "openai-key"),
            )
            .expect("read"),
        None
    );
    assert!(out.contents().contains("could not validate this key"));
    assert!(!out.contents().contains("bad-key"));
}

/// eve: "keeps project selection ahead of environment and machine preferences".
#[tokio::test]
async fn keeps_project_selection_ahead_of_environment_and_machine_preferences() {
    let mut harness = Harness::new().await;
    harness.env = MapEnv::new().with("AI_GATEWAY_API_KEY", "explicit-key");
    write_provider_selection(harness.root(), ProviderSelection::ChatGpt, None)
        .await
        .expect("seed selection");
    seed_chatgpt_session(&harness.vault).await;
    let keyring = FakeKeyring::new();
    let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());

    let result = harness
        .run(&prompter, &keyring, true, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Ready { reload: false });
    assert_eq!(
        read_provider_selection(harness.root()).await,
        Some(ProviderSelection::ChatGpt)
    );
    assert!(!out.contents().contains("Choose a connection"));
}

/// eve: "returns to the composer on cancellation without replacing a broken explicit connection".
#[tokio::test]
async fn returns_to_the_composer_on_cancellation_without_replacing_a_broken_explicit_connection() {
    let harness = Harness::new().await;
    // The saved Claude subscription has no usable session any more.
    write_provider_selection(harness.root(), ProviderSelection::Claude, None)
        .await
        .expect("seed selection");
    let keyring = FakeKeyring::new();
    // An exhausted script cancels the connection picker.
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

    let result = harness
        .run(&prompter, &keyring, true, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Cancelled);
    assert_eq!(
        read_provider_selection(harness.root()).await,
        Some(ProviderSelection::Claude)
    );
}

/// eve: "does not save a rejected key".
#[tokio::test]
async fn does_not_save_a_rejected_key() {
    let harness = Harness::new().await;
    let keyring = FakeKeyring::new();
    // Pick the key rung, enter a bad key, then cancel the second picker.
    let (prompter, _out) = PlainPrompter::scripted(["gateway-key", "bad-key"]);

    let result = harness
        .run(&prompter, &keyring, false, invalid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Cancelled);
    assert_eq!(
        read_gateway_api_key_from_keyring(&keyring, harness.root()).expect("read"),
        None
    );
    assert_eq!(read_provider_selection(harness.root()).await, None);
}

/// eve: "reuses the machine default without a connection picker".
#[tokio::test]
async fn reuses_the_machine_default_without_a_connection_picker() {
    let harness = Harness::new().await;
    seed_chatgpt_session(&harness.vault).await;
    let keyring = FakeKeyring::new();
    let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());

    let result = harness
        .run(&prompter, &keyring, true, valid)
        .await
        .expect("login");

    // eve reports `reload: true` here because its ChatGPT broker refreshes
    // the token on reuse; adam reuses the vaulted session as-is.
    assert_eq!(result, ModelLoginResult::Ready { reload: false });
    assert!(!out.contents().contains("Choose a connection"));
    assert_eq!(
        read_provider_selection(harness.root()).await,
        Some(ProviderSelection::ChatGpt)
    );
}

/// eve: "returns to chat when key entry is cancelled".
#[tokio::test]
async fn returns_to_chat_when_key_entry_is_cancelled() {
    let harness = Harness::new().await;
    let keyring = FakeKeyring::new();
    let (prompter, _out) = PlainPrompter::scripted(["gateway-key"]);

    let result = harness
        .run(&prompter, &keyring, false, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Cancelled);
    assert_eq!(read_provider_selection(harness.root()).await, None);
}

/// eve: "keeps the selected connection intact when secure storage is unavailable".
#[tokio::test]
async fn keeps_the_selected_connection_intact_when_secure_storage_is_unavailable() {
    let harness = Harness::new().await;
    write_provider_selection(harness.root(), ProviderSelection::ChatGpt, None)
        .await
        .expect("seed selection");
    let keyring = LockedKeyring;
    let (prompter, out) = PlainPrompter::scripted(["gateway-key", "key"]);

    let result = harness
        .run(&prompter, &keyring, false, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Cancelled);
    assert_eq!(
        read_provider_selection(harness.root()).await,
        Some(ProviderSelection::ChatGpt)
    );
    assert!(out.contents().contains("Unlock the OS secret store"));
}

/// eve: "leaves an unchanged connection alone".
#[tokio::test]
async fn leaves_an_unchanged_connection_alone() {
    let harness = Harness::new().await;
    write_provider_selection(harness.root(), ProviderSelection::ChatGpt, None)
        .await
        .expect("seed selection");
    seed_chatgpt_session(&harness.vault).await;
    // Re-save the same settings in a form the writer never produces: any
    // rewrite would normalize it back.
    let settings_file = std::fs::read_dir(harness.root().join(".adam"))
        .expect("read dir")
        .next()
        .expect("settings file")
        .expect("entry")
        .path();
    let compact: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&settings_file).expect("read"))
            .expect("json");
    let hand_written = compact.to_string();
    std::fs::write(&settings_file, &hand_written).expect("rewrite");
    let keyring = FakeKeyring::new();
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

    let result = harness
        .run(&prompter, &keyring, true, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Ready { reload: false });
    assert_eq!(
        std::fs::read_to_string(&settings_file).expect("read"),
        hand_written
    );
}

/// eve: "honors explicit environment credentials in a deterministic order".
///
/// `AI_GATEWAY_API_KEY` wins over the ChatGPT fallback; with only provider
/// keys, `OPENAI_API_KEY` then `ANTHROPIC_API_KEY` (eve `environmentConnection`),
/// and the key stays where it was found (`keySource: environment`).
#[tokio::test]
async fn honors_explicit_environment_credentials_in_a_deterministic_order() {
    for (env, selection) in [
        (
            MapEnv::new()
                .with("OPENAI_API_KEY", "openai")
                .with("ANTHROPIC_API_KEY", "anthropic"),
            ProviderSelection::OpenAi,
        ),
        (
            MapEnv::new().with("ANTHROPIC_API_KEY", "anthropic"),
            ProviderSelection::Anthropic,
        ),
    ] {
        let mut harness = Harness::new().await;
        harness.env = env;
        let keyring = FakeKeyring::new();
        let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());
        let result = harness
            .run(&prompter, &keyring, true, valid)
            .await
            .expect("login");
        assert_eq!(result, ModelLoginResult::Ready { reload: false });
        assert!(!out.contents().contains("Choose a connection"));
        assert_eq!(
            read_provider_selection(harness.root()).await,
            Some(selection)
        );
        assert_eq!(
            adam_setup::provider_settings::model_connection_environment(harness.root())
                .expect("saved")[1],
            ("EVE_MODEL_KEY_SOURCE", Some("environment".to_string()))
        );
    }

    let mut harness = Harness::new().await;
    harness.env = MapEnv::new().with("AI_GATEWAY_API_KEY", "gateway");
    std::fs::write(
        harness.root().join(".env.local"),
        "AI_GATEWAY_API_KEY=gateway\n",
    )
    .expect("seed env");
    let keyring = FakeKeyring::new();
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

    let result = harness
        .run(&prompter, &keyring, true, valid)
        .await
        .expect("login");

    assert_eq!(result, ModelLoginResult::Ready { reload: false });
    assert_eq!(
        read_provider_selection(harness.root()).await,
        Some(ProviderSelection::GatewayKey)
    );
}
