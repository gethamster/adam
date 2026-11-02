//! Cycling through every connection and confirming persisted settings never
//! drift from the real credential (eve
//! `setup/flows/provider-selection-cycle.integration.test.ts`), exercised
//! through [`adam_setup::flows::model_login::run_model_login`] — eve's own
//! test drives `runModelLogin`, not the lower-level picker-only provider
//! flow.
//!
//! eve cycles five connections (`chatgpt`, `vercel`, `ai-gateway-key`,
//! `openai`, `anthropic`) through the explicit connection picker (eve's test
//! never sets `automatic`, so every rung goes through
//! `authenticateModelConnection`). adam has no `vercel` rung by design (adam
//! deploys to self-hosted targets, not a Vercel team; see
//! [`adam_setup::flows::model_login_connection`]'s module doc), so this port
//! cycles adam's five real rungs instead: `chatgpt`, `claude` (adam's own
//! subscription rung, replacing eve's `vercel` slot), `ai-gateway-key`,
//! `openai` and `anthropic`, each through `run_model_login`'s explicit
//! picker (`automatic: false`), exactly as eve's test does.
//!
//! `chatgpt`/`claude` are OAuth subscriptions with no interactive sign-in a
//! unit test can script (see `crate::flows::chatgpt_auth`'s real
//! PKCE/device-code flow); both `ensure_chatgpt_auth`/`ensure_claude_auth`
//! short-circuit before any network call when the vault already holds an
//! unexpired session, so — as `adam-setup/tests/model_login_ported.rs`
//! already does — each seeds that session first, so the explicit pick
//! resolves deterministically with no browser or device code involved.

use adam_oauth::vault::{StoredToken, TokenVault, VaultKey};
use adam_setup::credentials::{
    CredentialKeyring, FakeKeyring, GatewayKeyValidation, KEYRING_SERVICE,
    read_gateway_api_key_from_keyring,
};
use adam_setup::env::{FixedClock, MapEnv};
use adam_setup::flows::chatgpt_auth::{CHATGPT_VAULT_PRINCIPAL, CHATGPT_VAULT_SCOPE};
use adam_setup::flows::claude_auth::{CLAUDE_VAULT_PRINCIPAL, CLAUDE_VAULT_SCOPE};
use adam_setup::flows::model_login::{ModelLoginInput, ModelLoginResult, run_model_login};
use adam_setup::prompter::PlainPrompter;
use adam_setup::provider_settings::{ProviderSelection, read_provider_selection};
use adam_setup::step::Signal;

async fn vault() -> TokenVault {
    let pool = adam_oauth::db::open_in_memory().await.expect("pool");
    TokenVault::new(pool, VaultKey::derive("test-secret"))
}

fn clock() -> FixedClock {
    FixedClock(chrono::DateTime::from_timestamp(1_800_000_000, 0).expect("timestamp"))
}

fn valid(_key: &str) -> GatewayKeyValidation {
    GatewayKeyValidation::Valid
}

fn models(
    _provider: adam_model::model_auth::available_models::DirectModelProvider,
    key: &str,
) -> Result<Vec<String>, String> {
    let _ = key;
    Ok(vec!["gpt-5.6-luna-fast".to_string()])
}

/// eve: "switches all five connections while keeping keys out of project
/// files", adapted to adam's five real rungs.
#[tokio::test]
async fn switches_every_connection_while_keeping_keys_out_of_project_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    tokio::fs::write(root.join(".env.local"), "USER_SETTING=preserved\n")
        .await
        .expect("seed env");
    let keyring = FakeKeyring::new();
    let vault = vault().await;
    let clock = clock();
    let env = MapEnv::new();
    let signal = Signal::none();

    let seed_chatgpt = StoredToken {
        access_token: "chat-token".to_string(),
        ..StoredToken::default()
    };
    vault
        .put(
            CHATGPT_VAULT_SCOPE,
            CHATGPT_VAULT_PRINCIPAL,
            &seed_chatgpt,
            0,
        )
        .await
        .expect("seed chatgpt session");
    let (prompter, _out) = PlainPrompter::scripted(["chatgpt"]);
    let result = run_model_login(ModelLoginInput {
        project_root: root,
        prompter: &prompter,
        automatic: false,
        signal: &signal,
        keyring: &keyring,
        vault: &vault,
        clock: &clock,
        env: &env,
        validate_gateway_key: Some(valid),
        home: None,
        chatgpt: None,
        list_direct_models: Some(models),
    })
    .await
    .expect("chatgpt login");
    assert_eq!(result, ModelLoginResult::Ready { reload: true });
    assert_eq!(
        read_provider_selection(root).await,
        Some(ProviderSelection::ChatGpt)
    );

    let seed_claude = StoredToken {
        access_token: "claude-token".to_string(),
        ..StoredToken::default()
    };
    vault
        .put(CLAUDE_VAULT_SCOPE, CLAUDE_VAULT_PRINCIPAL, &seed_claude, 0)
        .await
        .expect("seed claude session");
    let (prompter, _out) = PlainPrompter::scripted(["claude"]);
    let result = run_model_login(ModelLoginInput {
        project_root: root,
        prompter: &prompter,
        automatic: false,
        signal: &signal,
        keyring: &keyring,
        vault: &vault,
        clock: &clock,
        env: &env,
        validate_gateway_key: Some(valid),
        home: None,
        chatgpt: None,
        list_direct_models: Some(models),
    })
    .await
    .expect("claude login");
    assert_eq!(result, ModelLoginResult::Ready { reload: true });
    assert_eq!(
        read_provider_selection(root).await,
        Some(ProviderSelection::Claude)
    );

    let (prompter, out) = PlainPrompter::scripted(["gateway-key", "entered-secret"]);
    let result = run_model_login(ModelLoginInput {
        project_root: root,
        prompter: &prompter,
        automatic: false,
        signal: &signal,
        keyring: &keyring,
        vault: &vault,
        clock: &clock,
        env: &env,
        validate_gateway_key: Some(valid),
        home: None,
        chatgpt: None,
        list_direct_models: Some(models),
    })
    .await
    .expect("gateway key login");
    assert_eq!(result, ModelLoginResult::Ready { reload: true });
    assert!(!out.contents().contains("entered-secret"));
    assert_eq!(
        read_provider_selection(root).await,
        Some(ProviderSelection::GatewayKey)
    );
    assert_eq!(
        read_gateway_api_key_from_keyring(&keyring, root).expect("read"),
        Some("entered-secret".to_string())
    );

    for (id, selection, secret_name) in [
        ("openai", ProviderSelection::OpenAi, "openai-key"),
        ("anthropic", ProviderSelection::Anthropic, "anthropic-key"),
        (
            "openrouter",
            ProviderSelection::OpenRouter,
            "openrouter-key",
        ),
        ("tuara", ProviderSelection::Tuara, "tuara-key"),
    ] {
        let (prompter, out) = PlainPrompter::scripted([id, "entered-secret"]);
        let result = run_model_login(ModelLoginInput {
            project_root: root,
            prompter: &prompter,
            automatic: false,
            signal: &signal,
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            env: &env,
            validate_gateway_key: Some(valid),
            home: None,
            chatgpt: None,
            list_direct_models: Some(models),
        })
        .await
        .expect("provider key login");
        assert_eq!(result, ModelLoginResult::Ready { reload: true }, "{id}");
        assert!(!out.contents().contains("entered-secret"));
        assert_eq!(read_provider_selection(root).await, Some(selection));
        assert_eq!(
            keyring
                .get_password(
                    KEYRING_SERVICE,
                    &adam_setup::model_auth_store::model_secret_account(root, secret_name),
                )
                .expect("read"),
            Some("entered-secret".to_string())
        );
    }

    // No raw secret ever lands in the persisted settings file.
    let settings = tokio::fs::read_to_string(root.join(".adam").join("provider.json"))
        .await
        .expect("read settings");
    assert!(!settings.contains("entered-secret"));
    assert!(!settings.contains("chat-token"));
    assert!(!settings.contains("claude-token"));

    // The pre-existing `.env.local` content survives the whole cycle: none
    // of these rungs write a key to it (adam saves every key-based rung to
    // the OS keyring instead).
    assert_eq!(
        tokio::fs::read_to_string(root.join(".env.local"))
            .await
            .expect("read env"),
        "USER_SETTING=preserved\n"
    );

    // Exactly three rungs persist a raw secret in the keyring (gateway,
    // openai, anthropic, each asserted above); chatgpt/claude are OAuth
    // sessions in the vault, not keyring secrets.
}
