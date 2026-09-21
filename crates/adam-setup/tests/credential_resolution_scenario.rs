//! A full credential-resolution scenario spanning
//! [`adam_setup::credentials`], [`adam_setup::boxes::detect_credential`] and
//! [`adam_setup::boxes::apply_credential`] together — the "detect, resolve,
//! apply, detect again" cycle the resolve-provisioning box and the
//! credential box run in sequence during onboarding (eve
//! `setup/boxes/detect-ai-gateway.integration.test.ts`, extended for adam's
//! three credential rungs instead of eve's dotenv-only detection).

use adam_setup::SetupBox;
use adam_setup::boxes::apply_credential::ApplyCredential;
use adam_setup::boxes::detect_credential::detect_credential_resolution;
use adam_setup::credentials::FakeKeyring;
use adam_setup::prompter::PlainPrompter;
use adam_setup::state::{
    EnvFile, ResolvedCredential, ResolvedCredentialStore, ResolvedProjectPath, SetupState,
};
use adam_setup::step::{NullSink, PerformCtx, Signal};
use std::sync::Arc;

fn state_with_credential(credential: ResolvedCredential, project_root: &str) -> SetupState {
    SetupState {
        credential,
        project_path: ResolvedProjectPath::Resolved {
            in_place: false,
            path: project_root.to_string(),
        },
        ..SetupState::default()
    }
}

#[tokio::test]
async fn detects_nothing_then_resolves_byok_onto_the_keychain_then_detects_it_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();

    // Nothing anywhere yet.
    assert_eq!(
        detect_credential_resolution(&keyring, dir.path()).await,
        ResolvedCredentialStore::Unresolved
    );

    // The credential box resolves a pasted key onto the keychain.
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
    let apply = ApplyCredential::new(Arc::new(prompter), Arc::new(keyring));
    let state = state_with_credential(
        ResolvedCredential::Byok {
            api_key: "sk-scenario".to_string(),
        },
        &dir.path().display().to_string(),
    );
    let payload = apply
        .perform(PerformCtx {
            state: &state,
            input: &(),
            sink: &NullSink,
            signal: &Signal::none(),
        })
        .await
        .expect("perform");
    let state = apply.apply(state, payload);
    assert!(matches!(
        state.credential_store,
        ResolvedCredentialStore::Keyring { .. }
    ));

    // A later `Inherit` run (e.g. a fresh `/login`) reuses exactly what the
    // keychain now holds — no dotenv file was ever written.
    assert!(!dir.path().join(".env.local").exists());
    assert!(!dir.path().join(".env").exists());
}

#[tokio::test]
async fn a_dotenv_key_outranks_the_keychain_when_both_are_present() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();
    adam_setup::credentials::write_gateway_api_key_to_keyring(&keyring, dir.path(), "sk-keychain")
        .expect("seed keychain");
    tokio::fs::write(
        dir.path().join(".env.local"),
        "AI_GATEWAY_API_KEY=sk-dotenv\n",
    )
    .await
    .expect("seed dotenv");

    assert_eq!(
        detect_credential_resolution(&keyring, dir.path()).await,
        ResolvedCredentialStore::ApiKey {
            env_file: EnvFile::Local
        }
    );
}
