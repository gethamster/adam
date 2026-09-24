//! THE CREDENTIAL DETECTION BOX: reads the scaffolded project's `.env.local`,
//! `.env` and the OS keychain for an existing gateway key so the credential
//! step can skip work already done (eve `setup/boxes/detect-ai-gateway.ts`).
//!
//! Pure detection: it prompts for nothing, so the single gather produces an
//! empty input in every mode. eve only scans the two dotenv files; adam adds
//! the OS keychain, the third of its three credential rungs.

use std::path::Path;

use async_trait::async_trait;

use crate::SetupResult;
use crate::credentials::{
    CredentialKeyring, GATEWAY_API_KEY_ENV_VAR, read_gateway_api_key_from_keyring,
};
use crate::state::{EnvFile, ResolvedCredentialStore, SetupState, require_project_path};
use crate::step::{GatherCtx, PerformCtx, SetupBox};

const ENV_FILE_CANDIDATES: &[EnvFile] = &[EnvFile::Local, EnvFile::Plain];

/// Parses one dotenv line for `key`'s value, ignoring comments and blanks,
/// unquoting a `"..."`-wrapped value (eve `readEnvValue`).
fn read_env_value(line: &str, key: &str) -> Option<String> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let prefix = format!("{key}=");
    let raw = trimmed.strip_prefix(&prefix)?;
    if raw.is_empty() {
        return None;
    }
    let unquoted = if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        &raw[1..raw.len() - 1]
    } else {
        raw
    };
    (!unquoted.is_empty()).then(|| unquoted.to_string())
}

async fn has_api_key_in_file(file_path: &Path, key: &str) -> bool {
    let Ok(contents) = tokio::fs::read_to_string(file_path).await else {
        return false;
    };
    contents
        .split('\n')
        .any(|line| read_env_value(line, key).is_some())
}

/// The first env file (`.env.local`, then `.env`) defining a non-empty value
/// for `key`, or `None` when neither does (eve `findEnvFileWithKey`).
pub async fn find_env_file_with_key(project_root: &Path, key: &str) -> Option<EnvFile> {
    for candidate in ENV_FILE_CANDIDATES {
        if has_api_key_in_file(&project_root.join(candidate.file_name()), key).await {
            return Some(*candidate);
        }
    }
    None
}

/// Detects a gateway credential already resolvable at `project_root`, ranking
/// a dotenv file above the OS keychain — a file a user can see and edit wins
/// over a store nothing on-screen names (eve `detectAiGatewayResolution`,
/// extended with adam's keychain rung).
pub async fn detect_credential_resolution(
    keyring: &dyn CredentialKeyring,
    project_root: &Path,
) -> ResolvedCredentialStore {
    if let Some(env_file) = find_env_file_with_key(project_root, GATEWAY_API_KEY_ENV_VAR).await {
        return ResolvedCredentialStore::ApiKey { env_file };
    }
    if let Ok(Some(_)) = read_gateway_api_key_from_keyring(keyring, project_root) {
        return ResolvedCredentialStore::Keyring {
            account: crate::credentials::keyring_account(project_root),
        };
    }
    ResolvedCredentialStore::Unresolved
}

/// THE CREDENTIAL DETECTION BOX.
pub struct DetectCredential {
    keyring: std::sync::Arc<dyn CredentialKeyring>,
}

impl DetectCredential {
    pub fn new(keyring: std::sync::Arc<dyn CredentialKeyring>) -> Self {
        Self { keyring }
    }
}

#[async_trait]
impl SetupBox<SetupState, (), ResolvedCredentialStore> for DetectCredential {
    fn id(&self) -> &str {
        "detect-credential"
    }

    fn should_run(&self, state: &SetupState) -> bool {
        matches!(
            state.project_path,
            crate::state::ResolvedProjectPath::Resolved { .. }
        )
    }

    async fn gather(&self, ctx: GatherCtx<'_, SetupState, ()>) -> SetupResult<()> {
        let _ = ctx;
        Ok(())
    }

    async fn perform(
        &self,
        ctx: PerformCtx<'_, SetupState, ()>,
    ) -> SetupResult<ResolvedCredentialStore> {
        let project_root = require_project_path(ctx.state)?;
        Ok(detect_credential_resolution(self.keyring.as_ref(), Path::new(project_root)).await)
    }

    fn apply(&self, mut state: SetupState, payload: ResolvedCredentialStore) -> SetupState {
        state.credential_store = payload;
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::FakeKeyring;
    use crate::runner::{RunnerOptions, run_headless, run_interactive};
    use crate::step::{NullSink, erase};

    fn state_with_project_path(path: &str) -> SetupState {
        SetupState {
            project_path: crate::state::ResolvedProjectPath::Resolved {
                in_place: false,
                path: path.to_string(),
            },
            ..SetupState::default()
        }
    }

    #[tokio::test]
    async fn records_an_existing_api_key_from_env_local_through_apply() {
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(
            dir.path().join(".env.local"),
            "AI_GATEWAY_API_KEY=test-key\n",
        )
        .await
        .expect("write");
        let boxed = erase(DetectCredential::new(std::sync::Arc::new(
            FakeKeyring::new(),
        )));
        let state = state_with_project_path(&dir.path().display().to_string());

        let result = run_interactive(&[boxed], state, &NullSink, &RunnerOptions::new())
            .await
            .expect("run");
        let state = result.state().expect("state");
        assert_eq!(
            state.credential_store,
            ResolvedCredentialStore::ApiKey {
                env_file: EnvFile::Local
            }
        );
    }

    #[tokio::test]
    async fn falls_back_to_env_when_env_local_has_no_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(
            dir.path().join(".env"),
            "AI_GATEWAY_API_KEY=\"quoted-key\"\n",
        )
        .await
        .expect("write");
        let boxed = erase(DetectCredential::new(std::sync::Arc::new(
            FakeKeyring::new(),
        )));
        let state = state_with_project_path(&dir.path().display().to_string());

        let next = run_headless(&[boxed], state, &NullSink, &RunnerOptions::new())
            .await
            .expect("headless run");
        assert_eq!(
            next.credential_store,
            ResolvedCredentialStore::ApiKey {
                env_file: EnvFile::Plain
            }
        );
    }

    #[tokio::test]
    async fn falls_back_to_the_keychain_when_no_file_has_a_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        crate::credentials::write_gateway_api_key_to_keyring(&keyring, dir.path(), "sk-keychain")
            .expect("write");
        let boxed = erase(DetectCredential::new(std::sync::Arc::new(keyring)));
        let state = state_with_project_path(&dir.path().display().to_string());

        let next = run_headless(&[boxed], state, &NullSink, &RunnerOptions::new())
            .await
            .expect("headless run");
        assert_eq!(
            next.credential_store,
            ResolvedCredentialStore::Keyring {
                account: crate::credentials::keyring_account(dir.path())
            }
        );
    }

    /// eve `detect-ai-gateway.integration.test.ts` "keeps project resolution separate from
    /// API-key detection": a linked deploy target must not influence credential detection.
    #[tokio::test]
    async fn keeps_project_resolution_separate_from_api_key_detection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let boxed = erase(DetectCredential::new(std::sync::Arc::new(
            FakeKeyring::new(),
        )));
        let state = SetupState {
            project: crate::deploy::DeployResolution::Linked {
                target: crate::deploy::DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
            ..state_with_project_path(&dir.path().display().to_string())
        };

        let next = run_headless(&[boxed], state, &NullSink, &RunnerOptions::new())
            .await
            .expect("headless run");
        assert_eq!(next.credential_store, ResolvedCredentialStore::Unresolved);
    }

    #[tokio::test]
    async fn is_skipped_while_the_project_path_is_unresolved() {
        let boxed = erase(DetectCredential::new(std::sync::Arc::new(
            FakeKeyring::new(),
        )));
        let state = SetupState::default();

        let next = run_headless(&[boxed], state.clone(), &NullSink, &RunnerOptions::new())
            .await
            .expect("headless run");
        assert_eq!(next.credential_store, ResolvedCredentialStore::Unresolved);
        assert_eq!(next, state);
    }
}
