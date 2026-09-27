//! THE CREDENTIAL BOX. Executes the resolved [`ResolvedCredential`] after the
//! resolve-provisioning box has decided it (eve
//! `setup/boxes/apply-ai-gateway-credential.ts`).
//!
//! It carries nothing about that decision itself — `Byok` always re-asserts a
//! pasted key, `Inherit` reuses whatever the environment already provides,
//! and `Byop` leaves provider credentials to the scaffolded provider block —
//! it only executes it. eve's `inherit` pulls a linked Vercel project's OIDC
//! token; adam has no linked-project gate on a model credential, so `Inherit`
//! here walks the same three-rung ladder [`crate::boxes::detect_credential`]
//! reads: a dotenv file, then the OS keychain. A brokered OAuth token
//! (ChatGPT / Claude subscription) is not inherited here — it is established
//! by [`crate::flows::model_login`], which runs the sign-in interactively;
//! this box only ever *reuses* what local files or the keychain already hold.
//!
//! Because `Inherit` never guards on a linked Vercel project the way eve's `shouldRun` and
//! `perform` do, five of eve `apply-ai-gateway-credential.test.ts`'s cases have no adam
//! equivalent and are adapted: "pulls env for a linked project and returns the detected AI
//! Gateway (inherit)"; "does not claim success when the env pull fails (inherit)"; "skips when a
//! key is already resolved and the plan only inherits" (eve gates this on an unlinked project,
//! not the already-resolved key the title names); "inherits for a freshly-linked project even
//! with a key already detected"; "skips inherit when no project is linked".

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::boxes::detect_credential::detect_credential_resolution;
use crate::credentials::{
    CredentialKeyring, write_gateway_api_key_to_env, write_gateway_api_key_to_keyring,
};
use crate::prompter::Prompter;
use crate::state::{ResolvedCredential, ResolvedCredentialStore, SetupState, require_project_path};
use crate::step::{GatherCtx, PerformCtx, SetupBox};

/// THE CREDENTIAL BOX.
pub struct ApplyCredential {
    prompter: Arc<dyn Prompter>,
    keyring: Arc<dyn CredentialKeyring>,
}

impl ApplyCredential {
    pub fn new(prompter: Arc<dyn Prompter>, keyring: Arc<dyn CredentialKeyring>) -> Self {
        Self { prompter, keyring }
    }
}

#[async_trait]
impl SetupBox<SetupState, (), ResolvedCredentialStore> for ApplyCredential {
    fn id(&self) -> &str {
        "apply-credential"
    }

    fn should_run(&self, state: &SetupState) -> bool {
        !matches!(state.credential, ResolvedCredential::Byop)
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
        let path = Path::new(project_root);
        match &ctx.state.credential {
            ResolvedCredential::Byop => Ok(ResolvedCredentialStore::Unresolved),
            ResolvedCredential::Byok { api_key } => {
                // The OS keychain is adam's default rung; a dotenv file is the
                // fallback for a keychain the host has no access to (headless
                // CI, a container with no Secret Service).
                if let Ok(account) =
                    write_gateway_api_key_to_keyring(self.keyring.as_ref(), path, api_key)
                {
                    self.prompter
                        .log()
                        .success("Saved the model credential to the OS keychain.");
                    return Ok(ResolvedCredentialStore::Keyring { account });
                }
                let location = write_gateway_api_key_to_env(path, api_key).await?;
                self.prompter.log().success(&format!(
                    "Wrote {} to {}",
                    location.env_key, location.env_path
                ));
                Ok(ResolvedCredentialStore::ApiKey {
                    env_file: crate::state::EnvFile::Local,
                })
            }
            ResolvedCredential::Inherit => {
                let resolution = detect_credential_resolution(self.keyring.as_ref(), path).await;
                if resolution == ResolvedCredentialStore::Unresolved {
                    self.prompter.log().warning(&format!(
                        "No {} found in the OS keychain or a dotenv file. The agent will not \
                         reach a model until you connect one with `/login` or set \
                         {} in .env.local.",
                        crate::credentials::GATEWAY_API_KEY_ENV_VAR,
                        crate::credentials::GATEWAY_API_KEY_ENV_VAR,
                    ));
                }
                Ok(resolution)
            }
        }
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
    use crate::prompter::PlainPrompter;
    use crate::runner::{RunnerOptions, run_headless};
    use crate::state::EnvFile;
    use crate::step::{NullSink, PerformCtx, Signal, erase};

    fn state_with(credential: ResolvedCredential, project_root: &str) -> SetupState {
        SetupState {
            credential,
            project_path: crate::state::ResolvedProjectPath::Resolved {
                in_place: false,
                path: project_root.to_string(),
            },
            ..SetupState::default()
        }
    }

    fn prompter() -> Arc<dyn Prompter> {
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
        Arc::new(prompter)
    }

    /// eve `apply-ai-gateway-credential.test.ts` "writes a pasted key and never pulls env
    /// (byok)": a `Byok` plan always writes the pasted key without any env-pull step; adam has
    /// no `vercel env pull` at all, so every `Byok` write is trivially "never pulls env" — here
    /// it writes to the OS keychain, adam's default rung, rather than eve's dotenv file.
    #[tokio::test]
    async fn writes_a_pasted_key_to_the_keychain_byok() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring: Arc<dyn CredentialKeyring> = Arc::new(FakeKeyring::new());
        let box_ = ApplyCredential::new(prompter(), Arc::clone(&keyring));
        let state = state_with(
            ResolvedCredential::Byok {
                api_key: "sk-test".to_string(),
            },
            &dir.path().display().to_string(),
        );

        let payload = box_
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &NullSink,
                signal: &Signal::none(),
            })
            .await
            .expect("perform");
        assert_eq!(
            payload,
            ResolvedCredentialStore::Keyring {
                account: crate::credentials::keyring_account(dir.path())
            }
        );
        assert_eq!(
            crate::credentials::read_gateway_api_key_from_keyring(keyring.as_ref(), dir.path())
                .expect("read"),
            Some("sk-test".to_string())
        );
    }

    #[tokio::test]
    async fn pulls_a_dotenv_key_for_inherit() {
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(
            dir.path().join(".env.local"),
            "AI_GATEWAY_API_KEY=inherited\n",
        )
        .await
        .expect("write");
        let box_ = ApplyCredential::new(prompter(), Arc::new(FakeKeyring::new()));
        let state = state_with(
            ResolvedCredential::Inherit,
            &dir.path().display().to_string(),
        );

        let payload = box_
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &NullSink,
                signal: &Signal::none(),
            })
            .await
            .expect("perform");
        assert_eq!(
            payload,
            ResolvedCredentialStore::ApiKey {
                env_file: EnvFile::Local
            }
        );
    }

    /// eve `apply-ai-gateway-credential.test.ts` "warns and stays unresolved when inheriting
    /// without a linked project": adam's `Inherit` has no linked-Vercel-project gate, so the
    /// analogous unresolved case is nothing to reuse in the dotenv/keychain ladder.
    #[tokio::test]
    async fn warns_and_stays_unresolved_when_inheriting_with_nothing_to_reuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let box_ = ApplyCredential::new(prompter(), Arc::new(FakeKeyring::new()));
        let state = state_with(
            ResolvedCredential::Inherit,
            &dir.path().display().to_string(),
        );

        let payload = box_
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &NullSink,
                signal: &Signal::none(),
            })
            .await
            .expect("perform");
        assert_eq!(payload, ResolvedCredentialStore::Unresolved);
    }

    /// eve `apply-ai-gateway-credential.test.ts` "leaves provider-owned credentials alone for
    /// byop" and "skips byop because provider credentials are scaffold-owned": both eve cases
    /// exercise the same `byop` plan through `shouldRun` and `perform` respectively; this one
    /// test asserts both — `should_run` is false and `perform` leaves the keyring untouched.
    #[tokio::test]
    async fn leaves_provider_owned_credentials_alone_for_byop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring: Arc<dyn CredentialKeyring> = Arc::new(FakeKeyring::new());
        let box_ = ApplyCredential::new(prompter(), Arc::clone(&keyring));
        let state = state_with(ResolvedCredential::Byop, &dir.path().display().to_string());

        assert!(!box_.should_run(&state));
        let payload = box_
            .perform(PerformCtx {
                state: &state,
                input: &(),
                sink: &NullSink,
                signal: &Signal::none(),
            })
            .await
            .expect("perform");
        assert_eq!(payload, ResolvedCredentialStore::Unresolved);
        assert_eq!(
            crate::credentials::read_gateway_api_key_from_keyring(keyring.as_ref(), dir.path())
                .expect("read"),
            None
        );
    }

    /// eve `apply-ai-gateway-credential.test.ts` "runs and writes the key for a byok plan even
    /// when a key already exists": a `Byok` plan always re-asserts the pasted key, even when
    /// `credential_store` already holds a resolved credential from a previous run.
    #[tokio::test]
    async fn runs_and_overwrites_the_key_for_byok_even_when_a_credential_is_already_resolved() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring: Arc<dyn CredentialKeyring> = Arc::new(FakeKeyring::new());
        let boxed = erase(ApplyCredential::new(prompter(), Arc::clone(&keyring)));
        let mut state = state_with(
            ResolvedCredential::Byok {
                api_key: "sk-new".to_string(),
            },
            &dir.path().display().to_string(),
        );
        state.credential_store = ResolvedCredentialStore::Keyring {
            account: "stale-account".to_string(),
        };
        assert!(boxed.should_run(&state));

        let next = run_headless(&[boxed], state, &NullSink, &RunnerOptions::new())
            .await
            .expect("headless run");
        assert_eq!(
            next.credential_store,
            ResolvedCredentialStore::Keyring {
                account: crate::credentials::keyring_account(dir.path())
            }
        );
        assert_eq!(
            crate::credentials::read_gateway_api_key_from_keyring(keyring.as_ref(), dir.path())
                .expect("read"),
            Some("sk-new".to_string())
        );
    }

    #[tokio::test]
    async fn runs_end_to_end_through_the_headless_runner() {
        let dir = tempfile::tempdir().expect("tempdir");
        let boxed = erase(ApplyCredential::new(
            prompter(),
            Arc::new(FakeKeyring::new()),
        ));
        let state = state_with(
            ResolvedCredential::Byok {
                api_key: "sk-new".to_string(),
            },
            &dir.path().display().to_string(),
        );

        let next = run_headless(&[boxed], state, &NullSink, &RunnerOptions::new())
            .await
            .expect("headless run");
        assert!(matches!(
            next.credential_store,
            ResolvedCredentialStore::Keyring { .. }
        ));
    }
}
