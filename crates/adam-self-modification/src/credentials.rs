//! GitHub credential resolution (`self-modification/credentials.ts`).
//!
//! The credential is resolved in the trusted deployment environment and installed as a firewall
//! header transform; it is never injected into the sandbox and never returned to authored code.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_sandbox::env::SandboxEnv;

use crate::SelfModificationError;
use crate::config::{GitHubCredentialProvider, GitHubCredentialRequest, ResolvedGitHubCredentials};

/// adam's analog of eve's `EVE_SELF_MODIFICATION_GITHUB_TOKEN`.
pub const SELF_MODIFICATION_GITHUB_TOKEN_ENV: &str = "ADAM_SELF_MODIFICATION_GITHUB_TOKEN";

/// Checks PAT availability without returning the credential.
pub fn has_github_credential(env: &dyn SandboxEnv) -> bool {
    env.var(SELF_MODIFICATION_GITHUB_TOKEN_ENV)
        .is_some_and(|token| !token.trim().is_empty())
}

/// Reads the PAT from the trusted deployment environment.
pub struct DefaultGitHubCredentialProvider {
    env: Arc<dyn SandboxEnv>,
}

impl DefaultGitHubCredentialProvider {
    pub fn new(env: Arc<dyn SandboxEnv>) -> Self {
        Self { env }
    }
}

impl GitHubCredentialProvider for DefaultGitHubCredentialProvider {
    fn resolve(
        &self,
        _request: GitHubCredentialRequest,
    ) -> BoxFuture<'_, Result<String, SelfModificationError>> {
        let token = self.env.var(SELF_MODIFICATION_GITHUB_TOKEN_ENV);
        Box::pin(async move {
            match token {
                Some(token) if !token.trim().is_empty() => Ok(token.trim().to_string()),
                _ => Err(SelfModificationError::new(format!(
                    "Self-modification requires {SELF_MODIFICATION_GITHUB_TOKEN_ENV} in the deployment environment."
                ))),
            }
        })
    }
}

/// Wraps an application-supplied provider: trims, rejects an empty token, and never falls back to
/// the PAT.
struct ApplicationGitHubCredentialProvider {
    provider: Arc<dyn GitHubCredentialProvider>,
}

impl GitHubCredentialProvider for ApplicationGitHubCredentialProvider {
    fn resolve(
        &self,
        request: GitHubCredentialRequest,
    ) -> BoxFuture<'_, Result<String, SelfModificationError>> {
        Box::pin(async move {
            let token = self.provider.resolve(request).await?;
            if token.trim().is_empty() {
                return Err(SelfModificationError::new(
                    "Self-modification credential provider returned an empty GitHub token.",
                ));
            }
            Ok(token.trim().to_string())
        })
    }
}

/// Constructs the configured provider without resolving a credential.
pub fn create_github_credential_provider(
    credentials: &ResolvedGitHubCredentials,
    env: Arc<dyn SandboxEnv>,
) -> Arc<dyn GitHubCredentialProvider> {
    match credentials {
        ResolvedGitHubCredentials::Pat => Arc::new(DefaultGitHubCredentialProvider::new(env)),
        ResolvedGitHubCredentials::Provider(provider) => {
            Arc::new(ApplicationGitHubCredentialProvider {
                provider: provider.clone(),
            })
        }
    }
}

/// Resolves a PAT GitHub credential without exposing it to authored code.
pub async fn resolve_github_credential(
    request: GitHubCredentialRequest,
    env: Arc<dyn SandboxEnv>,
) -> Result<String, SelfModificationError> {
    DefaultGitHubCredentialProvider::new(env)
        .resolve(request)
        .await
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::HashMap;

    use adam_sandbox::env::SandboxEnv;

    /// An injected environment built from a map, replacing vitest's `process.env` stubbing.
    #[derive(Default)]
    pub struct MapEnv(pub HashMap<String, String>);

    impl MapEnv {
        pub fn with(key: &str, value: &str) -> Self {
            let mut map = HashMap::new();
            map.insert(key.to_string(), value.to_string());
            Self(map)
        }
    }

    impl SandboxEnv for MapEnv {
        fn var(&self, key: &str) -> Option<String> {
            self.0.get(key).cloned()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::MapEnv;
    use super::*;
    use crate::config::{GitHubCredentialCapability, GitHubRepository};
    use parking_lot::Mutex;

    fn request() -> GitHubCredentialRequest {
        GitHubCredentialRequest {
            capability: GitHubCredentialCapability::Checkout,
            repository: GitHubRepository {
                owner: "acme".into(),
                repo: "agents".into(),
            },
        }
    }

    struct RecordingProvider {
        calls: Mutex<Vec<GitHubCredentialRequest>>,
        outcome: Result<String, String>,
    }

    impl RecordingProvider {
        fn returning(token: &str) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                outcome: Ok(token.to_string()),
            }
        }
        fn failing(message: &str) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                outcome: Err(message.to_string()),
            }
        }
    }

    impl GitHubCredentialProvider for RecordingProvider {
        fn resolve(
            &self,
            request: GitHubCredentialRequest,
        ) -> BoxFuture<'_, Result<String, SelfModificationError>> {
            self.calls.lock().push(request);
            let outcome = self.outcome.clone();
            Box::pin(async move { outcome.map_err(SelfModificationError::new) })
        }
    }

    #[tokio::test]
    async fn forwards_requests_to_an_application_supplied_provider() {
        let inner = Arc::new(RecordingProvider::returning(" provider-token "));
        let provider = create_github_credential_provider(
            &ResolvedGitHubCredentials::Provider(inner.clone()),
            Arc::new(MapEnv::default()),
        );
        assert_eq!(provider.resolve(request()).await.unwrap(), "provider-token");
        assert_eq!(inner.calls.lock().as_slice(), &[request()]);
    }

    #[tokio::test]
    async fn does_not_fall_back_to_the_pat_when_a_provider_fails() {
        let inner = Arc::new(RecordingProvider::failing("provider failed"));
        let provider = create_github_credential_provider(
            &ResolvedGitHubCredentials::Provider(inner),
            Arc::new(MapEnv::with(
                SELF_MODIFICATION_GITHUB_TOKEN_ENV,
                "pat-that-must-not-be-read",
            )),
        );
        let error = provider.resolve(request()).await.unwrap_err();
        assert_eq!(error.to_string(), "provider failed");
    }

    #[tokio::test]
    async fn rejects_an_empty_provider_token() {
        let provider = create_github_credential_provider(
            &ResolvedGitHubCredentials::Provider(Arc::new(RecordingProvider::returning("  "))),
            Arc::new(MapEnv::default()),
        );
        let error = provider.resolve(request()).await.unwrap_err();
        assert!(
            error.to_string().contains("returned an empty GitHub token"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn resolves_the_github_token_for_each_capability() {
        let env = Arc::new(MapEnv::with(
            SELF_MODIFICATION_GITHUB_TOKEN_ENV,
            " secret-token ",
        ));
        assert!(has_github_credential(env.as_ref()));
        for capability in [
            GitHubCredentialCapability::Checkout,
            GitHubCredentialCapability::Publish,
        ] {
            let resolved = resolve_github_credential(
                GitHubCredentialRequest {
                    capability,
                    repository: request().repository,
                },
                env.clone(),
            )
            .await
            .unwrap();
            assert_eq!(resolved, "secret-token");
        }
    }

    #[tokio::test]
    async fn requires_the_pat_in_the_deployment_environment() {
        let env = Arc::new(MapEnv::default());
        assert!(!has_github_credential(env.as_ref()));
        let error = resolve_github_credential(request(), env).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains(SELF_MODIFICATION_GITHUB_TOKEN_ENV),
            "{error}"
        );
    }
}
