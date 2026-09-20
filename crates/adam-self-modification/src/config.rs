//! The policy shared by the self-modification agent, sandbox and extension (`self-modification/config.ts`).
//!
//! eve validates one loose JavaScript object. adam splits that in two, because half of the mount
//! configuration (`authorize`, an application-supplied credential provider) is a function and can
//! never be JSON:
//!
//! * [`resolve_self_modification_config`] validates the typed [`SelfModificationConfig`] the
//!   consumer's `extensions/self-modification.rs` builds — every semantic rule eve applies
//!   (repository form, safe directory, branch name, the credential exclusivity rules).
//! * [`validate_self_modification_config_json`] validates the JSON half of a mount
//!   (`MountedExtension::config_json`), reproducing eve's shape messages for `local`,
//!   `deployed.source`, `deployed.source.git` and `deployed.target`.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::{JsonValue, SessionAuthContext};
use serde::{Deserialize, Serialize};

use crate::identifiers::{assert_git_ref, assert_repository_part};

/// Every configuration failure, carrying eve's exact message text.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct SelfModificationConfigError(pub String);

impl SelfModificationConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl From<crate::SelfModificationError> for SelfModificationConfigError {
    fn from(value: crate::SelfModificationError) -> Self {
        Self(value.0)
    }
}

/// Principal and channel that requested a deployed source modification.
#[derive(Clone, Debug, Default)]
pub struct SelfModificationAuthorizationContext {
    pub channel: AuthorizationChannel,
    pub principal: Option<SessionAuthContext>,
}

/// Channel adapter family and metadata for an authorization decision.
#[derive(Clone, Debug, Default)]
pub struct AuthorizationChannel {
    /// Channel adapter family, such as `"slack"` or `"http"`.
    pub kind: Option<String>,
    pub metadata: Option<serde_json::Map<String, JsonValue>>,
}

/// Decides whether a principal may use deployed self-modification. Fail-closed: the resolver
/// treats both `false` and an error as "not authorized".
pub type SelfModificationAuthorization = Arc<
    dyn Fn(SelfModificationAuthorizationContext) -> BoxFuture<'static, Result<bool, String>>
        + Send
        + Sync,
>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitHubRepository {
    pub owner: String,
    pub repo: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GitHubCredentialCapability {
    Checkout,
    Publish,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubCredentialRequest {
    pub capability: GitHubCredentialCapability,
    pub repository: GitHubRepository,
}

/// Application-supplied GitHub credentials for deployed self-modification.
pub trait GitHubCredentialProvider: Send + Sync {
    fn resolve(
        &self,
        request: GitHubCredentialRequest,
    ) -> BoxFuture<'_, Result<String, crate::SelfModificationError>>;
}

/// The authored `credentials` value, kept loose so every eve rejection stays reachable.
#[derive(Clone)]
pub enum CredentialsValue {
    /// `{ pat: <value> }`. The value stays loose so `pat: false` is a resolve-time error.
    Pat(JsonValue),
    /// An object with a `resolve` function.
    Provider(Arc<dyn GitHubCredentialProvider>),
    /// Both a provider and `pat` — eve's "not both" rejection.
    PatAndProvider(JsonValue, Arc<dyn GitHubCredentialProvider>),
    /// A record with neither a usable `pat` nor a `resolve` function.
    Other(JsonValue),
}

impl CredentialsValue {
    /// The self-hosted PAT exception.
    pub fn pat() -> Self {
        CredentialsValue::Pat(JsonValue::Bool(true))
    }

    pub fn provider(provider: Arc<dyn GitHubCredentialProvider>) -> Self {
        CredentialsValue::Provider(provider)
    }
}

impl std::fmt::Debug for CredentialsValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CredentialsValue::Pat(value) => f.debug_tuple("Pat").field(value).finish(),
            CredentialsValue::Provider(_) => f.write_str("Provider(<provider>)"),
            CredentialsValue::PatAndProvider(value, _) => f
                .debug_tuple("PatAndProvider")
                .field(value)
                .field(&"<provider>")
                .finish(),
            CredentialsValue::Other(value) => f.debug_tuple("Other").field(value).finish(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalSelfModificationConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfModificationGit {
    /// GitHub repository in `github.com/owner/repository` form.
    pub repository: String,
    /// Application directory relative to the repository root.
    pub directory: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfModificationSource {
    pub git: SelfModificationGit,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfModificationTarget {
    pub branch: String,
}

/// The deployed half of the mount. `source`, `target` and `authorize` are optional so eve's
/// "requires source, target, and authorization configuration" rejection stays reachable.
#[derive(Clone, Default)]
pub struct DeployedSelfModificationConfig {
    pub source: Option<SelfModificationSource>,
    pub target: Option<SelfModificationTarget>,
    pub authorize: Option<SelfModificationAuthorization>,
    pub credentials: Option<CredentialsValue>,
}

impl DeployedSelfModificationConfig {
    /// The complete deployed configuration an application authors.
    pub fn new(
        repository: impl Into<String>,
        directory: impl Into<String>,
        branch: impl Into<String>,
        authorize: SelfModificationAuthorization,
        credentials: CredentialsValue,
    ) -> Self {
        Self {
            source: Some(SelfModificationSource {
                git: SelfModificationGit {
                    repository: repository.into(),
                    directory: directory.into(),
                },
            }),
            target: Some(SelfModificationTarget {
                branch: branch.into(),
            }),
            authorize: Some(authorize),
            credentials: Some(credentials),
        }
    }
}

impl std::fmt::Debug for DeployedSelfModificationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeployedSelfModificationConfig")
            .field("source", &self.source)
            .field("target", &self.target)
            .field("has_authorize", &self.authorize.is_some())
            .field("credentials", &self.credentials)
            .finish()
    }
}

/// The mount configuration (`self_modification(config)`).
#[derive(Clone, Debug, Default)]
pub struct SelfModificationConfig {
    /// Model used by the self-modification subagent; defaults to the effective parent model.
    pub model: Option<String>,
    /// Reasoning effort used by the self-modification subagent.
    pub reasoning: Option<String>,
    pub local: Option<LocalSelfModificationConfig>,
    pub deployed: Option<DeployedSelfModificationConfig>,
}

#[derive(Clone, Debug)]
pub struct ResolvedSelfModificationConfig {
    pub local_enabled: bool,
    pub deployed: Option<ResolvedDeployedSelfModificationConfig>,
}

#[derive(Clone)]
pub struct ResolvedDeployedSelfModificationConfig {
    pub authorize: SelfModificationAuthorization,
    pub credentials: ResolvedGitHubCredentials,
    pub directory: String,
    pub repository: GitHubRepository,
    pub target_branch: String,
}

impl std::fmt::Debug for ResolvedDeployedSelfModificationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedDeployedSelfModificationConfig")
            .field("credentials", &self.credentials)
            .field("directory", &self.directory)
            .field("repository", &self.repository)
            .field("target_branch", &self.target_branch)
            .finish()
    }
}

#[derive(Clone)]
pub enum ResolvedGitHubCredentials {
    Pat,
    Provider(Arc<dyn GitHubCredentialProvider>),
}

impl ResolvedGitHubCredentials {
    pub fn is_pat(&self) -> bool {
        matches!(self, ResolvedGitHubCredentials::Pat)
    }
}

impl std::fmt::Debug for ResolvedGitHubCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResolvedGitHubCredentials::Pat => f.write_str("Pat"),
            ResolvedGitHubCredentials::Provider(_) => f.write_str("Provider(<provider>)"),
        }
    }
}

/// Defines the policy shared by the self-modification agent, sandbox, and extension. Validates
/// eagerly and returns the configuration unchanged, exactly as `defineSelfModificationConfig`.
pub fn define_self_modification_config(
    config: SelfModificationConfig,
) -> Result<SelfModificationConfig, SelfModificationConfigError> {
    resolve_self_modification_config(&config)?;
    Ok(config)
}

pub fn resolve_self_modification_config(
    config: &SelfModificationConfig,
) -> Result<ResolvedSelfModificationConfig, SelfModificationConfigError> {
    let local_enabled = config
        .local
        .as_ref()
        .and_then(|local| local.enabled)
        .unwrap_or(true);

    let Some(deployed) = config.deployed.as_ref() else {
        return Ok(ResolvedSelfModificationConfig {
            local_enabled,
            deployed: None,
        });
    };

    let (Some(source), Some(target), Some(authorize)) = (
        deployed.source.as_ref(),
        deployed.target.as_ref(),
        deployed.authorize.as_ref(),
    ) else {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed requires source, target, and authorization configuration.",
        ));
    };

    Ok(ResolvedSelfModificationConfig {
        deployed: Some(ResolvedDeployedSelfModificationConfig {
            authorize: authorize.clone(),
            credentials: parse_credentials(deployed.credentials.as_ref())?,
            directory: parse_directory(&source.git.directory)?,
            repository: parse_github_repository(&source.git.repository)?,
            target_branch: parse_branch(&target.branch)?,
        }),
        local_enabled,
    })
}

fn parse_credentials(
    value: Option<&CredentialsValue>,
) -> Result<ResolvedGitHubCredentials, SelfModificationConfigError> {
    let Some(value) = value else {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.credentials must explicitly configure a credential provider or the self-hosted PAT exception.",
        ));
    };
    match value {
        CredentialsValue::PatAndProvider(..) => Err(SelfModificationConfigError::new(
            "Self-modification deployed.credentials must configure either a credential provider or pat, not both.",
        )),
        CredentialsValue::Pat(pat) => {
            if pat != &JsonValue::Bool(true) {
                return Err(SelfModificationConfigError::new(
                    "Self-modification deployed.credentials.pat must be true.",
                ));
            }
            Ok(ResolvedGitHubCredentials::Pat)
        }
        CredentialsValue::Provider(provider) => {
            Ok(ResolvedGitHubCredentials::Provider(provider.clone()))
        }
        CredentialsValue::Other(_) => Err(SelfModificationConfigError::new(
            "Self-modification deployed.credentials must be an object with a resolve function.",
        )),
    }
}

fn parse_github_repository(
    repository: &str,
) -> Result<GitHubRepository, SelfModificationConfigError> {
    let invalid = || {
        SelfModificationConfigError::new(
            "Self-modification deployed.source.git.repository must use github.com/owner/repo form.",
        )
    };
    let rest = repository.strip_prefix("github.com/").ok_or_else(invalid)?;
    let mut parts = rest.split('/');
    let (Some(owner), Some(repo), None) = (parts.next(), parts.next(), parts.next()) else {
        return Err(invalid());
    };
    if owner.is_empty() || repo.is_empty() {
        return Err(invalid());
    }
    assert_repository_part(owner, "repository owner")?;
    assert_repository_part(repo, "repository name")?;
    Ok(GitHubRepository {
        owner: owner.to_string(),
        repo: repo.to_string(),
    })
}

fn parse_directory(directory: &str) -> Result<String, SelfModificationConfigError> {
    let unsafe_directory = directory.is_empty()
        || directory.starts_with('/')
        || directory.contains('\\')
        || directory
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..");
    if directory != "." && unsafe_directory {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.source.git.directory must be a safe repository-relative path.",
        ));
    }
    Ok(directory.to_string())
}

fn parse_branch(branch: &str) -> Result<String, SelfModificationConfigError> {
    assert_git_ref(branch, crate::identifiers::DEFAULT_GIT_REF_LABEL)?;
    if branch.starts_with("refs/") {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.target.branch must be a branch name, not a full Git ref.",
        ));
    }
    Ok(branch.to_string())
}

/// Validates the JSON half of a mount configuration, reproducing eve's shape rejections for
/// values that cannot be expressed in [`SelfModificationConfig`]'s types (an explicit `null`,
/// a non-object, a missing `authorize`).
pub fn validate_self_modification_config_json(
    value: &JsonValue,
) -> Result<(), SelfModificationConfigError> {
    let Some(config) = as_record(value) else {
        return Err(SelfModificationConfigError::new(
            "Self-modification configuration must be an object.",
        ));
    };

    if let Some(local) = config.get("local")
        && !local.is_null()
    {
        let Some(local) = as_record(local) else {
            return Err(SelfModificationConfigError::new(
                "Self-modification local must be an object.",
            ));
        };
        if let Some(enabled) = local.get("enabled")
            && !enabled.is_boolean()
        {
            return Err(SelfModificationConfigError::new(
                "Self-modification local.enabled must be a boolean.",
            ));
        }
    } else if config.get("local").is_some() {
        return Err(SelfModificationConfigError::new(
            "Self-modification local must be an object.",
        ));
    }

    let Some(deployed) = config.get("deployed") else {
        return Ok(());
    };
    let Some(deployed) = as_record(deployed) else {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed must be an object.",
        ));
    };
    let (source, target, authorize) = (
        deployed.get("source"),
        deployed.get("target"),
        deployed.get("authorize"),
    );
    if source.is_none() || target.is_none() || authorize.is_none() {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed requires source, target, and authorization configuration.",
        ));
    }
    let Some(source) = source.and_then(as_record) else {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.source must be an object.",
        ));
    };
    if source.get("git").and_then(as_record).is_none() {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.source.git must be an object.",
        ));
    }
    if target.and_then(as_record).is_none() {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.target must be an object.",
        ));
    }
    let git = source["git"].as_object().expect("checked above");
    if !git
        .get("repository")
        .is_some_and(serde_json::Value::is_string)
        || !git
            .get("directory")
            .is_some_and(serde_json::Value::is_string)
    {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.source.git.repository and deployed.source.git.directory must be strings.",
        ));
    }
    if !target.expect("checked above")["branch"].is_string() {
        return Err(SelfModificationConfigError::new(
            "Self-modification deployed.target.branch must be a string.",
        ));
    }
    Ok(())
}

fn as_record(value: &JsonValue) -> Option<&serde_json::Map<String, JsonValue>> {
    value.as_object()
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// `authorize: () => true`.
    pub fn allow_all() -> SelfModificationAuthorization {
        Arc::new(|_| Box::pin(async { Ok(true) }))
    }

    /// The `deployed` block every config test starts from.
    pub fn deployed() -> DeployedSelfModificationConfig {
        DeployedSelfModificationConfig::new(
            "github.com/vercel/eve",
            "apps/weather",
            "main",
            allow_all(),
            CredentialsValue::pat(),
        )
    }

    pub struct StaticProvider(pub String);

    impl GitHubCredentialProvider for StaticProvider {
        fn resolve(
            &self,
            _request: GitHubCredentialRequest,
        ) -> BoxFuture<'_, Result<String, crate::SelfModificationError>> {
            let token = self.0.clone();
            Box::pin(async move { Ok(token) })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use crate::mode::{SelfModificationMode, resolve_self_modification_mode};
    use serde_json::json;

    fn config(deployed: DeployedSelfModificationConfig) -> SelfModificationConfig {
        SelfModificationConfig {
            deployed: Some(deployed),
            ..Default::default()
        }
    }

    fn with_directory(directory: &str) -> SelfModificationConfig {
        let mut block = deployed();
        block.source = Some(SelfModificationSource {
            git: SelfModificationGit {
                repository: "github.com/vercel/eve".into(),
                directory: directory.into(),
            },
        });
        config(block)
    }

    #[test]
    fn resolves_a_repository_root_application() {
        let resolved = resolve_self_modification_config(&with_directory(".")).unwrap();
        let deployed = resolved.deployed.unwrap();
        assert_eq!(deployed.directory, ".");
        assert_eq!(
            deployed.repository,
            GitHubRepository {
                owner: "vercel".into(),
                repo: "eve".into()
            }
        );
        assert_eq!(deployed.target_branch, "main");
    }

    #[test]
    fn requires_opting_into_the_self_hosted_pat_exception() {
        let resolved = resolve_self_modification_config(&config(deployed())).unwrap();
        assert!(resolved.local_enabled);
        assert!(resolved.deployed.unwrap().credentials.is_pat());

        let mut block = deployed();
        block.credentials = None;
        let error = resolve_self_modification_config(&config(block)).unwrap_err();
        assert!(
            error.to_string().contains("must explicitly configure"),
            "{error}"
        );
    }

    #[test]
    fn resolves_an_application_supplied_credential_provider() {
        let mut block = deployed();
        block.credentials = Some(CredentialsValue::provider(Arc::new(StaticProvider(
            "github-token".into(),
        ))));
        let resolved = resolve_self_modification_config(&config(block)).unwrap();
        assert!(matches!(
            resolved.deployed.as_ref().unwrap().credentials,
            ResolvedGitHubCredentials::Provider(_)
        ));
        assert_eq!(
            resolve_self_modification_mode(&resolved, false),
            SelfModificationMode::Deployed
        );
    }

    #[test]
    fn rejects_unsafe_application_directories() {
        for directory in [
            "",
            "/agent",
            "agent/../other",
            "agent//other",
            "agent\\other",
        ] {
            let error = resolve_self_modification_config(&with_directory(directory)).unwrap_err();
            assert!(
                error.to_string().contains("safe repository-relative"),
                "{directory}: {error}"
            );
        }
    }

    #[test]
    fn requires_complete_deployed_configuration() {
        let mut block = deployed();
        block.target = None;
        block.authorize = None;
        let error = resolve_self_modification_config(&config(block)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("source, target, and authorization"),
            "{error}"
        );
    }

    #[test]
    fn requires_a_deployed_authorization_policy() {
        let mut block = deployed();
        block.authorize = None;
        let error = resolve_self_modification_config(&config(block)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("source, target, and authorization"),
            "{error}"
        );
    }

    #[test]
    fn rejects_ambiguous_or_malformed_credential_configuration() {
        let mut block = deployed();
        block.credentials = Some(CredentialsValue::PatAndProvider(
            JsonValue::Bool(true),
            Arc::new(StaticProvider("token".into())),
        ));
        let error = resolve_self_modification_config(&config(block)).unwrap_err();
        assert!(error.to_string().contains("not both"), "{error}");

        let mut block = deployed();
        block.credentials = Some(CredentialsValue::Pat(JsonValue::Bool(false)));
        let error = resolve_self_modification_config(&config(block)).unwrap_err();
        assert!(error.to_string().contains("pat must be true"), "{error}");

        let mut block = deployed();
        block.credentials = Some(CredentialsValue::Other(json!({ "resolve": true })));
        let error = resolve_self_modification_config(&config(block)).unwrap_err();
        assert!(error.to_string().contains("resolve function"), "{error}");
    }

    #[test]
    fn rejects_malformed_nested_configuration() {
        let cases: [(JsonValue, &str); 5] = [
            (JsonValue::Null, "configuration must be an object"),
            (json!({ "local": null }), "local must be an object"),
            (
                json!({ "deployed": { "authorize": "fn", "source": null, "target": { "branch": "main" } } }),
                "deployed.source must be an object",
            ),
            (
                json!({ "deployed": { "authorize": "fn", "source": {}, "target": { "branch": "main" } } }),
                "deployed.source.git must be an object",
            ),
            (
                json!({ "deployed": { "authorize": "fn", "source": { "git": { "repository": "github.com/a/b", "directory": "." } }, "target": null } }),
                "deployed.target must be an object",
            ),
        ];
        for (value, message) in cases {
            let error = validate_self_modification_config_json(&value).unwrap_err();
            assert!(error.to_string().contains(message), "{value}: {error}");
        }
    }

    #[test]
    fn rejects_a_fully_qualified_target_ref() {
        let mut block = deployed();
        block.target = Some(SelfModificationTarget {
            branch: "refs/heads/main".into(),
        });
        let error = resolve_self_modification_config(&config(block)).unwrap_err();
        assert!(
            error.to_string().contains("must be a branch name"),
            "{error}"
        );
    }

    #[test]
    fn activates_deployed_while_keeping_local_editing_local() {
        let resolved = resolve_self_modification_config(&config(deployed())).unwrap();
        assert_eq!(
            resolve_self_modification_mode(&resolved, false),
            SelfModificationMode::Deployed
        );
        assert_eq!(
            resolve_self_modification_mode(&resolved, true),
            SelfModificationMode::Local
        );
    }

    #[test]
    fn rejects_a_repository_outside_github() {
        for repository in [
            "gitlab.com/acme/agent",
            "github.com/acme",
            "github.com/acme/agent/extra",
            "github.com//agent",
        ] {
            let mut block = deployed();
            block.source = Some(SelfModificationSource {
                git: SelfModificationGit {
                    repository: repository.into(),
                    directory: ".".into(),
                },
            });
            assert!(
                resolve_self_modification_config(&config(block)).is_err(),
                "{repository}"
            );
        }
    }
}
