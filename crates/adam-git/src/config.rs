//! Authored credential sources and mandatory per-command authorization.
use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel_github::auth::{GitHubAppId, GitHubAuthApiOptions, GitHubPrivateKey};
use adam_definitions::connection::ToolAuthProvider;
use adam_definitions::connection::{ConnectionAuthorizationContext, ToolAuthOptions};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::SessionAuthContext;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The actual credential scope presented to the command authorizer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GitHubCredentialScope {
    /// A caller's token is unscoped, even when the tool declares a repository.
    User,
    App {
        owner: String,
        repository: Option<String>,
    },
}

/// A command's parsed arguments, fixed current caller, minted token, and actual token scope.
#[derive(Clone)]
pub struct GitHubAuthorizeRequest {
    pub argv: Vec<String>,
    pub target: crate::GitHubTarget,
    pub auth: Option<SessionAuthContext>,
    pub scope: GitHubCredentialScope,
    pub token: String,
}

impl std::fmt::Debug for GitHubAuthorizeRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubAuthorizeRequest")
            .field("argv", &self.argv)
            .field("target", &self.target)
            .field("auth", &self.auth)
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

pub type GitHubAuthorize =
    Arc<dyn Fn(GitHubAuthorizeRequest) -> BoxFuture<'static, Result<bool, BoxError>> + Send + Sync>;

#[derive(Clone)]
pub struct GitHubAppConfig {
    pub app_id: GitHubAppId,
    pub private_key: GitHubPrivateKey,
    pub permissions: BTreeMap<String, String>,
    pub api: GitHubAuthApiOptions,
    pub authorize: GitHubAuthorize,
}

impl GitHubAppConfig {
    pub fn new(
        app_id: impl Into<GitHubAppId>,
        private_key: impl Into<GitHubPrivateKey>,
        authorize: GitHubAuthorize,
    ) -> Self {
        Self {
            app_id: app_id.into(),
            private_key: private_key.into(),
            permissions: BTreeMap::new(),
            api: Default::default(),
            authorize,
        }
    }
}

#[derive(Clone)]
pub struct GitHubUserConfig {
    pub authorization: ToolAuthProvider,
    pub connection_url: String,
    pub authorize: GitHubAuthorize,
}

impl GitHubUserConfig {
    pub fn new(authorization: ToolAuthProvider, authorize: GitHubAuthorize) -> Self {
        Self {
            authorization,
            authorize,
            connection_url: "https://api.github.com".into(),
        }
    }
}

#[derive(Clone)]
pub enum GitHubConfig {
    App(GitHubAppConfig),
    User(GitHubUserConfig),
}

impl std::fmt::Debug for GitHubConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubConfig")
            .field(
                "principal_type",
                &match self {
                    Self::App(_) => "app",
                    Self::User(_) => "user",
                },
            )
            .finish_non_exhaustive()
    }
}

/// A mounted Git extension. Credentials and functions exist only in its linked typed value.
#[derive(Clone, Default)]
pub struct Config {
    pub attribution: Option<GitHubAttribution>,
    pub github: Option<GitHubConfig>,
    /// Exact path-derived GitHub channel kind whose checkout the boundary hook owns.
    pub checkout_channel: Option<String>,
    /// An absolute, trusted Git installation outside the model-writable workspace.
    pub git_binary: Option<String>,
    /// A trusted `gh` installation outside the model-writable workspace.
    pub gh_binary: Option<String>,
}

pub type GitHubAttribution = Arc<
    dyn Fn(
            Arc<dyn adam_definitions::tool::ToolContext>,
        )
            -> BoxFuture<'static, Result<Option<crate::attribution::GitHubCoAuthor>, BoxError>>
        + Send
        + Sync,
>;

impl Config {
    pub fn new(github: GitHubConfig) -> Self {
        Self {
            attribution: None,
            github: Some(github),
            checkout_channel: Some("channel:github".into()),
            git_binary: Some("/usr/bin/git".into()),
            gh_binary: Some("/usr/bin/gh".into()),
        }
    }
    pub(crate) fn current() -> Result<Arc<Self>, BoxError> {
        Ok(crate::PACKAGE.config::<Self>()?)
    }

    pub(crate) fn validate(&self) -> Result<(), BoxError> {
        if self
            .checkout_channel
            .as_ref()
            .is_some_and(|kind| !kind.starts_with("channel:") || kind.len() <= "channel:".len())
        {
            return Err(
                "Git checkout_channel must be an exact path-derived channel:<name> identifier."
                    .into(),
            );
        }
        if let Some(GitHubConfig::User(config)) = &self.github {
            let url = url::Url::parse(&config.connection_url)
                .map_err(|_| "GitHub connection URL is invalid.")?;
            if url.scheme() != "https"
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err("GitHub connection URL must be an HTTPS resource without embedded credentials, query, or fragment.".into());
            }
        }
        Ok(())
    }
}

/// Both tools share one scope within their mount; distinct mounts never share a token cache key.
pub(crate) fn user_auth_options(
    config: &GitHubUserConfig,
    session_id: &str,
    tool_name: &str,
) -> ToolAuthOptions {
    ToolAuthOptions {
        connection: Some(ConnectionAuthorizationContext {
            url: config.connection_url.clone(),
        }),
        display_name: Some("GitHub".into()),
        auth_key: Some(user_auth_scope(session_id, tool_name)),
    }
}

fn user_auth_scope(session_id: &str, tool_name: &str) -> String {
    let mount = tool_name
        .strip_suffix("sign_in")
        .or_else(|| tool_name.strip_suffix("gh"))
        .unwrap_or(tool_name);
    let scope: String = mount
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let session: String = session_id
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("adam.git.user.{session}.{scope}")
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitConfig")
            .field("github", &self.github)
            .field("checkout_channel", &self.checkout_channel)
            .finish_non_exhaustive()
    }
}

impl Serialize for Config {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serde_json::json!({"authenticated":self.github.is_some(),"checkoutChannel":self.checkout_channel}).serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Config {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Metadata {
            #[serde(default)]
            authenticated: bool,
            checkout_channel: Option<String>,
        }
        let metadata = Metadata::deserialize(deserializer)?;
        if metadata.authenticated {
            return Err(serde::de::Error::custom(
                "Authenticated Git configuration requires its linked typed configuration.",
            ));
        }
        Ok(Self {
            checkout_channel: metadata.checkout_channel,
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_scope_is_shared_by_sibling_tools_but_separated_by_mount() {
        assert_eq!(
            user_auth_scope("session-one", "work_gh"),
            user_auth_scope("session-one", "work_sign_in")
        );
        assert_ne!(
            user_auth_scope("session-one", "work_gh"),
            user_auth_scope("session-one", "personal_gh")
        );
        assert_ne!(
            user_auth_scope("session-one", "a/b_gh"),
            user_auth_scope("session-one", "a.b_gh")
        );
        assert_ne!(
            user_auth_scope("session-one", "gh"),
            user_auth_scope("session-two", "gh")
        );
        assert_eq!(
            user_auth_scope("session-one", "gh"),
            user_auth_scope("session-one", "sign_in")
        );
    }

    #[test]
    fn serialized_config_cannot_restore_credential_authority() {
        assert!(
            serde_json::from_value::<Config>(serde_json::json!({"authenticated":true})).is_err()
        );
        assert!(
            serde_json::from_value::<Config>(
                serde_json::json!({"authenticated":false,"token":"secret"})
            )
            .is_err()
        );
        let config = Config::new(GitHubConfig::App(GitHubAppConfig::new(
            "1",
            "private-key-must-not-be-serialized",
            Arc::new(|_| Box::pin(async { Ok(true) })),
        )));
        let encoded = serde_json::to_string(&config).unwrap();
        assert!(!encoded.contains("private-key"));
        assert!(!format!("{config:?}").contains("private-key"));
    }

    #[test]
    fn authorizer_debug_never_contains_the_actual_token() {
        let request = GitHubAuthorizeRequest {
            argv: vec!["gh".into(), "api".into(), "user".into()],
            target: crate::declared_target(Some("owner/repo")).unwrap(),
            auth: None,
            scope: GitHubCredentialScope::User,
            token: "secret-must-not-appear".into(),
        };
        assert!(!format!("{request:?}").contains(&request.token));
    }
}
