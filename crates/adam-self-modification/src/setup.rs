//! Setup-time codegen and detection for the mount (`self-modification/setup.ts`).
//!
//! The setup *wizard* itself lives in `adam-setup`; this module is the part eve keeps next to the
//! feature: rendering `agent/extensions/self-modification/extension.rs`, telling generated source
//! from authored source without evaluating it, and reading the application's git remote.
//!
//! eve's generated credential provider calls `@vercel/connect`'s `getToken`. adam has no Vercel
//! dependency (plan decision: self-hosted single binary), so the generated mount uses the
//! self-hosted PAT exception — the deployment environment supplies
//! [`crate::credentials::SELF_MODIFICATION_GITHUB_TOKEN_ENV`] and the sandbox never sees it. The
//! Vercel Connect connector management in eve's `SelfModificationSetupOperations`
//! (`findOrCreateConnector`/`attachConnector`, `captureVercel`) has no adam counterpart and is
//! deliberately absent; [`connector_name`] is kept because the name is also the natural binding
//! name for any future credential broker.
//!
//! `self-modification/setup.test.ts` has 3 titles with no adam equivalent, by the design above:
//! - "adapts Connect tokens to checkout and publish credential requests" — exercises Vercel
//!   Connect's capability-scoped GitHub App token exchange (different OAuth scopes for checkout
//!   vs. publish); adam's PAT model (`CredentialsValue::pat`) supplies one static credential with
//!   no per-capability scope negotiation.
//! - "preserves Connect setup guidance when the generated provider fails" — asserts Connect's
//!   "install and attach the configured GitHub connector" error text; there is no connector to
//!   attach in adam's PAT model.
//! - "finds a connector on a later Vercel list page" — tests `findOrCreateConnector`'s pagination
//!   through `vercel connect list --next <cursor>`; that connector management is absent here, as
//!   above.

use adam_definitions::BoxFuture;
use adam_protocol::{AuthAttributeValue, SessionAuthContext};
use sha2::{Digest, Sha256};

use crate::git_workspace::SELF_MODIFICATION_CONFIG_PATH;

const GENERATED_MARKER: &str = "// adam-self-modification: generated-v1";

/// The mount a local-only application gets.
pub const DEFAULT_EXTENSION: &str = "use adam_self_modification::{SelfModificationConfig, self_modification};\n\npub fn extension() -> adam::MountedExtension {\n    self_modification(SelfModificationConfig {\n        // model: Some(\"provider/model\".into()),\n        // reasoning: Some(\"high\".into()),\n        ..Default::default()\n    })\n}\n";

/// The pre-extension local configuration a migrated application may still hold.
pub const LEGACY_LOCAL_CONFIG: &str = "use adam_self_modification::config::define_self_modification_config;\n\npub fn config() -> SelfModificationConfig {\n    define_self_modification_config(SelfModificationConfig::default())\n}\n";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelfModificationSetupValues {
    pub branch: String,
    pub channel_names: Vec<String>,
    pub directory: String,
    pub repository: String,
    /// Whether to render the HTTP authorization branch that binds a deployment's own OIDC
    /// principal (eve's `vercelBackend`).
    pub deployment_http_authorization: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteKind {
    GitHub,
    Missing,
    Other,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DetectedGitRepository {
    pub branch: Option<String>,
    pub directory: Option<String>,
    pub owner: Option<String>,
    pub repo: Option<String>,
    pub remote_kind: Option<RemoteKind>,
}

/// How a mount's source was produced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelfModificationConfigClass {
    Missing,
    Local,
    Generated,
    Authored,
}

/// The filesystem and discovery operations the setup flow needs.
pub trait SelfModificationSetupOperations: Send + Sync {
    /// Names of the application's authored channels, used to render authorization branches.
    fn detect_channel_names(&self) -> BoxFuture<'_, std::io::Result<Vec<String>>>;
    fn detect_git_repository(&self) -> BoxFuture<'_, std::io::Result<DetectedGitRepository>>;
    fn read_config(&self) -> BoxFuture<'_, std::io::Result<Option<String>>>;
    fn write_config(&self, source: String) -> BoxFuture<'_, std::io::Result<()>>;
}

/// The application-relative path of the mount's source.
pub fn self_modification_config_path() -> &'static str {
    SELF_MODIFICATION_CONFIG_PATH
}

/// Whether an HTTP-channel principal is authorized for this deployment. Adapts eve's
/// `authorize`'s OIDC-issuer / `VERCEL_PROJECT_ID` check (`self-modification/setup.test.ts`,
/// "checks the generated policy's issuer %s") to adam's self-hosted binding: the deployment's own
/// id, carried by an `oidc` principal's `deployment_id` attribute, in place of Vercel's project id.
/// The generated mount's `http_case` calls this directly rather than inlining the check, since
/// `AuthAttributeValue` has no string accessor to inline against.
pub fn http_channel_authorized(
    deployment_id: &str,
    principal: Option<&SessionAuthContext>,
) -> bool {
    !deployment_id.is_empty()
        && principal.is_some_and(|principal| {
            principal.authenticator == "oidc"
                && principal.attributes.get("deployment_id")
                    == Some(&AuthAttributeValue::One(deployment_id.to_string()))
        })
}

/// A stable, repository-specific credential-binding name.
pub fn connector_name(owner: &str, repo: &str) -> String {
    format!("selfmod-{owner}-{repo}")
        .to_lowercase()
        .chars()
        .map(|c| {
            if c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

/// Renders the mount source. `None` renders the local default.
pub fn render_self_modification_config(values: Option<&SelfModificationSetupValues>) -> String {
    let Some(values) = values else {
        return DEFAULT_EXTENSION.to_string();
    };

    let mut channel_names: Vec<String> = values
        .channel_names
        .iter()
        .filter(|name| name.as_str() != "adam")
        .cloned()
        .collect();
    channel_names.sort();
    channel_names.dedup();

    let channel_cases = if values.deployment_http_authorization {
        channel_names
            .iter()
            .map(|name| {
                format!(
                    "                Some({}) => {{\n                    // Authorize trusted principals for this channel before returning true.\n                    false\n                }}\n",
                    quote(&format!("channel:{name}"))
                )
            })
            .collect::<String>()
    } else {
        String::new()
    };
    let http_case = if values.deployment_http_authorization {
        "                Some(\"http\") => {\n                    let deployment = std::env::var(\"ADAM_DEPLOYMENT_ID\").unwrap_or_default();\n                    http_channel_authorized(&deployment, context.principal.as_ref())\n                }\n"
            .to_string()
    } else {
        String::new()
    };
    let setup_import = if values.deployment_http_authorization {
        "use adam_self_modification::setup::http_channel_authorized;\n"
    } else {
        ""
    };

    let body = format!(
        "use std::sync::Arc;\n\nuse adam_self_modification::config::{{CredentialsValue, DeployedSelfModificationConfig, SelfModificationAuthorizationContext, SelfModificationConfig}};\nuse adam_self_modification::self_modification;\n{setup_import}\npub fn extension() -> adam::MountedExtension {{\n    self_modification(SelfModificationConfig {{\n        deployed: Some(DeployedSelfModificationConfig::new(\n            {repository},\n            {directory},\n            {branch},\n            Arc::new(|context: SelfModificationAuthorizationContext| {{\n                Box::pin(async move {{\n                    Ok(match context.channel.kind.as_deref() {{\n{http_case}{channel_cases}                        // Add another branch when you add a trusted channel.\n                        _ => false,\n                    }})\n                }})\n            }}),\n            // The deployment environment supplies ADAM_SELF_MODIFICATION_GITHUB_TOKEN; the\n            // sandbox never sees it.\n            CredentialsValue::pat(),\n        )),\n        ..Default::default()\n    }})\n}}\n",
        repository = quote(&values.repository),
        directory = quote(&values.directory),
        branch = quote(&values.branch),
    );
    format!("{GENERATED_MARKER} digest:{}\n{body}", digest(&body))
}

/// Distinguishes resumable generated source from authored source without evaluating it.
pub fn classify_self_modification_config(source: Option<&str>) -> SelfModificationConfigClass {
    let Some(source) = source else {
        return SelfModificationConfigClass::Missing;
    };
    if source == render_self_modification_config(None) || source == LEGACY_LOCAL_CONFIG {
        return SelfModificationConfigClass::Local;
    }
    let mut lines = source.split('\n');
    let marker = lines.next().unwrap_or_default();
    let body = lines.collect::<Vec<_>>().join("\n");
    let Some(recorded) = marker.strip_prefix(&format!("{GENERATED_MARKER} digest:")) else {
        return SelfModificationConfigClass::Authored;
    };
    if recorded.len() == 64
        && recorded
            .chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
        && recorded == digest(&body)
    {
        SelfModificationConfigClass::Generated
    } else {
        SelfModificationConfigClass::Authored
    }
}

/// Reads `owner`/`repo` out of an HTTPS, SSH or `git@` GitHub remote, keeping no credentials.
pub fn parse_github_remote(remote: &str) -> Option<(String, String)> {
    let remote = remote.trim();
    let rest = remote
        .strip_prefix("https://github.com/")
        .or_else(|| remote.strip_prefix("http://github.com/"))
        .or_else(|| remote.strip_prefix("git@github.com:"))
        .or_else(|| remote.strip_prefix("ssh://git@github.com/"))?;
    let (owner, repo) = rest.split_once('/')?;
    if owner.is_empty() || repo.is_empty() || repo.contains('/') {
        return None;
    }
    let repo = repo.strip_suffix(".git").unwrap_or(repo);
    if repo.is_empty() {
        return None;
    }
    Some((owner.to_string(), repo.to_string()))
}

/// The application's directory relative to its repository root, `/`-separated, `.` at the root.
pub fn repository_relative_directory(repository_root: &str, app_root: &str) -> String {
    let normalize = |value: &str| value.replace('\\', "/").trim_end_matches('/').to_string();
    let (repository_root, app_root) = (normalize(repository_root), normalize(app_root));
    let relative = app_root
        .strip_prefix(&repository_root)
        .map(|relative| relative.trim_start_matches('/'))
        .unwrap_or(app_root.as_str());
    if relative.is_empty() {
        ".".to_string()
    } else {
        relative.to_string()
    }
}

/// Field validators the setup prompts use.
pub fn repository_part_error(value: &str) -> Option<&'static str> {
    let valid = !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-');
    if valid {
        None
    } else {
        Some("Enter a valid GitHub owner or repository name.")
    }
}

pub fn directory_error(value: &str) -> Option<&'static str> {
    let valid = value == "."
        || (!value.is_empty()
            && !value.starts_with('/')
            && !value.contains('\\')
            && value
                .split('/')
                .all(|part| !part.is_empty() && part != "." && part != ".."));
    if valid {
        None
    } else {
        Some("Enter a safe repository-relative directory or \".\".")
    }
}

pub fn git_ref_error(value: &str) -> Option<&'static str> {
    let valid = value
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric())
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
        && !value.ends_with('.')
        && !value.ends_with('/')
        && !value.contains("..")
        && !value.contains("//")
        && !value.contains("@{");
    if valid {
        None
    } else {
        Some("Enter a valid branch name.")
    }
}

fn digest(value: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(value.as_bytes());
    hex::encode(hasher.finalize())
}

fn quote(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| format!("{value:?}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn values() -> SelfModificationSetupValues {
        SelfModificationSetupValues {
            branch: "release/production".into(),
            channel_names: vec!["slack".into(), "adam".into()],
            directory: "apps/support".into(),
            repository: "github.com/acme/agents".into(),
            deployment_http_authorization: true,
        }
    }

    #[test]
    fn recognizes_default_local_configurations() {
        let default = render_self_modification_config(None);
        assert!(
            default.contains("use adam_self_modification::"),
            "{default}"
        );
        assert!(
            default.contains("// model: Some(\"provider/model\""),
            "{default}"
        );
        assert_eq!(
            classify_self_modification_config(Some(&default)),
            SelfModificationConfigClass::Local
        );
        assert_eq!(
            classify_self_modification_config(Some(LEGACY_LOCAL_CONFIG)),
            SelfModificationConfigClass::Local
        );
        assert_eq!(
            classify_self_modification_config(None),
            SelfModificationConfigClass::Missing
        );
    }

    #[test]
    fn renders_a_generated_deployed_configuration() {
        let source = render_self_modification_config(Some(&values()));
        assert!(source.contains("\"github.com/acme/agents\""), "{source}");
        assert!(source.contains("\"apps/support\""), "{source}");
        assert!(source.contains("\"release/production\""), "{source}");
        assert!(source.contains("CredentialsValue::pat()"), "{source}");
        assert!(source.contains("Some(\"channel:slack\")"), "{source}");
        assert!(
            source.contains("use adam_self_modification::setup::http_channel_authorized;"),
            "{source}"
        );
        assert!(
            source.contains("http_channel_authorized(&deployment, context.principal.as_ref())"),
            "{source}"
        );
        // The `adam` channel is the framework's own and is never authorized here.
        assert!(!source.contains("channel:adam"), "{source}");
        assert_eq!(
            classify_self_modification_config(Some(&source)),
            SelfModificationConfigClass::Generated
        );
    }

    /// Ports `self-modification/setup.test.ts`'s "checks the generated policy's issuer %s": eve's
    /// generated `authorize` validates an OIDC principal's `issuer` against
    /// `https://oidc.vercel.com(/...)` plus a `VERCEL_PROJECT_ID` match; adam's adaptation (no
    /// Vercel project to bind to) checks `ADAM_DEPLOYMENT_ID` against a `deployment_id` principal
    /// attribute instead. This exercises `http_channel_authorized`, which the generated `http_case`
    /// template calls, against eve's equivalent boundary cases.
    #[test]
    fn checks_the_generated_policys_issuer() {
        let principal = |authenticator: &str, deployment_id: &str| SessionAuthContext {
            attributes: BTreeMap::from([(
                "deployment_id".to_string(),
                AuthAttributeValue::One(deployment_id.to_string()),
            )]),
            authenticator: authenticator.to_string(),
            issuer: None,
            principal_id: "caller".to_string(),
            principal_type: "service".to_string(),
            subject: None,
        };

        assert!(http_channel_authorized(
            "dpl_123",
            Some(&principal("oidc", "dpl_123"))
        ));
        assert!(!http_channel_authorized(
            "dpl_123",
            Some(&principal("oidc", "dpl_other"))
        ));
        assert!(!http_channel_authorized(
            "dpl_123",
            Some(&principal("jwt-hmac", "dpl_123"))
        ));
        assert!(!http_channel_authorized("dpl_123", None));
        assert!(!http_channel_authorized(
            "",
            Some(&principal("oidc", "dpl_123"))
        ));
    }

    #[test]
    fn renders_no_http_authorization_branch_without_deployment_authorization() {
        let source = render_self_modification_config(Some(&SelfModificationSetupValues {
            channel_names: Vec::new(),
            directory: ".".into(),
            deployment_http_authorization: false,
            ..values()
        }));
        assert!(!source.contains("Some(\"http\")"), "{source}");
        assert!(!source.contains("Some(\"channel:"), "{source}");
        assert!(!source.contains("ADAM_DEPLOYMENT_ID"), "{source}");
        assert!(
            source.contains("// Add another branch when you add a trusted channel."),
            "{source}"
        );
    }

    #[test]
    fn refuses_altered_generated_configuration_as_authored() {
        let source = format!(
            "{}\n// edited",
            render_self_modification_config(Some(&values()))
        );
        assert_eq!(
            classify_self_modification_config(Some(&source)),
            SelfModificationConfigClass::Authored
        );
    }

    #[test]
    fn uses_a_stable_repository_specific_connector_name() {
        assert_eq!(
            connector_name("Acme", "agents_tools"),
            "selfmod-acme-agents-tools"
        );
    }

    #[test]
    fn normalizes_windows_application_directories() {
        assert_eq!(
            repository_relative_directory("C:\\work\\agents", "C:\\work\\agents\\apps\\support"),
            "apps/support"
        );
        assert_eq!(
            repository_relative_directory("/work/agents", "/work/agents"),
            "."
        );
    }

    #[test]
    fn detects_github_remotes_without_retaining_credentials() {
        for remote in [
            "https://github.com/acme/agents.git",
            "git@github.com:acme/agents.git",
            "ssh://git@github.com/acme/agents.git",
            "https://github.com/acme/agents",
        ] {
            assert_eq!(
                parse_github_remote(remote),
                Some(("acme".to_string(), "agents".to_string())),
                "{remote}"
            );
        }
        assert_eq!(parse_github_remote("git@gitlab.com:acme/agents.git"), None);
    }

    #[test]
    fn validates_setup_fields() {
        assert_eq!(repository_part_error("acme"), None);
        assert!(repository_part_error("acme/agents").is_some());
        assert_eq!(directory_error("."), None);
        assert_eq!(directory_error("apps/support"), None);
        for invalid in ["", "/apps", "apps/../other", "apps//other", "apps\\other"] {
            assert!(directory_error(invalid).is_some(), "{invalid}");
        }
        assert_eq!(git_ref_error("main"), None);
        for invalid in ["", "-main", "main.", "main/", "a..b", "a//b", "a@{b"] {
            assert!(git_ref_error(invalid).is_some(), "{invalid}");
        }
    }
}
