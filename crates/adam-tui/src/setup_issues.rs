//! Port of eve's `cli/dev/tui/setup-issues.ts`: the boot-time installation-state checks.
//!
//! Detections run between the header and the first prompt, so they must stay cheap and local
//! (environment reads, a single stat). They never fix anything: a [`SetupIssue`] only names the
//! slash command that would.

use std::path::{Path, PathBuf};

use crate::env::EnvReader;

/// One boot-time setup problem the TUI can point at a fixing command.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SetupIssue {
    /// Short category label, e.g. `AI Gateway credentials`.
    pub label: String,
    /// The slash command that fixes it, e.g. `/model`.
    pub command: String,
}

impl SetupIssue {
    /// A new attention-kind issue. eve models `kind` as a single-valued union — diagnostics never
    /// authorize a command by themselves — so adam encodes it in the type rather than a field.
    #[must_use]
    pub fn attention(label: impl Into<String>, command: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            command: command.into(),
        }
    }
}

/// What a boot detection may inspect (eve's `BootDetectionContext`).
pub struct BootDetectionContext<'a> {
    /// The local project the in-process dev server is running.
    pub app_root: PathBuf,
    /// `adam dev` loads the project env files before the TUI boots.
    pub env: &'a dyn EnvReader,
    /// Best-effort agent truth from the header fetch; `None` when unavailable.
    pub info: Option<&'a AgentModelSnapshot>,
    /// Whether a path exists. Injected so detections stay testable without a real filesystem.
    pub path_exists: &'a (dyn Fn(&Path) -> bool + Send + Sync),
}

impl std::fmt::Debug for BootDetectionContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BootDetectionContext")
            .field("app_root", &self.app_root)
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

/// The slice of `/info`'s agent model the boot detections read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentModelSnapshot {
    /// The configured model id, when the agent names one.
    pub model_id: Option<String>,
    /// How the model is routed.
    pub routing: ModelRouting,
    /// The resolved endpoint's state, when the server reported one.
    pub endpoint: Option<ModelEndpoint>,
}

/// How a model call is routed (eve's `model.routing.kind`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ModelRouting {
    /// Through the gateway.
    #[default]
    Gateway,
    /// Straight to a provider endpoint authored in the agent's own code.
    External,
    /// Chosen at runtime.
    Dynamic,
    /// The server did not say.
    Unknown,
}

/// A resolved model endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelEndpoint {
    /// A gateway endpoint and whether it is reachable with the credential named.
    Gateway {
        /// Whether the gateway accepted the credential.
        connected: bool,
        /// Which credential was used.
        credential: GatewayCredential,
    },
    /// An endpoint authored in the agent's own code.
    External,
}

/// Which credential the gateway was reached with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GatewayCredential {
    /// A long-lived API key.
    ApiKey,
    /// A workload-identity token.
    Oidc,
    /// An interactive OAuth session.
    OAuth,
}

impl GatewayCredential {
    /// The spelling `/info` uses.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ApiKey => "api-key",
            Self::Oidc => "oidc",
            Self::OAuth => "oauth",
        }
    }
}

/// The current model-provider state, as eve's `ModelProviderAccess` describes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelProviderAccess {
    /// Nothing is known.
    Unknown,
    /// The model is chosen at runtime.
    Dynamic,
    /// The endpoint is authored in the agent's own code.
    External,
    /// The gateway routes the call.
    Gateway {
        /// The gateway's runtime state.
        runtime: GatewayRuntime,
    },
}

/// The gateway's runtime state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GatewayRuntime {
    /// Reachable with `credential`.
    Connected {
        /// The credential in force.
        credential: GatewayCredential,
    },
    /// No usable credential.
    Disconnected,
    /// The server did not say.
    Unknown,
}

/// eve's `hasEnvValue`: an environment variable set to something non-blank.
#[must_use]
pub fn has_env_value(env: &dyn EnvReader, key: &str) -> bool {
    env.var(key).is_some_and(|value| !value.trim().is_empty())
}

/// eve's `resolveGatewayCredential`: which gateway credential the loaded environment provides.
#[must_use]
pub fn resolve_gateway_credential(env: &dyn EnvReader) -> Option<GatewayCredential> {
    if has_env_value(env, "AI_GATEWAY_API_KEY") {
        return Some(GatewayCredential::ApiKey);
    }
    if has_env_value(env, "VERCEL_OIDC_TOKEN") {
        return Some(GatewayCredential::Oidc);
    }
    if has_env_value(env, "AI_GATEWAY_OAUTH_TOKEN") {
        return Some(GatewayCredential::OAuth);
    }
    None
}

/// eve's `modelProviderAccess`.
#[must_use]
pub fn model_provider_access(
    env: &dyn EnvReader,
    info: Option<&AgentModelSnapshot>,
) -> ModelProviderAccess {
    let Some(info) = info else {
        return match resolve_gateway_credential(env) {
            Some(credential) => ModelProviderAccess::Gateway {
                runtime: GatewayRuntime::Connected { credential },
            },
            None => ModelProviderAccess::Unknown,
        };
    };
    match info.routing {
        ModelRouting::External => ModelProviderAccess::External,
        ModelRouting::Dynamic => ModelProviderAccess::Dynamic,
        ModelRouting::Unknown => ModelProviderAccess::Unknown,
        ModelRouting::Gateway => {
            // The local TUI and dev server share the process environment, so a loaded credential
            // is usable even when an earlier `/info` response says disconnected.
            if let Some(credential) = resolve_gateway_credential(env) {
                return ModelProviderAccess::Gateway {
                    runtime: GatewayRuntime::Connected { credential },
                };
            }
            match info.endpoint {
                Some(ModelEndpoint::Gateway {
                    connected: true,
                    credential,
                }) => ModelProviderAccess::Gateway {
                    runtime: GatewayRuntime::Connected { credential },
                },
                Some(ModelEndpoint::Gateway {
                    connected: false, ..
                }) => ModelProviderAccess::Gateway {
                    runtime: GatewayRuntime::Disconnected,
                },
                Some(ModelEndpoint::External) => ModelProviderAccess::External,
                None => ModelProviderAccess::Gateway {
                    runtime: GatewayRuntime::Unknown,
                },
            }
        }
    }
}

/// eve's `normalizeLocalModelEndpoint`: folds a locally loaded credential into the cached
/// agent-info snapshot, so the header does not say "disconnected" about a gateway the TUI can
/// reach.
#[must_use]
pub fn normalize_local_model_endpoint(
    info: Option<AgentModelSnapshot>,
    env: &dyn EnvReader,
) -> Option<AgentModelSnapshot> {
    let mut info = info?;
    let ModelProviderAccess::Gateway {
        runtime: GatewayRuntime::Connected { credential },
    } = model_provider_access(env, Some(&info))
    else {
        return Some(info);
    };
    if info.model_id.is_none() || info.routing != ModelRouting::Gateway {
        return Some(info);
    }
    if info.endpoint
        == Some(ModelEndpoint::Gateway {
            connected: true,
            credential,
        })
    {
        return Some(info);
    }
    info.endpoint = Some(ModelEndpoint::Gateway {
        connected: true,
        credential,
    });
    Some(info)
}

/// A boxed detection result (eve's `SetupIssue[] | Promise<SetupIssue[]>`).
pub type DetectFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Vec<SetupIssue>> + Send + 'a>>;

/// One installation-state check run at TUI boot, before the user hits the failure mid-
/// conversation (eve's `BootDetection`).
pub trait BootDetection: Send + Sync {
    /// A stable identity, so a detection can be replaced in tests.
    fn id(&self) -> &'static str;
    /// The issues this check found.
    fn detect<'a>(&'a self, context: &'a BootDetectionContext<'a>) -> DetectFuture<'a>;
}

/// eve's gateway-credential detection: a gateway-routed agent with no usable credential.
#[derive(Debug, Clone, Copy, Default)]
pub struct GatewayCredentialsDetection;

impl BootDetection for GatewayCredentialsDetection {
    fn id(&self) -> &'static str {
        "gateway-credentials"
    }

    fn detect<'a>(&'a self, context: &'a BootDetectionContext<'a>) -> DetectFuture<'a> {
        let issues = match model_provider_access(context.env, context.info) {
            ModelProviderAccess::Gateway {
                runtime: GatewayRuntime::Disconnected,
            } => vec![SetupIssue::attention("AI Gateway credentials", "/model")],
            _ => Vec::new(),
        };
        Box::pin(std::future::ready(issues))
    }
}

/// eve's environment-file detection: a local project with no `.env.local`.
#[derive(Debug, Clone, Copy, Default)]
pub struct EnvironmentFileDetection;

impl BootDetection for EnvironmentFileDetection {
    fn id(&self) -> &'static str {
        "environment-file"
    }

    fn detect<'a>(&'a self, context: &'a BootDetectionContext<'a>) -> DetectFuture<'a> {
        let issues = if resolve_gateway_credential(context.env).is_some()
            || (context.path_exists)(&context.app_root.join(".env.local"))
        {
            Vec::new()
        } else {
            vec![SetupIssue::attention("Environment file", "/login")]
        };
        Box::pin(std::future::ready(issues))
    }
}

/// The detections eve runs at boot, in report order.
#[must_use]
pub fn default_boot_detections() -> Vec<Box<dyn BootDetection>> {
    vec![
        Box::new(GatewayCredentialsDetection),
        Box::new(EnvironmentFileDetection),
    ]
}

/// Runs `detections` concurrently (eve's `Promise.all`) and returns their issues,
/// de-duplicated, in detection order.
pub async fn detect_setup_issues(
    detections: &[Box<dyn BootDetection>],
    context: &BootDetectionContext<'_>,
) -> Vec<SetupIssue> {
    let results =
        futures::future::join_all(detections.iter().map(|detection| detection.detect(context)))
            .await;
    let mut issues: Vec<SetupIssue> = Vec::new();
    for issue in results.into_iter().flatten() {
        if !issues.contains(&issue) {
            issues.push(issue);
        }
    }
    issues
}

/// eve's `LOGIN_SETUP_ISSUE`: the logged-out hint the runner's off-critical-path auth probe
/// reports. Deliberately not a [`BootDetection`] — confirming login is a subprocess, too costly
/// for the cheap detections that run before the first prompt.
#[must_use]
pub fn login_setup_issue() -> SetupIssue {
    SetupIssue::attention("not logged in", "/deploy")
}

/// eve's `CLI_MISSING_SETUP_ISSUE`: the same probe's hint when the `vercel` binary is absent.
#[must_use]
pub fn cli_missing_setup_issue() -> SetupIssue {
    SetupIssue::attention("Vercel CLI not found", "/deploy")
}

/// eve's `orderedSetupIssues`: places the auth issue before boot-time setup issues.
#[must_use]
pub fn ordered_setup_issues(
    boot_issues: &[SetupIssue],
    auth_issue: Option<&SetupIssue>,
) -> Vec<SetupIssue> {
    auth_issue
        .into_iter()
        .cloned()
        .chain(boot_issues.iter().cloned())
        .collect()
}

/// eve's `formatSetupIssuesLine`: the attention line's body (`1 setup issue: label · /command`);
/// the renderer prefixes the warning glyph and paints the command.
#[must_use]
pub fn format_setup_issues_line(issues: &[SetupIssue]) -> String {
    let noun = if issues.len() == 1 {
        "setup issue"
    } else {
        "setup issues"
    };
    let entries = issues
        .iter()
        .map(|issue| format!("{} · {}", issue.label, issue.command))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{} {noun}: {entries}", issues.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    fn context<'a>(
        env: &'a dyn EnvReader,
        info: Option<&'a AgentModelSnapshot>,
        exists: &'a (dyn Fn(&Path) -> bool + Send + Sync),
    ) -> BootDetectionContext<'a> {
        BootDetectionContext {
            app_root: PathBuf::from("/app"),
            env,
            info,
            path_exists: exists,
        }
    }

    #[test]
    fn a_loaded_credential_beats_a_stale_disconnected_info() {
        let env = MapEnv::empty().with("AI_GATEWAY_API_KEY", "k");
        let info = AgentModelSnapshot {
            model_id: Some("openai/gpt-5".into()),
            routing: ModelRouting::Gateway,
            endpoint: Some(ModelEndpoint::Gateway {
                connected: false,
                credential: GatewayCredential::ApiKey,
            }),
        };
        assert_eq!(
            model_provider_access(&env, Some(&info)),
            ModelProviderAccess::Gateway {
                runtime: GatewayRuntime::Connected {
                    credential: GatewayCredential::ApiKey
                }
            }
        );
        let normalized = normalize_local_model_endpoint(Some(info), &env).expect("info");
        assert_eq!(
            normalized.endpoint,
            Some(ModelEndpoint::Gateway {
                connected: true,
                credential: GatewayCredential::ApiKey
            })
        );
    }

    #[test]
    fn credential_precedence_is_key_then_oidc_then_oauth() {
        let env = MapEnv::empty()
            .with("VERCEL_OIDC_TOKEN", "t")
            .with("AI_GATEWAY_OAUTH_TOKEN", "o");
        assert_eq!(
            resolve_gateway_credential(&env),
            Some(GatewayCredential::Oidc)
        );
        assert_eq!(
            resolve_gateway_credential(&MapEnv::empty().with("AI_GATEWAY_API_KEY", " ")),
            None
        );
    }

    #[tokio::test]
    async fn disconnected_gateway_points_at_slash_model() {
        let env = MapEnv::empty();
        let info = AgentModelSnapshot {
            model_id: Some("openai/gpt-5".into()),
            routing: ModelRouting::Gateway,
            endpoint: Some(ModelEndpoint::Gateway {
                connected: false,
                credential: GatewayCredential::ApiKey,
            }),
        };
        let exists = |_: &Path| true;
        let issues = detect_setup_issues(
            &default_boot_detections(),
            &context(&env, Some(&info), &exists),
        )
        .await;
        assert_eq!(
            issues,
            vec![SetupIssue::attention("AI Gateway credentials", "/model")]
        );
    }

    #[tokio::test]
    async fn a_missing_env_file_points_at_slash_login() {
        let env = MapEnv::empty();
        let exists = |_: &Path| false;
        let issues = detect_setup_issues(
            &[Box::new(EnvironmentFileDetection) as Box<dyn BootDetection>],
            &context(&env, None, &exists),
        )
        .await;
        assert_eq!(
            issues,
            vec![SetupIssue::attention("Environment file", "/login")]
        );
    }

    #[tokio::test]
    async fn external_routing_is_never_an_issue() {
        let env = MapEnv::empty();
        let info = AgentModelSnapshot {
            model_id: Some("x".into()),
            routing: ModelRouting::External,
            endpoint: Some(ModelEndpoint::External),
        };
        let exists = |_: &Path| true;
        assert!(
            detect_setup_issues(
                &default_boot_detections(),
                &context(&env, Some(&info), &exists)
            )
            .await
            .is_empty()
        );
    }
}

#[cfg(test)]
mod format_tests {
    use super::*;

    #[test]
    fn formats_one_issue_and_places_the_auth_issue_first() {
        let boot = vec![SetupIssue::attention("AI Gateway credentials", "/model")];
        assert_eq!(
            format_setup_issues_line(&boot),
            "1 setup issue: AI Gateway credentials · /model"
        );
        let ordered = ordered_setup_issues(&boot, Some(&login_setup_issue()));
        assert_eq!(
            format_setup_issues_line(&ordered),
            "2 setup issues: not logged in · /deploy, AI Gateway credentials · /model"
        );
    }
}
