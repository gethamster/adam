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

/// The locally loaded gateway credential, ranked the way eve's boot path ranks it: eve's
/// `resolveGatewayCredential` over the evidence `modelProviderAccess` gathers, where an explicit
/// `EVE_MODEL_CONNECTION` selection admits only the credential it names (and a key sourced from
/// a secret store is not a local key).
#[must_use]
pub fn resolve_gateway_credential(env: &dyn EnvReader) -> Option<GatewayCredential> {
    let selected = env.var("EVE_MODEL_CONNECTION");
    let api_key_in_env = (selected.is_none()
        || (selected.as_deref() == Some("ai-gateway-key")
            && env.var("EVE_MODEL_KEY_SOURCE").as_deref() != Some("secret")))
        && has_env_value(env, "AI_GATEWAY_API_KEY");
    if api_key_in_env {
        return Some(GatewayCredential::ApiKey);
    }
    let oidc_available = (selected.is_none() || selected.as_deref() == Some("ai-gateway-project"))
        && has_env_value(env, "VERCEL_OIDC_TOKEN");
    oidc_available.then_some(GatewayCredential::Oidc)
}

/// eve's `modelProviderAccess`: classifies only evidence the boot path can actually observe.
///
/// The compiled routing decides whether gateway credentials apply. A freshly loaded key
/// outranks a stale server snapshot; the snapshot outranks a local OIDC token.
#[must_use]
pub fn model_provider_access(
    env: &dyn EnvReader,
    info: Option<&AgentModelSnapshot>,
) -> ModelProviderAccess {
    let Some(info) = info else {
        return ModelProviderAccess::Unknown;
    };
    match info.routing {
        ModelRouting::Dynamic => return ModelProviderAccess::Dynamic,
        ModelRouting::External => return ModelProviderAccess::External,
        ModelRouting::Unknown => return ModelProviderAccess::Unknown,
        ModelRouting::Gateway => {}
    }
    let local = resolve_gateway_credential(env);
    if local == Some(GatewayCredential::ApiKey) {
        return ModelProviderAccess::Gateway {
            runtime: GatewayRuntime::Connected {
                credential: GatewayCredential::ApiKey,
            },
        };
    }
    if let Some(ModelEndpoint::Gateway {
        connected: true,
        credential,
    }) = info.endpoint
    {
        return ModelProviderAccess::Gateway {
            runtime: GatewayRuntime::Connected { credential },
        };
    }
    if let Some(credential) = local {
        return ModelProviderAccess::Gateway {
            runtime: GatewayRuntime::Connected { credential },
        };
    }
    let runtime = if matches!(info.endpoint, Some(ModelEndpoint::Gateway { .. })) {
        GatewayRuntime::Disconnected
    } else {
        GatewayRuntime::Unknown
    };
    ModelProviderAccess::Gateway { runtime }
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

/// eve's `model-provider` detection: one diagnosis for the model-provider path.
///
/// External-provider and dynamic models are skipped entirely (gateway linking and credentials
/// don't apply, or can't be diagnosed until a model is selected at runtime), as is a gateway
/// whose runtime state is unknown. A disconnected gateway reports only the most-root cause: an
/// unlinked directory implies missing OIDC, so it says `connect a model` rather than listing
/// both.
#[derive(Debug, Clone, Copy, Default)]
pub struct ModelProviderDetection;

impl BootDetection for ModelProviderDetection {
    fn id(&self) -> &'static str {
        "model-provider"
    }

    fn detect<'a>(&'a self, context: &'a BootDetectionContext<'a>) -> DetectFuture<'a> {
        let issues = match model_provider_access(context.env, context.info) {
            ModelProviderAccess::Gateway {
                runtime: GatewayRuntime::Disconnected,
            } => {
                let linked =
                    (context.path_exists)(&context.app_root.join(".vercel").join("project.json"));
                let label = if linked {
                    "AI Gateway credentials missing"
                } else {
                    "connect a model"
                };
                vec![SetupIssue::attention(label, "/login")]
            }
            _ => Vec::new(),
        };
        Box::pin(std::future::ready(issues))
    }
}

/// eve's `BOOT_DETECTIONS`: the built-in boot detections, run in order.
#[must_use]
pub fn default_boot_detections() -> Vec<Box<dyn BootDetection>> {
    vec![Box::new(ModelProviderDetection)]
}

/// eve's `detectSetupIssues`: runs `detections` concurrently (eve's `Promise.all`) and returns
/// their issues in detection order. Each detection is individually guarded: one that panics
/// (eve: throws) contributes nothing and never blocks the prompt.
pub async fn detect_setup_issues(
    detections: &[Box<dyn BootDetection>],
    context: &BootDetectionContext<'_>,
) -> Vec<SetupIssue> {
    use futures::FutureExt as _;
    use std::panic::AssertUnwindSafe;

    let guarded = detections.iter().map(|detection| {
        let started = std::panic::catch_unwind(AssertUnwindSafe(|| detection.detect(context)));
        async move {
            match started {
                Ok(future) => AssertUnwindSafe(future)
                    .catch_unwind()
                    .await
                    .unwrap_or_default(),
                Err(_) => Vec::new(),
            }
        }
    });
    futures::future::join_all(guarded)
        .await
        .into_iter()
        .flatten()
        .collect()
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

/// 1:1 ports of eve's `cli/dev/tui/setup-issues.test.ts`.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    /// eve's `context()`: `appRoot: "/nonexistent"`, so nothing on disk is linked.
    async fn detect(env: &MapEnv, info: Option<&AgentModelSnapshot>) -> Vec<SetupIssue> {
        detect_with(env, info, &default_boot_detections()).await
    }

    async fn detect_with(
        env: &MapEnv,
        info: Option<&AgentModelSnapshot>,
        detections: &[Box<dyn BootDetection>],
    ) -> Vec<SetupIssue> {
        let exists = |_: &Path| false;
        let context = BootDetectionContext {
            app_root: PathBuf::from("/nonexistent"),
            env,
            info,
            path_exists: &exists,
        };
        detect_setup_issues(detections, &context).await
    }

    /// eve's `infoWithRouting`.
    fn info_with_routing(
        routing: ModelRouting,
        endpoint: Option<ModelEndpoint>,
    ) -> AgentModelSnapshot {
        AgentModelSnapshot {
            model_id: (routing != ModelRouting::Dynamic).then(|| "m".to_string()),
            routing,
            endpoint,
        }
    }

    fn disconnected_gateway() -> AgentModelSnapshot {
        info_with_routing(
            ModelRouting::Gateway,
            Some(ModelEndpoint::Gateway {
                connected: false,
                credential: GatewayCredential::ApiKey,
            }),
        )
    }

    /// "defers model diagnosis while runtime info is unavailable"
    #[tokio::test]
    async fn defers_model_diagnosis_while_runtime_info_is_unavailable() {
        assert!(detect(&MapEnv::empty(), None).await.is_empty());
    }

    /// "diagnoses a disconnected gateway"
    #[tokio::test]
    async fn diagnoses_a_disconnected_gateway() {
        let info = disconnected_gateway();
        assert_eq!(
            detect(&MapEnv::empty(), Some(&info)).await,
            vec![SetupIssue::attention("connect a model", "/login")]
        );
    }

    /// The linked-project variant of the same diagnosis (eve's `linked ? ... : ...`).
    #[tokio::test]
    async fn diagnoses_missing_credentials_for_a_linked_project() {
        let info = disconnected_gateway();
        let env = MapEnv::empty();
        let exists = |path: &Path| path == Path::new("/app/.vercel/project.json");
        let context = BootDetectionContext {
            app_root: PathBuf::from("/app"),
            env: &env,
            info: Some(&info),
            path_exists: &exists,
        };
        assert_eq!(
            detect_setup_issues(&default_boot_detections(), &context).await,
            vec![SetupIssue::attention(
                "AI Gateway credentials missing",
                "/login"
            )]
        );
    }

    /// "treats a newly loaded gateway credential as configured while runtime info catches up"
    #[tokio::test]
    async fn treats_a_newly_loaded_gateway_credential_as_configured_while_runtime_info_catches_up()
    {
        for (key, value) in [
            ("AI_GATEWAY_API_KEY", "key"),
            ("VERCEL_OIDC_TOKEN", "token"),
        ] {
            let info = disconnected_gateway();
            let env = MapEnv::empty().with(key, value);
            assert!(detect(&env, Some(&info)).await.is_empty(), "{key}");
        }
    }

    /// "uses compiled gateway routing before a stale endpoint kind"
    #[test]
    fn uses_compiled_gateway_routing_before_a_stale_endpoint_kind() {
        let info = info_with_routing(ModelRouting::Gateway, Some(ModelEndpoint::External));
        let env = MapEnv::empty().with("AI_GATEWAY_API_KEY", "key");
        let normalized = normalize_local_model_endpoint(Some(info), &env).expect("info");
        assert_eq!(
            normalized.endpoint,
            Some(ModelEndpoint::Gateway {
                connected: true,
                credential: GatewayCredential::ApiKey,
            })
        );
    }

    /// "does not infer AI Gateway routing from a local credential alone"
    #[tokio::test]
    async fn does_not_infer_ai_gateway_routing_from_a_local_credential_alone() {
        for (key, value) in [
            ("AI_GATEWAY_API_KEY", "key"),
            ("VERCEL_OIDC_TOKEN", "token"),
        ] {
            let env = MapEnv::empty().with(key, value);
            assert!(detect(&env, None).await.is_empty(), "{key}");
            assert_eq!(
                model_provider_access(&env, None),
                ModelProviderAccess::Unknown
            );
        }
    }

    /// "stays quiet for an external-provider model — gateway linking/credentials don't apply"
    #[tokio::test]
    async fn stays_quiet_for_an_external_provider_model_gateway_linking_credentials_dont_apply() {
        let info = info_with_routing(ModelRouting::External, None);
        // No gateway env credentials and the unlinked appRoot would otherwise flag.
        assert!(detect(&MapEnv::empty(), Some(&info)).await.is_empty());
    }

    /// "does not diagnose dynamic routing as a missing connection"
    #[tokio::test]
    async fn does_not_diagnose_dynamic_routing_as_a_missing_connection() {
        let envs = [
            MapEnv::empty(),
            MapEnv::empty().with("EVE_MODEL_CONNECTION", "vercel"),
            MapEnv::empty().with("AI_GATEWAY_API_KEY", "key"),
        ];
        for env in &envs {
            let info = info_with_routing(ModelRouting::Dynamic, None);
            assert!(detect(env, Some(&info)).await.is_empty());
            assert_eq!(
                normalize_local_model_endpoint(Some(info.clone()), env),
                Some(info)
            );
        }
    }

    /// "stays quiet when the runtime reports a connected %s endpoint"
    #[tokio::test]
    async fn stays_quiet_when_the_runtime_reports_a_connected_endpoint() {
        for credential in [GatewayCredential::Oidc, GatewayCredential::OAuth] {
            let info = info_with_routing(
                ModelRouting::Gateway,
                Some(ModelEndpoint::Gateway {
                    connected: true,
                    credential,
                }),
            );
            assert!(detect(&MapEnv::empty(), Some(&info)).await.is_empty());
        }
    }

    struct Broken;

    impl BootDetection for Broken {
        fn id(&self) -> &'static str {
            "broken"
        }

        fn detect<'a>(&'a self, _context: &'a BootDetectionContext<'a>) -> DetectFuture<'a> {
            panic!("boom")
        }
    }

    /// "skips a throwing detection instead of failing the boot"
    #[tokio::test]
    async fn skips_a_throwing_detection_instead_of_failing_the_boot() {
        let info = info_with_routing(ModelRouting::Gateway, None);
        let env = MapEnv::empty().with("AI_GATEWAY_API_KEY", "k");
        let mut detections: Vec<Box<dyn BootDetection>> = vec![Box::new(Broken)];
        detections.extend(default_boot_detections());
        assert!(detect_with(&env, Some(&info), &detections).await.is_empty());
    }

    /// "mirrors the Claude Code attention-line shape"
    #[test]
    fn mirrors_the_claude_code_attention_line_shape() {
        assert_eq!(
            format_setup_issues_line(&[SetupIssue::attention("AI Gateway credentials", "/login")]),
            "1 setup issue: AI Gateway credentials · /login"
        );
    }

    /// "pluralizes and joins multiple issues"
    #[test]
    fn pluralizes_and_joins_multiple_issues() {
        assert_eq!(
            format_setup_issues_line(&[
                SetupIssue::attention("AI Gateway credentials", "/login"),
                SetupIssue::attention("Channels", "/channels"),
            ]),
            "2 setup issues: AI Gateway credentials · /login, Channels · /channels"
        );
    }

    /// "formats the logged-out hint, which is not a boot detection"
    #[test]
    fn formats_the_logged_out_hint_which_is_not_a_boot_detection() {
        // Confirming login is a `vercel whoami` subprocess, so the hint lives outside the
        // cheap-and-local boot detections and is rendered by the runner.
        assert!(
            !default_boot_detections()
                .iter()
                .any(|detection| detection.id() == "login")
        );
        assert_eq!(
            format_setup_issues_line(&[login_setup_issue()]),
            "1 setup issue: not logged in · /deploy"
        );
    }

    /// "formats the CLI-missing hint, which points at its own fix command"
    #[test]
    fn formats_the_cli_missing_hint_which_points_at_its_own_fix_command() {
        assert_eq!(
            format_setup_issues_line(&[cli_missing_setup_issue()]),
            "1 setup issue: Vercel CLI not found · /deploy"
        );
    }

    /// "puts the auth prerequisite before the boot detections"
    #[test]
    fn puts_the_auth_prerequisite_before_the_boot_detections() {
        let model_issue = SetupIssue::attention("connect a model", "/login");
        assert_eq!(
            ordered_setup_issues(
                std::slice::from_ref(&model_issue),
                Some(&cli_missing_setup_issue())
            ),
            vec![cli_missing_setup_issue(), model_issue.clone()]
        );
        assert_eq!(
            ordered_setup_issues(
                std::slice::from_ref(&model_issue),
                Some(&login_setup_issue())
            ),
            vec![login_setup_issue(), model_issue]
        );
    }

    /// "returns the boot issues unchanged when no auth prerequisite is unmet"
    #[test]
    fn returns_the_boot_issues_unchanged_when_no_auth_prerequisite_is_unmet() {
        let boot = vec![SetupIssue::attention(
            "AI Gateway credentials missing",
            "/login",
        )];
        assert_eq!(ordered_setup_issues(&boot, None), boot);
    }

    /// "preserves a validated Vercel connection and team when a shell Gateway key also exists"
    #[test]
    fn preserves_a_validated_vercel_connection_and_team_when_a_shell_gateway_key_also_exists() {
        let info = info_with_routing(
            ModelRouting::Gateway,
            Some(ModelEndpoint::Gateway {
                connected: true,
                credential: GatewayCredential::OAuth,
            }),
        );
        let env = MapEnv::empty()
            .with("EVE_MODEL_CONNECTION", "vercel")
            .with("AI_GATEWAY_API_KEY", "other-key");
        assert_eq!(
            normalize_local_model_endpoint(Some(info.clone()), &env),
            Some(info)
        );
    }
}
