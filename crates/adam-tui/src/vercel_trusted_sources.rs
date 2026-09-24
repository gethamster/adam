//! Port of eve's `cli/dev/tui/vercel-trusted-sources.ts` + `vercel-trusted-sources.test.ts`.
//!
//! eve talks to Vercel by shelling out to the `vercel` CLI (`captureVercel`) and asks the user
//! for consent through `#setup/prompter.js`'s `Prompter`. adam has no CLI-shellout primitive and
//! no wizard-prompter type anywhere in the workspace, so both are trait seams here:
//! [`TrustedSourcesApiClient`] (generalized from `captureVercel`) and [`Prompter`] (narrowed to
//! the single `select` capability this flow actually uses). Neither has a production
//! implementation in this crate — the same posture as [`crate::remote_auth::RemoteAuthDeps`], for
//! the same reason (the real `vercel` CLI integration is out of adam-tui's scope; a host crate
//! wires a concrete implementation the way `adam-cli` wires [`crate::setup_bridge::SetupBridge`]).
//! Types are named `TrustedSource*` (eve's own naming, no Vercel prefix to begin with).

use std::sync::Arc;

use adam_client::cancel::CancelSignal;

use crate::remote_connection_types::{RemoteFuture, VerifiedDeploymentTarget};
use crate::setup_flow::SelectNotice;
use crate::vercel_trusted_sources_policy::{
    PlanTrustedSourceAccessInput, ProjectTrustedSourcesEntry, TrustedSourceAccessPlan,
    TrustedSourceEnvironmentRule, TrustedSourceProject, TrustedSourcesPolicy,
    plan_trusted_source_access,
};

/// A grant the user approved for one project (eve's `VercelTrustedSourceGrant`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustedSourceGrant {
    /// The Vercel team/owner id.
    pub owner_id: String,
    /// The project id.
    pub project_id: String,
    /// The project's display name.
    pub project_name: String,
    /// The deployment environment the grant opens access to.
    pub target_environment: String,
}

/// What [`prepare_trusted_source_access`] produced (eve's `VercelTrustedSourcePreparation`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrustedSourcePreparation {
    /// The current policy already covers the request; nothing to approve.
    Unchanged,
    /// The user approved the grant.
    Approved {
        /// The approved grant.
        grant: TrustedSourceGrant,
    },
    /// The user declined.
    Cancelled,
    /// The read that precedes the consent prompt failed.
    Failed {
        /// The failure message.
        message: String,
    },
}

/// What [`apply_trusted_source_access`] produced (eve's `VercelTrustedSourceApplication`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrustedSourceApplication {
    /// The freshly re-read policy already covered the grant; no write was made.
    Unchanged,
    /// The policy write succeeded.
    Updated {
        /// The project the policy was updated for.
        target_project_name: String,
    },
    /// The read or write failed.
    Failed {
        /// The failure message.
        message: String,
    },
}

/// A single option offered by [`Prompter::select`] (eve's `SingleSelectOptions`, narrowed to
/// what this flow needs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrompterOption {
    /// The value returned when this row is chosen.
    pub value: String,
    /// The row's label.
    pub label: String,
    /// Dim copy under the label.
    pub hint: Option<String>,
}

/// Parameters for [`Prompter::select`] (eve's `SingleSelectOptions`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SingleSelectOptions {
    /// The question.
    pub message: String,
    /// Outcome/warning lines shown beneath the options (eve's `notices`).
    pub notices: Vec<SelectNotice>,
    /// The rows.
    pub options: Vec<PrompterOption>,
}

/// Minimal interactive prompt surface a remote-auth flow asks its questions on (eve's
/// `#setup/prompter.js` `Prompter`, narrowed to the single `select` capability
/// `prepareVercelTrustedSourceAccess` and `remote-auth.ts`'s team picker use).
pub trait Prompter: Send + Sync {
    /// Asks a single-select question; resolves with the chosen row's value.
    fn select<'a>(&'a self, request: SingleSelectOptions) -> RemoteFuture<'a, String>;
}

/// One `vercel` CLI invocation's outcome (eve's `VercelCaptureResult`,
/// `#setup/primitives/index.js`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrustedSourcesApiResult {
    /// The call succeeded.
    Ok {
        /// Captured stdout.
        stdout: String,
    },
    /// The call failed.
    Failed {
        /// The failure.
        failure: TrustedSourcesApiFailure,
    },
}

/// Why a [`TrustedSourcesApiResult::Failed`] call failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustedSourcesApiFailure {
    /// The process exit code.
    pub code: i32,
    /// The failure message.
    pub message: String,
    /// Captured stdout.
    pub stdout: String,
    /// Captured stderr.
    pub stderr: String,
}

/// One `vercel api` request (eve's `captureVercel` argument list).
#[derive(Clone, Debug)]
pub struct TrustedSourcesApiRequest {
    /// The full `vercel` CLI argument list.
    pub args: Vec<String>,
    /// The working directory the CLI runs in.
    pub cwd: String,
    /// Whether the call must not prompt interactively.
    pub non_interactive: bool,
    /// Cancellation.
    pub signal: Option<CancelSignal>,
}

/// The Vercel API access seam (eve's `captureVercel`, `#setup/primitives/index.js`).
///
/// No production implementation lives in adam-tui — see the module doc.
pub trait TrustedSourcesApiClient: Send + Sync {
    /// Runs one `vercel` CLI invocation.
    fn capture(
        &self,
        request: TrustedSourcesApiRequest,
    ) -> RemoteFuture<'_, TrustedSourcesApiResult>;
}

fn environment_label(environment: &str) -> String {
    match environment {
        "development" => "Development".to_string(),
        "preview" => "Preview".to_string(),
        "production" => "Production".to_string(),
        other => other.to_string(),
    }
}

/// One project's response to `vercel api /v9/projects/:id` (eve's `VercelProject`, after
/// `ProjectSchema` validation).
struct VercelProjectResponse {
    id: String,
    name: String,
    custom_environment_slugs: Vec<String>,
    trusted_sources: Option<TrustedSourcesPolicy>,
}

fn parse_environment_slug_set(
    value: &serde_json::Value,
) -> Option<crate::vercel_trusted_sources_policy::EnvironmentSlugSet> {
    let slugs = value.get("slugs").and_then(|v| v.as_array()).map(|values| {
        values
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect::<Vec<_>>()
    });
    let preset = value
        .get("preset")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    Some(crate::vercel_trusted_sources_policy::EnvironmentSlugSet { slugs, preset })
}

fn parse_rule(value: &serde_json::Value) -> Option<TrustedSourceEnvironmentRule> {
    Some(TrustedSourceEnvironmentRule {
        from: parse_environment_slug_set(value.get("from")?)?,
        to: parse_environment_slug_set(value.get("to")?)?,
    })
}

/// Parses a Trusted Sources policy from a decoded JSON value (eve's
/// `updateProjectTrustedSourcesFromJSON`, narrowed to the fields [`TrustedSourcesPolicy`]
/// models — anything else on the wire is dropped, matching the SDK's own schema validation).
fn parse_trusted_sources(value: &serde_json::Value) -> Option<TrustedSourcesPolicy> {
    let projects_value = value.get("projects")?.as_object()?;
    let mut projects = std::collections::BTreeMap::new();
    for (project_id, entry) in projects_value {
        let custom_allow = entry
            .get("customAllow")
            .and_then(|v| v.as_array())
            .map(|rules| rules.iter().filter_map(parse_rule).collect::<Vec<_>>());
        let label = entry
            .get("label")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        projects.insert(
            project_id.clone(),
            ProjectTrustedSourcesEntry {
                custom_allow,
                label,
            },
        );
    }
    Some(TrustedSourcesPolicy {
        projects,
        extra: serde_json::Map::new(),
    })
}

fn environment_slug_set_to_json(
    set: &crate::vercel_trusted_sources_policy::EnvironmentSlugSet,
) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    if let Some(slugs) = &set.slugs {
        object.insert(
            "slugs".to_string(),
            serde_json::Value::Array(
                slugs
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            ),
        );
    }
    if let Some(preset) = &set.preset {
        object.insert(
            "preset".to_string(),
            serde_json::Value::String(preset.clone()),
        );
    }
    serde_json::Value::Object(object)
}

fn rule_to_json(rule: &TrustedSourceEnvironmentRule) -> serde_json::Value {
    serde_json::json!({
        "from": environment_slug_set_to_json(&rule.from),
        "to": environment_slug_set_to_json(&rule.to),
    })
}

/// Serializes a Trusted Sources policy back to the wire shape (eve's `trustedSourcesToJSON`).
#[must_use]
pub fn trusted_sources_to_json(policy: &TrustedSourcesPolicy) -> String {
    let mut projects = serde_json::Map::new();
    for (project_id, entry) in &policy.projects {
        let mut object = serde_json::Map::new();
        if let Some(label) = &entry.label {
            object.insert(
                "label".to_string(),
                serde_json::Value::String(label.clone()),
            );
        }
        if let Some(custom_allow) = &entry.custom_allow {
            object.insert(
                "customAllow".to_string(),
                serde_json::Value::Array(custom_allow.iter().map(rule_to_json).collect()),
            );
        }
        projects.insert(project_id.clone(), serde_json::Value::Object(object));
    }
    serde_json::Value::Object(serde_json::Map::from_iter([(
        "projects".to_string(),
        serde_json::Value::Object(projects),
    )]))
    .to_string()
}

fn parse_project(stdout: &str) -> Option<VercelProjectResponse> {
    let value: serde_json::Value = serde_json::from_str(stdout).ok()?;
    let id = value
        .get("id")?
        .as_str()
        .filter(|s| !s.is_empty())?
        .to_string();
    let name = value
        .get("name")?
        .as_str()
        .filter(|s| !s.is_empty())?
        .to_string();
    let custom_environment_slugs = value
        .get("customEnvironments")
        .and_then(|v| v.as_array())
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| entry.get("slug")?.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let trusted_sources = match value.get("trustedSources") {
        None | Some(serde_json::Value::Null) => None,
        Some(raw) => Some(parse_trusted_sources(raw)?),
    };
    Some(VercelProjectResponse {
        id,
        name,
        custom_environment_slugs,
        trusted_sources,
    })
}

fn project_policy_context(project: &VercelProjectResponse) -> TrustedSourceProject {
    TrustedSourceProject {
        project_id: project.id.clone(),
        custom_environment_slugs: project.custom_environment_slugs.clone(),
    }
}

enum ReadProjectOutcome {
    Project(VercelProjectResponse),
    Failed(String),
}

async fn read_project(
    api: &dyn TrustedSourcesApiClient,
    workspace_root: &str,
    owner_id: &str,
    project_id: &str,
    signal: Option<CancelSignal>,
) -> ReadProjectOutcome {
    let result = api
        .capture(TrustedSourcesApiRequest {
            args: vec![
                "api".to_string(),
                format!("/v9/projects/{}", urlencode(project_id)),
                "--scope".to_string(),
                owner_id.to_string(),
                "--raw".to_string(),
            ],
            cwd: workspace_root.to_string(),
            non_interactive: true,
            signal,
        })
        .await;
    let stdout = match result {
        TrustedSourcesApiResult::Failed { failure } => {
            return ReadProjectOutcome::Failed(failure.message);
        }
        TrustedSourcesApiResult::Ok { stdout } => stdout,
    };
    match parse_project(&stdout) {
        Some(project) if project.id == project_id => ReadProjectOutcome::Project(project),
        _ => ReadProjectOutcome::Failed("Vercel returned an invalid project response.".to_string()),
    }
}

fn urlencode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

/// Input for [`prepare_trusted_source_access`].
pub struct PrepareTrustedSourceAccessInput {
    /// The local application root.
    pub workspace_root: String,
    /// The verified deployment target requesting access.
    pub target: VerifiedDeploymentTarget,
    /// The interactive prompt surface.
    pub prompter: Arc<dyn Prompter>,
    /// Cancellation.
    pub signal: Option<CancelSignal>,
    /// The Vercel API access client.
    pub api: Arc<dyn TrustedSourcesApiClient>,
}

/// Confirms a Trusted Sources grant for one verified target project (eve's
/// `prepareVercelTrustedSourceAccess`).
///
/// A local project-scoped OIDC token represents the Development environment.
pub async fn prepare_trusted_source_access(
    input: PrepareTrustedSourceAccessInput,
) -> TrustedSourcePreparation {
    let PrepareTrustedSourceAccessInput {
        workspace_root,
        target,
        prompter,
        signal,
        api,
    } = input;
    let deployment = target.deployment;

    let project = match read_project(
        api.as_ref(),
        &workspace_root,
        &deployment.owner_id,
        &deployment.project_id,
        signal.clone(),
    )
    .await
    {
        ReadProjectOutcome::Failed(message) => {
            return TrustedSourcePreparation::Failed {
                message: format!(
                    "Could not read Deployment Protection for {}: {message}",
                    deployment.project_name
                ),
            };
        }
        ReadProjectOutcome::Project(project) => project,
    };

    let plan = plan_trusted_source_access(PlanTrustedSourceAccessInput {
        project: project_policy_context(&project),
        target_environment: deployment.environment.clone(),
        trusted_sources: project.trusted_sources.clone(),
    });
    if matches!(plan, TrustedSourceAccessPlan::Unchanged) {
        return TrustedSourcePreparation::Unchanged;
    }

    let source_environment = environment_label("development");
    let target_environment = environment_label(&deployment.environment);
    let decision = prompter
        .select(SingleSelectOptions {
            message: format!(
                "Allow {source_environment} from {} to access {target_environment} deployments of {}?",
                project.name, project.name
            ),
            notices: vec![SelectNotice {
                tone: crate::setup_flow::LineTone::Warning,
                text: format!(
                    "This changes Deployment Protection for {} until the Trusted Sources rule is removed.",
                    project.name
                ),
            }],
            options: vec![
                PrompterOption {
                    value: "continue".to_string(),
                    label: "Allow access".to_string(),
                    hint: Some(format!("Add {source_environment} → {target_environment} to Trusted Sources")),
                },
                PrompterOption {
                    value: "cancel".to_string(),
                    label: "Cancel".to_string(),
                    hint: Some("Leave Deployment Protection unchanged".to_string()),
                },
            ],
        })
        .await;
    if decision == "cancel" {
        return TrustedSourcePreparation::Cancelled;
    }

    TrustedSourcePreparation::Approved {
        grant: TrustedSourceGrant {
            owner_id: deployment.owner_id,
            project_id: project.id,
            project_name: project.name,
            target_environment: deployment.environment,
        },
    }
}

/// Input for [`apply_trusted_source_access`].
pub struct ApplyTrustedSourceAccessInput {
    /// The local application root.
    pub workspace_root: String,
    /// The approved grant.
    pub grant: TrustedSourceGrant,
    /// Cancellation.
    pub signal: Option<CancelSignal>,
    /// The Vercel API access client.
    pub api: Arc<dyn TrustedSourcesApiClient>,
}

/// Applies an approved grant against the target project's latest policy (eve's
/// `applyVercelTrustedSourceAccess`).
pub async fn apply_trusted_source_access(
    input: ApplyTrustedSourceAccessInput,
) -> TrustedSourceApplication {
    let ApplyTrustedSourceAccessInput {
        workspace_root,
        grant,
        signal,
        api,
    } = input;

    let project = match read_project(
        api.as_ref(),
        &workspace_root,
        &grant.owner_id,
        &grant.project_id,
        signal.clone(),
    )
    .await
    {
        ReadProjectOutcome::Failed(message) => {
            return TrustedSourceApplication::Failed {
                message: format!(
                    "Could not refresh Deployment Protection for {}: {message}",
                    grant.project_name
                ),
            };
        }
        ReadProjectOutcome::Project(project) => project,
    };

    let plan = plan_trusted_source_access(PlanTrustedSourceAccessInput {
        project: project_policy_context(&project),
        target_environment: grant.target_environment.clone(),
        trusted_sources: project.trusted_sources.clone(),
    });
    let trusted_sources = match plan {
        TrustedSourceAccessPlan::Unchanged => return TrustedSourceApplication::Unchanged,
        TrustedSourceAccessPlan::Update { trusted_sources } => trusted_sources,
    };

    let update_result = api
        .capture(TrustedSourcesApiRequest {
            args: vec![
                "api".to_string(),
                format!("/v9/projects/{}", urlencode(&project.id)),
                "--scope".to_string(),
                grant.owner_id.clone(),
                "--method".to_string(),
                "PATCH".to_string(),
                "--field".to_string(),
                format!(
                    "trustedSources={}",
                    trusted_sources_to_json(&trusted_sources)
                ),
                "--raw".to_string(),
            ],
            cwd: workspace_root,
            non_interactive: true,
            signal,
        })
        .await;

    let stdout = match normalize_api_result(update_result) {
        Ok(stdout) => stdout,
        Err(message) => {
            return TrustedSourceApplication::Failed {
                message: format!(
                    "Could not update Trusted Sources for {}: {message}",
                    project.name
                ),
            };
        }
    };

    let updated_id = serde_json::from_str::<serde_json::Value>(&stdout)
        .ok()
        .and_then(|value| value.get("id").and_then(|v| v.as_str()).map(str::to_string));
    if updated_id.as_deref() != Some(project.id.as_str()) {
        return TrustedSourceApplication::Failed {
            message: "Vercel returned an invalid project response.".to_string(),
        };
    }

    TrustedSourceApplication::Updated {
        target_project_name: project.name,
    }
}

/// eve's `normalizeVercelApiResult`: a successful CLI exit can still carry a structured
/// `{ error: { message } }` API failure in its body; this treats both shapes as one `Result`.
fn normalize_api_result(result: TrustedSourcesApiResult) -> Result<String, String> {
    let stdout = match result {
        TrustedSourcesApiResult::Failed { failure } => return Err(failure.message),
        TrustedSourcesApiResult::Ok { stdout } => stdout,
    };
    if let Ok(serde_json::Value::Object(object)) =
        serde_json::from_str::<serde_json::Value>(&stdout)
        && let Some(error) = object.get("error").and_then(|v| v.as_object())
        && let Some(message) = error.get("message").and_then(|v| v.as_str())
    {
        return Err(format!("Vercel API request failed: {message}."));
    }
    Ok(stdout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vercel_trusted_sources_policy::EnvironmentSlugSet;
    use std::sync::Mutex;

    fn deployment_target(project_id: &str, environment: &str) -> VerifiedDeploymentTarget {
        VerifiedDeploymentTarget {
            deployment: crate::remote_connection_types::ResolvedDeploymentIdentity {
                owner_id: "team_test".into(),
                project_id: project_id.into(),
                project_name: "inbound".into(),
                environment: environment.into(),
            },
        }
    }

    fn project_response(
        id: &str,
        name: &str,
        custom_envs: &[&str],
        trusted_sources: Option<serde_json::Value>,
    ) -> String {
        serde_json::json!({
            "id": id,
            "name": name,
            "customEnvironments": custom_envs.iter().map(|slug| serde_json::json!({"slug": slug})).collect::<Vec<_>>(),
            "trustedSources": trusted_sources,
        })
        .to_string()
    }

    struct ScriptedApi {
        results: Mutex<Vec<TrustedSourcesApiResult>>,
        calls: Mutex<Vec<TrustedSourcesApiRequest>>,
    }

    impl ScriptedApi {
        fn new(results: Vec<TrustedSourcesApiResult>) -> Arc<Self> {
            Arc::new(Self {
                results: Mutex::new(results),
                calls: Mutex::new(Vec::new()),
            })
        }
    }

    impl TrustedSourcesApiClient for ScriptedApi {
        fn capture(
            &self,
            request: TrustedSourcesApiRequest,
        ) -> RemoteFuture<'_, TrustedSourcesApiResult> {
            self.calls.lock().unwrap().push(request);
            let mut results = self.results.lock().unwrap();
            let result = if results.is_empty() {
                panic!("Unexpected Vercel CLI call");
            } else {
                results.remove(0)
            };
            Box::pin(async move { result })
        }
    }

    fn ok(value: serde_json::Value) -> TrustedSourcesApiResult {
        TrustedSourcesApiResult::Ok {
            stdout: value.to_string(),
        }
    }

    fn failed(message: &str) -> TrustedSourcesApiResult {
        TrustedSourcesApiResult::Failed {
            failure: TrustedSourcesApiFailure {
                code: 1,
                message: message.to_string(),
                stdout: String::new(),
                stderr: String::new(),
            },
        }
    }

    struct FixedPrompter(&'static str);
    impl Prompter for FixedPrompter {
        fn select<'a>(&'a self, _request: SingleSelectOptions) -> RemoteFuture<'a, String> {
            Box::pin(async move { self.0.to_string() })
        }
    }

    #[tokio::test]
    async fn returns_the_patch_failure_without_claiming_the_policy_changed() {
        let api = ScriptedApi::new(vec![
            ok(
                serde_json::from_str(&project_response("prj_target", "inbound", &[], None))
                    .unwrap(),
            ),
            failed("Vercel rejected the policy update."),
        ]);
        let result = apply_trusted_source_access(ApplyTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            grant: TrustedSourceGrant {
                owner_id: "team_a".into(),
                project_id: "prj_target".into(),
                project_name: "inbound".into(),
                target_environment: "production".into(),
            },
            signal: None,
            api,
        })
        .await;
        assert_eq!(
            result,
            TrustedSourceApplication::Failed {
                message: "Could not update Trusted Sources for inbound: Vercel rejected the policy update.".into()
            }
        );
    }

    #[tokio::test]
    async fn rejects_a_structured_patch_error_even_when_the_cli_exits_zero() {
        let api = ScriptedApi::new(vec![
            ok(
                serde_json::from_str(&project_response("prj_target", "inbound", &[], None))
                    .unwrap(),
            ),
            ok(
                serde_json::json!({"error": {"code": "forbidden", "message": "Team access denied"}}),
            ),
        ]);
        let result = apply_trusted_source_access(ApplyTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            grant: TrustedSourceGrant {
                owner_id: "team_a".into(),
                project_id: "prj_target".into(),
                project_name: "inbound".into(),
                target_environment: "production".into(),
            },
            signal: None,
            api,
        })
        .await;
        assert_eq!(
            result,
            TrustedSourceApplication::Failed {
                message: "Could not update Trusted Sources for inbound: Vercel API request failed: Team access denied.".into()
            }
        );
    }

    #[tokio::test]
    async fn rejects_a_patch_response_for_a_different_project() {
        let api = ScriptedApi::new(vec![
            ok(
                serde_json::from_str(&project_response("prj_target", "inbound", &[], None))
                    .unwrap(),
            ),
            ok(serde_json::json!({"id": "prj_other"})),
        ]);
        let result = apply_trusted_source_access(ApplyTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            grant: TrustedSourceGrant {
                owner_id: "team_a".into(),
                project_id: "prj_target".into(),
                project_name: "inbound".into(),
                target_environment: "production".into(),
            },
            signal: None,
            api,
        })
        .await;
        assert_eq!(
            result,
            TrustedSourceApplication::Failed {
                message: "Vercel returned an invalid project response.".into()
            }
        );
    }

    #[tokio::test]
    async fn warns_before_granting_the_resolved_development_to_production_pair() {
        let api = ScriptedApi::new(vec![
            ok(
                serde_json::from_str(&project_response("prj_target", "inbound", &[], None))
                    .unwrap(),
            ),
            ok(
                serde_json::from_str(&project_response("prj_target", "inbound", &[], None))
                    .unwrap(),
            ),
            ok(serde_json::json!({"id": "prj_target"})),
        ]);
        let prompter: Arc<dyn Prompter> = Arc::new(FixedPrompter("continue"));

        let preparation = prepare_trusted_source_access(PrepareTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            target: deployment_target("prj_target", "production"),
            prompter,
            signal: None,
            api: Arc::clone(&api) as Arc<dyn TrustedSourcesApiClient>,
        })
        .await;
        let grant = match preparation {
            TrustedSourcePreparation::Approved { grant } => grant,
            other => panic!("expected approved, got {other:?}"),
        };

        let application = apply_trusted_source_access(ApplyTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            grant,
            signal: None,
            api: Arc::clone(&api) as Arc<dyn TrustedSourcesApiClient>,
        })
        .await;
        assert_eq!(
            application,
            TrustedSourceApplication::Updated {
                target_project_name: "inbound".into()
            }
        );

        let calls = api.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls[2].args.contains(&"PATCH".to_string()));
        assert!(
            calls[2]
                .args
                .iter()
                .any(|arg| arg.contains("development") && arg.contains("production"))
        );
    }

    #[tokio::test]
    async fn does_not_prompt_or_mutate_for_same_project_development_to_preview() {
        let api = ScriptedApi::new(vec![ok(serde_json::from_str(&project_response(
            "prj_target",
            "inbound",
            &[],
            None,
        ))
        .unwrap())]);
        let prompter: Arc<dyn Prompter> = Arc::new(FixedPrompter("continue"));

        let preparation = prepare_trusted_source_access(PrepareTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            target: deployment_target("prj_target", "preview"),
            prompter,
            signal: None,
            api: Arc::clone(&api) as Arc<dyn TrustedSourcesApiClient>,
        })
        .await;
        assert_eq!(preparation, TrustedSourcePreparation::Unchanged);
        assert_eq!(api.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn rejects_a_project_response_for_a_different_project() {
        let api = ScriptedApi::new(vec![ok(serde_json::from_str(&project_response(
            "prj_other",
            "other-project",
            &[],
            None,
        ))
        .unwrap())]);
        let prompter: Arc<dyn Prompter> = Arc::new(FixedPrompter("continue"));

        let preparation = prepare_trusted_source_access(PrepareTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            target: deployment_target("prj_target", "production"),
            prompter,
            signal: None,
            api,
        })
        .await;
        assert_eq!(
            preparation,
            TrustedSourcePreparation::Failed {
                message: "Could not read Deployment Protection for inbound: Vercel returned an invalid project response.".into()
            }
        );
    }

    #[tokio::test]
    async fn leaves_policy_unchanged_when_the_user_declines_the_access_grant() {
        let api = ScriptedApi::new(vec![ok(serde_json::from_str(&project_response(
            "prj_target",
            "inbound",
            &[],
            None,
        ))
        .unwrap())]);
        let prompter: Arc<dyn Prompter> = Arc::new(FixedPrompter("cancel"));

        let preparation = prepare_trusted_source_access(PrepareTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            target: deployment_target("prj_target", "production"),
            prompter,
            signal: None,
            api: Arc::clone(&api) as Arc<dyn TrustedSourcesApiClient>,
        })
        .await;
        assert_eq!(preparation, TrustedSourcePreparation::Cancelled);
        assert_eq!(api.calls.lock().unwrap().len(), 1);
    }

    /// `re-reads the target policy immediately before patching`.
    #[tokio::test]
    async fn re_reads_the_target_policy_immediately_before_patching() {
        let api = ScriptedApi::new(vec![
            ok(
                serde_json::from_str(&project_response("prj_target", "inbound", &[], None))
                    .unwrap(),
            ),
            ok(serde_json::from_str(&project_response(
                "prj_target",
                "inbound",
                &[],
                Some(serde_json::json!({
                    "projects": { "prj_other": { "label": "concurrent rule" } },
                })),
            ))
            .unwrap()),
            ok(serde_json::json!({"id": "prj_target"})),
        ]);
        let prompter: Arc<dyn Prompter> = Arc::new(FixedPrompter("continue"));

        let preparation = prepare_trusted_source_access(PrepareTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            target: deployment_target("prj_target", "production"),
            prompter,
            signal: None,
            api: Arc::clone(&api) as Arc<dyn TrustedSourcesApiClient>,
        })
        .await;
        let grant = match preparation {
            TrustedSourcePreparation::Approved { grant } => grant,
            other => panic!("expected approved, got {other:?}"),
        };

        let application = apply_trusted_source_access(ApplyTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            grant,
            signal: None,
            api: Arc::clone(&api) as Arc<dyn TrustedSourcesApiClient>,
        })
        .await;
        assert_eq!(
            application,
            TrustedSourceApplication::Updated {
                target_project_name: "inbound".into()
            }
        );

        let calls = api.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        let patch_field = calls[2]
            .args
            .iter()
            .find(|arg| arg.starts_with("trustedSources="))
            .expect("trustedSources field present on the PATCH call");
        assert!(
            patch_field.contains(r#""prj_other":{"label":"concurrent rule"}"#),
            "the PATCH must carry the concurrently-written prj_other entry the second read \
             surfaced, not the stale policy prepare() saw: {patch_field}"
        );
    }

    /// `serializes Trusted Sources through the SDK contract`.
    #[tokio::test]
    async fn serializes_trusted_sources_through_the_sdk_contract() {
        let api = ScriptedApi::new(vec![
            ok(serde_json::from_str(&project_response(
                "prj_target",
                "inbound",
                &[],
                Some(serde_json::json!({
                    "projects": {
                        "prj_other": {
                            "label": "existing policy",
                            "futureProjectField": "discard",
                        },
                    },
                    "futureTopLevelField": "discard",
                })),
            ))
            .unwrap()),
            ok(serde_json::json!({"id": "prj_target"})),
        ]);

        let application = apply_trusted_source_access(ApplyTrustedSourceAccessInput {
            workspace_root: "/repo".into(),
            grant: TrustedSourceGrant {
                owner_id: "team_test".into(),
                project_id: "prj_target".into(),
                project_name: "inbound".into(),
                target_environment: "production".into(),
            },
            signal: None,
            api: Arc::clone(&api) as Arc<dyn TrustedSourcesApiClient>,
        })
        .await;
        assert_eq!(
            application,
            TrustedSourceApplication::Updated {
                target_project_name: "inbound".into()
            }
        );

        let mut expected = TrustedSourcesPolicy::default();
        expected.projects.insert(
            "prj_other".into(),
            ProjectTrustedSourcesEntry {
                custom_allow: None,
                label: Some("existing policy".into()),
            },
        );
        expected.projects.insert(
            "prj_target".into(),
            ProjectTrustedSourcesEntry {
                custom_allow: Some(vec![
                    TrustedSourceEnvironmentRule {
                        from: EnvironmentSlugSet::of("production"),
                        to: EnvironmentSlugSet::of("production"),
                    },
                    TrustedSourceEnvironmentRule {
                        from: EnvironmentSlugSet::of("preview"),
                        to: EnvironmentSlugSet::of("preview"),
                    },
                    TrustedSourceEnvironmentRule {
                        from: EnvironmentSlugSet::of("development"),
                        to: EnvironmentSlugSet::of("preview"),
                    },
                    TrustedSourceEnvironmentRule {
                        from: EnvironmentSlugSet::of("development"),
                        to: EnvironmentSlugSet::of("production"),
                    },
                ]),
                label: None,
            },
        );
        let expected_field = format!("trustedSources={}", trusted_sources_to_json(&expected));

        let calls = api.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(
            calls[1].args.contains(&expected_field),
            "future-only fields (futureProjectField, futureTopLevelField) must be dropped, and \
             the untouched prj_other entry keeps only its label: {:?}",
            calls[1].args
        );
    }
}
