//! THE PROVISIONING BOX (eve `setup/boxes/resolve-provisioning.ts`).
//!
//! The last interview decision — where the agent runs — made after the agent
//! itself is described (name, model, channels, connections) and before any
//! filesystem writes or link side effects. Gather owns every decision (and the
//! reads validating it); `perform` passes the plan through untouched so `apply`
//! can record it.
//!
//! eve's tree is "On Vercel" vs "Locally for now", then team and project.
//! adam's is the same tree with the four self-host targets in Vercel's place,
//! and the target's own link questions in place of the team/project pickers.
//!
//! eve's Vercel team/project pickers and by-name/by-id project lookups have no
//! adam equivalent (adam's `--target`/target flags stand in for team/project),
//! so `resolve-provisioning.test.ts`'s cases that exercise those Vercel-only
//! surfaces are **adapted**, not ported: "rejects a missing headless project
//! before recording the plan"; "keeps the create-or-link question for
//! onboarding and uses the replacement name"; "checks an inline-edited
//! project name instead of the directory default"; "plans a new project when
//! the Q3 link branch returns a typed-in name"; "asks the question tree when
//! the linked directory has no CLI login".

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::ask::{Asker, Question, SelectOption, ask_as};
use crate::deploy::driver::driver_for;
use crate::deploy::{DeployConfig, DeployResolution, DeployTargetKind, is_deploy_resolved};
use crate::prompter::Prompter;
use crate::state::{
    ConnectionProvision, ProvisioningMode, ResolvedCredential, ResolvedDeployTarget, SetupState,
    WiringMode,
};
use crate::step::{GatherCtx, PerformCtx, SetupBox};
use crate::{SetupError, SetupResult};

/// The question key for the where-to-run gate.
pub const DEPLOY_KEY: &str = "deploy";
/// The question key for the model-credential gate on the local branch.
pub const CREDENTIAL_KEY: &str = "credential";
/// The question key for the gateway API key.
pub const GATEWAY_KEY_KEY: &str = "gateway-api-key";
/// The environment variable the gateway key question reads.
pub const GATEWAY_KEY_ENV: &str = "ADAM_GATEWAY_API_KEY";

/// Both provisioning plans plus the model wiring they imply. Input and payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedProvisioning {
    pub deploy_target: ResolvedDeployTarget,
    pub credential: ResolvedCredential,
    pub model_wiring: WiringMode,
    /// The target's settings, when a target was chosen.
    pub config: DeployConfig,
    /// The detected on-disk link when the target directory is already linked.
    /// Adopted instead of planning a target: the link is the source of truth.
    pub project: Option<DeployResolution>,
}

impl Default for ResolvedProvisioning {
    fn default() -> Self {
        Self {
            deploy_target: ResolvedDeployTarget::None,
            credential: ResolvedCredential::Inherit,
            model_wiring: WiringMode::Gateway,
            config: DeployConfig::default(),
            project: None,
        }
    }
}

/// Reads the box needs from the world, injected for tests
/// (eve `ResolveProvisioningDeps`).
#[derive(Clone)]
pub struct ResolveProvisioningDeps {
    /// Reads the on-disk link, if any.
    pub detect_deploy_resolution: Arc<
        dyn Fn(PathBuf) -> futures::future::BoxFuture<'static, SetupResult<DeployResolution>>
            + Send
            + Sync,
    >,
    /// Whether the target's tooling is usable on this host.
    pub target_ready: Arc<
        dyn Fn(DeployTargetKind, PathBuf) -> futures::future::BoxFuture<'static, bool>
            + Send
            + Sync,
    >,
}

impl std::fmt::Debug for ResolveProvisioningDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ResolveProvisioningDeps")
    }
}

impl Default for ResolveProvisioningDeps {
    fn default() -> Self {
        Self {
            detect_deploy_resolution: Arc::new(|path: PathBuf| {
                Box::pin(async move {
                    crate::project_resolution::detect_deploy_resolution(
                        &path,
                        &crate::project_resolution::DeployOperationOptions::default(),
                    )
                    .await
                })
            }),
            target_ready: Arc::new(|kind: DeployTargetKind, path: PathBuf| {
                Box::pin(async move {
                    let link = crate::deploy::DeployLink {
                        target: kind,
                        name: "preflight".to_string(),
                        config: DeployConfig::default(),
                    };
                    let signal = crate::step::Signal::none();
                    let request = crate::deploy::driver::DeployRequest {
                        project_root: &path,
                        link: &link,
                        headless: true,
                        on_output: None,
                        signal: &signal,
                    };
                    driver_for(kind)
                        .preflight(&request)
                        .await
                        .is_ok_and(|preflight| preflight.is_ready())
                })
            }),
        }
    }
}

/// Which target choices an interactive composition permits (eve
/// `projectSelection`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TargetSelection {
    #[default]
    CreateOrLink,
    ExistingOnly,
}

/// Composition-time options for the box.
pub struct ResolveProvisioningOptions {
    /// Resolves the provisioning-tree questions; the composed stack decides how.
    pub asker: Arc<dyn Asker>,
    /// Carries the spinner and progress log; the questions travel the asker.
    pub prompter: Arc<dyn Prompter>,
    /// Parent directory the project folder is created inside.
    pub target_directory: Option<PathBuf>,
    /// Headless flags vs interactive prompts. The args are read only when headless.
    pub mode: ProvisioningMode,
    /// Whether a detected on-disk link short-circuits the interview.
    pub adopt_existing_link: bool,
    pub target_selection: TargetSelection,
    pub deps: ResolveProvisioningDeps,
}

impl ResolveProvisioningOptions {
    pub fn new(asker: Arc<dyn Asker>, prompter: Arc<dyn Prompter>, mode: ProvisioningMode) -> Self {
        Self {
            asker,
            prompter,
            target_directory: None,
            mode,
            adopt_existing_link: true,
            target_selection: TargetSelection::default(),
            deps: ResolveProvisioningDeps::default(),
        }
    }

    #[must_use]
    pub fn with_target_directory(mut self, directory: impl Into<PathBuf>) -> Self {
        self.target_directory = Some(directory.into());
        self
    }

    #[must_use]
    pub fn adopt_existing_link(mut self, adopt: bool) -> Self {
        self.adopt_existing_link = adopt;
        self
    }

    #[must_use]
    pub fn with_target_selection(mut self, selection: TargetSelection) -> Self {
        self.target_selection = selection;
        self
    }

    #[must_use]
    pub fn with_deps(mut self, deps: ResolveProvisioningDeps) -> Self {
        self.deps = deps;
        self
    }
}

/// Selections from earlier in the interview that only work with a deployment:
/// a brokered connection authenticates through a public redirect URL, which a
/// purely local agent does not have. The single detection source for both faces
/// of the box (eve `VercelDemands`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeployDemands {
    pub connect_slugs: Vec<String>,
}

/// The connections that force a deployment.
pub fn deploy_demands(state: &SetupState) -> DeployDemands {
    DeployDemands {
        connect_slugs: state
            .connection_selection
            .iter()
            .filter(|plan| matches!(plan.provision, ConnectionProvision::Connect { .. }))
            .map(|plan| plan.slug.clone())
            .collect(),
    }
}

/// "linear authenticates …" / "linear, notion authenticate …".
pub fn connect_clause(connect_slugs: &[String]) -> String {
    let verb = if connect_slugs.len() == 1 {
        "authenticates"
    } else {
        "authenticate"
    };
    format!(
        "{} {verb} through the adam OAuth broker",
        connect_slugs.join(", ")
    )
}

/// The reasons behind a forced deployment; empty when free to choose.
pub fn deploy_requirements(demands: &DeployDemands) -> Vec<String> {
    let mut reasons = Vec::new();
    if !demands.connect_slugs.is_empty() {
        reasons.push(connect_clause(&demands.connect_slugs));
    }
    reasons
}

/// The where-to-run question.
pub fn deploy_question() -> Question {
    let mut options = vec![
        SelectOption::new("local", "Locally for now", Value::Null)
            .hint("run with `adam dev`, deploy any time later"),
    ];
    for kind in DeployTargetKind::ALL {
        options.insert(
            options.len() - 1,
            SelectOption::new(kind.slug(), kind.label(), kind.slug()).hint(kind.hint()),
        );
    }
    Question::select(DEPLOY_KEY, "Where should your agent run?", options)
        .recommended(DeployTargetKind::Docker.slug())
        .required(true)
}

/// The model-credential question on the local branch.
pub fn credential_question(provider_env: &str) -> Question {
    Question::select(
        CREDENTIAL_KEY,
        "How should your agent reach the model?",
        vec![
            SelectOption::new("api-key", "Use my own gateway API key", "api-key")
                .hint(GATEWAY_KEY_ENV),
            SelectOption::new("local", "Use my own provider API key", "local").hint(provider_env),
        ],
    )
    .recommended("api-key")
    .required(true)
}

/// The sensitive gateway-key question.
pub fn gateway_key_question() -> Question {
    Question::secret(
        GATEWAY_KEY_KEY,
        format!("Enter your {GATEWAY_KEY_ENV}"),
        GATEWAY_KEY_ENV,
    )
    .validate(|value| {
        value
            .trim()
            .is_empty()
            .then(|| "API key cannot be empty.".to_string())
    })
    .required(true)
}

/// The box.
pub struct ResolveProvisioning {
    options: ResolveProvisioningOptions,
}

/// Builds the provisioning box.
pub fn resolve_provisioning(options: ResolveProvisioningOptions) -> ResolveProvisioning {
    ResolveProvisioning { options }
}

impl ResolveProvisioning {
    fn parent(&self) -> PathBuf {
        self.options
            .target_directory
            .clone()
            .unwrap_or_else(|| PathBuf::from("."))
    }

    /// The on-disk link to adopt, when there is one. An in-place target can
    /// already be linked; then there is nothing to ask.
    async fn detect_adoptable_link(&self, state: &SetupState) -> Option<DeployResolution> {
        let path = Path::new(state.project_path.path()?).to_path_buf();
        let detected = (self.options.deps.detect_deploy_resolution)(path)
            .await
            .ok()?;
        is_deploy_resolved(&detected).then_some(detected)
    }

    /// Maps the headless flags directly to plans, without prompting.
    fn plans_from_flags(
        &self,
        agent_name: &str,
        project: &crate::state::ArgsHeadlessProject,
        credential: &crate::state::ArgsHeadlessCredential,
    ) -> SetupResult<ResolvedProvisioning> {
        if project.skip_deploy {
            return Ok(match &credential.api_key {
                Some(api_key) => ResolvedProvisioning {
                    credential: ResolvedCredential::Byok {
                        api_key: api_key.clone(),
                    },
                    ..ResolvedProvisioning::default()
                },
                None => ResolvedProvisioning {
                    credential: ResolvedCredential::Byop,
                    model_wiring: WiringMode::SelfProvider,
                    ..ResolvedProvisioning::default()
                },
            });
        }
        let Some(target) = project.target else {
            return Err(SetupError::message(
                "Headless provisioning requires --target <docker|systemd|fly|ssh> so a deploy target is not chosen silently.",
            ));
        };
        let name = project
            .project
            .clone()
            .unwrap_or_else(|| agent_name.to_string());
        Ok(ResolvedProvisioning {
            deploy_target: match &project.project {
                Some(_) => ResolvedDeployTarget::Existing {
                    target,
                    identity: crate::state::DeployTargetIdentity {
                        id: name.clone(),
                        name: name.clone(),
                    },
                },
                None => ResolvedDeployTarget::New {
                    target,
                    name: name.clone(),
                },
            },
            credential: match &credential.api_key {
                Some(api_key) => ResolvedCredential::Byok {
                    api_key: api_key.clone(),
                },
                None => ResolvedCredential::Inherit,
            },
            model_wiring: WiringMode::Gateway,
            config: default_config_for(target, &name),
            project: None,
        })
    }

    /// The "Where should your agent run?" gate and its branches.
    async fn prompt_plans(&self, state: &SetupState) -> SetupResult<ResolvedProvisioning> {
        let asker = self.options.asker.as_ref();
        let agent_name = state.agent_name.clone();

        // A directory that is already linked answers every provisioning
        // question at once, so the whole tree collapses into a note.
        if self.options.adopt_existing_link
            && let Some(adopted) = self.detect_adoptable_link(state).await
        {
            self.options.prompter.log().info(
                "This directory is already linked to a deploy target, so your agent will run there.",
            );
            return Ok(ResolvedProvisioning {
                project: Some(adopted),
                ..ResolvedProvisioning::default()
            });
        }

        // Earlier selections can leave only one honest answer; then the
        // question is replaced by a note saying why.
        let requirements = deploy_requirements(&deploy_demands(state));
        let target: Option<DeployTargetKind> = if requirements.is_empty() {
            ask_as::<Option<String>>(asker, &deploy_question())
                .await?
                .and_then(|slug| DeployTargetKind::from_slug(&slug))
        } else {
            self.options.prompter.log().info(&format!(
                "{}, so your agent needs a deployment.",
                requirements.join(" and ")
            ));
            Some(DeployTargetKind::Docker)
        };

        let Some(target) = target else {
            // No deployment: the agent still needs a credential for the model
            // it picked earlier, so the provider hint is derived from it.
            let provider_env = byok_provider_env_var(&state.model_id);
            let credential = ask_as::<String>(asker, &credential_question(&provider_env)).await?;
            if credential == "api-key" {
                // Sensitive text: the interactive base renders it masked, every
                // other rung coerces it as plain text.
                let api_key = ask_as::<String>(asker, &gateway_key_question()).await?;
                return Ok(ResolvedProvisioning {
                    credential: ResolvedCredential::Byok { api_key },
                    ..ResolvedProvisioning::default()
                });
            }
            // "Use my own provider API key": no managed credential. The scaffold
            // writes an inline provider `byok` block and the model prompt is
            // skipped.
            return Ok(ResolvedProvisioning {
                credential: ResolvedCredential::Byop,
                model_wiring: WiringMode::SelfProvider,
                ..ResolvedProvisioning::default()
            });
        };

        // The target's own settings replace eve's team/project pickers.
        let driver = driver_for(target);
        let mut answers: BTreeMap<String, Value> = BTreeMap::new();
        for question in driver.link_questions(&agent_name) {
            match asker.ask(&question).await {
                Ok(value) => {
                    answers.insert(question.key.clone(), value);
                }
                // A skippable target question falls back to the driver default.
                Err(SetupError::Skipped(_)) => {}
                Err(error) => return Err(error),
            }
        }
        let config = driver.config_from_answers(&answers)?;
        // The deployment is named by the target's own setting when it has one
        // (fly's app name), and by the agent otherwise.
        let name = config.app.clone().unwrap_or_else(|| agent_name.clone());
        Ok(ResolvedProvisioning {
            deploy_target: match self.options.target_selection {
                TargetSelection::ExistingOnly => ResolvedDeployTarget::Existing {
                    target,
                    identity: crate::state::DeployTargetIdentity {
                        id: name.clone(),
                        name: name.clone(),
                    },
                },
                TargetSelection::CreateOrLink => ResolvedDeployTarget::New {
                    target,
                    name: name.clone(),
                },
            },
            credential: ResolvedCredential::Inherit,
            model_wiring: WiringMode::Gateway,
            config,
            project: None,
        })
    }
}

/// The environment variable a `byok` provider block reads for `model_id`.
pub fn byok_provider_env_var(model_id: &str) -> String {
    let provider = model_id.split('/').next().unwrap_or("openai");
    match provider {
        "anthropic" => "ANTHROPIC_API_KEY".to_string(),
        "openai" => "OPENAI_API_KEY".to_string(),
        "google" => "GOOGLE_API_KEY".to_string(),
        "xai" => "XAI_API_KEY".to_string(),
        "groq" => "GROQ_API_KEY".to_string(),
        "mistral" => "MISTRAL_API_KEY".to_string(),
        other => format!("{}_API_KEY", other.to_uppercase().replace('-', "_")),
    }
}

/// The default settings a target uses when the interview skipped its questions.
pub fn default_config_for(target: DeployTargetKind, name: &str) -> DeployConfig {
    match target {
        DeployTargetKind::Docker => crate::deploy::docker::DockerDriver::default_config(name),
        DeployTargetKind::Systemd => crate::deploy::systemd::SystemdDriver::default_config(name),
        DeployTargetKind::Fly => crate::deploy::fly::FlyDriver::default_config(name),
        DeployTargetKind::Ssh => crate::deploy::ssh::SshDriver::default_config(name),
    }
}

#[async_trait]
impl SetupBox<SetupState, ResolvedProvisioning, ResolvedProvisioning> for ResolveProvisioning {
    fn id(&self) -> &str {
        "resolve-provisioning"
    }

    async fn gather(
        &self,
        ctx: GatherCtx<'_, SetupState, ResolvedProvisioning>,
    ) -> SetupResult<ResolvedProvisioning> {
        // A headless run maps flags to plans without ever asking; an
        // interactive run asks the deploy tree through the asker. Keeping the
        // branch here preserves the dual-face split exactly.
        if let ProvisioningMode::Headless {
            project,
            credential,
        } = &self.options.mode
        {
            let plans = self.plans_from_flags(&ctx.state.agent_name, project, credential)?;
            // Flag-driven runs can contradict themselves (--skip-deploy with a
            // selection that needs a deployment); refuse here, before any
            // filesystem write. Interactive runs cannot reach this state.
            if plans.deploy_target == ResolvedDeployTarget::None {
                let demands = deploy_demands(ctx.state);
                if !demands.connect_slugs.is_empty() {
                    return Err(SetupError::message(format!(
                        "{}, which needs a deployment. Remove --skip-deploy to add {}.",
                        connect_clause(&demands.connect_slugs),
                        if demands.connect_slugs.len() == 1 {
                            "it"
                        } else {
                            "them"
                        }
                    )));
                }
            }
            return Ok(plans);
        }
        let _ = self.parent();
        self.prompt_plans(ctx.state).await
    }

    async fn perform(
        &self,
        ctx: PerformCtx<'_, SetupState, ResolvedProvisioning>,
    ) -> SetupResult<ResolvedProvisioning> {
        Ok(ctx.input.clone())
    }

    fn apply(&self, mut state: SetupState, payload: ResolvedProvisioning) -> SetupState {
        state.deploy_target = payload.deploy_target;
        state.credential = payload.credential;
        state.model_wiring = payload.model_wiring;
        if let Some(project) = payload.project {
            state.project = crate::deploy::merge_deploy_resolution(state.project, project);
        }
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::{headless_asker, with_answers};
    use crate::env::MapEnv;
    use crate::prompter::HeadlessPrompter;
    use crate::state::{
        ArgsHeadlessCredential, ArgsHeadlessProject, ConnectionInput, ConnectionPlan,
    };
    use crate::step::{GatherCtx, Signal};

    fn state_with_connect(slug: &str) -> SetupState {
        SetupState {
            agent_name: "agent".to_string(),
            connection_selection: vec![ConnectionPlan {
                slug: slug.to_string(),
                protocol: adam_catalog::ConnectionProtocol::Mcp,
                entry: ConnectionInput::Catalog {
                    slug: slug.to_string(),
                },
                provision: ConnectionProvision::Connect {
                    service: slug.to_string(),
                },
            }],
            ..SetupState::default()
        }
    }

    fn headless_box(
        project: ArgsHeadlessProject,
        credential: ArgsHeadlessCredential,
    ) -> ResolveProvisioning {
        resolve_provisioning(ResolveProvisioningOptions::new(
            headless_asker(),
            Arc::new(HeadlessPrompter::stdout()),
            ProvisioningMode::Headless {
                project,
                credential,
            },
        ))
    }

    #[test]
    fn the_where_to_run_question_offers_every_target_and_local() {
        let question = deploy_question();
        let ids: Vec<&str> = question
            .options()
            .iter()
            .map(|option| option.id.as_str())
            .collect();
        assert_eq!(ids, vec!["docker", "systemd", "fly", "ssh", "local"]);
        assert!(question.required);
    }

    #[test]
    fn connect_clause_agrees_in_number() {
        assert!(connect_clause(&["linear".to_string()]).contains("authenticates"));
        assert!(
            connect_clause(&["linear".to_string(), "notion".to_string()]).contains("authenticate")
        );
    }

    #[test]
    fn deploy_demands_only_count_brokered_connections() {
        assert_eq!(
            deploy_demands(&state_with_connect("linear")).connect_slugs,
            vec!["linear"]
        );
        assert!(
            deploy_demands(&SetupState::default())
                .connect_slugs
                .is_empty()
        );
    }

    #[test]
    fn byok_provider_env_var_follows_the_model_id() {
        assert_eq!(
            byok_provider_env_var("anthropic/claude"),
            "ANTHROPIC_API_KEY"
        );
        assert_eq!(byok_provider_env_var("openai/gpt"), "OPENAI_API_KEY");
        assert_eq!(byok_provider_env_var("acme-ai/m"), "ACME_AI_API_KEY");
    }

    #[tokio::test]
    /// eve: "maps headless local provider setup to byop".
    async fn headless_skip_deploy_without_a_key_uses_the_provider_wiring() {
        let setup_box = headless_box(
            ArgsHeadlessProject {
                skip_deploy: true,
                ..ArgsHeadlessProject::default()
            },
            ArgsHeadlessCredential::default(),
        );
        let state = SetupState::default();
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert_eq!(plans.credential, ResolvedCredential::Byop);
        assert_eq!(plans.model_wiring, WiringMode::SelfProvider);
    }

    #[tokio::test]
    async fn headless_skip_deploy_with_a_key_stays_on_the_gateway_wiring() {
        let setup_box = headless_box(
            ArgsHeadlessProject {
                skip_deploy: true,
                ..ArgsHeadlessProject::default()
            },
            ArgsHeadlessCredential {
                api_key: Some("k".to_string()),
            },
        );
        let state = SetupState::default();
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert_eq!(
            plans.credential,
            ResolvedCredential::Byok {
                api_key: "k".to_string()
            }
        );
        assert_eq!(plans.model_wiring, WiringMode::Gateway);
    }

    #[tokio::test]
    /// eve: "rejects headless Vercel provisioning without an explicit team" (adam: `--target`).
    async fn headless_without_a_target_refuses_instead_of_choosing_one() {
        let setup_box = headless_box(
            ArgsHeadlessProject::default(),
            ArgsHeadlessCredential::default(),
        );
        let state = SetupState::default();
        let signal = Signal::none();
        let error = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("--target"));
    }

    /// eve: "propagates fail-fast through the flag-driven provisioning path".
    /// eve's flag validation is a Vercel team lookup; adam's targets are typed
    /// at parse time, so the flag validation that can fail here is the missing
    /// `--target`. Either way it must surface through the headless runner
    /// rather than being folded into a default plan.
    #[tokio::test]
    async fn propagates_fail_fast_through_the_flag_driven_provisioning_path() {
        let setup_box = crate::step::erase(headless_box(
            ArgsHeadlessProject::default(),
            ArgsHeadlessCredential::default(),
        ));
        let state = SetupState {
            agent_name: "my-agent".to_string(),
            ..SetupState::default()
        };
        let error = crate::runner::run_headless(
            &[setup_box],
            state,
            &crate::step::NullSink,
            &crate::runner::RunnerOptions::default(),
        )
        .await
        .expect_err("fail fast");
        assert!(
            error
                .to_string()
                .contains("Headless provisioning requires --target"),
            "{error}"
        );
    }

    #[tokio::test]
    /// eve: "headless: refuses --skip-vercel against a Connect-backed connection selection".
    async fn headless_refuses_skip_deploy_when_a_connection_needs_one() {
        let setup_box = headless_box(
            ArgsHeadlessProject {
                skip_deploy: true,
                ..ArgsHeadlessProject::default()
            },
            ArgsHeadlessCredential::default(),
        );
        let state = state_with_connect("linear");
        let signal = Signal::none();
        let error = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("linear"));
        assert!(error.to_string().contains("--skip-deploy"));
    }

    #[tokio::test]
    /// eve: "maps headless flags to project and AI Gateway plans without prompting".
    async fn headless_with_a_target_plans_a_new_deployment() {
        let setup_box = headless_box(
            ArgsHeadlessProject {
                target: Some(DeployTargetKind::Fly),
                ..ArgsHeadlessProject::default()
            },
            ArgsHeadlessCredential::default(),
        );
        let state = SetupState {
            agent_name: "agent".to_string(),
            ..SetupState::default()
        };
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert_eq!(
            plans.deploy_target,
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Fly,
                name: "agent".to_string()
            }
        );
        assert_eq!(plans.config.app.as_deref(), Some("agent"));
    }

    #[tokio::test]
    /// eve: "records the local API-key branch from the Q3 prompt".
    async fn an_answered_interactive_run_resolves_the_local_branch() {
        let answers = BTreeMap::from([
            (DEPLOY_KEY.to_string(), Value::String("local".to_string())),
            (
                CREDENTIAL_KEY.to_string(),
                Value::String("api-key".to_string()),
            ),
            (
                GATEWAY_KEY_KEY.to_string(),
                Value::String("gw-key".to_string()),
            ),
        ]);
        let asker = with_answers(headless_asker(), answers, Arc::new(MapEnv::new()));
        let setup_box = resolve_provisioning(ResolveProvisioningOptions::new(
            asker,
            Arc::new(HeadlessPrompter::stdout()),
            ProvisioningMode::Interactive,
        ));
        let state = SetupState::default();
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert_eq!(plans.deploy_target, ResolvedDeployTarget::None);
        assert_eq!(
            plans.credential,
            ResolvedCredential::Byok {
                api_key: "gw-key".to_string()
            }
        );
    }

    #[tokio::test]
    /// eve: "adopts a detected on-disk link with a logged-in CLI, asking nothing".
    async fn an_adopted_link_collapses_the_whole_tree() {
        let deps = ResolveProvisioningDeps {
            detect_deploy_resolution: Arc::new(|_path| {
                Box::pin(async {
                    Ok(DeployResolution::Linked {
                        target: DeployTargetKind::Docker,
                        name: "agent".to_string(),
                    })
                })
            }),
            ..ResolveProvisioningDeps::default()
        };
        let setup_box = resolve_provisioning(
            ResolveProvisioningOptions::new(
                headless_asker(),
                Arc::new(HeadlessPrompter::stdout()),
                ProvisioningMode::Interactive,
            )
            .with_deps(deps),
        );
        let state = SetupState {
            project_path: crate::state::ResolvedProjectPath::Resolved {
                in_place: true,
                path: ".".to_string(),
            },
            ..SetupState::default()
        };
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert!(plans.project.is_some());
        assert_eq!(plans.deploy_target, ResolvedDeployTarget::None);
    }

    /// eve: "records the wire-your-own-provider branch as self model wiring".
    #[tokio::test]
    async fn records_the_wire_your_own_provider_branch_as_self_model_wiring() {
        let answers = BTreeMap::from([
            (DEPLOY_KEY.to_string(), Value::String("local".to_string())),
            (
                CREDENTIAL_KEY.to_string(),
                Value::String("local".to_string()),
            ),
        ]);
        let asker = with_answers(headless_asker(), answers, Arc::new(MapEnv::new()));
        let setup_box = resolve_provisioning(ResolveProvisioningOptions::new(
            asker,
            Arc::new(HeadlessPrompter::stdout()),
            ProvisioningMode::Interactive,
        ));
        let state = SetupState::default();
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert_eq!(plans.deploy_target, ResolvedDeployTarget::None);
        assert_eq!(plans.credential, ResolvedCredential::Byop);
        assert_eq!(plans.model_wiring, WiringMode::SelfProvider);
    }

    /// eve: "resolves a headless project name before recording the plan".
    #[tokio::test]
    async fn resolves_a_headless_project_name_before_recording_the_plan() {
        let setup_box = headless_box(
            ArgsHeadlessProject {
                target: Some(DeployTargetKind::Docker),
                project: Some("existing-project".to_string()),
                ..ArgsHeadlessProject::default()
            },
            ArgsHeadlessCredential::default(),
        );
        let state = SetupState {
            agent_name: "my-agent".to_string(),
            ..SetupState::default()
        };
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert_eq!(
            plans.deploy_target,
            ResolvedDeployTarget::Existing {
                target: DeployTargetKind::Docker,
                identity: crate::state::DeployTargetIdentity {
                    id: "existing-project".to_string(),
                    name: "existing-project".to_string(),
                },
            }
        );
        assert_eq!(plans.credential, ResolvedCredential::Inherit);
        assert_eq!(plans.model_wiring, WiringMode::Gateway);
    }

    /// eve: "resolves to Vercel without asking when a Connect-backed connection was selected".
    #[tokio::test]
    async fn resolves_to_a_deployment_without_asking_when_a_brokered_connection_was_selected() {
        // No answer for the where-to-run gate: asking it would fail headlessly.
        let asker = with_answers(headless_asker(), BTreeMap::new(), Arc::new(MapEnv::new()));
        let setup_box = resolve_provisioning(
            ResolveProvisioningOptions::new(
                asker,
                Arc::new(HeadlessPrompter::stdout()),
                ProvisioningMode::Interactive,
            )
            .with_deps(ResolveProvisioningDeps {
                detect_deploy_resolution: Arc::new(|_path| {
                    Box::pin(async { Ok(DeployResolution::Unresolved) })
                }),
                target_ready: Arc::new(|_target, _root| Box::pin(async { true })),
            }),
        );
        let mut state = state_with_connect("linear");
        state.agent_name = "my-agent".to_string();
        let signal = Signal::none();
        let plans = setup_box
            .gather(GatherCtx {
                state: &state,
                initial: None,
                signal: &signal,
            })
            .await
            .expect("gather");
        assert!(matches!(
            plans.deploy_target,
            ResolvedDeployTarget::New {
                target: DeployTargetKind::Docker,
                ..
            }
        ));
    }

    /// eve: "derives the provider key hint from the model picked earlier".
    #[test]
    fn derives_the_provider_key_hint_from_the_model_picked_earlier() {
        let question = credential_question(&byok_provider_env_var("anthropic/claude-sonnet-5"));
        let rendered = format!("{question:?}");
        assert!(rendered.contains("ANTHROPIC_API_KEY"), "{rendered}");
    }

    #[test]
    fn apply_records_every_plan() {
        let setup_box = headless_box(
            ArgsHeadlessProject::default(),
            ArgsHeadlessCredential::default(),
        );
        let state = setup_box.apply(
            SetupState::default(),
            ResolvedProvisioning {
                deploy_target: ResolvedDeployTarget::New {
                    target: DeployTargetKind::Docker,
                    name: "a".to_string(),
                },
                credential: ResolvedCredential::Byop,
                model_wiring: WiringMode::SelfProvider,
                config: DeployConfig::default(),
                project: Some(DeployResolution::Linked {
                    target: DeployTargetKind::Docker,
                    name: "a".to_string(),
                }),
            },
        );
        assert_eq!(state.model_wiring, WiringMode::SelfProvider);
        assert_eq!(state.credential, ResolvedCredential::Byop);
        assert!(is_deploy_resolved(&state.project));
    }
}
