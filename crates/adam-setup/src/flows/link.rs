//! THE LINK FLOW (eve `setup/flows/link.ts`), shared by `adam link` and the
//! dev TUI `/model` menu's deploy row.
//!
//! The same target pickers onboarding uses, then the actual link write into
//! `adam.toml [deploy]`.
//!
//! Re-link semantics: an already-linked directory shows its current link as a
//! gate — one "Link to another target" option; cancelling keeps the link and
//! folds to cancelled — and only then runs the pickers. The new choice is
//! authoritative (the state seeds an unresolved link so no stale link leaks
//! into the boxes).
//!
//! Ends by verifying that a model credential actually resolved. eve checks for
//! `VERCEL_OIDC_TOKEN` / `AI_GATEWAY_API_KEY` in an env file; adam checks the
//! same precedence its runtime uses — a shell key outranks an env-file key,
//! which outranks a brokered token — so the outcome message, the status bar and
//! the real authentication can never disagree.
//!
//! `setup/flows/link.test.ts`'s two Vercel-team/project-picker cases have no
//! port here: adam replaces eve's separate team and project pickers with one
//! generic Q&A against the chosen target's own [driver
//! questions][crate::deploy::driver::DeployDriver::link_questions], so there
//! is nothing to assert a `pickTeam`/`pickProject` call sequence against. Both
//! are adapted: "shows the current link, then goes directly from team to the
//! existing-project picker" (its `selectMessages`/`pickTeam`/`pickProject`
//! assertions are all Vercel team/project plumbing); "offers create when the
//! caller passes create-or-link (the /model branch)" (adam's
//! [`crate::boxes::resolve_provisioning::TargetSelection::CreateOrLink`] vs
//! `ExistingOnly` only changes which [`crate::state::ResolvedDeployTarget`]
//! variant `link_project` writes, not any prompt asked or observable in
//! [`LinkFlowResult`] — unlike eve, where create and link are visibly
//! different picker screens).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;

use crate::ask::{AnswerPolicy, Asker, interactive_asker, with_answers, with_policy};
use crate::boxes::link_project::{LinkProjectDeps, LinkProjectOptions, link_project};
use crate::boxes::resolve_provisioning::{
    DEPLOY_KEY, ResolveProvisioningDeps, ResolveProvisioningOptions, TargetSelection,
    resolve_provisioning,
};
use crate::deploy::{DeployResolution, DeployTargetKind};
use crate::env::SharedEnv;
use crate::project_resolution::{DeployOperationOptions, ProjectIdentity, detect_project_identity};
use crate::prompter::{PromptOption, Prompter, SelectCommon, SingleSelectOptions};
use crate::runner::{RunResult, RunnerOptions, run_interactive};
use crate::state::{ProvisioningMode, SetupState};
use crate::step::{AnySetupBox, Signal, erase};
use crate::{SetupError, SetupResult};

use super::in_project::{in_project_setup_state, prompter_sink};

/// Where the model credential the runtime will actually resolve came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialResolution {
    /// A key in the process environment, which outranks everything else.
    ShellKey { variable: String },
    /// A key in a dotenv file in the project.
    EnvFile { file: String },
    /// A token held by the OAuth broker.
    Broker { provider: String },
}

/// How the flow ended (eve `LinkFlowResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkFlowResult {
    Done {
        resolution: Option<CredentialResolution>,
    },
    Cancelled,
}

/// Reads the flow needs, injected for tests (eve `LinkFlowDeps`).
#[derive(Clone)]
pub struct LinkFlowDeps {
    pub detect_project_identity: Arc<
        dyn Fn(PathBuf) -> futures::future::BoxFuture<'static, SetupResult<Option<ProjectIdentity>>>
            + Send
            + Sync,
    >,
    /// The dotenv file carrying `variable`, if any.
    pub find_env_file_with_key: Arc<
        dyn Fn(PathBuf, String) -> futures::future::BoxFuture<'static, Option<String>>
            + Send
            + Sync,
    >,
    /// The shell environment probed for a key that would shadow the rest.
    pub env: SharedEnv,
    pub resolve_provisioning: ResolveProvisioningDeps,
    pub link_project: LinkProjectDeps,
}

impl std::fmt::Debug for LinkFlowDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LinkFlowDeps")
    }
}

impl Default for LinkFlowDeps {
    fn default() -> Self {
        Self {
            detect_project_identity: Arc::new(|root: PathBuf| {
                Box::pin(async move {
                    detect_project_identity(&root, &DeployOperationOptions::default()).await
                })
            }),
            find_env_file_with_key: Arc::new(|root: PathBuf, variable: String| {
                Box::pin(async move { find_env_file_with_key(&root, &variable).await })
            }),
            env: crate::env::system_env(),
            resolve_provisioning: ResolveProvisioningDeps::default(),
            link_project: LinkProjectDeps::default(),
        }
    }
}

/// The dotenv files a project may carry, in precedence order.
pub const ENV_FILES: &[&str] = &[".env.local", ".env"];

/// The dotenv file carrying `variable`, if any.
pub async fn find_env_file_with_key(project_root: &Path, variable: &str) -> Option<String> {
    for file in ENV_FILES {
        if crate::env_file::has_env_value(&project_root.join(file), variable).await {
            return Some((*file).to_string());
        }
    }
    None
}

/// The gateway key variable the runtime resolves.
pub const GATEWAY_KEY_ENV: &str = "ADAM_GATEWAY_API_KEY";

/// The one precedence authority: a shell key outranks an env-file key, which
/// outranks a brokered token.
pub fn resolve_credential(
    shell_key: Option<&str>,
    env_file: Option<&str>,
    broker_provider: Option<&str>,
) -> Option<CredentialResolution> {
    if shell_key.is_some_and(|value| !value.is_empty()) {
        return Some(CredentialResolution::ShellKey {
            variable: GATEWAY_KEY_ENV.to_string(),
        });
    }
    if let Some(file) = env_file {
        return Some(CredentialResolution::EnvFile {
            file: file.to_string(),
        });
    }
    broker_provider.map(|provider| CredentialResolution::Broker {
        provider: provider.to_string(),
    })
}

/// Options for one run of the flow.
pub struct LinkFlowOptions {
    pub app_root: PathBuf,
    pub prompter: Arc<dyn Prompter>,
    pub signal: Signal,
    /// Whether the caller may only bind an existing deployment (`adam link`,
    /// the default) or may also create one (the `/model` branch, where a fresh
    /// agent has no deployment yet).
    pub target_selection: TargetSelection,
    /// Pre-answers the where-to-run gate, which reaching this flow already
    /// decided. `None` asks it.
    pub target: Option<DeployTargetKind>,
    pub deps: LinkFlowDeps,
}

impl LinkFlowOptions {
    pub fn new(app_root: impl Into<PathBuf>, prompter: Arc<dyn Prompter>) -> Self {
        Self {
            app_root: app_root.into(),
            prompter,
            signal: Signal::none(),
            target_selection: TargetSelection::ExistingOnly,
            target: None,
            deps: LinkFlowDeps::default(),
        }
    }

    #[must_use]
    pub fn with_target(mut self, target: DeployTargetKind) -> Self {
        self.target = Some(target);
        self
    }

    #[must_use]
    pub fn with_target_selection(mut self, selection: TargetSelection) -> Self {
        self.target_selection = selection;
        self
    }

    #[must_use]
    pub fn with_deps(mut self, deps: LinkFlowDeps) -> Self {
        self.deps = deps;
        self
    }
}

/// Runs the link flow.
pub async fn run_link_flow(options: LinkFlowOptions) -> SetupResult<LinkFlowResult> {
    let LinkFlowOptions {
        app_root,
        prompter,
        signal,
        target_selection,
        target,
        deps,
    } = options;

    prompter.log().message("Checking the current link...");
    let identity = (deps.detect_project_identity)(app_root.clone()).await?;
    signal.throw_if_aborted()?;

    match &identity {
        None => {
            // A working model is NOT evidence of a link — credentials can come
            // from an env file or the shell. Naming the source heads off "but
            // it clearly works" confusion when the detection correctly says
            // unlinked.
            if let Some(file) =
                (deps.find_env_file_with_key)(app_root.clone(), GATEWAY_KEY_ENV.to_string()).await
            {
                prompter.log().message(&format!(
                    "This directory is not linked to a deploy target yet — the model currently runs on credentials from {file}."
                ));
            }
        }
        Some(identity) => {
            let where_it_runs = match &identity.location {
                Some(location) => format!(
                    "{} on {} ({location})",
                    identity.project_name, identity.target_name
                ),
                None => format!("{} on {}", identity.project_name, identity.target_name),
            };
            let choice = prompter
                .select(SingleSelectOptions {
                    common: SelectCommon {
                        message: format!("This directory is already linked to\n{where_it_runs}"),
                        options: vec![
                            PromptOption::new("relink", "Link to another target"),
                            PromptOption::new("dismiss", "Dismiss"),
                        ],
                        ..SelectCommon::default()
                    },
                    initial_value: Some("relink".to_string()),
                    search_action: None,
                })
                .await;
            match choice {
                // Keeping the current link is a clean outcome, not a failure.
                Err(SetupError::Cancelled) => return Ok(LinkFlowResult::Cancelled),
                Err(error) => return Err(error),
                Ok(choice) if choice == "dismiss" => return Ok(LinkFlowResult::Cancelled),
                Ok(_) => {}
            }
        }
    }

    // Reaching this flow IS the "deploy somewhere" decision, so the gate is
    // pre-answered when the caller already knows the target.
    let base = interactive_asker(Arc::clone(&prompter));
    let asker: Arc<dyn Asker> = match target {
        Some(target) => with_answers(
            base,
            [(
                DEPLOY_KEY.to_string(),
                Value::String(target.slug().to_string()),
            )]
            .into_iter()
            .collect(),
            Arc::clone(&deps.env),
        ),
        None => with_policy(base, AnswerPolicy::ConfirmDetected),
    };

    let provisioning = resolve_provisioning(
        ResolveProvisioningOptions::new(
            asker,
            Arc::clone(&prompter),
            ProvisioningMode::Interactive,
        )
        .with_target_directory(app_root.clone())
        // The gate above already showed the current link; adopting it here
        // would skip the pickers that "Link to another target" exists to reach.
        .adopt_existing_link(false)
        // `adam link` binds an existing deployment; the `/model` branch passes
        // `CreateOrLink` so a fresh agent can create its first one here instead
        // of dead-ending on an empty list.
        .with_target_selection(target_selection)
        .with_deps(deps.resolve_provisioning.clone()),
    );
    let boxes: Vec<Arc<dyn AnySetupBox<SetupState>>> = vec![
        erase(provisioning),
        erase(link_project(
            LinkProjectOptions::new(Arc::clone(&prompter)).with_deps(deps.link_project.clone()),
        )),
    ];

    let state = in_project_setup_state(&app_root, DeployResolution::Unresolved);
    let sink = prompter_sink(Arc::clone(&prompter));
    let result = run_interactive(
        &boxes,
        state,
        &sink,
        &RunnerOptions::new().with_signal(signal.clone()),
    )
    .await?;
    if matches!(result, RunResult::Cancelled) {
        return Ok(LinkFlowResult::Cancelled);
    }

    let env_file =
        (deps.find_env_file_with_key)(app_root.clone(), GATEWAY_KEY_ENV.to_string()).await;
    signal.throw_if_aborted()?;
    let shell_key = deps.env.var(GATEWAY_KEY_ENV);
    // Success stays silent here: the caller owns the closing line, so only the
    // actionable failure earns output.
    if env_file.is_none() && shell_key.is_none() {
        prompter.log().warning(&format!(
            "Linked, but no model credential resolved ({GATEWAY_KEY_ENV} in the shell or a dotenv file). Run `adam login` to store one."
        ));
    }
    Ok(LinkFlowResult::Done {
        resolution: resolve_credential(shell_key.as_deref(), env_file.as_deref(), None),
    })
}

/// Options for the prompt-free link (eve `VercelProjectCliOptions` +
/// `runNonInteractiveLink`).
#[derive(Clone)]
pub struct NonInteractiveLinkOptions {
    pub app_root: PathBuf,
    /// `--target`; defaults to the target the directory is already linked to.
    pub target: Option<DeployTargetKind>,
    /// `--project <name>`: the deployment name to bind (eve's Vercel project
    /// name or ID). Required, as in eve.
    pub project: Option<String>,
    /// `--answer key=<JSON>` values for the target's link questions.
    pub answers: crate::setup_answers::SetupAnswerMap,
    pub env: SharedEnv,
}

impl NonInteractiveLinkOptions {
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
            target: None,
            project: None,
            answers: crate::setup_answers::SetupAnswerMap::new(),
            env: crate::env::system_env(),
        }
    }
}

/// The deploy target slugs, for the refusal messages.
pub fn deploy_target_slugs() -> String {
    DeployTargetKind::ALL
        .iter()
        .map(|kind| kind.slug())
        .collect::<Vec<_>>()
        .join("|")
}

/// eve `runNonInteractiveLink`: binds a named deployment without a prompt.
///
/// eve runs `vercel link --project <name> --yes` and then `vercel env pull`.
/// adam's link record is `adam.toml [deploy]`, so this resolves the target's
/// link questions from `--answer` values (falling back to each question's
/// recommended value; a required question with neither raises
/// [`SetupError::InteractionRequired`]), writes the record, and reads it back
/// exactly like the link box does. There is no environment to pull: model
/// credentials stay in the shell or a dotenv file (see [`resolve_credential`]).
///
/// # Errors
/// A missing `--project`/`--target`, an unknown or invalid answer, a missing
/// required answer, or a link that does not read back.
pub async fn run_non_interactive_link(
    options: NonInteractiveLinkOptions,
) -> SetupResult<crate::deploy::DeployLink> {
    let NonInteractiveLinkOptions {
        app_root,
        target,
        project,
        answers,
        env,
    } = options;
    let Some(name) = project.filter(|name| !name.trim().is_empty()) else {
        return Err(SetupError::message(
            "`adam link --non-interactive` requires `--project <name>`.",
        ));
    };
    let target = match target {
        Some(target) => target,
        None => match crate::deploy::read_deploy_link(&app_root)? {
            Some(existing) => existing.target,
            None => {
                return Err(SetupError::message(format!(
                    "`adam link --non-interactive` requires `--target <{}>` when the directory is not linked yet.",
                    deploy_target_slugs()
                )));
            }
        },
    };

    let driver = crate::deploy::driver::driver_for(target);
    let questions = driver.link_questions(&name);
    let known: Vec<&str> = questions
        .iter()
        .map(|question| question.key.as_str())
        .collect();
    crate::setup_answers::reject_unknown_answer_keys(
        &answers,
        &known,
        &format!("adam link --target {}", target.slug()),
    )?;

    let asker = with_answers(
        with_policy(crate::ask::headless_asker(), AnswerPolicy::Assume),
        answers,
        env,
    );
    let mut resolved = std::collections::BTreeMap::new();
    for question in &questions {
        match asker.ask(question).await {
            Ok(Value::Null) | Err(SetupError::Skipped(_)) => {}
            Ok(value) => {
                resolved.insert(question.key.clone(), value);
            }
            Err(error) => return Err(error),
        }
    }
    let link = crate::deploy::DeployLink {
        target,
        name: name.clone(),
        config: driver.config_from_answers(&resolved)?,
    };
    crate::deploy::write_deploy_link(&app_root, &link)?;

    let resolution = crate::project_resolution::detect_deploy_resolution(
        &app_root,
        &DeployOperationOptions::default(),
    )
    .await?;
    if resolution.name() != Some(name.as_str()) {
        return Err(SetupError::message(format!(
            "The linked deployment does not match the selected one: expected {name}, found {}.",
            resolution.name().unwrap_or("nothing")
        )));
    }
    Ok(link)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;
    use crate::prompter::{HeadlessPrompter, PlainPrompter};

    fn deps_with(
        identity: Option<ProjectIdentity>,
        env_file: Option<&'static str>,
    ) -> LinkFlowDeps {
        deps_with_env(identity, env_file, None)
    }

    /// [`deps_with`] plus a shell value for [`GATEWAY_KEY_ENV`], for the
    /// credential-precedence cases.
    fn deps_with_env(
        identity: Option<ProjectIdentity>,
        env_file: Option<&'static str>,
        shell_value: Option<&'static str>,
    ) -> LinkFlowDeps {
        LinkFlowDeps {
            detect_project_identity: Arc::new(move |_root| {
                let identity = identity.clone();
                Box::pin(async move { Ok(identity) })
            }),
            find_env_file_with_key: Arc::new(move |_root, _variable| {
                Box::pin(async move { env_file.map(str::to_string) })
            }),
            env: match shell_value {
                Some(value) => Arc::new(MapEnv::new().with(GATEWAY_KEY_ENV, value)),
                None => Arc::new(MapEnv::new()),
            },
            ..LinkFlowDeps::default()
        }
    }

    /// Answers the deploy-target gate and the Docker driver's own link
    /// questions (image tag, port) with their recommended defaults, for tests
    /// that need the pickers to run to completion rather than exercising a
    /// specific answer.
    fn accept_docker_defaults() -> [&'static str; 3] {
        ["", "", ""]
    }

    #[test]
    fn a_shell_key_outranks_everything() {
        assert_eq!(
            resolve_credential(Some("k"), Some(".env.local"), Some("anthropic")),
            Some(CredentialResolution::ShellKey {
                variable: GATEWAY_KEY_ENV.to_string()
            })
        );
    }

    #[test]
    fn an_env_file_outranks_the_broker() {
        assert_eq!(
            resolve_credential(None, Some(".env"), Some("anthropic")),
            Some(CredentialResolution::EnvFile {
                file: ".env".to_string()
            })
        );
    }

    #[test]
    fn the_broker_is_the_last_rung() {
        assert_eq!(
            resolve_credential(None, None, Some("anthropic")),
            Some(CredentialResolution::Broker {
                provider: "anthropic".to_string()
            })
        );
        assert_eq!(resolve_credential(None, None, None), None);
        assert_eq!(resolve_credential(Some(""), None, None), None);
    }

    #[tokio::test]
    async fn finds_the_dotenv_file_carrying_a_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join(".env"), "ADAM_GATEWAY_API_KEY=k\n").expect("write");
        assert_eq!(
            find_env_file_with_key(dir.path(), GATEWAY_KEY_ENV).await,
            Some(".env".to_string())
        );
        assert_eq!(find_env_file_with_key(dir.path(), "MISSING").await, None);
    }

    #[tokio::test]
    async fn prefers_the_local_dotenv_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join(".env"), "ADAM_GATEWAY_API_KEY=k\n").expect("write");
        std::fs::write(dir.path().join(".env.local"), "ADAM_GATEWAY_API_KEY=k\n").expect("write");
        assert_eq!(
            find_env_file_with_key(dir.path(), GATEWAY_KEY_ENV).await,
            Some(".env.local".to_string())
        );
    }

    #[tokio::test]
    async fn dismissing_the_relink_gate_keeps_the_current_link() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = PlainPrompter::scripted(["dismiss"]);
        let result = run_link_flow(
            LinkFlowOptions::new(dir.path(), Arc::new(prompter)).with_deps(deps_with(
                Some(ProjectIdentity {
                    project_name: "agent".to_string(),
                    target_name: "Docker".to_string(),
                    location: None,
                }),
                None,
            )),
        )
        .await
        .expect("flow");
        assert_eq!(result, LinkFlowResult::Cancelled);
        assert!(!dir.path().join("adam.toml").exists());
    }

    #[tokio::test]
    async fn cancelling_the_relink_gate_folds_to_cancelled() {
        let dir = tempfile::tempdir().expect("tempdir");
        // An empty script ends the input, which the plain prompter reports as a
        // cancel.
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
        let result = run_link_flow(
            LinkFlowOptions::new(dir.path(), Arc::new(prompter)).with_deps(deps_with(
                Some(ProjectIdentity {
                    project_name: "agent".to_string(),
                    target_name: "Docker".to_string(),
                    location: Some("iad".to_string()),
                }),
                None,
            )),
        )
        .await
        .expect("flow");
        assert_eq!(result, LinkFlowResult::Cancelled);
    }

    #[tokio::test]
    async fn an_unlinked_directory_names_the_credential_source() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, lines) = HeadlessPrompter::recording();
        // The headless prompter refuses the pickers, which ends the run; the
        // message under test is printed before that.
        let _ = run_link_flow(
            LinkFlowOptions::new(dir.path(), Arc::new(prompter))
                .with_deps(deps_with(None, Some(".env.local"))),
        )
        .await;
        let printed = lines.lock().expect("lock").join("\n");
        assert!(printed.contains("not linked"));
        assert!(printed.contains(".env.local"));
    }

    /// eve: "reports the env-file key as active when both credentials exist".
    /// eve's case pits a gateway-key env file against an OIDC-token env file,
    /// neither of which adam has (no Vercel OIDC pull); the credential
    /// precedence this exercises end to end is the same one
    /// [`an_env_file_outranks_the_broker`] checks directly, here proven
    /// through a completed [`run_link_flow`].
    #[tokio::test]
    async fn reports_the_env_file_key_as_active_when_no_shell_key_shadows_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = PlainPrompter::scripted(accept_docker_defaults());
        let result = run_link_flow(
            LinkFlowOptions::new(dir.path(), Arc::new(prompter))
                .with_deps(deps_with(None, Some(".env.local"))),
        )
        .await
        .expect("flow");
        assert_eq!(
            result,
            LinkFlowResult::Done {
                resolution: Some(CredentialResolution::EnvFile {
                    file: ".env.local".to_string()
                })
            }
        );
    }

    /// eve: "reports the shell key as active when both credentials exist".
    #[tokio::test]
    async fn reports_the_shell_key_as_active_over_an_env_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = PlainPrompter::scripted(accept_docker_defaults());
        let result = run_link_flow(
            LinkFlowOptions::new(dir.path(), Arc::new(prompter)).with_deps(deps_with_env(
                None,
                Some(".env.local"),
                Some("shell-value"),
            )),
        )
        .await
        .expect("flow");
        assert_eq!(
            result,
            LinkFlowResult::Done {
                resolution: Some(CredentialResolution::ShellKey {
                    variable: GATEWAY_KEY_ENV.to_string()
                })
            }
        );
    }

    /// eve: "runs the pickers on re-link even when the on-disk link is
    /// adoptable". eve primes its pickers' own adoption precondition
    /// (`detectProjectResolution` returning `linked`) to prove the pickers
    /// never consult it during a re-link; adam's analog is
    /// `resolve_provisioning`'s `detect_deploy_resolution`, which
    /// `run_link_flow` always calls with `adopt_existing_link(false)` for the
    /// same reason (the gate above already showed the current link).
    #[tokio::test]
    async fn runs_the_pickers_on_relink_even_when_the_on_disk_link_is_adoptable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = PlainPrompter::scripted(
            ["relink"]
                .into_iter()
                .chain(accept_docker_defaults())
                .collect::<Vec<_>>(),
        );
        let detect_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&detect_calls);
        let mut deps = deps_with(
            Some(ProjectIdentity {
                project_name: "agent".to_string(),
                target_name: "Docker".to_string(),
                location: None,
            }),
            None,
        );
        deps.resolve_provisioning = ResolveProvisioningDeps {
            detect_deploy_resolution: Arc::new(move |_path| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async {
                    Ok(DeployResolution::Linked {
                        target: DeployTargetKind::Docker,
                        name: "current".to_string(),
                    })
                })
            }),
            ..ResolveProvisioningDeps::default()
        };

        let result =
            run_link_flow(LinkFlowOptions::new(dir.path(), Arc::new(prompter)).with_deps(deps))
                .await
                .expect("flow");

        assert_eq!(result, LinkFlowResult::Done { resolution: None });
        assert_eq!(
            detect_calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a re-link must not consult the adoption check the gate already answered"
        );
        assert!(dir.path().join("adam.toml").exists());
    }

    /// eve: "opens the existing-project picker from an unlinked directory and
    /// warns when no credential lands".
    #[tokio::test]
    async fn opens_the_pickers_from_an_unlinked_directory_and_warns_when_no_credential_lands() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, out) = PlainPrompter::scripted(accept_docker_defaults());
        let result = run_link_flow(
            LinkFlowOptions::new(dir.path(), Arc::new(prompter)).with_deps(deps_with(None, None)),
        )
        .await
        .expect("flow");
        assert_eq!(result, LinkFlowResult::Done { resolution: None });
        assert!(!out.contents().contains("not linked"));
        assert!(out.contents().contains("no model credential resolved"));
    }

    /// eve: "folds a cancel inside the pickers without touching the link".
    #[tokio::test]
    async fn folds_a_cancel_inside_the_pickers_without_touching_the_link() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Answers the deploy-target gate but runs out before the Docker
        // driver's image-tag question, which the scripted input reports as a
        // cancel (eve's pickers throw `WizardCancelledError` mid-interview).
        let (prompter, _out) = PlainPrompter::scripted([""]);
        let result = run_link_flow(
            LinkFlowOptions::new(dir.path(), Arc::new(prompter)).with_deps(deps_with(None, None)),
        )
        .await
        .expect("flow");
        assert_eq!(result, LinkFlowResult::Cancelled);
        assert!(!dir.path().join("adam.toml").exists());
    }

    // ---- run_non_interactive_link (eve `runNonInteractiveLink`) ----------

    fn answers(pairs: &[(&str, Value)]) -> crate::setup_answers::SetupAnswerMap {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    fn non_interactive(
        root: &Path,
        target: Option<DeployTargetKind>,
        project: Option<&str>,
        pairs: &[(&str, Value)],
    ) -> NonInteractiveLinkOptions {
        NonInteractiveLinkOptions {
            app_root: root.to_path_buf(),
            target,
            project: project.map(str::to_string),
            answers: answers(pairs),
            env: Arc::new(MapEnv::new()),
        }
    }

    #[tokio::test]
    async fn a_non_interactive_link_requires_a_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = run_non_interactive_link(non_interactive(
            dir.path(),
            Some(DeployTargetKind::Docker),
            None,
            &[],
        ))
        .await
        .expect_err("no project");
        assert_eq!(
            error.to_string(),
            "`adam link --non-interactive` requires `--project <name>`."
        );
    }

    #[tokio::test]
    async fn a_non_interactive_link_requires_a_target_until_the_directory_is_linked() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = run_non_interactive_link(non_interactive(dir.path(), None, Some("agent"), &[]))
            .await
            .expect_err("no target");
        assert!(
            error
                .to_string()
                .contains("requires `--target <docker|systemd|fly|ssh>`"),
            "{error}"
        );

        run_non_interactive_link(non_interactive(
            dir.path(),
            Some(DeployTargetKind::Docker),
            Some("agent"),
            &[],
        ))
        .await
        .expect("links docker");
        // Re-linking without --target keeps the linked target.
        let relinked =
            run_non_interactive_link(non_interactive(dir.path(), None, Some("renamed"), &[]))
                .await
                .expect("relinks");
        assert_eq!(relinked.target, DeployTargetKind::Docker);
        assert_eq!(relinked.name, "renamed");
    }

    #[tokio::test]
    async fn a_non_interactive_link_takes_answers_then_recommended_values() {
        let dir = tempfile::tempdir().expect("tempdir");
        let link = run_non_interactive_link(non_interactive(
            dir.path(),
            Some(DeployTargetKind::Docker),
            Some("support"),
            &[("deploy.docker.port", Value::from("3000"))],
        ))
        .await
        .expect("links");
        assert_eq!(link.config.image.as_deref(), Some("support:latest"));
        assert_eq!(link.config.port, Some(3000));
        let written = crate::deploy::read_deploy_link(dir.path())
            .expect("reads")
            .expect("linked");
        assert_eq!(written, link);
    }

    #[tokio::test]
    async fn a_non_interactive_link_refuses_unknown_keys_and_invalid_answers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = run_non_interactive_link(non_interactive(
            dir.path(),
            Some(DeployTargetKind::Ssh),
            Some("agent"),
            &[("hots", Value::from("me@box"))],
        ))
        .await
        .expect_err("typo");
        assert_eq!(
            error.to_string(),
            "Unknown setup answer \"hots\" for `adam link --target ssh`; expected one of: deploy.ssh.host, deploy.ssh.path."
        );

        let error = run_non_interactive_link(non_interactive(
            dir.path(),
            Some(DeployTargetKind::Ssh),
            Some("agent"),
            &[("deploy.ssh.host", Value::from("not a host"))],
        ))
        .await
        .expect_err("invalid");
        assert!(matches!(error, SetupError::InvalidAnswer { .. }), "{error}");
        assert!(
            crate::deploy::read_deploy_link(dir.path())
                .expect("reads")
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_non_interactive_link_blocks_on_a_required_question_without_an_answer() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = run_non_interactive_link(non_interactive(
            dir.path(),
            Some(DeployTargetKind::Ssh),
            Some("agent"),
            &[],
        ))
        .await
        .expect_err("host required");
        assert!(
            matches!(error, SetupError::InteractionRequired(_)),
            "{error}"
        );
        let event = crate::setup_answers::blocked_event_for(&error).expect("blocked");
        assert!(event.to_line().contains(r#""key":"deploy.ssh.host""#));

        let link = run_non_interactive_link(non_interactive(
            dir.path(),
            Some(DeployTargetKind::Ssh),
            Some("agent"),
            &[("deploy.ssh.host", Value::from("deploy@example.com"))],
        ))
        .await
        .expect("links");
        assert_eq!(link.config.host.as_deref(), Some("deploy@example.com"));
        assert_eq!(link.config.path.as_deref(), Some("/opt/adam/agent"));
    }
}
