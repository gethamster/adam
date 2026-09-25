//! Ensuring a deploy-target link with adam-owned prompts
//! (eve `setup/flows/ensure-vercel-project.ts`).

use std::path::PathBuf;
use std::sync::Arc;

use futures::future::BoxFuture;

use crate::boxes::link_project::{LinkProjectDeps, LinkProjectOptions, link_project};
use crate::boxes::resolve_provisioning::{
    ResolveProvisioningDeps, ResolveProvisioningOptions, TargetSelection, resolve_provisioning,
};
use crate::deploy::{DeployLink, DeployResolution, read_deploy_link};
use crate::flows::login::LoginFlowResult;
use crate::prompter::Prompter;
use crate::runner::{RunResult, RunnerOptions, run_interactive};
use crate::state::{ProvisioningMode, SetupState};
use crate::step::{AnySetupBox, Signal, erase};
use crate::{SetupError, SetupResult};

use super::in_project::{in_project_setup_state, prompter_sink};

/// Obtains a credential before this flow starts prompting for a deploy
/// target (eve `runLoginFlow({ allowLogin: false })`, called before
/// `readProjectLink`).
type RunLoginFlowFn = Arc<
    dyn Fn(PathBuf, Arc<dyn Prompter>, Signal) -> BoxFuture<'static, SetupResult<LoginFlowResult>>
        + Send
        + Sync,
>;

/// Reads the flow needs, injected for tests.
#[derive(Clone)]
pub struct EnsureProjectDeps {
    pub read_project_link: Arc<dyn Fn(PathBuf) -> SetupResult<Option<DeployLink>> + Send + Sync>,
    /// The default treats a credential as already resolvable, since this
    /// flow is not itself wired to a login implementation.
    pub run_login_flow: RunLoginFlowFn,
    pub resolve_provisioning: ResolveProvisioningDeps,
    pub link_project: LinkProjectDeps,
}

impl std::fmt::Debug for EnsureProjectDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EnsureProjectDeps")
    }
}

impl Default for EnsureProjectDeps {
    fn default() -> Self {
        Self {
            read_project_link: Arc::new(|root: PathBuf| read_deploy_link(&root)),
            run_login_flow: Arc::new(|_root, _prompter, _signal| {
                Box::pin(async { Ok(LoginFlowResult::Already) })
            }),
            resolve_provisioning: ResolveProvisioningDeps::default(),
            link_project: LinkProjectDeps::default(),
        }
    }
}

/// Options for one run of the flow.
pub struct EnsureProjectOptions {
    pub app_root: PathBuf,
    pub prompter: Arc<dyn Prompter>,
    pub signal: Signal,
    pub deps: EnsureProjectDeps,
}

impl EnsureProjectOptions {
    pub fn new(app_root: impl Into<PathBuf>, prompter: Arc<dyn Prompter>) -> Self {
        Self {
            app_root: app_root.into(),
            prompter,
            signal: Signal::none(),
            deps: EnsureProjectDeps::default(),
        }
    }

    #[must_use]
    pub fn with_deps(mut self, deps: EnsureProjectDeps) -> Self {
        self.deps = deps;
        self
    }
}

/// Ensures this directory is bound to a deploy target, prompting for one when
/// it is not. Returns the link record.
pub async fn ensure_project(options: EnsureProjectOptions) -> SetupResult<DeployLink> {
    let EnsureProjectOptions {
        app_root,
        prompter,
        signal,
        deps,
    } = options;

    let login =
        (deps.run_login_flow)(app_root.clone(), Arc::clone(&prompter), signal.clone()).await?;
    if matches!(login, LoginFlowResult::Cancelled) {
        return Err(SetupError::Cancelled);
    }

    if let Some(existing) = (deps.read_project_link)(app_root.clone())? {
        return Ok(existing);
    }

    let asker = crate::ask::interactive_asker(Arc::clone(&prompter));
    let boxes: Vec<Arc<dyn AnySetupBox<SetupState>>> = vec![
        erase(resolve_provisioning(
            ResolveProvisioningOptions::new(
                asker,
                Arc::clone(&prompter),
                ProvisioningMode::Interactive,
            )
            .with_target_directory(app_root.clone())
            .adopt_existing_link(false)
            // A fresh directory has no deployment yet, so this flow may create
            // one rather than only binding an existing target.
            .with_target_selection(TargetSelection::CreateOrLink)
            .with_deps(deps.resolve_provisioning.clone()),
        )),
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
        signal.throw_if_aborted()?;
        return Err(SetupError::Cancelled);
    }

    (deps.read_project_link)(app_root)?
        .ok_or_else(|| SetupError::message("Deploy-target linking failed."))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::{DeployConfig, DeployTargetKind};
    use crate::prompter::HeadlessPrompter;

    fn link() -> DeployLink {
        DeployLink {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            config: DeployConfig::default(),
        }
    }

    fn unresolved_deps() -> EnsureProjectDeps {
        let unresolved = || -> Arc<
            dyn Fn(PathBuf) -> futures::future::BoxFuture<'static, SetupResult<DeployResolution>>
                + Send
                + Sync,
        > { Arc::new(|_path| Box::pin(async { Ok(DeployResolution::Unresolved) })) };
        EnsureProjectDeps {
            resolve_provisioning: ResolveProvisioningDeps {
                detect_deploy_resolution: unresolved(),
                target_ready: Arc::new(|_target, _root| Box::pin(async { true })),
            },
            ..EnsureProjectDeps::default()
        }
    }

    /// eve (`setup/vercel-project.test.ts`): "links interactively and reads the resulting project link".
    #[tokio::test]
    async fn links_interactively_and_reads_the_resulting_project_link() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, out) =
            crate::prompter::PlainPrompter::scripted(["docker", "agent", "", "", ""]);
        let result = ensure_project(
            EnsureProjectOptions::new(dir.path(), Arc::new(prompter)).with_deps(unresolved_deps()),
        )
        .await;
        let linked = result.unwrap_or_else(|error| panic!("{error}\n{}", out.contents()));
        assert_eq!(linked.target, DeployTargetKind::Docker);
        assert_eq!(
            read_deploy_link(dir.path()).expect("read"),
            Some(linked.clone())
        );
    }

    /// eve (`setup/vercel-project.test.ts`): "fails when the interactive link does not complete".
    #[tokio::test]
    async fn fails_when_the_interactive_link_does_not_complete() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, out) =
            crate::prompter::PlainPrompter::scripted(["docker", "agent", "", "", ""]);
        let mut deps = unresolved_deps();
        // The link step "runs" but never writes the link.
        deps.link_project.write_deploy_link = Arc::new(|_root, _link| Ok(()));
        let error = ensure_project(
            EnsureProjectOptions::new(dir.path(), Arc::new(prompter)).with_deps(deps),
        )
        .await
        .expect_err("link never landed");
        assert!(
            error.to_string().contains("linking failed")
                || error.to_string().contains("could not resolve"),
            "{error}\n{}",
            out.contents()
        );
    }

    /// eve (`setup/vercel-project.test.ts`): "returns the existing project link without invoking the CLI".
    #[tokio::test]
    async fn returns_an_existing_link_without_prompting() {
        let deps = EnsureProjectDeps {
            read_project_link: Arc::new(|_root| Ok(Some(link()))),
            ..EnsureProjectDeps::default()
        };
        let resolved = ensure_project(
            EnsureProjectOptions::new(".", Arc::new(HeadlessPrompter::stdout())).with_deps(deps),
        )
        .await
        .expect("ensure");
        assert_eq!(resolved.name, "agent");
    }

    #[tokio::test]
    async fn refuses_when_the_link_never_lands() {
        let deps = EnsureProjectDeps {
            read_project_link: Arc::new(|_root| Ok(None)),
            ..EnsureProjectDeps::default()
        };
        // The headless prompter refuses every picker, so the run cancels.
        let error = ensure_project(
            EnsureProjectOptions::new(".", Arc::new(HeadlessPrompter::stdout())).with_deps(deps),
        )
        .await
        .expect_err("no link");
        assert!(matches!(
            error,
            SetupError::Cancelled | SetupError::Message(_) | SetupError::HeadlessPrompt(_)
        ));
    }

    /// eve (`setup/flows/ensure-vercel-project.test.ts`): "logs in before reusing an existing
    /// project link".
    #[tokio::test]
    async fn logs_in_before_reusing_an_existing_project_link() {
        let order: Arc<std::sync::Mutex<Vec<&'static str>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let login_order = Arc::clone(&order);
        let login_roots: Arc<std::sync::Mutex<Vec<PathBuf>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let login_roots_recorded = Arc::clone(&login_roots);
        let read_order = Arc::clone(&order);
        let deps = EnsureProjectDeps {
            read_project_link: Arc::new(move |_root| {
                read_order.lock().expect("lock").push("read_project_link");
                Ok(Some(link()))
            }),
            run_login_flow: Arc::new(move |root, _prompter, _signal| {
                login_order.lock().expect("lock").push("run_login_flow");
                login_roots_recorded.lock().expect("lock").push(root);
                Box::pin(async { Ok(LoginFlowResult::LoggedIn) })
            }),
            ..EnsureProjectDeps::default()
        };
        let resolved = ensure_project(
            EnsureProjectOptions::new("/project", Arc::new(HeadlessPrompter::stdout()))
                .with_deps(deps),
        )
        .await
        .expect("ensure");
        assert_eq!(resolved.name, "agent");
        assert_eq!(
            order.lock().expect("lock").as_slice(),
            ["run_login_flow", "read_project_link"]
        );
        assert_eq!(
            login_roots.lock().expect("lock").as_slice(),
            [PathBuf::from("/project")]
        );
    }

    /// eve (`setup/flows/ensure-vercel-project.test.ts`): "cancels before project selection when
    /// login is cancelled".
    #[tokio::test]
    async fn cancels_before_project_selection_when_login_is_cancelled() {
        let read_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let read_called_recorder = Arc::clone(&read_called);
        let deps = EnsureProjectDeps {
            read_project_link: Arc::new(move |_root| {
                read_called_recorder.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(None)
            }),
            run_login_flow: Arc::new(|_root, _prompter, _signal| {
                Box::pin(async { Ok(LoginFlowResult::Cancelled) })
            }),
            ..EnsureProjectDeps::default()
        };
        let error = ensure_project(
            EnsureProjectOptions::new("/project", Arc::new(HeadlessPrompter::stdout()))
                .with_deps(deps),
        )
        .await
        .expect_err("cancelled");
        assert!(matches!(error, SetupError::Cancelled));
        assert!(!read_called.load(std::sync::atomic::Ordering::SeqCst));
    }
}
