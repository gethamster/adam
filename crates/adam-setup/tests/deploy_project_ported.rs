//! Ports of eve `setup/boxes/deploy-project.test.ts`.
//!
//! eve's box shells out to `vercel link` / `vercel deploy` / `vercel env pull`;
//! adam's deploys through a self-host deploy target driver (docker, systemd,
//! fly, ssh) injected as [`DeployProjectDeps::deploy`], and links by writing
//! `adam.toml` through [`DeployProjectDeps::write_link`]. Each test quotes the
//! eve title it ports; the host-framework-preset and env-pull cases have no
//! adam counterpart and are recorded as adapted in `docs/TEST-PARITY.md`.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use adam_setup::SetupError;
use adam_setup::boxes::deploy_project::{
    DeployProjectDeps, DeployProjectInput, DeployProjectOptions, EnsureLink, deploy_project,
};
use adam_setup::deploy::driver::DeployOutcome;
use adam_setup::deploy::{DeployConfig, DeployLink, DeployResolution, DeployTargetKind};
use adam_setup::package_manager::PackageManagerKind;
use adam_setup::primitives::process_result::{
    PackageManagerCommand, PackageManagerProcessResult, PackageManagerProcessTermination,
};
use adam_setup::primitives::run::PackageManagerInstallResult;
use adam_setup::prompter::PlainPrompter;
use adam_setup::state::{ResolvedDeployTarget, ResolvedProjectPath, SetupState};
use adam_setup::step::{NullSink, PerformCtx, SetupBox, Signal};

const URL: &str = "https://my-agent.example";

fn install_result(code: i32) -> PackageManagerInstallResult {
    PackageManagerInstallResult::Installed(PackageManagerProcessResult {
        command: PackageManagerCommand {
            executable: "cargo".to_string(),
            args: vec![],
            cwd: ".".to_string(),
        },
        termination: PackageManagerProcessTermination::Exit { code },
        stdout: String::new(),
    })
}

fn link() -> DeployLink {
    DeployLink {
        target: DeployTargetKind::Docker,
        name: "my-agent".to_string(),
        config: DeployConfig::default(),
    }
}

/// Every effect the box performs, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Call {
    Install(PackageManagerKind, PathBuf),
    Deploy { headless: bool },
    WriteLink,
}

#[derive(Clone)]
struct Fake {
    calls: Arc<Mutex<Vec<Call>>>,
    link: Arc<Mutex<Option<DeployLink>>>,
    install_code: i32,
    outcome: DeployOutcome,
}

impl Fake {
    fn new(linked: bool) -> Self {
        Self {
            calls: Arc::default(),
            link: Arc::new(Mutex::new(linked.then(link))),
            install_code: 0,
            outcome: DeployOutcome {
                deployed: true,
                production_url: Some(URL.to_string()),
                detail: None,
            },
        }
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().expect("lock").clone()
    }

    fn deps(&self) -> DeployProjectDeps {
        let install_calls = Arc::clone(&self.calls);
        let deploy_calls = Arc::clone(&self.calls);
        let write_calls = Arc::clone(&self.calls);
        let read_link = Arc::clone(&self.link);
        let write_link = Arc::clone(&self.link);
        let install_code = self.install_code;
        let outcome = self.outcome.clone();
        DeployProjectDeps {
            install: Arc::new(move |kind, root| {
                install_calls
                    .lock()
                    .expect("lock")
                    .push(Call::Install(kind, root));
                Box::pin(async move { install_result(install_code) })
            }),
            deploy: Arc::new(move |_link, _root, headless| {
                deploy_calls
                    .lock()
                    .expect("lock")
                    .push(Call::Deploy { headless });
                let outcome = outcome.clone();
                Box::pin(async move { Ok(outcome) })
            }),
            read_link: Arc::new(move |_root| Ok(read_link.lock().expect("lock").clone())),
            write_link: Arc::new(move |_root, link| {
                write_calls.lock().expect("lock").push(Call::WriteLink);
                *write_link.lock().expect("lock") = Some(link);
                Ok(())
            }),
        }
    }
}

fn pending_state(root: &Path) -> SetupState {
    SetupState {
        agent_name: "my-agent".to_string(),
        deploy_target: ResolvedDeployTarget::New {
            target: DeployTargetKind::Docker,
            name: "my-agent".to_string(),
        },
        project: DeployResolution::Linked {
            target: DeployTargetKind::Docker,
            name: "my-agent".to_string(),
        },
        project_path: ResolvedProjectPath::Resolved {
            in_place: false,
            path: root.display().to_string(),
        },
        deployment_pending: true,
        ..SetupState::default()
    }
}

struct Run {
    result: adam_setup::SetupResult<adam_setup::boxes::deploy_project::DeployProjectPayload>,
    output: String,
    ran: bool,
    next: Option<SetupState>,
}

async fn run(
    fake: &Fake,
    state: &SetupState,
    headless: bool,
    configure: impl FnOnce(DeployProjectOptions) -> DeployProjectOptions,
) -> Run {
    let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());
    let options = DeployProjectOptions::new(Arc::new(prompter))
        .headless(headless)
        .with_deps(fake.deps());
    let setup_box = deploy_project(configure(options));
    if !setup_box.should_run(state) {
        return Run {
            result: Err(SetupError::message("skipped")),
            output: out.contents(),
            ran: false,
            next: None,
        };
    }
    let signal = Signal::none();
    let result = setup_box
        .perform(PerformCtx {
            state,
            input: &DeployProjectInput { headless },
            sink: &NullSink,
            signal: &signal,
        })
        .await;
    let next = result
        .as_ref()
        .ok()
        .map(|payload| setup_box.apply(state.clone(), payload.clone()));
    Run {
        result,
        output: out.contents(),
        ran: true,
        next,
    }
}

fn deployed() -> DeployResolution {
    DeployResolution::Deployed {
        target: DeployTargetKind::Docker,
        name: "my-agent".to_string(),
        production_url: URL.to_string(),
    }
}

/// eve: "installs with the detected project package manager".
#[tokio::test]
async fn installs_with_the_detected_project_package_manager() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    run(&fake, &pending_state(dir.path()), true, |o| o)
        .await
        .result
        .expect("deploy");
    assert_eq!(
        fake.calls()[0],
        Call::Install(PackageManagerKind::Cargo, dir.path().to_path_buf())
    );
}

/// eve: "deploys and reuses the up-front project link, never linking again".
#[tokio::test]
async fn deploys_and_reuses_the_up_front_project_link_never_linking_again() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    let run = run(&fake, &pending_state(dir.path()), true, |o| o).await;
    let next = run.next.expect("deployed");
    // The only link write records the production URL after the deploy.
    let calls = fake.calls();
    let deploy_index = calls
        .iter()
        .position(|call| matches!(call, Call::Deploy { .. }))
        .expect("deployed");
    assert!(!calls[..deploy_index].contains(&Call::WriteLink));
    assert_eq!(next.project, deployed());
    assert!(!next.deployment_pending);
    assert!(next.deployment_dependencies_installed);
}

/// eve: "uses Vercel non-interactive confirmation flags when headless".
#[tokio::test]
async fn uses_non_interactive_deploy_when_headless() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    run(&fake, &pending_state(dir.path()), true, |o| o)
        .await
        .result
        .expect("deploy");
    assert!(fake.calls().contains(&Call::Deploy { headless: true }));
}

/// eve: "deploys with --yes but keeps stdin interactive on an interactive run".
#[tokio::test]
async fn deploys_but_keeps_stdin_interactive_on_an_interactive_run() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    run(&fake, &pending_state(dir.path()), false, |o| o)
        .await
        .result
        .expect("deploy");
    assert!(fake.calls().contains(&Call::Deploy { headless: false }));
}

fn ensure_docker(options: DeployProjectOptions) -> DeployProjectOptions {
    options.ensure_link(EnsureLink::Interactive {
        target: DeployTargetKind::Docker,
    })
}

/// eve: "links interactively with NO onOutput when no project resolution exists".
#[tokio::test]
async fn links_interactively_when_no_project_resolution_exists() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(false);
    let mut state = pending_state(dir.path());
    state.project = DeployResolution::Unresolved;
    let run = run(&fake, &state, false, ensure_docker).await;
    assert_eq!(fake.calls()[0], Call::WriteLink);
    assert_eq!(run.next.expect("deployed").project, deployed());
}

/// eve: "installs dependencies after linking and before deploying".
#[tokio::test]
async fn installs_dependencies_after_linking_and_before_deploying() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(false);
    let mut state = pending_state(dir.path());
    state.project = DeployResolution::Unresolved;
    run(&fake, &state, false, ensure_docker)
        .await
        .result
        .expect("deploy");
    let calls = fake.calls();
    assert_eq!(calls[0], Call::WriteLink);
    assert!(matches!(calls[1], Call::Install(..)));
    assert_eq!(calls[2], Call::Deploy { headless: false });
}

/// eve: "throws the vercel-link human action headlessly when no project resolution exists".
#[tokio::test]
async fn throws_the_link_human_action_headlessly_when_no_project_resolution_exists() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(false);
    let mut state = pending_state(dir.path());
    state.project = DeployResolution::Unresolved;
    let run = run(&fake, &state, true, |o| o).await;
    let Err(SetupError::HumanActionRequired(action)) = run.result else {
        panic!("expected a human action, got {:?}", run.result);
    };
    assert_eq!(action.kind, "adam-link");
    assert_eq!(action.command, "adam link");
    assert_eq!(
        action.reason,
        "Deployment needs this directory linked to a deploy target."
    );
    assert!(fake.calls().is_empty());
}

/// eve: "commits the deploy transcript via log.error, then throws, when the deploy fails".
#[tokio::test]
async fn commits_the_deploy_transcript_via_log_error_then_throws_when_the_deploy_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fake = Fake::new(true);
    fake.outcome = DeployOutcome {
        deployed: false,
        production_url: None,
        detail: Some("`docker compose build` failed.".to_string()),
    };
    let run = run(&fake, &pending_state(dir.path()), true, |o| o).await;
    let error = run.result.expect_err("deploy failed");
    assert_eq!(error.to_string(), "Deployment failed after channel setup.");
    assert!(run.output.contains("`docker compose build` failed."));
    // Failure stops the flow: nothing is recorded after the deploy.
    assert_eq!(
        fake.calls()
            .iter()
            .filter(|call| !matches!(call, Call::Install(..)))
            .count(),
        1
    );
}

/// eve: "keeps a successful deploy successful when the production URL probe is inconclusive".
#[tokio::test]
async fn keeps_a_successful_deploy_successful_when_the_production_url_probe_is_inconclusive() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fake = Fake::new(true);
    fake.outcome = DeployOutcome {
        deployed: true,
        production_url: None,
        detail: None,
    };
    let run = run(&fake, &pending_state(dir.path()), true, |o| o).await;
    assert!(
        run.output
            .contains("Deployment succeeded, but adam could not verify its production URL.")
    );
    let next = run.next.expect("succeeded");
    assert_eq!(
        next.project,
        DeployResolution::Linked {
            target: DeployTargetKind::Docker,
            name: "my-agent".to_string(),
        }
    );
    assert!(!next.deployment_pending);
}

/// eve: "surfaces failed dependency installation before any deploy".
#[tokio::test]
async fn surfaces_failed_dependency_installation_before_any_deploy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fake = Fake::new(true);
    fake.install_code = 1;
    let run = run(&fake, &pending_state(dir.path()), true, |o| o).await;
    assert_eq!(
        run.result.expect_err("install failed").to_string(),
        "Dependency installation failed. Deployment did not start."
    );
    assert!(
        !fake
            .calls()
            .iter()
            .any(|call| matches!(call, Call::Deploy { .. }))
    );
}

/// eve: "skips the reinstall when dependencies were already installed this run".
#[tokio::test]
async fn skips_the_reinstall_when_dependencies_were_already_installed_this_run() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    let mut state = pending_state(dir.path());
    state.deployment_dependencies_installed = true;
    run(&fake, &state, true, |o| o)
        .await
        .result
        .expect("deploy");
    assert!(
        !fake
            .calls()
            .iter()
            .any(|call| matches!(call, Call::Install(..)))
    );
}

/// eve: "keeps the production URL visible after contained command output settles".
#[tokio::test]
async fn keeps_the_production_url_visible_after_contained_command_output_settles() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    let run = run(&fake, &pending_state(dir.path()), true, |o| o).await;
    assert!(run.output.contains(&format!("Production URL: {URL}")));
}

/// eve: "is skipped when presetNoDeploy was requested".
#[tokio::test]
async fn is_skipped_when_no_deploy_was_requested() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    let run = run(&fake, &pending_state(dir.path()), true, |o| o.skip(true)).await;
    assert!(!run.ran);
    assert!(fake.calls().is_empty());
}

/// eve: "is skipped when no Vercel project is planned or linked".
#[tokio::test]
async fn is_skipped_when_no_deploy_target_is_planned_or_linked() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(false);
    let mut state = pending_state(dir.path());
    state.deploy_target = ResolvedDeployTarget::None;
    state.project = DeployResolution::Unresolved;
    let run = run(&fake, &state, true, |o| o).await;
    assert!(!run.ran);
    assert!(fake.calls().is_empty());
}

/// eve: "deploys from a detected project link even without a Vercel plan (in-project setup)".
#[tokio::test]
async fn deploys_from_a_detected_project_link_even_without_a_plan() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    let mut state = pending_state(dir.path());
    state.deploy_target = ResolvedDeployTarget::None;
    let run = run(&fake, &state, true, |o| o).await;
    assert!(run.ran);
    assert!(fake.calls().contains(&Call::Deploy { headless: true }));
}

/// eve: "is skipped when no deployment is pending".
#[tokio::test]
async fn is_skipped_when_no_deployment_is_pending() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    let mut state = pending_state(dir.path());
    state.deployment_pending = false;
    let run = run(&fake, &state, true, |o| o).await;
    assert!(!run.ran);
    assert!(fake.calls().is_empty());
}

/// eve: "applies the deploy facts onto a copy, leaving the input state untouched".
#[tokio::test]
async fn applies_the_deploy_facts_onto_a_copy_leaving_the_input_state_untouched() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = Fake::new(true);
    let state = pending_state(dir.path());
    let next = run(&fake, &state, true, |o| o)
        .await
        .next
        .expect("deployed");
    assert!(!next.deployment_pending);
    assert_eq!(next.project, deployed());
    assert!(state.deployment_pending);
    assert_eq!(
        state.project,
        DeployResolution::Linked {
            target: DeployTargetKind::Docker,
            name: "my-agent".to_string(),
        }
    );
}
