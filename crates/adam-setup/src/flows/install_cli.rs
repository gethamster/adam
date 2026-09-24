//! Preparing the `adam` CLI during deployment
//! (eve `setup/flows/install-vercel-cli.ts`).
//!
//! eve installs `vercel@latest` globally with the project's package manager and
//! re-probes, because a global install can exit clean yet leave the binary off
//! PATH. adam installs its own CLI with `cargo install adam-cli --locked`, and
//! the same re-probe rule applies for the same reason: `~/.cargo/bin` is
//! commonly missing from a fresh shell's PATH.
//!
//! Ports of eve `setup/flows/install-vercel-cli.test.ts`: 3 cases port onto
//! this file's single install path (each test's doc comment quotes the eve
//! title it ports). The following eve titles are **adapted**: eve chooses
//! among the project's npm/pnpm/yarn package manager and the active Vercel
//! CLI's own "native upgrade" path, distinctions adam's one
//! `cargo install adam-cli --locked [--force]` path does not have.
//!
//! - "installs globally with the project's package manager, then re-probes"
//!   (npm/pnpm/yarn package-manager selection; adam has one install command)
//! - "uses the active Vercel CLI's native upgrader instead of the project's
//!   manager" (no distinct native-upgrade code path; `upgrade` always runs
//!   `cargo install --force`)
//! - "reports the useful stderr line when the native upgrade exits non-zero"
//!   ([`summarize_install_failure`] already covers "useful stderr line" for
//!   adam's one install path, exercised by the 3 ported cases below)
//! - "uses the npm global form for an npm project" (no package-manager-specific
//!   argv; [`global_install_arguments`] is the same for every project)

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::prompter::Prompter;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// The crate that provides the `adam` binary.
pub const ADAM_CLI_CRATE: &str = "adam-cli";

/// How the install ended (eve `InstallVercelCliResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallCliResult {
    /// The CLI is already resolvable; nothing to do.
    Already,
    /// cargo installed it and it now resolves.
    Installed,
    /// The install exited non-zero, or the CLI still is not on PATH afterward.
    Failed { reason: Option<String> },
    /// The user interrupted before the install finished.
    Cancelled,
}

/// Whether an `adam` binary resolves on this host.
pub type ProbeCliFn = Arc<dyn Fn() -> futures::future::BoxFuture<'static, bool> + Send + Sync>;

/// Runs the install, returning whether it exited cleanly plus its stderr.
pub type InstallCliFn = Arc<
    dyn Fn(PathBuf, bool) -> futures::future::BoxFuture<'static, (bool, Vec<String>)> + Send + Sync,
>;

/// Probes and installs, injected for tests (eve `InstallVercelCliDeps`).
#[derive(Clone)]
pub struct InstallCliDeps {
    pub probe: ProbeCliFn,
    pub install: InstallCliFn,
}

impl std::fmt::Debug for InstallCliDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InstallCliDeps")
    }
}

impl Default for InstallCliDeps {
    fn default() -> Self {
        Self {
            probe: Arc::new(|| {
                Box::pin(async { crate::deploy::driver::tool_available("adam").await })
            }),
            install: Arc::new(|root: PathBuf, upgrade: bool| {
                Box::pin(async move {
                    let mut args = vec![
                        "install".to_string(),
                        ADAM_CLI_CRATE.to_string(),
                        "--locked".to_string(),
                    ];
                    if upgrade {
                        args.push("--force".to_string());
                    }
                    let output = tokio::process::Command::new("cargo")
                        .args(&args)
                        .current_dir(&root)
                        .output()
                        .await;
                    match output {
                        Ok(output) => (
                            output.status.success(),
                            String::from_utf8_lossy(&output.stderr)
                                .lines()
                                .map(str::to_string)
                                .collect(),
                        ),
                        Err(error) => (false, vec![error.to_string()]),
                    }
                })
            }),
        }
    }
}

/// The global-install argv (eve `globalInstallArguments`).
pub fn global_install_arguments(upgrade: bool) -> Vec<String> {
    let mut args = vec![
        "install".to_string(),
        ADAM_CLI_CRATE.to_string(),
        "--locked".to_string(),
    ];
    if upgrade {
        args.push("--force".to_string());
    }
    args
}

const MAX_FAILURE_LENGTH: usize = 240;

/// Picks one useful stderr line without exposing a whole backtrace in the
/// outcome (eve `summarizeUpgradeFailure`).
pub fn summarize_install_failure(stderr: &[String]) -> Option<String> {
    let lines: Vec<String> = stderr
        .iter()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|line| {
            !line.is_empty()
                && line != "}"
                && !line.starts_with("at ")
                && !line.starts_with("note:")
                && !line.starts_with("stack backtrace")
        })
        .collect();
    let detail = lines
        .iter()
        .find(|line| {
            let lowered = line.to_lowercase();
            lowered.starts_with("error")
                || lowered.contains("cannot")
                || lowered.contains("failed")
                || lowered.contains("could not")
        })
        .or_else(|| lines.last())?;
    Some(if detail.chars().count() <= MAX_FAILURE_LENGTH {
        detail.clone()
    } else {
        let truncated: String = detail.chars().take(MAX_FAILURE_LENGTH - 1).collect();
        format!("{truncated}\u{2026}")
    })
}

/// Options for one run of the flow.
pub struct InstallCliOptions {
    pub app_root: PathBuf,
    pub prompter: Arc<dyn Prompter>,
    /// Reinstall the latest CLI even when an existing binary resolves.
    pub upgrade: bool,
    pub signal: Signal,
    pub deps: InstallCliDeps,
}

impl InstallCliOptions {
    pub fn new(app_root: impl Into<PathBuf>, prompter: Arc<dyn Prompter>) -> Self {
        Self {
            app_root: app_root.into(),
            prompter,
            upgrade: false,
            signal: Signal::none(),
            deps: InstallCliDeps::default(),
        }
    }

    #[must_use]
    pub fn upgrade(mut self, upgrade: bool) -> Self {
        self.upgrade = upgrade;
        self
    }

    #[must_use]
    pub fn with_deps(mut self, deps: InstallCliDeps) -> Self {
        self.deps = deps;
        self
    }
}

/// Prepares the `adam` CLI. Short-circuits when it already resolves;
/// otherwise installs it and re-probes. A clean exit is not proof: success is
/// confirmed by the re-probe, never by the exit code alone.
pub async fn run_install_cli_flow(options: InstallCliOptions) -> SetupResult<InstallCliResult> {
    let InstallCliOptions {
        app_root,
        prompter,
        upgrade,
        signal,
        deps,
    } = options;
    let _: &Path = app_root.as_path();

    if !upgrade {
        prompter.log().message("Checking for the adam CLI...");
        if (deps.probe)().await {
            signal.throw_if_aborted()?;
            return Ok(InstallCliResult::Already);
        }
    }
    signal.throw_if_aborted()?;

    prompter.log().message(if upgrade {
        "Upgrading the adam CLI..."
    } else {
        "Installing the adam CLI with cargo..."
    });
    let (ok, stderr) = (deps.install)(app_root.clone(), upgrade).await;
    if signal.aborted() {
        return Ok(InstallCliResult::Cancelled);
    }
    if !ok {
        return Ok(InstallCliResult::Failed {
            reason: summarize_install_failure(&stderr),
        });
    }

    prompter.log().message("Verifying the adam CLI...");
    let present = (deps.probe)().await;
    signal.throw_if_aborted()?;
    if present {
        return Ok(InstallCliResult::Installed);
    }
    Ok(InstallCliResult::Failed {
        reason: Some(if upgrade {
            "The adam CLI could not be found after the upgrade completed.".to_string()
        } else {
            "cargo install finished, but `adam` is not on PATH. Add ~/.cargo/bin to PATH, then retry.".to_string()
        }),
    })
}

impl InstallCliResult {
    /// The message a caller shows for a failure.
    pub fn failure_message(&self) -> Option<String> {
        match self {
            Self::Failed { reason } => Some(reason.clone().unwrap_or_else(|| {
                format!("Could not install the adam CLI. Install it with `cargo install {ADAM_CLI_CRATE}`, then retry.")
            })),
            _ => None,
        }
    }

    /// Folds the outcome into an error for callers that cannot continue.
    pub fn require_installed(self) -> SetupResult<()> {
        match self {
            Self::Already | Self::Installed => Ok(()),
            Self::Cancelled => Err(SetupError::Cancelled),
            failed => Err(SetupError::message(
                failed.failure_message().unwrap_or_default(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::HeadlessPrompter;

    fn deps(probe_results: Vec<bool>, install_ok: bool, stderr: Vec<&str>) -> InstallCliDeps {
        let probes = Arc::new(std::sync::Mutex::new(probe_results.into_iter()));
        let stderr: Vec<String> = stderr.into_iter().map(str::to_string).collect();
        InstallCliDeps {
            probe: Arc::new(move || {
                let next = probes.lock().expect("lock").next().unwrap_or(false);
                Box::pin(async move { next })
            }),
            install: Arc::new(move |_root, _upgrade| {
                let stderr = stderr.clone();
                Box::pin(async move { (install_ok, stderr) })
            }),
        }
    }

    #[test]
    fn the_install_argv_pins_the_lockfile() {
        assert_eq!(
            global_install_arguments(false),
            vec![
                "install".to_string(),
                "adam-cli".to_string(),
                "--locked".to_string()
            ]
        );
        assert!(global_install_arguments(true).contains(&"--force".to_string()));
    }

    #[test]
    fn summarizes_the_first_useful_stderr_line() {
        let summary = summarize_install_failure(&[
            "   ".to_string(),
            "at src/main.rs".to_string(),
            "error: failed to compile adam-cli".to_string(),
            "note: run with RUST_BACKTRACE=1".to_string(),
        ]);
        assert_eq!(
            summary.as_deref(),
            Some("error: failed to compile adam-cli")
        );
    }

    #[test]
    fn truncates_a_very_long_failure_line() {
        let long = "error: ".to_string() + &"x".repeat(400);
        let summary = summarize_install_failure(&[long]).expect("summary");
        assert_eq!(summary.chars().count(), MAX_FAILURE_LENGTH);
        assert!(summary.ends_with('\u{2026}'));
    }

    #[test]
    fn summarizes_nothing_from_empty_stderr() {
        assert_eq!(summarize_install_failure(&[]), None);
    }

    /// "short-circuits when the CLI already resolves and never installs"
    #[tokio::test]
    async fn short_circuits_when_the_cli_already_resolves() {
        let result = run_install_cli_flow(
            InstallCliOptions::new(".", Arc::new(HeadlessPrompter::stdout())).with_deps(deps(
                vec![true],
                false,
                vec![],
            )),
        )
        .await
        .expect("flow");
        assert_eq!(result, InstallCliResult::Already);
    }

    #[tokio::test]
    async fn installs_and_confirms_with_the_re_probe() {
        let result = run_install_cli_flow(
            InstallCliOptions::new(".", Arc::new(HeadlessPrompter::stdout())).with_deps(deps(
                vec![false, true],
                true,
                vec![],
            )),
        )
        .await
        .expect("flow");
        assert_eq!(result, InstallCliResult::Installed);
    }

    /// "reports failed when the install exits clean but the CLI still isn't on PATH"
    #[tokio::test]
    async fn a_clean_exit_that_leaves_the_binary_off_path_is_a_failure() {
        let result = run_install_cli_flow(
            InstallCliOptions::new(".", Arc::new(HeadlessPrompter::stdout())).with_deps(deps(
                vec![false, false],
                true,
                vec![],
            )),
        )
        .await
        .expect("flow");
        assert!(result.failure_message().expect("message").contains("PATH"));
    }

    /// "reports failed when the install exits non-zero"
    #[tokio::test]
    async fn reports_the_install_failure_reason() {
        let result = run_install_cli_flow(
            InstallCliOptions::new(".", Arc::new(HeadlessPrompter::stdout())).with_deps(deps(
                vec![false],
                false,
                vec!["error: no network"],
            )),
        )
        .await
        .expect("flow");
        assert_eq!(
            result,
            InstallCliResult::Failed {
                reason: Some("error: no network".to_string())
            }
        );
    }

    #[tokio::test]
    async fn an_upgrade_skips_the_first_probe() {
        let result = run_install_cli_flow(
            InstallCliOptions::new(".", Arc::new(HeadlessPrompter::stdout()))
                .upgrade(true)
                .with_deps(deps(vec![true], true, vec![])),
        )
        .await
        .expect("flow");
        // The single scripted probe is consumed by the verification step, so
        // reaching `Installed` proves the pre-probe did not run.
        assert_eq!(result, InstallCliResult::Installed);
    }

    #[test]
    fn require_installed_folds_the_outcomes() {
        assert!(InstallCliResult::Already.require_installed().is_ok());
        assert!(InstallCliResult::Installed.require_installed().is_ok());
        assert!(matches!(
            InstallCliResult::Cancelled.require_installed(),
            Err(SetupError::Cancelled)
        ));
        assert!(
            InstallCliResult::Failed { reason: None }
                .require_installed()
                .is_err()
        );
    }
}
