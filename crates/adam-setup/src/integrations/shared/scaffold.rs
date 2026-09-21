//! Effects shared by an integration's generated-code scaffold (eve
//! `setup/integrations/shared/scaffold.ts`).
//!
//! eve installs dependencies added by a channel/connection scaffold with the
//! detected JS package manager. An adam agent directory is a cargo crate
//! (brief rule 3), so `pnpm install` becomes `cargo fetch`
//! ([`crate::primitives::run_package_manager_install`] against
//! [`crate::package_manager::PackageManagerKind::Cargo`]).

use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use crate::package_manager::detect_package_manager;
use crate::primitives::{
    RunInstallOptions, package_manager_install_succeeded, run_package_manager_install,
};
use crate::prompter::{PrompterLog, SetupSpinnerIntent};
use crate::step::Signal;

/// Runs one setup phase behind an ephemeral spinner so only outcomes persist
/// in the transcript (eve `setup/cli/channel-setup-prompter.ts`'s
/// `withPhase`).
///
/// Same behavior as [`crate::cli::with_phase`] (landed after this module was
/// first written against a locally-defined stand-in, per the brief's note
/// that it "may not be there yet"), but over this module group's simpler,
/// infallible-task call shape: callers here pass a plain future and a
/// required intent, not an `Option<SetupSpinnerIntent>` over a
/// `SetupResult`-returning task. Reimplemented directly (rather than wrapping
/// `crate::cli::with_phase` through a second layer of generics) because
/// `&dyn PrompterLog`'s elided object lifetime does not shorten correctly
/// through a nested generic async call.
pub async fn with_phase<T, F>(
    log: &dyn PrompterLog,
    message: &str,
    task: F,
    intent: SetupSpinnerIntent,
) -> T
where
    F: Future<Output = T>,
{
    let spinner = log.spinner(message, intent);
    let outcome = task.await;
    spinner.stop();
    outcome
}

/// Effects used to install dependencies added by an integration scaffold
/// (eve `IntegrationScaffoldDeps`).
pub trait IntegrationScaffoldDeps: Send + Sync {
    fn run_install<'a>(
        &'a self,
        project_path: &'a Path,
        signal: &'a Signal,
    ) -> super::super::types::BoxFuture<'a, bool>;
}

/// The default effects: adam's own cargo-fetch install.
pub struct DefaultIntegrationScaffoldDeps;

impl IntegrationScaffoldDeps for DefaultIntegrationScaffoldDeps {
    fn run_install<'a>(
        &'a self,
        project_path: &'a Path,
        signal: &'a Signal,
    ) -> super::super::types::BoxFuture<'a, bool> {
        Box::pin(async move {
            let detected = detect_package_manager(project_path).await;
            let options = RunInstallOptions {
                run: crate::primitives::RunPackageManagerOptions {
                    signal: signal.clone(),
                    non_interactive: true,
                    ..Default::default()
                },
                ..Default::default()
            };
            let result = run_package_manager_install(detected.kind, project_path, &options).await;
            package_manager_install_succeeded(&result)
        })
    }
}

/// Inputs to [`install_scaffold_dependencies`] (eve's inline parameter
/// object).
pub struct InstallScaffoldDependenciesInput<'a> {
    pub changed: bool,
    pub log: &'a dyn PrompterLog,
    pub project_path: &'a Path,
    pub signal: Signal,
    pub skip: bool,
    pub deps: Arc<dyn IntegrationScaffoldDeps>,
}

/// Installs dependencies added by an integration scaffold without failing
/// setup if installation fails (eve `installScaffoldDependencies`).
pub async fn install_scaffold_dependencies(input: InstallScaffoldDependenciesInput<'_>) {
    if !input.changed || input.skip {
        return;
    }
    let succeeded = with_phase(
        input.log,
        "Installing integration dependencies (cargo fetch)...",
        input.deps.run_install(input.project_path, &input.signal),
        SetupSpinnerIntent::Progress,
    )
    .await;
    if succeeded {
        return;
    }
    input.log.warning(
        "Dependency installation failed. The integration stays unloadable until `cargo fetch` \
         or a deploy succeeds.",
    );
}

/// Reports files overwritten by one integration scaffold (eve
/// `reportOverwrittenFiles`).
pub fn report_overwritten_files(log: &dyn PrompterLog, files: &[String]) {
    for file_path in files {
        log.warning(&format!("Overwrote {file_path}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingLog {
        warnings: Mutex<Vec<String>>,
    }

    impl PrompterLog for RecordingLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, text: &str) {
            self.warnings.lock().unwrap().push(text.to_string());
        }
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
    }

    struct FakeInstall(bool);

    impl IntegrationScaffoldDeps for FakeInstall {
        fn run_install<'a>(
            &'a self,
            _project_path: &'a Path,
            _signal: &'a Signal,
        ) -> super::super::super::types::BoxFuture<'a, bool> {
            let succeeded = self.0;
            Box::pin(async move { succeeded })
        }
    }

    #[tokio::test]
    async fn skips_installation_when_nothing_changed() {
        let log = RecordingLog::default();
        install_scaffold_dependencies(InstallScaffoldDependenciesInput {
            changed: false,
            log: &log,
            project_path: Path::new("/project"),
            signal: Signal::none(),
            skip: false,
            deps: Arc::new(FakeInstall(false)),
        })
        .await;
        assert!(log.warnings.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn skips_installation_when_asked_to_skip() {
        let log = RecordingLog::default();
        install_scaffold_dependencies(InstallScaffoldDependenciesInput {
            changed: true,
            log: &log,
            project_path: Path::new("/project"),
            signal: Signal::none(),
            skip: true,
            deps: Arc::new(FakeInstall(false)),
        })
        .await;
        assert!(log.warnings.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn warns_when_installation_fails() {
        let log = RecordingLog::default();
        install_scaffold_dependencies(InstallScaffoldDependenciesInput {
            changed: true,
            log: &log,
            project_path: Path::new("/project"),
            signal: Signal::none(),
            skip: false,
            deps: Arc::new(FakeInstall(false)),
        })
        .await;
        let warnings = log.warnings.lock().unwrap();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("cargo fetch"));
    }

    #[tokio::test]
    async fn stays_quiet_when_installation_succeeds() {
        let log = RecordingLog::default();
        install_scaffold_dependencies(InstallScaffoldDependenciesInput {
            changed: true,
            log: &log,
            project_path: Path::new("/project"),
            signal: Signal::none(),
            skip: false,
            deps: Arc::new(FakeInstall(true)),
        })
        .await;
        assert!(log.warnings.lock().unwrap().is_empty());
    }

    #[test]
    fn reports_every_overwritten_file() {
        let log = RecordingLog::default();
        report_overwritten_files(
            &log,
            &[
                "agent/channels/slack.rs".to_string(),
                "agent/connections/linear.rs".to_string(),
            ],
        );
        let warnings = log.warnings.lock().unwrap();
        assert_eq!(warnings.len(), 2);
        assert!(warnings[0].contains("agent/channels/slack.rs"));
    }
}
