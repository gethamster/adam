//! Owns the accumulated output and deployment decision for one `adam add`
//! session (eve `setup/flows/registry-session.ts`).
//!
//! Ported as-is: nothing here is Vercel-specific. `detectDeployment` is
//! already the adam self-host version (`crate::project_resolution::detect_deployment`);
//! `runDeployFlow` is `crate::flows::deploy`, owned by another agent in this
//! port and still a placeholder at the time of this port, so it is taken as
//! an injected seam (see [`RunDeployFlow`]) rather than called directly.

use std::path::Path;
use std::sync::Arc;

use futures::future::BoxFuture;

use crate::SetupResult;
use crate::project_resolution::DeployOperationOptions;
use crate::prompter::{PromptOption, Prompter, SelectCommon, SingleSelectOptions};
use crate::registry_setup::protocol::{RegistrySetupCompletion, RegistrySetupFact};
use crate::step::Signal;

/// Result of running the deploy flow from inside a registry session (eve's
/// `runDeployFlow`'s `{ kind: "deployed" | ... }` union, narrowed to the one
/// distinction this call site branches on).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeployFlowOutcome {
    Deployed,
    NotDeployed,
}

/// Inputs to one `runDeployFlow` call from this session.
pub struct RunDeployFlowInput<'a> {
    pub app_root: &'a Path,
    pub prompter: &'a dyn Prompter,
    pub signal: Signal,
}

/// Runs the deploy flow (eve `runDeployFlow`, `#setup/flows/deploy.ts`;
/// `crate::flows::deploy` was still a placeholder at the time of this port).
pub type RunDeployFlow = Arc<
    dyn for<'a> Fn(RunDeployFlowInput<'a>) -> BoxFuture<'a, SetupResult<DeployFlowOutcome>>
        + Send
        + Sync,
>;

/// Reads deployment state for the app root (eve `detectDeployment`,
/// `#setup/project-resolution.ts`; already ported at
/// [`crate::project_resolution::detect_deployment`]).
pub type DetectDeployment = Arc<
    dyn for<'a> Fn(
            &'a Path,
            &'a DeployOperationOptions,
        ) -> BoxFuture<'a, SetupResult<crate::deploy::DeploymentInfo>>
        + Send
        + Sync,
>;

/// Dependencies for [`RegistrySession::continue_after_install`] (eve `RegistrySessionDeps`).
#[derive(Clone)]
pub struct RegistrySessionDeps {
    pub detect_deployment: DetectDeployment,
    pub run_deploy_flow: RunDeployFlow,
}

impl RegistrySessionDeps {
    /// The real dependencies: `detect_deployment` wired to
    /// [`crate::project_resolution::detect_deployment`]; `run_deploy_flow`
    /// must still be supplied by the caller until `crate::flows::deploy` lands.
    pub fn new(run_deploy_flow: RunDeployFlow) -> Self {
        Self {
            detect_deployment: Arc::new(|path, options| {
                Box::pin(crate::project_resolution::detect_deployment(path, options))
            }),
            run_deploy_flow,
        }
    }
}

/// One installed item's accumulated output and reported facts (eve
/// `RegistrySessionItemResult`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegistrySessionItemResult {
    pub title: String,
    pub facts: Vec<RegistrySetupFact>,
    pub output: Vec<String>,
}

/// An item the user chose to skip after its installation could not complete
/// (eve `RegistrySessionItemFailure`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegistrySessionItemFailure {
    pub title: String,
    pub message: String,
}

/// Every item outcome, in installation order (eve `RegistrySessionOutcome`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistrySessionOutcome {
    Installed(RegistrySessionItemResult),
    Failed(RegistrySessionItemFailure),
    Cancelled { title: String },
}

/// Whether the session deployed to production as part of its wrap-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrySessionDeployed {
    Production,
}

/// The finished (or settled-so-far) state of one `/add` session (eve `RegistrySessionResult`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegistrySessionResult {
    pub items: Vec<RegistrySessionItemResult>,
    /// Installation failures retained when a user skips an item.
    pub failures: Vec<RegistrySessionItemFailure>,
    /// Every item outcome, present once any outcome besides `installed` occurred.
    pub outcomes: Option<Vec<RegistrySessionOutcome>>,
    /// Setup stopped outside an individual item after preserving settled results.
    pub cancelled: bool,
    pub deployed: Option<RegistrySessionDeployed>,
}

/// Owns the accumulated output and deployment decision for one `/add`
/// session (eve `createRegistrySession`).
pub struct RegistrySession {
    deps: RegistrySessionDeps,
    outcomes: Vec<RegistrySessionOutcome>,
    deployment_required: bool,
}

impl RegistrySession {
    pub fn new(deps: RegistrySessionDeps) -> Self {
        Self {
            deps,
            outcomes: Vec::new(),
            deployment_required: false,
        }
    }

    pub fn add(
        &mut self,
        title: impl Into<String>,
        output: Vec<String>,
        setup: Option<RegistrySetupCompletion>,
    ) {
        let setup = setup.unwrap_or_default();
        self.deployment_required |= setup.deployment_required;
        self.outcomes.push(RegistrySessionOutcome::Installed(
            RegistrySessionItemResult {
                title: title.into(),
                facts: setup.facts,
                output,
            },
        ));
    }

    pub fn add_failure(&mut self, title: impl Into<String>, message: impl Into<String>) {
        self.outcomes
            .push(RegistrySessionOutcome::Failed(RegistrySessionItemFailure {
                title: title.into(),
                message: message.into(),
            }));
    }

    pub fn add_cancellation(&mut self, title: impl Into<String>) {
        self.outcomes.push(RegistrySessionOutcome::Cancelled {
            title: title.into(),
        });
    }

    pub fn result(&self, deployed: Option<RegistrySessionDeployed>) -> RegistrySessionResult {
        let items = self
            .outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                RegistrySessionOutcome::Installed(result) => Some(result.clone()),
                _ => None,
            })
            .collect();
        let failures = self
            .outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                RegistrySessionOutcome::Failed(failure) => Some(failure.clone()),
                _ => None,
            })
            .collect();
        let outcomes = self
            .outcomes
            .iter()
            .any(|outcome| !matches!(outcome, RegistrySessionOutcome::Installed(_)))
            .then(|| self.outcomes.clone());
        RegistrySessionResult {
            items,
            failures,
            outcomes,
            cancelled: false,
            deployed,
        }
    }

    /// Offers to deploy once any installed item requires it, then returns the
    /// final session result (eve `continueAfterInstall`).
    pub async fn continue_after_install(
        &self,
        app_root: &Path,
        prompter: &dyn Prompter,
        signal: Signal,
    ) -> SetupResult<RegistrySessionResult> {
        if !self.deployment_required {
            return Ok(self.result(None));
        }

        let deployment = (self.deps.detect_deployment)(
            app_root,
            &DeployOperationOptions {
                signal: signal.clone(),
                ..DeployOperationOptions::default()
            },
        )
        .await?;
        let can_deploy = matches!(
            deployment.state,
            crate::deploy::DeployState::Linked | crate::deploy::DeployState::Deployed
        );
        prompter.replace_content(None);
        loop {
            let mut options = Vec::new();
            if can_deploy {
                options.push(PromptOption::new("deploy", "Deploy"));
            }
            options.push(PromptOption::new("finish", "Start chatting"));
            let action = prompter
                .select(SingleSelectOptions {
                    common: SelectCommon {
                        message: "What would you like to do next?".to_string(),
                        options,
                        ..SelectCommon::default()
                    },
                    initial_value: Some("finish".to_string()),
                    ..SingleSelectOptions::default()
                })
                .await?;
            if action == "finish" {
                return Ok(self.result(None));
            }

            let confirmed = prompter
                .select(SingleSelectOptions {
                    common: SelectCommon {
                        message: "Deploy to prod?".to_string(),
                        options: vec![
                            PromptOption::new("yes", "Yes"),
                            PromptOption::new("back", "Back"),
                        ],
                        ..SelectCommon::default()
                    },
                    initial_value: Some("yes".to_string()),
                    ..SingleSelectOptions::default()
                })
                .await?;
            if confirmed == "back" {
                continue;
            }

            let outcome = (self.deps.run_deploy_flow)(RunDeployFlowInput {
                app_root,
                prompter,
                signal: signal.clone(),
            })
            .await?;
            return Ok(self.result(match outcome {
                DeployFlowOutcome::Deployed => Some(RegistrySessionDeployed::Production),
                DeployFlowOutcome::NotDeployed => None,
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::{
        AcknowledgeOptions, EditableSelectOptions, EditableSelectResult, MultiSelectOptions,
        NoteTone, PasswordOptions, PrompterLog, TextOptions,
    };
    use async_trait::async_trait;
    use std::sync::Mutex;

    struct StubLog;
    impl PrompterLog for StubLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
    }

    struct StubPrompter {
        log: StubLog,
        selections: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl Prompter for StubPrompter {
        async fn text(&self, _opts: TextOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn password(&self, _opts: PasswordOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
            let mut selections = self.selections.lock().unwrap();
            if selections.is_empty() {
                panic!("no more scripted selections for {}", opts.common.message);
            }
            Ok(selections.remove(0))
        }
        async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            unreachable!()
        }
        async fn select_editable(
            &self,
            _opts: EditableSelectOptions,
        ) -> SetupResult<Option<EditableSelectResult>> {
            Ok(None)
        }
        async fn acknowledge(&self, _opts: AcknowledgeOptions) -> SetupResult<()> {
            Ok(())
        }
        fn note(&self, _message: &str, _title: Option<&str>, _tone: NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}
        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    fn deps_without_deploy() -> RegistrySessionDeps {
        RegistrySessionDeps::new(Arc::new(|_input| {
            Box::pin(async { Ok(DeployFlowOutcome::NotDeployed) })
        }))
    }

    #[test]
    fn reports_installed_items_and_failures_separately() {
        let mut session = RegistrySession::new(deps_without_deploy());
        session.add("Linear", vec!["installed".to_string()], None);
        session.add_failure("GitHub", "network error");
        session.add_cancellation("Slack");
        let result = session.result(None);
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].title, "Linear");
        assert_eq!(result.failures.len(), 1);
        assert_eq!(result.failures[0].message, "network error");
        assert_eq!(result.outcomes.expect("outcomes present").len(), 3);
    }

    #[test]
    fn omits_outcomes_when_every_item_installed_cleanly() {
        let mut session = RegistrySession::new(deps_without_deploy());
        session.add("Linear", vec![], None);
        assert_eq!(session.result(None).outcomes, None);
    }

    #[tokio::test]
    async fn skips_the_deploy_offer_when_nothing_requires_it() {
        let session = RegistrySession::new(deps_without_deploy());
        let prompter = StubPrompter {
            log: StubLog,
            selections: Mutex::new(Vec::new()),
        };
        let result = session
            .continue_after_install(Path::new("/tmp/app"), &prompter, Signal::none())
            .await
            .expect("result");
        assert_eq!(result.deployed, None);
    }

    #[tokio::test]
    async fn finishing_without_deploying_reports_no_deployment() {
        let mut session = RegistrySession::new(deps_without_deploy());
        session.add(
            "Linear",
            vec![],
            Some(RegistrySetupCompletion {
                facts: vec![],
                deployment_required: true,
            }),
        );
        let dir = tempfile::tempdir().expect("tempdir");
        let prompter = StubPrompter {
            log: StubLog,
            selections: Mutex::new(vec!["finish".to_string()]),
        };
        let result = session
            .continue_after_install(dir.path(), &prompter, Signal::none())
            .await
            .expect("result");
        assert_eq!(result.deployed, None);
    }

    #[tokio::test]
    async fn deploying_after_confirmation_reports_production() {
        let mut session = RegistrySession::new(RegistrySessionDeps::new(Arc::new(|_input| {
            Box::pin(async { Ok(DeployFlowOutcome::Deployed) })
        })));
        session.add(
            "Linear",
            vec![],
            Some(RegistrySetupCompletion {
                facts: vec![],
                deployment_required: true,
            }),
        );
        let dir = tempfile::tempdir().expect("tempdir");
        let prompter = StubPrompter {
            log: StubLog,
            selections: Mutex::new(vec!["deploy".to_string(), "yes".to_string()]),
        };
        let result = session
            .continue_after_install(dir.path(), &prompter, Signal::none())
            .await
            .expect("result");
        assert_eq!(result.deployed, Some(RegistrySessionDeployed::Production));
    }

    #[tokio::test]
    async fn going_back_from_the_deploy_confirmation_re_asks_the_first_question() {
        let mut session = RegistrySession::new(RegistrySessionDeps::new(Arc::new(|_input| {
            Box::pin(async { Ok(DeployFlowOutcome::Deployed) })
        })));
        session.add(
            "Linear",
            vec![],
            Some(RegistrySetupCompletion {
                facts: vec![],
                deployment_required: true,
            }),
        );
        let dir = tempfile::tempdir().expect("tempdir");
        let prompter = StubPrompter {
            log: StubLog,
            selections: Mutex::new(vec![
                "deploy".to_string(),
                "back".to_string(),
                "finish".to_string(),
            ]),
        };
        let result = session
            .continue_after_install(dir.path(), &prompter, Signal::none())
            .await
            .expect("result");
        assert_eq!(result.deployed, None);
    }
}
