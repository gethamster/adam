//! Setup-integration lifecycle contracts (eve `setup/integrations/types.ts`).
//!
//! eve's `SetupPrepareContext.resolveVercelProject` resolves a linked Vercel
//! project by REST call; adam has no such API; the resolver here
//! ([`ResolveDeployTarget`]) resolves the agent's linked
//! [`crate::deploy::DeployResolution`] instead (`shared::project`'s
//! `resolve_integration_deploy_target`, ported from
//! `integrations/shared/vercel-project.ts`).
//!
//! eve's `SetupPresenter` is `Pick<Prompter, "log" | "note"> & { nextSteps,
//! beginExternalAction }`. Rust cannot express a structural pick of a trait, so
//! [`SetupPresenter`] is its own object-safe trait;
//! [`crate::integrations::shared::ui::SetupPresenterImpl`] implements it over a `Prompter`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::ask::SharedAsker;
use crate::deploy::DeployResolution;
use crate::prompter::{NoteTone, PrompterLog};
use crate::registry_setup::protocol::RegistrySetupCompletion;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

use super::shared::environment::IntegrationSetupEnvironment;

/// A boxed future, the shape every async seam in this tier returns (there is
/// no `async fn` in a trait object yet without `async-trait`, and these seams
/// are stored as `Arc<dyn Fn>` values rather than trait methods).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Resolves the deploy target an integration needs before it can apply (eve
/// `SetupPrepareContext.resolveVercelProject`).
pub type ResolveDeployTarget =
    Arc<dyn Fn(String) -> BoxFuture<'static, SetupResult<DeployResolution>> + Send + Sync>;

/// An in-progress human action (browser sign-in, device code) a driver can
/// mark complete out of band (eve `SetupExternalAction`).
pub trait SetupExternalAction: Send + Sync {
    fn complete(&self);
}

/// An external action that is already complete, for non-interactive presenters.
pub struct NoopExternalAction;

impl SetupExternalAction for NoopExternalAction {
    fn complete(&self) {}
}

/// What [`SetupPresenter::begin_external_action`] takes (eve's inline
/// `beginExternalAction` input object).
#[derive(Debug, Clone)]
pub struct ExternalActionInput {
    pub url: String,
    pub user_code: Option<String>,
    pub message: String,
}

/// The presentation surface an integration setup writes to: eve's
/// `Pick<Prompter, "log" | "note"> & { nextSteps, beginExternalAction }`.
pub trait SetupPresenter: Send + Sync {
    fn log(&self) -> &dyn PrompterLog;
    fn note(&self, message: &str, title: Option<&str>, tone: NoteTone);
    /// Renders a "Next steps" note when `lines` is non-empty.
    fn next_steps(&self, lines: &[String]);
    fn begin_external_action(&self, input: ExternalActionInput) -> Box<dyn SetupExternalAction>;
}

/// Read-only inputs to an integration's `prepare` phase (eve
/// `SetupPrepareContext`).
pub struct SetupPrepareContext {
    /// Selected agent project where authored files are changed.
    pub app_root: std::path::PathBuf,
    /// Project root for shared dependencies and environment files.
    pub project_root: std::path::PathBuf,
    pub asker: SharedAsker,
    pub environment: IntegrationSetupEnvironment,
    pub presenter: Arc<dyn SetupPresenter>,
    pub resolve_deploy_target: ResolveDeployTarget,
    pub signal: Signal,
    pub force: bool,
}

/// Read-only inputs to an integration's `apply` phase (eve
/// `SetupApplyContext`).
pub struct SetupApplyContext {
    /// Selected agent project where authored files are changed.
    pub app_root: std::path::PathBuf,
    /// Project root for shared dependencies and environment files.
    pub project_root: std::path::PathBuf,
    pub presenter: Arc<dyn SetupPresenter>,
    pub signal: Signal,
    pub force: bool,
}

/// What running one integration setup produced (eve `IntegrationSetupResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntegrationSetupResult {
    Done(RegistrySetupCompletion),
    Cancelled,
}

/// Both lifecycle contexts, bundled the way
/// [`crate::integrations::shared::ui::create_setup_contexts`] builds them and
/// [`SetupIntegration::run`] takes them.
pub struct SetupContexts {
    pub prepare: SetupPrepareContext,
    pub apply: SetupApplyContext,
}

/// Describes the detected environment for the picker (an integration's optional one-line
/// annotation, e.g. "already configured").
pub type DescribeEnvironmentFn = Arc<dyn Fn(&IntegrationSetupEnvironment) -> String + Send + Sync>;

/// One registered, runnable integration setup (eve `SetupIntegration`).
///
/// eve captures a private `Plan` type per integration behind a closure
/// (`defineSetupIntegration`); Rust cannot erase a generic behind a
/// non-generic trait object without boxing the plan, so [`define_setup_integration`]
/// does exactly that: it takes the `prepare`/`apply` pair and returns a
/// [`SetupIntegration`] whose `run` method owns the boxed plan for the
/// duration of one call.
pub struct SetupIntegration {
    pub kind: &'static str,
    pub label: &'static str,
    pub hint: Option<&'static str>,
    describe_environment: Option<DescribeEnvironmentFn>,
    run: Arc<
        dyn Fn(SetupContexts) -> BoxFuture<'static, SetupResult<IntegrationSetupResult>>
            + Send
            + Sync,
    >,
}

impl std::fmt::Debug for SetupIntegration {
    /// The closures this holds (`describe_environment`, `run`) are not `Debug`; this prints the
    /// identity fields only, which is all `{:?}` call sites in this crate need.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SetupIntegration")
            .field("kind", &self.kind)
            .field("label", &self.label)
            .field("hint", &self.hint)
            .finish_non_exhaustive()
    }
}

impl SetupIntegration {
    pub fn describe_environment(
        &self,
        environment: &IntegrationSetupEnvironment,
    ) -> Option<String> {
        self.describe_environment
            .as_ref()
            .map(|describe| describe(environment))
    }

    /// Runs `prepare` then `apply`, folding [`SetupError::Cancelled`] into
    /// [`IntegrationSetupResult::Cancelled`] (eve `defineSetupIntegration`'s
    /// `run`).
    pub async fn run(&self, contexts: SetupContexts) -> SetupResult<IntegrationSetupResult> {
        (self.run)(contexts).await
    }
}

/// Captures one integration's private plan type behind an executable lifecycle
/// (eve `defineSetupIntegration`).
pub fn define_setup_integration<Plan, Prepare, PrepareFut, Apply, ApplyFut>(
    kind: &'static str,
    label: &'static str,
    hint: Option<&'static str>,
    describe_environment: Option<DescribeEnvironmentFn>,
    prepare: Prepare,
    apply: Apply,
) -> SetupIntegration
where
    Plan: Send + 'static,
    Prepare: Fn(SetupPrepareContext) -> PrepareFut + Send + Sync + 'static,
    PrepareFut: Future<Output = SetupResult<Plan>> + Send + 'static,
    Apply: Fn(Plan, SetupApplyContext) -> ApplyFut + Send + Sync + 'static,
    ApplyFut: Future<Output = SetupResult<RegistrySetupCompletion>> + Send + 'static,
{
    let prepare = Arc::new(prepare);
    let apply = Arc::new(apply);
    SetupIntegration {
        kind,
        label,
        hint,
        describe_environment,
        run: Arc::new(move |contexts: SetupContexts| {
            let prepare = Arc::clone(&prepare);
            let apply = Arc::clone(&apply);
            Box::pin(async move {
                match prepare(contexts.prepare).await {
                    Ok(plan) => match apply(plan, contexts.apply).await {
                        Ok(completion) => Ok(IntegrationSetupResult::Done(completion)),
                        Err(SetupError::Cancelled) => Ok(IntegrationSetupResult::Cancelled),
                        Err(error) => Err(error),
                    },
                    Err(SetupError::Cancelled) => Ok(IntegrationSetupResult::Cancelled),
                    Err(error) => Err(error),
                }
            })
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::{Question, headless_asker};
    use crate::prompter::PlainPrompter;
    use crate::registry_setup::protocol::RegistrySetupFact;

    fn contexts() -> SetupContexts {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let presenter: Arc<dyn SetupPresenter> = Arc::new(
            super::super::shared::ui::SetupPresenterImpl::new(Arc::new(plain), None),
        );
        let asker = headless_asker();
        let environment = IntegrationSetupEnvironment::available(DeployResolution::Unresolved);
        let resolve_deploy_target: ResolveDeployTarget =
            Arc::new(|_kind| Box::pin(async { Ok(DeployResolution::Unresolved) }));
        let apply = SetupApplyContext {
            app_root: "/project".into(),
            project_root: "/project".into(),
            presenter: Arc::clone(&presenter),
            signal: Signal::none(),
            force: false,
        };
        let prepare = SetupPrepareContext {
            app_root: "/project".into(),
            project_root: "/project".into(),
            asker,
            environment,
            presenter,
            resolve_deploy_target,
            signal: Signal::none(),
            force: false,
        };
        SetupContexts { prepare, apply }
    }

    #[tokio::test]
    async fn folds_prepare_cancellation_into_a_cancelled_result() {
        let integration = define_setup_integration::<(), _, _, _, _>(
            "demo",
            "Demo",
            None,
            None,
            |_ctx| async { Err(SetupError::Cancelled) },
            |_plan, _ctx| async { unreachable!("apply should not run") },
        );
        let result = integration.run(contexts()).await.expect("runs");
        assert_eq!(result, IntegrationSetupResult::Cancelled);
    }

    #[tokio::test]
    async fn folds_apply_cancellation_into_a_cancelled_result() {
        let integration = define_setup_integration(
            "demo",
            "Demo",
            None,
            None,
            |_ctx| async { Ok(()) },
            |_plan, _ctx| async { Err(SetupError::Cancelled) },
        );
        let result = integration.run(contexts()).await.expect("runs");
        assert_eq!(result, IntegrationSetupResult::Cancelled);
    }

    #[tokio::test]
    async fn returns_the_apply_completion_on_success() {
        let integration = define_setup_integration(
            "demo",
            "Demo",
            None,
            None,
            |_ctx| async { Ok(()) },
            |(), _ctx| async {
                Ok(RegistrySetupCompletion {
                    facts: vec![RegistrySetupFact {
                        label: "Webhook".into(),
                        value: "https://example.com".into(),
                        kind: None,
                    }],
                    deployment_required: false,
                })
            },
        );
        let result = integration.run(contexts()).await.expect("runs");
        match result {
            IntegrationSetupResult::Done(completion) => {
                assert_eq!(completion.facts.len(), 1);
            }
            IntegrationSetupResult::Cancelled => panic!("expected completion"),
        }
    }

    #[tokio::test]
    async fn propagates_a_non_cancellation_error() {
        let integration = define_setup_integration::<(), _, _, _, _>(
            "demo",
            "Demo",
            None,
            None,
            |_ctx| async { Err(SetupError::message("boom")) },
            |_plan, _ctx| async { unreachable!("apply should not run") },
        );
        let error = integration.run(contexts()).await.expect_err("fails");
        assert!(matches!(error, SetupError::Message(message) if message == "boom"));
    }

    #[test]
    fn resolves_the_question_type_by_key() {
        // Sanity import check: `Question` stays reachable from this module's
        // test surface for the asker used above.
        let _question = Question::text("demo", "Demo?");
    }
}
