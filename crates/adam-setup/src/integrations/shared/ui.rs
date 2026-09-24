//! Builds the presenter and lifecycle contexts every integration setup runs
//! against (eve `setup/integrations/shared/ui.ts`).

use std::path::PathBuf;
use std::sync::Arc;

use crate::ask::SharedAsker;
use crate::prompter::{NoteTone, Prompter, PrompterLog};
use crate::step::Signal;

use super::super::types::{
    ExternalActionInput, NoopExternalAction, ResolveDeployTarget, SetupApplyContext, SetupContexts,
    SetupExternalAction, SetupPrepareContext, SetupPresenter,
};
use super::environment::IntegrationSetupEnvironment;

/// A caller-supplied factory for [`SetupExternalAction`] (eve's optional
/// `beginExternalAction` parameter).
pub type BeginExternalAction =
    Arc<dyn Fn(ExternalActionInput) -> Box<dyn SetupExternalAction> + Send + Sync>;

/// The default [`SetupPresenter`]: renders through a [`Prompter`] (eve
/// `createSetupPresenter`'s returned object).
pub struct SetupPresenterImpl {
    prompter: Arc<dyn Prompter>,
    begin_external_action: Option<BeginExternalAction>,
}

impl SetupPresenterImpl {
    pub fn new(
        prompter: Arc<dyn Prompter>,
        begin_external_action: Option<BeginExternalAction>,
    ) -> Self {
        Self {
            prompter,
            begin_external_action,
        }
    }
}

impl SetupPresenter for SetupPresenterImpl {
    fn log(&self) -> &dyn PrompterLog {
        self.prompter.log()
    }

    fn note(&self, message: &str, title: Option<&str>, tone: NoteTone) {
        self.prompter.note(message, title, tone);
    }

    fn next_steps(&self, lines: &[String]) {
        if lines.is_empty() {
            return;
        }
        self.prompter
            .note(&lines.join("\n"), Some("Next steps"), NoteTone::Success);
    }

    fn begin_external_action(&self, input: ExternalActionInput) -> Box<dyn SetupExternalAction> {
        if let Some(begin) = &self.begin_external_action {
            return begin(input);
        }
        self.prompter.log().message(&input.message);
        self.prompter.log().message(&input.url);
        if let Some(user_code) = &input.user_code {
            self.prompter.log().message(&format!("Code: {user_code}"));
        }
        Box::new(NoopExternalAction)
    }
}

struct HeadlessExternalAction {
    emit: Arc<dyn Fn(String) + Send + Sync>,
    id: String,
}

impl SetupExternalAction for HeadlessExternalAction {
    fn complete(&self) {
        (self.emit)(
            crate::setup_answers::HeadlessExternalActionEvent::ExternalActionResolved {
                version: 1,
                id: self.id.clone(),
            }
            .to_line(),
        );
    }
}

/// Builds a headless `beginExternalAction` (eve's non-interactive branch,
/// inlined in `runIntegrationSetupCommand`): announces the action as a
/// blocking NDJSON `external_action` line through `emit`, and its resolution
/// as `external_action_resolved` when the driver calls `.complete()` on the
/// returned handle. `emit` is the injected output sink (production: a line
/// printed to stdout; tests: a line recorded in a `Vec`).
pub fn headless_begin_external_action(
    emit: Arc<dyn Fn(String) + Send + Sync>,
) -> BeginExternalAction {
    let next_id = Arc::new(std::sync::atomic::AtomicU64::new(1));
    Arc::new(move |input: ExternalActionInput| {
        let id = format!(
            "external-action-{}",
            next_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        emit(
            crate::setup_answers::HeadlessExternalActionEvent::ExternalAction {
                version: 1,
                id: id.clone(),
                blocking: true,
                message: input.message,
                url: input.url,
                user_code: input.user_code,
            }
            .to_line(),
        );
        Box::new(HeadlessExternalAction {
            emit: Arc::clone(&emit),
            id,
        }) as Box<dyn SetupExternalAction>
    })
}

/// Builds a [`SetupPresenter`] over a [`Prompter`] (eve `createSetupPresenter`).
pub fn create_setup_presenter(
    prompter: Arc<dyn Prompter>,
    begin_external_action: Option<BeginExternalAction>,
) -> Arc<dyn SetupPresenter> {
    Arc::new(SetupPresenterImpl::new(prompter, begin_external_action))
}

/// Inputs to [`create_setup_contexts`] (eve's inline parameter object).
pub struct CreateSetupContextsInput {
    pub app_root: PathBuf,
    pub project_root: Option<PathBuf>,
    pub asker: SharedAsker,
    pub environment: IntegrationSetupEnvironment,
    pub prompter: Arc<dyn Prompter>,
    pub resolve_deploy_target: ResolveDeployTarget,
    pub signal: Signal,
    pub force: bool,
    pub begin_external_action: Option<BeginExternalAction>,
}

/// Builds the `prepare`/`apply` context pair every integration's [`super::super::types::SetupIntegration::run`]
/// takes (eve `createSetupContexts`).
pub fn create_setup_contexts(input: CreateSetupContextsInput) -> SetupContexts {
    let presenter = create_setup_presenter(input.prompter, input.begin_external_action);
    let project_root = input.project_root.unwrap_or_else(|| input.app_root.clone());
    let apply = SetupApplyContext {
        app_root: input.app_root.clone(),
        project_root: project_root.clone(),
        presenter: Arc::clone(&presenter),
        signal: input.signal.clone(),
        force: input.force,
    };
    let prepare = SetupPrepareContext {
        app_root: input.app_root,
        project_root,
        asker: input.asker,
        environment: input.environment,
        presenter,
        resolve_deploy_target: input.resolve_deploy_target,
        signal: input.signal,
        force: input.force,
    };
    SetupContexts { prepare, apply }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::PlainPrompter;
    use std::sync::Mutex;

    #[test]
    fn renders_next_steps_as_a_note() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        presenter.next_steps(&["Deploy".to_string(), "Open the app".to_string()]);
        let rendered = out.contents();
        assert!(rendered.contains("Deploy"));
        assert!(rendered.contains("Open the app"));
    }

    #[test]
    fn does_not_render_a_note_for_no_next_steps() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        presenter.next_steps(&[]);
        assert!(out.contents().is_empty());
    }

    #[test]
    fn announces_when_an_external_action_begins() {
        let calls: Arc<Mutex<Vec<ExternalActionInput>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let begin: BeginExternalAction = Arc::new(move |input| {
            recorded.lock().unwrap().push(input);
            Box::new(NoopExternalAction)
        });
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), Some(begin));
        presenter.begin_external_action(ExternalActionInput {
            message: "Authorize Photon".to_string(),
            url: "https://example.com/authorize".to_string(),
            user_code: Some("ABCD".to_string()),
        });
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].message, "Authorize Photon");
        assert_eq!(recorded[0].user_code.as_deref(), Some("ABCD"));
    }

    /// Ports eve `integration-setup.test.ts` "marks external actions as
    /// blocking while the command keeps running": a headless run's
    /// `beginExternalAction` used to be wired to nothing (`api::integration_add`
    /// always passed `None`), so this pair was never emitted at all. See
    /// [`crate::setup_answers::tests::external_action_events_pair_by_id`] for
    /// the event-shape half.
    #[test]
    fn headless_begin_external_action_emits_a_blocking_pair() {
        let lines: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&lines);
        let begin = headless_begin_external_action(Arc::new(move |line| {
            recorded.lock().unwrap().push(line);
        }));
        let action = begin(ExternalActionInput {
            message: "Authorize Photon".to_string(),
            url: "https://example.com/device".to_string(),
            user_code: Some("ABCD1234".to_string()),
        });

        let started: serde_json::Value = serde_json::from_str(&lines.lock().unwrap()[0]).unwrap();
        assert_eq!(started["type"], "external_action");
        assert_eq!(started["blocking"], true);
        assert_eq!(started["message"], "Authorize Photon");
        assert_eq!(started["url"], "https://example.com/device");
        assert_eq!(started["userCode"], "ABCD1234");
        let id = started["id"].as_str().unwrap().to_string();

        action.complete();
        let resolved: serde_json::Value = serde_json::from_str(&lines.lock().unwrap()[1]).unwrap();
        assert_eq!(
            resolved,
            serde_json::json!({ "type": "external_action_resolved", "version": 1, "id": id })
        );
    }

    #[test]
    fn falls_back_to_logging_the_challenge_without_a_driver() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        presenter.begin_external_action(ExternalActionInput {
            message: "Authorize Photon".to_string(),
            url: "https://example.com/authorize".to_string(),
            user_code: None,
        });
        let rendered = out.contents();
        assert!(rendered.contains("Authorize Photon"));
        assert!(rendered.contains("https://example.com/authorize"));
    }
}
