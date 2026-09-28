//! 1:1 ports of eve's `cli/dev/tui/tui-prompter.test.ts`.
//!
//! eve's `fakeRenderer` becomes [`Recorder`]: a [`SetupFlowRenderer`] that records every request
//! and answers from a script, driven through the adapter's own [`serve_prompter`].
//!
//! Two eve cases have no adam port, both because [`adam_setup::prompter::PromptOption::value`] is
//! a plain `String` with no separate typed-value/string-key layer (see
//! `round_trips_option_values_through_the_panels_string_keys`'s doc comment):
//! - "keeps values distinct when their string representations collide" — eve's panel keys
//!   options by the string form of a typed value (so a numeric `1` and a string `"1"` need
//!   distinct `option-N` keys to stay apart); adam's option value already is that string, so two
//!   options with the same string value are the same option — there is nothing left to collide.
//! - "encodes replacement rows for an in-place search action" — exercises `searchAction.load`,
//!   eve's live-search-replaces-results hook. Its only caller anywhere in eve is
//!   `setup/vercel-project.ts`'s Vercel-project picker, whose whole `pickProject`
//!   search/spinner/selection cluster `docs/TEST-PARITY.md`'s `setup/vercel-project.test.ts` row
//!   already determined is Vercel-specific and adapted (adam is self-hosted, with no Vercel
//!   project-search backend to build a `load` hook against). This is the same by-design gap, not
//!   a separate one: [`adam_setup::prompter::SearchAction`] has no other consumer that would need
//!   `load`, so adding it here would be a feature with no real caller.

use std::sync::Mutex;

use adam_setup::cli::ChannelSetupAction;
use adam_setup::prompter::SearchAction;
use adam_tui::model_picker::{ModelSettingsRequest, ModelSettingsResult};
use adam_tui::provider_picker::{ProviderPickerChoice, ProviderPickerRequest};
use adam_tui::setup_flow::{NavigationDirection, SetupFlowInterrupt};

use super::*;

#[derive(Default)]
struct Recorder {
    select_answer: Mutex<Option<SetupSelectResult>>,
    text_answer: Mutex<Option<String>>,
    editable_answer: Mutex<Option<SetupEditableSelectResult>>,
    choice_answer: Mutex<Option<String>>,
    selects: Mutex<Vec<SetupSelectRequest>>,
    texts: Mutex<Vec<(String, bool)>>,
    lines: Mutex<Vec<(String, LineTone)>>,
    statuses: Mutex<Vec<Option<SetupFlowStatus>>>,
    choices: Mutex<Vec<FlowChannelSetupChoiceOptions>>,
}

impl Recorder {
    fn selecting(result: SetupSelectResult) -> Self {
        let recorder = Self::default();
        *recorder.select_answer.lock().expect("lock") = Some(result);
        recorder
    }

    fn chosen(values: &[&str]) -> Self {
        Self::selecting(SetupSelectResult::Chosen(
            values.iter().map(ToString::to_string).collect(),
        ))
    }

    fn last_select(&self) -> SetupSelectRequest {
        self.selects
            .lock()
            .expect("lock")
            .last()
            .cloned()
            .expect("a select was asked")
    }
}

impl SetupFlowRenderer for Recorder {
    fn begin(&self, _title: &str, _indicator: SetupFlowIndicator) {}

    fn set_navigation(&self, _navigation: Option<FlowPlannerNavigation>) {}

    fn end(&self, _preserve_diagnostics: bool) {}

    fn read_select<'a>(&'a self, request: SetupSelectRequest) -> FlowFuture<'a, SetupSelectResult> {
        self.selects.lock().expect("lock").push(request);
        let answer = self
            .select_answer
            .lock()
            .expect("lock")
            .clone()
            .unwrap_or(SetupSelectResult::Chosen(Vec::new()));
        Box::pin(std::future::ready(answer))
    }

    fn read_editable_select<'a>(
        &'a self,
        _message: String,
        _options: Vec<SetupPanelOption>,
        _initial_value: Option<String>,
        _editable: SetupEditableField,
    ) -> FlowFuture<'a, Option<SetupEditableSelectResult>> {
        Box::pin(std::future::ready(
            self.editable_answer.lock().expect("lock").clone(),
        ))
    }

    fn read_provider_picker<'a>(
        &'a self,
        _request: ProviderPickerRequest,
    ) -> FlowFuture<'a, Option<ProviderPickerChoice>> {
        Box::pin(std::future::ready(None))
    }

    fn read_model_picker<'a>(
        &'a self,
        _request: ModelSettingsRequest,
    ) -> FlowFuture<'a, Option<ModelSettingsResult>> {
        Box::pin(std::future::ready(None))
    }

    fn read_text<'a>(
        &'a self,
        message: String,
        _placeholder: Option<String>,
        _default_value: Option<String>,
        mask: bool,
        _notices: Vec<FlowSelectNotice>,
        _validate: Option<adam_tui::setup_flow::TextValidate>,
    ) -> FlowFuture<'a, Option<String>> {
        self.texts.lock().expect("lock").push((message, mask));
        Box::pin(std::future::ready(
            self.text_answer.lock().expect("lock").clone(),
        ))
    }

    fn read_acknowledge<'a>(&'a self, _message: String, _lines: Vec<String>) -> FlowFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }

    fn read_choice<'a>(
        &'a self,
        options: FlowChannelSetupChoiceOptions,
    ) -> FlowFuture<'a, Option<String>> {
        self.choices.lock().expect("lock").push(options);
        Box::pin(std::future::ready(
            self.choice_answer.lock().expect("lock").clone(),
        ))
    }

    fn set_status(&self, status: Option<SetupFlowStatus>) {
        self.statuses.lock().expect("lock").push(status);
    }

    fn render_line(&self, text: &str, tone: LineTone) {
        self.lines
            .lock()
            .expect("lock")
            .push((text.to_string(), tone));
    }

    fn replace_content(&self, _content: Option<SetupFlowContent>) {}

    fn render_output(&self, _text: &str) {}

    fn wait_for_interrupt(&self, _interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
        Box::pin(std::future::pending())
    }
}

/// Runs `flow` against a fresh adapter served by `renderer`.
async fn drive<T, F, Fut>(renderer: &Recorder, flow: F) -> T
where
    F: FnOnce(Arc<TuiPrompter>) -> Fut,
    Fut: Future<Output = T>,
{
    let (prompter, calls) = TuiPrompter::concrete();
    serve_prompter(renderer, calls, flow(prompter)).await
}

fn option(value: &str, label: &str) -> PromptOption {
    PromptOption::new(value, label)
}

fn single(message: &str, options: Vec<PromptOption>) -> SingleSelectOptions {
    SingleSelectOptions {
        common: SelectCommon {
            message: message.to_string(),
            options,
            ..SelectCommon::default()
        },
        ..SingleSelectOptions::default()
    }
}

fn multi(message: &str, options: Vec<PromptOption>) -> MultiSelectOptions {
    MultiSelectOptions {
        common: SelectCommon {
            message: message.to_string(),
            options,
            ..SelectCommon::default()
        },
        ..MultiSelectOptions::default()
    }
}

/// "round-trips non-string option values through the panel's string keys"
///
/// Adapted: adam's prompt options carry string values, so there is no `option-N` codec; the
/// panel's key is the value itself, and a yes/no question's `"true"` comes back as `"true"`.
#[tokio::test]
async fn round_trips_option_values_through_the_panels_string_keys() {
    let renderer = Recorder::chosen(&["true"]);
    let picked = drive(&renderer, |prompter| async move {
        prompter
            .select(single(
                "Deploy this agent to Vercel?",
                vec![option("true", "Yes"), option("false", "No")],
            ))
            .await
    })
    .await;
    assert_eq!(picked.expect("picked"), "true");
    assert!(matches!(
        renderer.last_select(),
        SetupSelectRequest::Single {
            layout: SingleSelectLayout::Single,
            ..
        }
    ));
}

/// "forwards question-level descriptions and metadata to the panel"
#[tokio::test]
async fn forwards_question_level_descriptions_and_metadata_to_the_panel() {
    let renderer = Recorder::chosen(&["add"]);
    drive(&renderer, |prompter| async move {
        let mut opts = single(
            "extension/agent-browser",
            vec![option("add", "Add to project")],
        );
        opts.common.description = Some("Add browser automation tools to an eve agent.".into());
        opts.common.metadata = vec![adam_setup::prompter::SelectMetadata {
            label: "Source".into(),
            value: "Official eve registry".into(),
        }];
        prompter.select(opts).await
    })
    .await
    .expect("picked");
    let SetupSelectRequest::Single { base, .. } = renderer.last_select() else {
        panic!("expected a single select");
    };
    assert_eq!(
        base.description.as_deref(),
        Some("Add browser automation tools to an eve agent.")
    );
    assert_eq!(
        base.metadata,
        vec![FlowSelectMetadata {
            label: "Source".into(),
            value: "Official eve registry".into(),
        }]
    );
}

fn search_action() -> SearchAction {
    SearchAction {
        label: Arc::new(|query: &str| format!("Search for '{query}'")),
        value: Arc::new(|query: &str| format!("search:{query}")),
    }
}

/// "maps a searchable action back to its typed value"
#[tokio::test]
async fn maps_a_searchable_action_back_to_its_typed_value() {
    let renderer = Recorder::chosen(&[&adam_tui::setup_selection_input::search_action_value(
        "older-agent",
    )]);
    let picked = drive(&renderer, |prompter| async move {
        let mut opts = single(
            "Project to link",
            vec![option("prj_recent", "recent-agent")],
        );
        opts.common.search = true;
        opts.common.hint_layout = Some(HintLayout::Inline);
        opts.search_action = Some(search_action());
        prompter.select(opts).await
    })
    .await;
    assert_eq!(picked.expect("picked"), "search:older-agent");
    let SetupSelectRequest::Search {
        task_list_layout,
        search_action,
        ..
    } = renderer.last_select()
    else {
        panic!("expected a searchable select");
    };
    assert!(task_list_layout, "inline hints are the task-list layout");
    assert_eq!(
        search_action.expect("search action").label,
        "Search for '{query}'"
    );
}

/// "returns the marked set from a multi-select"
#[tokio::test]
async fn returns_the_marked_set_from_a_multi_select() {
    let renderer = Recorder::chosen(&["web", "slack"]);
    let picked = drive(&renderer, |prompter| async move {
        prompter
            .select_many(multi(
                "Select channels",
                vec![option("web", "Web Chat"), option("slack", "Slack")],
            ))
            .await
    })
    .await;
    assert_eq!(picked.expect("picked"), vec!["web", "slack"]);
    assert!(matches!(
        renderer.last_select(),
        SetupSelectRequest::Multi {
            required: false,
            ..
        }
    ));
}

/// "maps a searchable multi-select's stacked hints to stable checklist cards"
#[tokio::test]
async fn maps_a_searchable_multi_selects_stacked_hints_to_stable_checklist_cards() {
    let renderer = Recorder::chosen(&["web"]);
    let picked = drive(&renderer, |prompter| async move {
        let mut opts = multi(
            "Select channels",
            vec![option("web", "Web Chat").hint("A built-in chat UI")],
        );
        opts.common.search = true;
        opts.common.hint_layout = Some(HintLayout::Stacked);
        prompter.select_many(opts).await
    })
    .await;
    assert_eq!(picked.expect("picked"), vec!["web"]);
    assert!(matches!(
        renderer.last_select(),
        SetupSelectRequest::SearchableMulti {
            stacked_layout: true,
            ..
        }
    ));
}

/// "returns decoded selections with a planner navigation request"
#[tokio::test]
async fn returns_decoded_selections_with_a_planner_navigation_request() {
    let renderer = Recorder::selecting(SetupSelectResult::Navigate {
        direction: NavigationDirection::Forward,
        values: vec!["slack".into()],
    });
    let result = drive(&renderer, |prompter| async move {
        prompter
            .select_many(multi(
                "Select channels",
                vec![option("web", "Web Chat"), option("slack", "Slack")],
            ))
            .await
    })
    .await;
    let Err(SetupError::PlannerNavigation(request)) = result else {
        panic!("expected a planner navigation, got {result:?}");
    };
    assert_eq!(request.direction, PlannerDirection::Forward);
    assert_eq!(request.values, vec!["slack"]);
}

/// "round-trips an inline-edited select value"
#[tokio::test]
async fn round_trips_an_inline_edited_select_value() {
    let renderer = Recorder::default();
    *renderer.editable_answer.lock().expect("lock") = Some(SetupEditableSelectResult::Edited {
        value: "new".into(),
        text: "custom-name".into(),
    });
    let result = drive(&renderer, |prompter| async move {
        prompter
            .select_editable(EditableSelectOptions {
                single: single(
                    "Vercel project",
                    vec![
                        option("new", "Create a new project"),
                        option("link", "Link an existing project"),
                    ],
                ),
                editable_value: "new".into(),
                editable_default: "weather-agent".into(),
                format_hint: Arc::new(|value: &str| format!("Name: {value}")),
                validate: None,
            })
            .await
    })
    .await;
    assert_eq!(
        result.expect("answered"),
        Some(EditableSelectResult::Edited {
            value: "new".into(),
            text: "custom-name".into(),
        })
    );
}

/// "throws WizardCancelledError when a panel is cancelled"
#[tokio::test]
async fn throws_wizard_cancelled_error_when_a_panel_is_cancelled() {
    let renderer = Recorder::selecting(SetupSelectResult::Cancelled);
    let (select, text) = drive(&renderer, |prompter| async move {
        let select = prompter
            .select(single("Pick", vec![option("a", "A")]))
            .await;
        let text = prompter.text(TextOptions::new("Name")).await;
        (select, text)
    })
    .await;
    assert!(matches!(select, Err(SetupError::Cancelled)));
    assert!(matches!(text, Err(SetupError::Cancelled)));
}

/// "masks passwords through the text panel"
#[tokio::test]
async fn masks_passwords_through_the_text_panel() {
    let renderer = Recorder::default();
    *renderer.text_answer.lock().expect("lock") = Some("secret".into());
    let secret = drive(&renderer, |prompter| async move {
        prompter
            .password(PasswordOptions {
                message: "API key".into(),
                validate: None,
            })
            .await
    })
    .await;
    assert_eq!(secret.expect("secret"), "secret");
    assert_eq!(
        renderer.texts.lock().expect("lock").as_slice(),
        &[("API key".to_string(), true)]
    );
}

/// "maps the log surface onto flow lines and the ephemeral status"
#[tokio::test]
async fn maps_the_log_surface_onto_flow_lines_and_the_ephemeral_status() {
    let renderer = Recorder::default();
    drive(&renderer, |prompter| async move {
        prompter.log().message("checking");
        prompter.log().success("done");
        prompter.log().warning("careful");
        prompter.note("collision", Some("Heads up"), NoteTone::Warning);

        let spinner = prompter
            .log()
            .spinner("Checking the project…", SetupSpinnerIntent::Progress);
        spinner.stop();
        spinner.stop();
    })
    .await;

    let lines = renderer.lines.lock().expect("lock").clone();
    for expected in [
        ("checking", LineTone::Info),
        ("done", LineTone::Success),
        ("careful", LineTone::Warning),
        ("Heads up", LineTone::Warning),
        ("collision", LineTone::Warning),
    ] {
        assert!(
            lines.contains(&(expected.0.to_string(), expected.1)),
            "{expected:?} in {lines:?}"
        );
    }
    assert_eq!(
        renderer.statuses.lock().expect("lock").as_slice(),
        &[
            Some(SetupFlowStatus::Working("Checking the project…".into())),
            None
        ]
    );
}

/// "keeps concurrent choices on the interaction surface, not the log"
///
/// `awaitChoice` is a prompter capability; adam's `PrompterLog` has no such member.
#[tokio::test]
async fn keeps_concurrent_choices_on_the_interaction_surface_not_the_log() {
    let renderer = Recorder::default();
    *renderer.choice_answer.lock().expect("lock") = Some("retry".into());
    let choice = drive(&renderer, |prompter| async move {
        let await_choice = prompter.await_choice();
        let handle = await_choice(ChannelSetupChoiceOptions {
            status: "Creating a Slackbot...".into(),
            context: "Waiting for browser setup".into(),
            actions: vec![ChannelSetupAction {
                value: "retry".into(),
                label: "Try again".into(),
            }],
        });
        handle.choice.await
    })
    .await;
    assert_eq!(choice.expect("answered"), Some("retry".into()));
    assert_eq!(
        renderer.choices.lock().expect("lock").as_slice(),
        &[FlowChannelSetupChoiceOptions {
            context: "Waiting for browser setup".into(),
            actions: vec![FlowChannelSetupAction {
                value: "retry".into(),
                label: "Try again".into(),
            }],
        }]
    );
    assert_eq!(
        renderer.statuses.lock().expect("lock").as_slice(),
        &[Some(SetupFlowStatus::Working(
            "Creating a Slackbot...".into()
        ))]
    );
    assert!(renderer.lines.lock().expect("lock").is_empty());
}
