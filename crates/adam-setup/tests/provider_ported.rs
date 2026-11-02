//! Ports of eve `setup/flows/provider.test.ts`.
//!
//! eve's picker leads with a project-backed AI Gateway row whose Vercel
//! auth/link recovery loop adam does not have (`adam_setup::flows::provider`'s
//! module doc): adam offers ChatGPT, Claude, the `AI_GATEWAY_API_KEY` rung and
//! "Other providers". Each test quotes the eve title it ports; eve's
//! `ai-gateway-project` assertions map onto the key rung where the case is
//! about the current-provider marking rather than the project itself.
//!
//! The following eve titles are **adapted**: they exercise the Vercel
//! project-link rung and its auth/link recovery loop, which adam does not
//! have at all.
//!
//! - "selects an available linked project without opening the link flow"
//! - "keeps a transiently unavailable project selectable for retry"
//! - "keeps a declined login recoverable from the project row"
//! - "repairs a missing CLI and login in place before linking"
//! - "repairs a link-time Vercel capability and resumes the same link"
//! - "preserves cancellation from the project link flow"
//! - "returns the committed key when interruption races the env write"
//!   (adam's env write has no await point after it starts that observes the
//!   signal, so the race cannot be staged)

use std::sync::Mutex;

use adam_setup::SetupResult;
use adam_setup::credentials::GatewayKeyValidation;
use adam_setup::flows::provider::{
    EXTERNAL_PROVIDER_INSTRUCTIONS_TITLE, ProviderConnection, ProviderFlowResult, ProviderPicker,
    ProviderPickerChoice, ProviderPickerOption, external_provider_instructions, run_provider_flow,
};
use adam_setup::prompter::PlainPrompter;
use adam_setup::provider_settings::ProviderSelection;
use adam_setup::step::Signal;
use async_trait::async_trait;

/// A picker that records the request it was shown and answers once.
struct RecordingPicker {
    answer: Mutex<Option<Option<ProviderPickerChoice>>>,
    seen: Mutex<Vec<(Vec<ProviderPickerOption>, ProviderConnection)>>,
}

impl RecordingPicker {
    fn answering(choice: Option<ProviderPickerChoice>) -> Self {
        Self {
            answer: Mutex::new(Some(choice)),
            seen: Mutex::new(Vec::new()),
        }
    }

    fn request(&self) -> (Vec<ProviderPickerOption>, ProviderConnection) {
        self.seen.lock().expect("lock")[0].clone()
    }

    fn calls(&self) -> usize {
        self.seen.lock().expect("lock").len()
    }
}

#[async_trait]
impl ProviderPicker for RecordingPicker {
    async fn pick(
        &self,
        options: &[ProviderPickerOption],
        initial_value: ProviderConnection,
    ) -> SetupResult<Option<ProviderPickerChoice>> {
        self.seen
            .lock()
            .expect("lock")
            .push((options.to_vec(), initial_value));
        Ok(self.answer.lock().expect("lock").take().flatten())
    }
}

struct Run {
    dir: tempfile::TempDir,
    result: ProviderFlowResult,
    output: String,
}

impl Run {
    fn env_file(&self) -> Option<String> {
        std::fs::read_to_string(self.dir.path().join(".env.local")).ok()
    }
}

async fn run(
    picker: &RecordingPicker,
    selected: ProviderSelection,
    explicit: bool,
    seed_env: Option<&str>,
) -> Run {
    let dir = tempfile::tempdir().expect("tempdir");
    if let Some(seed) = seed_env {
        std::fs::write(dir.path().join(".env.local"), seed).expect("seed env");
    }
    let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());
    let result = run_provider_flow(
        dir.path(),
        &prompter,
        picker,
        selected,
        explicit,
        &Signal::none(),
    )
    .await
    .expect("provider flow");
    Run {
        dir,
        result,
        output: out.contents(),
    }
}

fn option(options: &[ProviderPickerOption], value: ProviderConnection) -> &ProviderPickerOption {
    options
        .iter()
        .find(|option| option.value == value)
        .expect("option offered")
}

/// eve: "hands the Dev TUI one menu and lets the active project be replaced"
/// (the one-menu half; adam has no project row to replace).
#[tokio::test]
async fn hands_the_dev_tui_one_menu() {
    let picker = RecordingPicker::answering(None);
    run(&picker, ProviderSelection::GatewayKey, true, None).await;
    assert_eq!(picker.calls(), 1);
    let (options, initial) = picker.request();
    assert_eq!(
        options
            .iter()
            .map(|option| option.value)
            .collect::<Vec<_>>(),
        vec![
            ProviderConnection::ChatGpt,
            ProviderConnection::Claude,
            ProviderConnection::GatewayKey,
            ProviderConnection::OpenRouter,
            ProviderConnection::Tuara,
            ProviderConnection::External,
        ]
    );
    assert_eq!(options[0].label, "ChatGPT subscription");
    assert_eq!(options[3].label, "OpenRouter");
    assert_eq!(options[4].label, "Tuara");
    assert_eq!(options[5].label, "Other providers");
    assert_eq!(initial, ProviderConnection::GatewayKey);
}

/// eve: "returns ChatGPT without touching Gateway setup"
#[tokio::test]
async fn returns_chatgpt_without_touching_gateway_setup() {
    let picker = RecordingPicker::answering(Some(ProviderPickerChoice::ChatGpt));
    let run = run(&picker, ProviderSelection::GatewayKey, true, None).await;
    assert_eq!(run.result, ProviderFlowResult::ChatGpt);
    assert_eq!(run.env_file(), None);
}

/// eve: "checks and describes the active provider, opening the cursor on it"
#[tokio::test]
async fn checks_and_describes_the_active_provider_opening_the_cursor_on_it() {
    let keyed = RecordingPicker::answering(None);
    run(&keyed, ProviderSelection::GatewayKey, true, None).await;
    let (options, initial) = keyed.request();
    assert_eq!(initial, ProviderConnection::GatewayKey);
    let row = option(&options, ProviderConnection::GatewayKey);
    assert!(row.checked);
    assert_eq!(row.hint, "Current");
    assert!(!option(&options, ProviderConnection::ChatGpt).checked);

    let claude = RecordingPicker::answering(None);
    run(&claude, ProviderSelection::Claude, true, None).await;
    let (options, initial) = claude.request();
    assert_eq!(initial, ProviderConnection::Claude);
    let row = option(&options, ProviderConnection::Claude);
    assert!(row.checked);
    assert_eq!(row.hint, "Current");
}

/// eve: "does not mark an inferred provider as current during onboarding"
#[tokio::test]
async fn does_not_mark_an_inferred_provider_as_current_during_onboarding() {
    let picker = RecordingPicker::answering(None);
    run(&picker, ProviderSelection::GatewayKey, false, None).await;
    let (options, initial) = picker.request();
    assert_eq!(initial, ProviderConnection::GatewayKey);
    assert!(options.iter().all(|option| !option.checked));
    assert!(options.iter().all(|option| option.hint != "Current"));
}

/// eve: "uses the stored selection when multiple providers are available"
#[tokio::test]
async fn uses_the_stored_selection_when_multiple_providers_are_available() {
    let picker = RecordingPicker::answering(None);
    run(&picker, ProviderSelection::GatewayKey, true, None).await;
    let (options, initial) = picker.request();
    assert_eq!(initial, ProviderConnection::GatewayKey);
    assert!(option(&options, ProviderConnection::GatewayKey).checked);
    assert!(!option(&options, ProviderConnection::ChatGpt).checked);
    assert!(!option(&options, ProviderConnection::Claude).checked);
}

/// eve: "opens on ChatGPT when it is the selected provider"
#[tokio::test]
async fn opens_on_chatgpt_when_it_is_the_selected_provider() {
    let picker = RecordingPicker::answering(None);
    run(&picker, ProviderSelection::ChatGpt, true, None).await;
    let (options, initial) = picker.request();
    assert_eq!(initial, ProviderConnection::ChatGpt);
    let row = option(&options, ProviderConnection::ChatGpt);
    assert!(row.checked);
    assert_eq!(row.hint, "Current");
}

/// eve: "reports a committed key as one set line"
#[tokio::test]
async fn reports_a_committed_key_as_one_set_line() {
    let picker = RecordingPicker::answering(Some(ProviderPickerChoice::GatewayKey {
        key: "sk-inline".to_string(),
        validation: GatewayKeyValidation::Valid,
    }));
    let run = run(&picker, ProviderSelection::ChatGpt, true, None).await;
    assert_eq!(run.output.matches("AI_GATEWAY_API_KEY set.").count(), 1);
    assert!(!run.output.contains("Couldn't reach the gateway"));
}

/// eve: "persists the accepted inline key and does not revalidate it after
/// submission" (the picker owns validation; the flow writes the accepted key
/// with `force`, replacing an existing one).
#[tokio::test]
async fn persists_the_accepted_inline_key_and_does_not_revalidate_it_after_submission() {
    let picker = RecordingPicker::answering(Some(ProviderPickerChoice::GatewayKey {
        key: "sk-inline".to_string(),
        validation: GatewayKeyValidation::Valid,
    }));
    let run = run(
        &picker,
        ProviderSelection::ChatGpt,
        true,
        Some("AI_GATEWAY_API_KEY=sk-old\n"),
    )
    .await;
    assert_eq!(run.result, ProviderFlowResult::GatewayKey);
    assert_eq!(
        run.env_file().as_deref(),
        Some("AI_GATEWAY_API_KEY=sk-inline\n")
    );
    assert_eq!(picker.calls(), 1);
}

/// eve: "shows direct-provider instructions without changing credentials"
#[tokio::test]
async fn shows_direct_provider_instructions_without_changing_credentials() {
    let picker = RecordingPicker::answering(Some(ProviderPickerChoice::External));
    let run = run(&picker, ProviderSelection::ChatGpt, true, None).await;
    assert_eq!(run.result, ProviderFlowResult::ExternalProvider);
    assert!(run.output.contains(EXTERNAL_PROVIDER_INSTRUCTIONS_TITLE));
    for line in external_provider_instructions() {
        assert!(run.output.contains(&line), "missing line: {line}");
    }
    assert_eq!(run.env_file(), None);
}

/// eve: "folds a cancelled provider picker into the flow's cancelled result"
#[tokio::test]
async fn folds_a_cancelled_provider_picker_into_the_flows_cancelled_result() {
    let picker = RecordingPicker::answering(None);
    let run = run(&picker, ProviderSelection::GatewayKey, true, None).await;
    assert_eq!(run.result, ProviderFlowResult::Cancelled);
    assert_eq!(run.env_file(), None);
}
