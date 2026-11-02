//! THE PROVIDER FLOW behind the dev TUI `/model` menu's provider row (eve
//! `setup/flows/provider.ts`).
//!
//! eve's picker offers a project-backed AI Gateway connection (looping
//! through a Vercel auth/link recovery dance), an `AI_GATEWAY_API_KEY`,
//! ChatGPT, or a direct provider. adam has no linked-project rung, so the
//! loop and its `HumanActionRequiredError` recovery drop out entirely: the
//! picker offers exactly adam's three credential rungs plus "other
//! providers," and — like eve, which returns a ChatGPT choice immediately
//! without performing the sign-in here — this flow only *selects*; the
//! ChatGPT/Claude sign-ins themselves run in
//! [`crate::flows::model_login_connection`]. The one rung this flow *does*
//! execute directly is `GatewayKey`, exactly as eve's inline-key rung did:
//! validate, then write.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;

use crate::credentials::{
    GATEWAY_API_KEY_ENV_FILE, GATEWAY_API_KEY_ENV_VAR, GatewayKeyValidation,
    write_gateway_api_key_to_env,
};
use crate::prompter::Prompter;
use crate::provider_settings::ProviderSelection;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// A provider choice, including "other providers" (eve `ProviderConnection`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderConnection {
    ChatGpt,
    Claude,
    OpenRouter,
    Tuara,
    GatewayKey,
    External,
}

pub const PROVIDER_QUESTION: &str = "Which model provider do you want to use?";
pub const EXTERNAL_PROVIDER_INSTRUCTIONS_TITLE: &str = "Using another model provider";

/// eve points at `AI_GATEWAY_API_KEY_ENV_FILE`/`ANTHROPIC_API_KEY`/`OPENAI_API_KEY`
/// and `agent/agent.ts`; adam's equivalents are the same dotenv file and
/// `agent.rs`.
pub fn external_provider_instructions() -> Vec<String> {
    vec![
        format!(
            "Set your provider's API key in {GATEWAY_API_KEY_ENV_FILE} — e.g. ANTHROPIC_API_KEY or OPENAI_API_KEY."
        ),
        "In agent.rs, set `model` to a provider-authored model id — e.g. \"anthropic/claude-sonnet-5\"."
            .to_string(),
        "A running `adam dev` reloads env files automatically — no restart needed.".to_string(),
    ]
}

/// A completed provider choice, carrying the accepted evidence for an inline
/// key (eve `ProviderPickerChoice`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderPickerChoice {
    ChatGpt,
    Claude,
    OpenRouter,
    Tuara,
    External,
    GatewayKey {
        key: String,
        validation: GatewayKeyValidation,
    },
}

/// One offered row in the provider picker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderPickerOption {
    pub value: ProviderConnection,
    pub label: String,
    pub hint: String,
    pub checked: bool,
}

/// Renderer-owned provider chooser; only an interactive caller (the dev TUI)
/// implements it (eve `ProviderPicker`).
#[async_trait]
pub trait ProviderPicker: Send + Sync {
    async fn pick(
        &self,
        options: &[ProviderPickerOption],
        initial_value: ProviderConnection,
    ) -> SetupResult<Option<ProviderPickerChoice>>;
}

fn provider_options(
    selected_provider: ProviderSelection,
    selection_explicit: bool,
) -> Vec<ProviderPickerOption> {
    let current = |matches: bool| {
        if selection_explicit && matches {
            "Current".to_string()
        } else {
            String::new()
        }
    };
    vec![
        ProviderPickerOption {
            value: ProviderConnection::ChatGpt,
            label: "ChatGPT subscription".to_string(),
            hint: if selection_explicit && selected_provider == ProviderSelection::ChatGpt {
                "Current".to_string()
            } else {
                "Sign in with your ChatGPT account".to_string()
            },
            checked: selection_explicit && selected_provider == ProviderSelection::ChatGpt,
        },
        ProviderPickerOption {
            value: ProviderConnection::Claude,
            label: "Claude subscription".to_string(),
            hint: if selection_explicit && selected_provider == ProviderSelection::Claude {
                "Current".to_string()
            } else {
                "Sign in with your Claude account".to_string()
            },
            checked: selection_explicit && selected_provider == ProviderSelection::Claude,
        },
        ProviderPickerOption {
            value: ProviderConnection::GatewayKey,
            label: format!("Model API key via {GATEWAY_API_KEY_ENV_VAR}"),
            hint: {
                let label = current(selected_provider == ProviderSelection::GatewayKey);
                if label.is_empty() {
                    "\u{23BF} type your key".to_string()
                } else {
                    label
                }
            },
            checked: selection_explicit && selected_provider == ProviderSelection::GatewayKey,
        },
        ProviderPickerOption {
            value: ProviderConnection::OpenRouter,
            label: "OpenRouter".to_string(),
            hint: current(selected_provider == ProviderSelection::OpenRouter),
            checked: selection_explicit && selected_provider == ProviderSelection::OpenRouter,
        },
        ProviderPickerOption {
            value: ProviderConnection::Tuara,
            label: "Tuara".to_string(),
            hint: current(selected_provider == ProviderSelection::Tuara),
            checked: selection_explicit && selected_provider == ProviderSelection::Tuara,
        },
        ProviderPickerOption {
            value: ProviderConnection::External,
            label: "Other providers".to_string(),
            hint: "Connect directly to a model provider via OPENAI_API_KEY or ANTHROPIC_API_KEY."
                .to_string(),
            checked: false,
        },
    ]
}

/// Outcome of the provider flow (eve `ProviderFlowResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderFlowResult {
    ChatGpt,
    Claude,
    OpenRouter,
    Tuara,
    GatewayKey,
    ExternalProvider,
    Cancelled,
}

/// THE PROVIDER FLOW.
pub async fn run_provider_flow(
    app_root: &Path,
    prompter: &dyn Prompter,
    picker: &dyn ProviderPicker,
    selected_provider: ProviderSelection,
    selection_explicit: bool,
    signal: &Signal,
) -> SetupResult<ProviderFlowResult> {
    let options = provider_options(selected_provider, selection_explicit);
    let initial_value = match selected_provider {
        ProviderSelection::ChatGpt => ProviderConnection::ChatGpt,
        ProviderSelection::Claude => ProviderConnection::Claude,
        ProviderSelection::OpenRouter => ProviderConnection::OpenRouter,
        ProviderSelection::Tuara => ProviderConnection::Tuara,
        ProviderSelection::GatewayKey => ProviderConnection::GatewayKey,
        ProviderSelection::OpenAi | ProviderSelection::Anthropic => ProviderConnection::External,
    };

    let Some(choice) = picker.pick(&options, initial_value).await? else {
        return Ok(ProviderFlowResult::Cancelled);
    };

    match choice {
        ProviderPickerChoice::External => {
            let lines = external_provider_instructions();
            // The trait's default `acknowledge` already falls back to
            // `note` + per-line logging for a prompter with nothing richer,
            // exactly as eve's manual `prompter.note` fallback did.
            prompter
                .acknowledge(crate::prompter::AcknowledgeOptions {
                    message: EXTERNAL_PROVIDER_INSTRUCTIONS_TITLE.to_string(),
                    lines,
                })
                .await?;
            Ok(ProviderFlowResult::ExternalProvider)
        }
        ProviderPickerChoice::ChatGpt => Ok(ProviderFlowResult::ChatGpt),
        ProviderPickerChoice::Claude => Ok(ProviderFlowResult::Claude),
        ProviderPickerChoice::OpenRouter => Ok(ProviderFlowResult::OpenRouter),
        ProviderPickerChoice::Tuara => Ok(ProviderFlowResult::Tuara),
        ProviderPickerChoice::GatewayKey { key, validation } => {
            let key = key.trim().to_string();
            signal.throw_if_aborted()?;
            if let GatewayKeyValidation::Inconclusive { message } = &validation {
                prompter.log().warning(&format!(
                    "Couldn't reach the gateway to validate ({message}). Saving the key anyway."
                ));
            }
            let location = write_gateway_api_key_to_env(app_root, &key).await?;
            prompter
                .log()
                .success(&format!("{} set.", location.env_key));
            Ok(ProviderFlowResult::GatewayKey)
        }
    }
}

/// A scripted [`ProviderPicker`], for tests.
pub struct ScriptedPicker(pub std::sync::Mutex<Vec<Option<ProviderPickerChoice>>>);

impl ScriptedPicker {
    pub fn new(choices: Vec<Option<ProviderPickerChoice>>) -> Self {
        Self(std::sync::Mutex::new(choices))
    }

    pub fn once(choice: Option<ProviderPickerChoice>) -> Arc<Self> {
        Arc::new(Self::new(vec![choice]))
    }
}

#[async_trait]
impl ProviderPicker for ScriptedPicker {
    async fn pick(
        &self,
        _options: &[ProviderPickerOption],
        _initial_value: ProviderConnection,
    ) -> SetupResult<Option<ProviderPickerChoice>> {
        let mut queue = self.0.lock().expect("lock");
        if queue.is_empty() {
            return Err(SetupError::message(
                "ScriptedPicker ran out of scripted choices.",
            ));
        }
        Ok(queue.remove(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::PlainPrompter;

    fn prompter() -> (
        PlainPrompter,
        std::sync::Arc<crate::prompter::plain::RecordingOut>,
    ) {
        PlainPrompter::scripted(Vec::<String>::new())
    }

    #[tokio::test]
    async fn returns_cancelled_when_the_picker_yields_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = prompter();
        let picker = ScriptedPicker::once(None);
        let result = run_provider_flow(
            dir.path(),
            &prompter,
            picker.as_ref(),
            ProviderSelection::ChatGpt,
            false,
            &Signal::none(),
        )
        .await
        .expect("flow");
        assert_eq!(result, ProviderFlowResult::Cancelled);
    }

    #[tokio::test]
    async fn returns_the_chatgpt_choice_without_signing_in_here() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = prompter();
        let picker = ScriptedPicker::once(Some(ProviderPickerChoice::ChatGpt));
        let result = run_provider_flow(
            dir.path(),
            &prompter,
            picker.as_ref(),
            ProviderSelection::ChatGpt,
            false,
            &Signal::none(),
        )
        .await
        .expect("flow");
        assert_eq!(result, ProviderFlowResult::ChatGpt);
    }

    #[tokio::test]
    async fn writes_a_validated_inline_key_to_the_env_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = prompter();
        let picker = ScriptedPicker::once(Some(ProviderPickerChoice::GatewayKey {
            key: "sk-test".to_string(),
            validation: GatewayKeyValidation::Valid,
        }));
        let result = run_provider_flow(
            dir.path(),
            &prompter,
            picker.as_ref(),
            ProviderSelection::ChatGpt,
            false,
            &Signal::none(),
        )
        .await
        .expect("flow");
        assert_eq!(result, ProviderFlowResult::GatewayKey);
        assert_eq!(
            tokio::fs::read_to_string(dir.path().join(".env.local"))
                .await
                .expect("read"),
            "AI_GATEWAY_API_KEY=sk-test\n"
        );
    }

    #[tokio::test]
    async fn saves_an_inconclusive_key_anyway_with_a_warning() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, _out) = prompter();
        let picker = ScriptedPicker::once(Some(ProviderPickerChoice::GatewayKey {
            key: "sk-test".to_string(),
            validation: GatewayKeyValidation::Inconclusive {
                message: "offline".to_string(),
            },
        }));
        let result = run_provider_flow(
            dir.path(),
            &prompter,
            picker.as_ref(),
            ProviderSelection::ChatGpt,
            false,
            &Signal::none(),
        )
        .await
        .expect("flow");
        assert_eq!(result, ProviderFlowResult::GatewayKey);
    }

    #[tokio::test]
    async fn shows_instructions_and_returns_external_provider() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (prompter, out) = prompter();
        let picker = ScriptedPicker::once(Some(ProviderPickerChoice::External));
        let result = run_provider_flow(
            dir.path(),
            &prompter,
            picker.as_ref(),
            ProviderSelection::ChatGpt,
            false,
            &Signal::none(),
        )
        .await
        .expect("flow");
        assert_eq!(result, ProviderFlowResult::ExternalProvider);
        assert!(out.contents().contains("Using another model provider"));
    }
}
