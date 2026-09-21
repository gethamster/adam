//! The non-blocking prompter and the `--json` lifecycle events
//! (eve `setup/headless.ts`).

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::prompter::{
    AcknowledgeOptions, MultiSelectOptions, NoteTone, PasswordOptions, Prompter, PrompterLog,
    SingleSelectOptions, TextOptions,
};
use crate::{SetupError, SetupResult};

/// Sink for human-readable progress lines emitted during a headless run.
pub type HeadlessLogSink = Arc<dyn Fn(&str) + Send + Sync>;

struct HeadlessLog(HeadlessLogSink);

impl PrompterLog for HeadlessLog {
    fn message(&self, text: &str) {
        (self.0)(text);
    }
    fn info(&self, text: &str) {
        (self.0)(text);
    }
    fn success(&self, text: &str) {
        (self.0)(text);
    }
    fn warning(&self, text: &str) {
        (self.0)(text);
    }
    fn error(&self, text: &str) {
        (self.0)(text);
    }
    fn command_output(&self, text: &str) {
        (self.0)(text);
    }
}

/// A [`Prompter`] that never blocks on input. Every interactive method fails
/// with [`SetupError::HeadlessPrompt`]; log output is forwarded to the sink.
pub struct HeadlessPrompter {
    sink: HeadlessLogSink,
    log: HeadlessLog,
}

impl HeadlessPrompter {
    pub fn new(sink: HeadlessLogSink) -> Self {
        Self {
            log: HeadlessLog(Arc::clone(&sink)),
            sink,
        }
    }

    /// A headless prompter whose lines go to stdout.
    pub fn stdout() -> Self {
        Self::new(Arc::new(|line: &str| println!("{line}")))
    }

    /// A headless prompter that records every line, for tests.
    pub fn recording() -> (Self, Arc<std::sync::Mutex<Vec<String>>>) {
        let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = Arc::clone(&lines);
        let prompter = Self::new(Arc::new(move |line: &str| {
            if let Ok(mut guard) = captured.lock() {
                guard.push(line.to_string());
            }
        }));
        (prompter, lines)
    }

    fn fail<T>(message: &str) -> SetupResult<T> {
        Err(SetupError::HeadlessPrompt(message.to_string()))
    }
}

#[async_trait]
impl Prompter for HeadlessPrompter {
    async fn text(&self, opts: TextOptions) -> SetupResult<String> {
        Self::fail(&opts.message)
    }

    async fn password(&self, opts: PasswordOptions) -> SetupResult<String> {
        Self::fail(&opts.message)
    }

    async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
        Self::fail(&opts.common.message)
    }

    async fn select_many(&self, opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
        Self::fail(&opts.common.message)
    }

    async fn acknowledge(&self, opts: AcknowledgeOptions) -> SetupResult<()> {
        (self.sink)(&opts.message);
        for line in &opts.lines {
            (self.sink)(line);
        }
        Ok(())
    }

    fn note(&self, message: &str, _title: Option<&str>, _tone: NoteTone) {
        (self.sink)(message);
    }

    fn intro(&self, title: &str, subtitle: Option<&str>) {
        match subtitle {
            Some(subtitle) => (self.sink)(&format!("{title}: {subtitle}")),
            None => (self.sink)(title),
        }
    }

    fn outro(&self, message: &str) {
        (self.sink)(message);
    }

    fn log(&self) -> &dyn PrompterLog {
        &self.log
    }
}

/// One suggested follow-up command in an `action-required` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadlessNextStep {
    pub command: String,
}

/// A structured lifecycle event emitted as one NDJSON line on stdout in
/// `--json` mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum HeadlessEvent {
    Done {
        #[serde(rename = "projectPath")]
        project_path: String,
        channels: Vec<String>,
        model: String,
    },
    ActionRequired {
        status: String,
        kind: String,
        reason: String,
        message: String,
        command: String,
        next: Vec<HeadlessNextStep>,
    },
    Error {
        status: String,
        reason: String,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hint: Option<String>,
    },
}

impl HeadlessEvent {
    /// Builds the `action-required` event from a human action.
    pub fn action_required(
        action: &crate::human_action::HumanAction,
        next: Vec<HeadlessNextStep>,
    ) -> Self {
        Self::ActionRequired {
            status: "action_required".to_string(),
            kind: action.kind.clone(),
            reason: action.reason.clone(),
            message: format!("Run `{}` — {}", action.command, action.reason),
            command: action.command.clone(),
            next,
        }
    }

    /// Builds the `error` event.
    pub fn error(reason: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Error {
            status: "error".to_string(),
            reason: reason.into(),
            message: message.into(),
            hint: None,
        }
    }
}

/// Serializes one event as a single NDJSON line.
pub fn format_headless_event(event: &HeadlessEvent) -> String {
    serde_json::to_string(event).unwrap_or_else(|error| {
        serde_json::json!({ "type": "error", "status": "error", "reason": "serialize", "message": error.to_string() })
            .to_string()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::{MultiSelectOptions, SelectCommon, SingleSelectOptions, TextOptions};

    mod headless_prompter {
        use super::*;

        #[tokio::test]
        async fn rejects_every_interactive_prompt_with_a_headless_prompt_error() {
            let prompter = HeadlessPrompter::new(Arc::new(|_line: &str| {}));
            assert!(matches!(
                prompter.text(TextOptions::new("Name?")).await,
                Err(SetupError::HeadlessPrompt(_))
            ));
            assert!(matches!(
                prompter
                    .password(PasswordOptions {
                        message: "Key?".to_string(),
                        validate: None
                    })
                    .await,
                Err(SetupError::HeadlessPrompt(_))
            ));
            assert!(matches!(
                prompter
                    .select(SingleSelectOptions {
                        common: SelectCommon {
                            message: "Pick".to_string(),
                            ..SelectCommon::default()
                        },
                        ..SingleSelectOptions::default()
                    })
                    .await,
                Err(SetupError::HeadlessPrompt(_))
            ));
            assert!(matches!(
                prompter
                    .select(SingleSelectOptions {
                        common: SelectCommon {
                            message: "Model".to_string(),
                            search: true,
                            ..SelectCommon::default()
                        },
                        ..SingleSelectOptions::default()
                    })
                    .await,
                Err(SetupError::HeadlessPrompt(_))
            ));
            assert!(matches!(
                prompter
                    .select_many(MultiSelectOptions {
                        common: SelectCommon {
                            message: "Channels".to_string(),
                            ..SelectCommon::default()
                        },
                        ..MultiSelectOptions::default()
                    })
                    .await,
                Err(SetupError::HeadlessPrompt(_))
            ));
        }

        #[tokio::test]
        async fn carries_the_prompt_message_for_diagnostics() {
            let prompter = HeadlessPrompter::new(Arc::new(|_line: &str| {}));
            let error = prompter
                .select(SingleSelectOptions {
                    common: SelectCommon {
                        message: "Connect to the adam gateway".to_string(),
                        ..SelectCommon::default()
                    },
                    ..SingleSelectOptions::default()
                })
                .await
                .expect_err("refused");
            let SetupError::HeadlessPrompt(prompt_message) = error else {
                panic!("expected a headless prompt error");
            };
            assert_eq!(prompt_message, "Connect to the adam gateway");
        }

        #[test]
        fn routes_log_output_to_the_sink() {
            let (prompter, lines) = HeadlessPrompter::recording();
            prompter.intro("Create a new adam agent", Some("subtitle"));
            prompter.log().success("scaffolded");
            prompter.log().error("boom");
            prompter.outro("done");
            assert_eq!(
                lines.lock().expect("lock").clone(),
                vec![
                    "Create a new adam agent: subtitle".to_string(),
                    "scaffolded".to_string(),
                    "boom".to_string(),
                    "done".to_string()
                ]
            );
        }
    }

    mod format_headless_event {
        use super::*;

        #[test]
        fn serializes_a_done_event_as_one_ndjson_line() {
            let line = format_headless_event(&HeadlessEvent::Done {
                project_path: "/tmp/a".to_string(),
                channels: vec!["web".to_string()],
                model: "m".to_string(),
            });
            assert_eq!(
                line,
                r#"{"type":"done","projectPath":"/tmp/a","channels":["web"],"model":"m"}"#
            );
            assert!(!line.contains('\n'));
        }

        #[test]
        fn serializes_an_action_required_event_from_a_human_action() {
            let line = format_headless_event(&HeadlessEvent::action_required(
                &crate::human_action::HumanAction::new("adam-link", "adam link", "needs a link"),
                vec![HeadlessNextStep {
                    command: "adam deploy".to_string(),
                }],
            ));
            assert!(line.contains(r#""status":"action_required""#));
            assert!(line.contains(r#""command":"adam link""#));
            assert!(!line.contains('\n'));
        }

        #[test]
        fn serializes_an_error_event() {
            let line = format_headless_event(&HeadlessEvent::error("missing-flag", "no --model"));
            assert!(line.contains(r#""type":"error""#));
            assert!(line.contains(r#""reason":"missing-flag""#));
        }
    }
}
