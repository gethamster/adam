//! Setup-phase logging contract shared by channel and connection setup flows
//! (eve `setup/cli/channel-setup-prompter.ts` and `setup/cli/connection-add-prompter.ts`).
//!
//! eve's `ChannelSetupLog` is structurally identical to
//! [`crate::prompter::PrompterLog`] (same `message`/`info`/`success`/
//! `warning`/`error`/`commandOutput`, with `spinner` optional in both), so it
//! is ported as a type alias rather than a parallel trait.

use crate::prompter::{PrompterLog, RailSpinner, SetupSpinnerIntent};
use crate::state::ChannelKind;

/// A selectable connection shown in the onboarding picker
/// (eve `connection-add-prompter.ts` `ConnectionSelectOption`). adam's
/// [`crate::prompter::PromptOption`] already carries every field eve's
/// narrower shape needs (`value`/`label`/`hint`/`disabled`/`disabled_reason`),
/// so it is reused directly rather than duplicated.
pub type ConnectionSelectOption = crate::prompter::PromptOption;

/// Reasons that make scaffoldable channel kinds unavailable in a picker.
///
/// A `BTreeMap`, not a `HashMap`: `crate::channel_add_conflicts` (a
/// concurrently-written module) already defines a `DisabledChannelReasons`
/// of this exact shape (`BTreeMap<ChannelKind, String>`), and a type alias
/// is not a distinct nominal type in Rust, so matching its underlying type
/// here — rather than picking a different collection — makes the two
/// aliases interchangeable instead of merely same-named.
pub type DisabledChannelReasons = std::collections::BTreeMap<ChannelKind, String>;

/// One selectable action shown while a setup operation continues in the background.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelSetupAction {
    pub value: String,
    pub label: String,
}

/// Context plus actions shown while a setup operation continues in the background.
pub struct ChannelSetupChoiceOptions {
    /// The animated spinner line shown above the actions.
    pub status: String,
    /// Inert row explaining what the background operation is waiting for.
    pub context: String,
    /// Selectable actions, visually separated from the context row.
    pub actions: Vec<ChannelSetupAction>,
}

/// Concurrent setup choice plus an idempotent prompt dismissal handle.
pub struct ChannelSetupChoice {
    pub choice: tokio::sync::oneshot::Receiver<Option<String>>,
    pub close: Box<dyn FnOnce() + Send>,
}

/// Optional interaction capability for a long-running setup operation.
pub type ChannelSetupAwaitChoice =
    Box<dyn Fn(ChannelSetupChoiceOptions) -> ChannelSetupChoice + Send + Sync>;

/// Status and subprocess output operations used by shared setup flows
/// (eve `ChannelSetupLog`). Identical in shape to [`PrompterLog`]; kept as an
/// alias so callers written against either name resolve to the same trait
/// object.
pub type ChannelSetupLog<'a> = dyn PrompterLog + 'a;

/// Runs one setup phase behind an ephemeral spinner so only outcomes persist
/// in the transcript. A log without a live spinner surface persists the
/// phase message instead, keeping its progress trail; the spinner stops
/// whether the work resolves or fails.
pub async fn with_phase<T, F>(
    log: &ChannelSetupLog<'_>,
    message: &str,
    intent: Option<SetupSpinnerIntent>,
    task: F,
) -> crate::SetupResult<T>
where
    F: std::future::Future<Output = crate::SetupResult<T>>,
{
    let spinner: Box<dyn RailSpinner> = log.spinner(message, intent.unwrap_or_default());
    let outcome = task.await;
    spinner.stop();
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::spinner::NoopSpinner;
    use std::sync::Mutex;

    struct RecordingLog {
        messages: Mutex<Vec<String>>,
        spun: Mutex<bool>,
    }

    impl PrompterLog for RecordingLog {
        fn message(&self, text: &str) {
            self.messages
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(text.to_string());
        }
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
        fn spinner(&self, message: &str, _intent: SetupSpinnerIntent) -> Box<dyn RailSpinner> {
            *self
                .spun
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
            self.message(message);
            Box::new(NoopSpinner)
        }
    }

    #[tokio::test]
    async fn runs_the_task_behind_a_spinner_and_stops_it_on_success() {
        let log = RecordingLog {
            messages: Mutex::new(Vec::new()),
            spun: Mutex::new(false),
        };
        let outcome: crate::SetupResult<u8> =
            with_phase(&log, "Deploying...", None, async { Ok(7) }).await;
        assert_eq!(outcome.unwrap(), 7);
        assert!(
            *log.spun
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        );
        assert_eq!(
            *log.messages
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            vec!["Deploying...".to_string()]
        );
    }

    #[tokio::test]
    async fn stops_the_spinner_even_when_the_task_fails() {
        let log = RecordingLog {
            messages: Mutex::new(Vec::new()),
            spun: Mutex::new(false),
        };
        let outcome: crate::SetupResult<()> = with_phase(&log, "Deploying...", None, async {
            Err(crate::SetupError::Cancelled)
        })
        .await;
        assert!(outcome.is_err());
        assert!(
            *log.spun
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        );
    }
}
