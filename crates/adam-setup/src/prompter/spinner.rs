//! Spinner handles and the `withSpinner` helper (eve `setup/with-spinner.ts`
//! plus the `RailSpinner` contract from `setup/cli/rail-log.ts`).

use std::future::Future;
use std::time::Duration;

use crate::SetupResult;
use crate::prompter::Prompter;

/// Why a live setup indicator is waiting (eve `SetupSpinnerIntent`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SetupSpinnerIntent {
    #[default]
    Progress,
    /// The user must act outside the terminal; `emphasis` is the thing to act on.
    ExternalAction { emphasis: String },
}

/// A running spinner. Dropping it stops it, as does [`RailSpinner::stop`].
pub trait RailSpinner: Send + Sync {
    fn stop(&self);
    /// Replaces the spinner's message in place.
    fn update(&self, message: &str) {
        let _ = message;
    }
}

/// A spinner that renders nothing, for prompters without one.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopSpinner;

impl RailSpinner for NoopSpinner {
    fn stop(&self) {}
}

/// Runs asynchronous work behind an optional spinner that always stops.
///
/// `delay` mirrors eve's `delayMs`: zero starts the spinner immediately, and a
/// non-zero delay starts it only if the task is still running by then, so fast
/// work never flashes a spinner.
pub async fn with_spinner<T, F>(
    prompter: &dyn Prompter,
    message: &str,
    delay: Duration,
    task: F,
) -> SetupResult<T>
where
    F: Future<Output = SetupResult<T>>,
{
    if delay.is_zero() {
        let spinner = prompter
            .log()
            .spinner(message, SetupSpinnerIntent::default());
        let outcome = task.await;
        spinner.stop();
        return outcome;
    }
    tokio::pin!(task);
    // A wall-clock delay is the point of this helper; the workspace lint targets
    // durable workflow bodies, which a terminal spinner is not.
    #[allow(clippy::disallowed_methods)]
    let timer = tokio::time::sleep(delay);
    tokio::pin!(timer);
    let mut spinner: Option<Box<dyn RailSpinner>> = None;
    loop {
        tokio::select! {
            biased;
            outcome = &mut task => {
                if let Some(spinner) = spinner {
                    spinner.stop();
                }
                return outcome;
            }
            () = &mut timer, if spinner.is_none() => {
                spinner = Some(prompter.log().spinner(message, SetupSpinnerIntent::default()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::SetupError;
    use crate::prompter::{
        MultiSelectOptions, NoteTone, PasswordOptions, PrompterLog, SingleSelectOptions,
        TextOptions,
    };

    #[derive(Default)]
    struct CountingSpinner {
        stops: Arc<AtomicUsize>,
    }

    impl RailSpinner for CountingSpinner {
        fn stop(&self) {
            self.stops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct CountingLog {
        /// Every message a spinner was started with.
        started: std::sync::Mutex<Vec<String>>,
        stops: Arc<AtomicUsize>,
        /// When false, the log has no spinner at all.
        has_spinner: bool,
    }

    impl PrompterLog for CountingLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}

        fn spinner(&self, message: &str, _intent: SetupSpinnerIntent) -> Box<dyn RailSpinner> {
            if !self.has_spinner {
                return Box::new(NoopSpinner);
            }
            self.started.lock().expect("lock").push(message.to_string());
            Box::new(CountingSpinner {
                stops: Arc::clone(&self.stops),
            })
        }
    }

    struct SpinnerPrompter {
        log: CountingLog,
    }

    impl SpinnerPrompter {
        fn new(has_spinner: bool) -> Self {
            Self {
                log: CountingLog {
                    has_spinner,
                    ..CountingLog::default()
                },
            }
        }

        fn started(&self) -> Vec<String> {
            self.log.started.lock().expect("lock").clone()
        }

        fn stops(&self) -> usize {
            self.log.stops.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl Prompter for SpinnerPrompter {
        async fn text(&self, _opts: TextOptions) -> SetupResult<String> {
            Ok(String::new())
        }
        async fn password(&self, _opts: PasswordOptions) -> SetupResult<String> {
            Ok(String::new())
        }
        async fn select(&self, _opts: SingleSelectOptions) -> SetupResult<String> {
            Ok(String::new())
        }
        async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            Ok(Vec::new())
        }
        fn note(&self, _message: &str, _title: Option<&str>, _tone: NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}
        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    #[tokio::test]
    async fn returns_the_task_result_and_stops_the_spinner() {
        let prompter = SpinnerPrompter::new(true);
        let value = with_spinner(&prompter, "Working...", Duration::ZERO, async { Ok(42) })
            .await
            .expect("task");
        assert_eq!(value, 42);
        assert_eq!(prompter.started(), vec!["Working...".to_string()]);
        assert_eq!(prompter.stops(), 1);
    }

    #[tokio::test]
    async fn stops_the_spinner_when_the_task_fails() {
        let prompter = SpinnerPrompter::new(true);
        let error = with_spinner(&prompter, "Working...", Duration::ZERO, async {
            Err::<u8, _>(SetupError::message("boom"))
        })
        .await
        .expect_err("boom");
        assert_eq!(error.to_string(), "boom");
        assert_eq!(prompter.stops(), 1);
    }

    #[tokio::test]
    async fn runs_the_task_when_the_prompter_has_no_spinner() {
        let prompter = SpinnerPrompter::new(false);
        let value = with_spinner(&prompter, "Working...", Duration::ZERO, async {
            Ok("done".to_string())
        })
        .await
        .expect("task");
        assert_eq!(value, "done");
        assert!(prompter.started().is_empty());
    }

    #[tokio::test]
    async fn does_not_flash_a_spinner_for_quick_work() {
        let prompter = SpinnerPrompter::new(true);
        let value = with_spinner(&prompter, "Loading...", Duration::from_millis(150), async {
            Ok(42)
        })
        .await
        .expect("task");
        assert_eq!(value, 42);
        assert!(prompter.started().is_empty());
        assert_eq!(prompter.stops(), 0);
    }

    #[tokio::test]
    async fn shows_slow_work_and_clears_its_spinner_on_failure() {
        let prompter = SpinnerPrompter::new(true);
        let error = with_spinner(&prompter, "Loading...", Duration::from_millis(20), async {
            // Outlives the delay, so the spinner starts before the failure.
            // The lint targets durable workflow bodies, not a test's pacing.
            #[allow(clippy::disallowed_methods)]
            tokio::time::sleep(Duration::from_millis(80)).await;
            Err::<u8, _>(SetupError::message("Failed"))
        })
        .await
        .expect_err("failed");
        assert_eq!(error.to_string(), "Failed");
        assert_eq!(prompter.started(), vec!["Loading...".to_string()]);
        assert_eq!(prompter.stops(), 1);
    }
}
