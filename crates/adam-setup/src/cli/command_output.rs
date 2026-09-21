//! Routes child process output into a prompt's transient command detail
//! (eve `setup/cli/command-output.ts`).
//!
//! Stderr is not styled as an error because several CLIs write ordinary
//! progress output there. The surrounding step owns success and failure
//! state.

use std::sync::Arc;

use crate::primitives::process_output::{ProcessOutputHandler, ProcessOutputLine};
use crate::prompter::PrompterLog;

/// Minimum prompt log operation needed to show command output inside a setup
/// flow.
pub trait PromptCommandLog: Send + Sync {
    fn command_output(&self, text: &str);
}

impl<T: PrompterLog + ?Sized> PromptCommandLog for T {
    fn command_output(&self, text: &str) {
        PrompterLog::command_output(self, text);
    }
}

/// Routes child stdout and stderr through the prompt's transient command
/// detail.
///
/// Takes an owned `Arc<dyn PrompterLog>` rather than a borrowed
/// `&dyn PrompterLog`: [`ProcessOutputHandler`] is `Send + Sync + 'static`
/// (a process reader task moves it across an await point), and a closure
/// cannot soundly capture a borrowed reference and still satisfy `'static`.
/// Callers that only have a borrow can wrap it in an `Arc` at the call site.
pub fn create_prompt_command_output(log: Arc<dyn PrompterLog>) -> ProcessOutputHandler {
    Arc::new(move |line: &ProcessOutputLine| log.command_output(&line.text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::process_output::ProcessOutputStream;
    use std::sync::Mutex;

    struct RecordingLog(Mutex<Vec<String>>);

    impl PrompterLog for RecordingLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, text: &str) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(text.to_string());
        }
    }

    #[test]
    fn routes_output_lines_into_the_logs_command_output() {
        let concrete = Arc::new(RecordingLog(Mutex::new(Vec::new())));
        let handler = create_prompt_command_output(concrete.clone() as Arc<dyn PrompterLog>);
        handler(&ProcessOutputLine {
            stream: ProcessOutputStream::Stdout,
            text: "Uploading files".to_string(),
        });
        handler(&ProcessOutputLine {
            stream: ProcessOutputStream::Stderr,
            text: "Progress: resolved 479".to_string(),
        });
        assert_eq!(
            *concrete
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            vec![
                "Uploading files".to_string(),
                "Progress: resolved 479".to_string()
            ]
        );
    }
}
