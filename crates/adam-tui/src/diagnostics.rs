//! Port of eve's `cli/dev/diagnostics.ts` interface: the per-process diagnostic recorder the dev
//! TUI appends captured output, tool failures and stream errors to.
//!
//! The recorder itself (the `.eve/logs/dev.log` writer and environment dump) belongs to the
//! host (`adam-cli`'s dev supervisor); the renderer only speaks this trait, attached with
//! `TerminalRenderer::set_diagnostics`.

use std::sync::Arc;

/// eve's `DevDiagnosticEntry`: one captured record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DevDiagnosticEntry {
    /// Where it came from: `stdout`, `stderr`, `sandbox`, `tool`, `workflow`, `subagent`.
    pub source: String,
    /// A one-line summary, when the transcript showed one.
    pub summary: Option<String>,
    /// The full text.
    pub detail: String,
    /// A remediation hint.
    pub hint: Option<String>,
}

impl DevDiagnosticEntry {
    /// An entry with only a source and detail.
    #[must_use]
    pub fn new(source: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            detail: detail.into(),
            ..Self::default()
        }
    }
}

/// eve's `LogRecord`: one structured record from eve's own logger.
#[derive(Clone, Debug, PartialEq)]
pub struct LogRecord {
    /// `debug`, `info`, `warn`, `error`.
    pub level: String,
    /// The logger namespace, e.g. `harness.tool-loop`.
    pub namespace: String,
    /// The message.
    pub message: String,
    /// Structured fields.
    pub fields: Option<serde_json::Value>,
}

/// The display callback a recorder hands each record to.
pub type LogRecordSink = Arc<dyn Fn(LogRecord) + Send + Sync>;

/// eve's `DevDiagnostics`.
pub trait DevDiagnostics: Send + Sync {
    /// Project-relative path of the diagnostic log, for transcript pointers.
    fn display_path(&self) -> String;
    /// Appends one captured record to the per-process diagnostic log.
    fn append(&self, entry: DevDiagnosticEntry);
    /// Counts a submitted prompt.
    fn record_prompt(&self) {}
    /// Sums one step's token usage (a per-step delta; `finish` repeats the last one and is not
    /// recorded).
    fn record_step_usage(&self, _input_tokens: Option<u64>, _output_tokens: Option<u64>) {}
    /// Counts a tool call.
    fn record_tool_call(&self, _tool_name: &str) {}
    /// Counts a subagent dispatch, once per call id.
    fn record_subagent_dispatch(&self, _call_id: &str) {}
    /// Rewrites the environment dump with the stats accumulated so far.
    fn report_stats(&self) {}
    /// Takes ownership of eve's structured log records: each is persisted, then handed to
    /// `on_record` for display.
    fn subscribe_log_records(&self, _on_record: LogRecordSink) {}
    /// Releases the subscription.
    fn unsubscribe_log_records(&self) {}
}

/// eve's `parseSandboxLogLine`: the sandbox lifecycle message of an `eve: …` line worth
/// showing, or `None` for ordinary output and low-value chatter.
#[must_use]
pub fn parse_sandbox_log_line(line: &str) -> Option<String> {
    let message = line.trim().strip_prefix("eve: ")?;
    let lower = message.to_lowercase();
    let mentions_sandbox = lower
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .any(|word| word == "sandbox");
    (mentions_sandbox && !is_low_value_sandbox_log_line(&lower)).then(|| message.to_string())
}

fn is_low_value_sandbox_log_line(lower: &str) -> bool {
    let initializing = lower
        .strip_prefix("initializing ")
        .map(|rest| {
            rest.trim_start_matches(|c: char| c.is_ascii_digit())
                .trim_start()
        })
        .is_some_and(|rest| rest.starts_with("sandbox template"));
    let initialized = lower
        .strip_prefix("initialized ")
        .map(|rest| rest.trim_start_matches(|c: char| c.is_ascii_digit()))
        .is_some_and(|rest| rest.starts_with(" sandbox"));
    let reused = lower.starts_with("reused cached sandbox template");
    let template_chatter = lower
        .strip_prefix("sandbox template \"")
        .is_some_and(|rest| {
            rest.split_once("\" (")
                .and_then(|(_, rest)| rest.split_once("): "))
                .is_some_and(|(_, action)| {
                    [
                        "checking",
                        "reusing",
                        "loading microsandbox runtime",
                        "microsandbox runtime ready",
                    ]
                    .iter()
                    .any(|prefix| action.starts_with(prefix))
                })
        });
    initializing || initialized || reused || template_chatter
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_sandbox_milestones_and_drops_chatter() {
        assert_eq!(
            parse_sandbox_log_line("eve: built sandbox template \"root\" on backend \"docker\"."),
            Some("built sandbox template \"root\" on backend \"docker\".".into())
        );
        assert_eq!(
            parse_sandbox_log_line("eve: initializing 3 sandbox templates..."),
            None
        );
        assert_eq!(
            parse_sandbox_log_line(
                "eve: sandbox template \"root\" (docker): checking Docker daemon"
            ),
            None
        );
        assert_eq!(parse_sandbox_log_line("ordinary stdout log"), None);
    }
}
