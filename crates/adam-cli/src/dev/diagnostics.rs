//! The per-process diagnostics recorder `adam dev` hands the TUI (eve's `cli/dev/diagnostics.ts`
//! `createDevDiagnostics`).
//!
//! eve keeps an exclusive JSONL log per `eve dev` process plus an environment dump carrying the
//! session's stats. adam's supervisor already owns one per-process log, `.adam/logs/dev.log`
//! (its transaction log), so the recorder appends there: each captured record is one timestamped
//! JSON line, and [`DevDiagnostics::report_stats`] rewrites `.adam/logs/dev-stats.json` with the
//! stats accumulated so far. Recording never fails the command it records.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use adam_tui::diagnostics::{DevDiagnosticEntry, DevDiagnostics, LogRecordSink};
use parking_lot::Mutex;

use crate::dev::worker::{append_log_line, ensure_private_logs_dir, supervisor_log_path};

/// The project-relative path the transcript points at.
pub const DEV_LOG_DISPLAY_PATH: &str = ".adam/logs/dev.log";

#[derive(Default)]
struct Stats {
    prompts: u64,
    input_tokens: u64,
    output_tokens: u64,
    tool_calls: BTreeMap<String, u64>,
    subagent_call_ids: std::collections::BTreeSet<String>,
}

/// eve's `DevDiagnosticsRecorder`.
pub struct DevDiagnosticsRecorder {
    log_path: PathBuf,
    stats_path: PathBuf,
    stats: Mutex<Stats>,
}

impl std::fmt::Debug for DevDiagnosticsRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DevDiagnosticsRecorder")
            .field("log_path", &self.log_path)
            .finish_non_exhaustive()
    }
}

impl DevDiagnosticsRecorder {
    /// The recorder for the project at `app_root`.
    #[must_use]
    pub fn new(app_root: &Path) -> Self {
        Self {
            log_path: supervisor_log_path(app_root),
            stats_path: app_root.join(".adam/logs/dev-stats.json"),
            stats: Mutex::new(Stats::default()),
        }
    }

    /// The stats as eve's `DevSessionStats` JSON.
    #[must_use]
    pub fn stats_json(&self) -> serde_json::Value {
        let stats = self.stats.lock();
        serde_json::json!({
            "prompts": stats.prompts,
            "inputTokens": stats.input_tokens,
            "outputTokens": stats.output_tokens,
            "toolCalls": stats.tool_calls,
            "subagents": stats.subagent_call_ids.len(),
        })
    }
}

impl DevDiagnostics for DevDiagnosticsRecorder {
    fn display_path(&self) -> String {
        DEV_LOG_DISPLAY_PATH.to_string()
    }

    fn append(&self, entry: DevDiagnosticEntry) {
        let mut record = serde_json::json!({
            "source": entry.source,
            "detail": entry.detail,
        });
        if let Some(summary) = entry.summary {
            record["summary"] = serde_json::Value::String(summary);
        }
        if let Some(hint) = entry.hint {
            record["hint"] = serde_json::Value::String(hint);
        }
        append_log_line(&self.log_path, &record.to_string());
    }

    fn record_prompt(&self) {
        self.stats.lock().prompts += 1;
    }

    fn record_step_usage(&self, input_tokens: Option<u64>, output_tokens: Option<u64>) {
        let mut stats = self.stats.lock();
        stats.input_tokens += input_tokens.unwrap_or(0);
        stats.output_tokens += output_tokens.unwrap_or(0);
    }

    fn record_tool_call(&self, tool_name: &str) {
        *self
            .stats
            .lock()
            .tool_calls
            .entry(tool_name.to_string())
            .or_default() += 1;
    }

    fn record_subagent_dispatch(&self, call_id: &str) {
        self.stats
            .lock()
            .subagent_call_ids
            .insert(call_id.to_string());
    }

    fn report_stats(&self) {
        let stats = self.stats_json();
        if let Some(parent) = self.stats_path.parent() {
            let _ = ensure_private_logs_dir(parent);
        }
        let _ = std::fs::write(
            &self.stats_path,
            serde_json::to_string_pretty(&stats).unwrap_or_default(),
        );
    }

    /// eve's `subscribeLogRecords`: takes over `internal/logging.ts`'s global record subscriber
    /// so eve-namespaced log lines are persisted structured to the dev log and handed to
    /// `on_record` for display, instead of going to the console.
    fn subscribe_log_records(&self, on_record: LogRecordSink) {
        let log_path = self.log_path.clone();
        adam_tracing::logging::set_log_record_subscriber(Some(
            move |record: &adam_tracing::logging::LogRecord| {
                let mut json = serde_json::json!({
                    "source": "log",
                    "level": record.level.as_str(),
                    "namespace": record.namespace,
                    "message": record.message,
                });
                if let Some(fields) = &record.fields {
                    json["fields"] = serde_json::Value::Object(fields.clone());
                }
                append_log_line(&log_path, &json.to_string());
                on_record(adam_tui::diagnostics::LogRecord {
                    level: record.level.as_str().to_string(),
                    namespace: record.namespace.clone(),
                    message: record.message.clone(),
                    fields: record.fields.clone().map(serde_json::Value::Object),
                });
                Ok(())
            },
        ));
    }

    /// Releases the subscription; subsequent eve log lines fall back to the console.
    fn unsubscribe_log_records(&self) {
        adam_tracing::logging::set_log_record_subscriber(
            None::<fn(&adam_tracing::logging::LogRecord) -> Result<(), String>>,
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex as StdMutex};

    use adam_tracing::logging::{LogValue, create_logger, set_console_sink};

    use super::*;

    /// Global logging state (`adam_tracing::logging`'s console sink and record subscriber) is
    /// process-wide; this guards the one test here that touches it and restores both on drop so
    /// no state leaks into another test in this binary.
    static LOGGING_GLOBALS: StdMutex<()> = StdMutex::new(());

    #[allow(dead_code)]
    struct GlobalsGuard<'a>(std::sync::MutexGuard<'a, ()>);

    impl Drop for GlobalsGuard<'_> {
        fn drop(&mut self) {
            set_console_sink(None);
            adam_tracing::logging::set_log_record_subscriber(
                None::<fn(&adam_tracing::logging::LogRecord) -> Result<(), String>>,
            );
        }
    }

    fn hold_logging_globals() -> GlobalsGuard<'static> {
        GlobalsGuard(LOGGING_GLOBALS.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// eve: "persists subscribed log records structured, once, and releases the console".
    #[test]
    fn persists_subscribed_log_records_structured_once_and_releases_the_console() {
        let _guard = hold_logging_globals();
        let dir = tempfile::tempdir().expect("tempdir");
        let recorder = DevDiagnosticsRecorder::new(dir.path());

        let console_lines: Arc<StdMutex<Vec<String>>> = Arc::default();
        let console_for_sink = Arc::clone(&console_lines);
        set_console_sink(Some(Arc::new(move |_level, line, _fields| {
            console_for_sink.lock().unwrap().push(line.to_string());
        })));

        let displayed: Arc<StdMutex<Vec<String>>> = Arc::default();
        let displayed_for_sink = Arc::clone(&displayed);
        recorder.subscribe_log_records(Arc::new(move |record| {
            displayed_for_sink.lock().unwrap().push(record.message);
        }));

        create_logger("harness.tool-loop").error(
            "tool execution failed",
            Some(vec![(
                "toolName".into(),
                LogValue::Json(serde_json::json!("always_fail")),
            )]),
        );

        // Structured, exactly once: the record reaches the sink and the display callback,
        // never the console.
        assert_eq!(
            displayed.lock().unwrap().as_slice(),
            &["tool execution failed".to_string()]
        );
        assert!(console_lines.lock().unwrap().is_empty());

        recorder.unsubscribe_log_records();
        create_logger("harness.tool-loop").error("after unsubscribe", None);
        assert_eq!(displayed.lock().unwrap().len(), 1);
        assert_eq!(
            console_lines.lock().unwrap().as_slice(),
            &["[eve:harness.tool-loop] after unsubscribe".to_string()]
        );

        // adam's dev log is a shared, timestamp-prefixed transcript rather than eve's exclusive
        // pure-JSONL file (see the module doc), so the structured record is checked as a
        // substring of its line rather than by parsing the whole line as JSON.
        let log = std::fs::read_to_string(supervisor_log_path(dir.path())).expect("log");
        assert!(log.contains(r#""source":"log""#), "{log}");
        assert!(log.contains(r#""level":"error""#), "{log}");
        assert!(log.contains(r#""namespace":"harness.tool-loop""#), "{log}");
        assert!(
            log.contains(r#""message":"tool execution failed""#),
            "{log}"
        );
        assert!(
            log.contains(r#""fields":{"toolName":"always_fail"}"#),
            "{log}"
        );
        assert!(
            !log.contains("after unsubscribe"),
            "the unsubscribed record must not be persisted: {log}"
        );
    }

    /// eve: "accumulates session stats and reports them into the dump".
    #[test]
    fn appends_records_to_the_dev_log_and_reports_accumulated_stats() {
        let dir = tempfile::tempdir().expect("tempdir");
        let recorder = DevDiagnosticsRecorder::new(dir.path());
        recorder.append(DevDiagnosticEntry {
            source: "tool".into(),
            summary: Some("bash failed".into()),
            detail: "exit code 7".into(),
            hint: None,
        });
        recorder.record_prompt();
        recorder.record_step_usage(Some(100), Some(20));
        recorder.record_step_usage(Some(40), Some(5));
        recorder.record_step_usage(None, None);
        recorder.record_tool_call("bash");
        recorder.record_tool_call("bash");
        recorder.record_tool_call("weather");
        recorder.record_subagent_dispatch("sub-1");
        recorder.record_subagent_dispatch("sub-1");
        recorder.report_stats();

        let log = std::fs::read_to_string(supervisor_log_path(dir.path())).expect("log");
        assert!(log.contains(r#""source":"tool""#), "{log}");
        assert!(log.contains(r#""summary":"bash failed""#));
        let stats: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(dir.path().join(".adam/logs/dev-stats.json")).expect("stats"),
        )
        .expect("json");
        assert_eq!(
            stats,
            serde_json::json!({
                "prompts": 1,
                "inputTokens": 140,
                "outputTokens": 25,
                "toolCalls": {"bash": 2, "weather": 1},
                "subagents": 1,
            })
        );
        assert_eq!(recorder.display_path(), ".adam/logs/dev.log");
    }
}
