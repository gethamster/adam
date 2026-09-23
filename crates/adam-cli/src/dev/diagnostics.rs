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

use adam_tui::diagnostics::{DevDiagnosticEntry, DevDiagnostics};
use parking_lot::Mutex;

use crate::dev::worker::{append_log_line, supervisor_log_path};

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
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::write(
            &self.stats_path,
            serde_json::to_string_pretty(&stats).unwrap_or_default(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        recorder.record_step_usage(Some(40), None);
        recorder.record_tool_call("bash");
        recorder.record_tool_call("bash");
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
                "outputTokens": 20,
                "toolCalls": {"bash": 2},
                "subagents": 1,
            })
        );
        assert_eq!(recorder.display_path(), ".adam/logs/dev.log");
    }
}
