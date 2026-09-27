//! eve's `terminal-renderer.test.ts`, continued: captured foreign output, log filtering and the
//! diagnostic recorder.
//!
//! eve monkeypatches `process.stdout`/`process.stderr` (`captureForeignOutput: true`); adam's
//! renderer takes the agent process's output from whoever supervises it, through
//! [`TerminalRenderer::capture_output`]. `stubDiagnostics()` is [`StubDiagnostics`].

use parking_lot::Mutex;

use super::*;
use crate::diagnostics::{DevDiagnosticEntry, DevDiagnostics, LogRecord, LogRecordSink};
use crate::log_display_mode::LogDisplayMode;

fn renderer_with_logs(columns: u16, logs: LogDisplayMode) -> Harness {
    let screen = MockScreen::new(columns, 30);
    let clock = Arc::new(FixedClock::new(0));
    let mut ambient = Ambient::fake(0, Default::default());
    ambient.clock = clock.clone();
    let renderer = TerminalRenderer::new(TerminalRendererOptions {
        screen: Box::new(screen.clone()),
        theme: crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: true,
            unicode: true,
        }),
        display: TuiDisplayOptions {
            logs,
            ..eve_renderer_display()
        },
        ambient,
        render_markdown: true,
        capture_foreign_output: true,
        available_prompt_commands: crate::prompt_commands::all_prompt_commands(),
        argument_suggestions: None,
    });
    renderer.open_input();
    Harness {
        screen,
        renderer: Arc::new(renderer),
        clock,
    }
}

#[derive(Default)]
struct StubDiagnostics {
    appended: Mutex<Vec<DevDiagnosticEntry>>,
    subscriber: Mutex<Option<LogRecordSink>>,
    prompts: Mutex<usize>,
    step_usages: Mutex<usize>,
    tool_calls: Mutex<Vec<String>>,
    subagent_dispatches: Mutex<Vec<String>>,
    stats_reports: Mutex<usize>,
}

impl StubDiagnostics {
    fn emit(&self, record: LogRecord) {
        let sink = self.subscriber.lock().clone();
        if let Some(sink) = sink {
            sink(record);
        }
    }
    fn subscribed(&self) -> bool {
        self.subscriber.lock().is_some()
    }
    fn appended(&self) -> Vec<DevDiagnosticEntry> {
        self.appended.lock().clone()
    }
}

impl DevDiagnostics for StubDiagnostics {
    fn display_path(&self) -> String {
        ".eve/logs/dev.log".into()
    }
    fn append(&self, entry: DevDiagnosticEntry) {
        self.appended.lock().push(entry);
    }
    fn record_prompt(&self) {
        *self.prompts.lock() += 1;
    }
    fn record_step_usage(&self, _input_tokens: Option<u64>, _output_tokens: Option<u64>) {
        *self.step_usages.lock() += 1;
    }
    fn record_tool_call(&self, tool_name: &str) {
        self.tool_calls.lock().push(tool_name.to_string());
    }
    fn record_subagent_dispatch(&self, call_id: &str) {
        self.subagent_dispatches.lock().push(call_id.to_string());
    }
    fn report_stats(&self) {
        *self.stats_reports.lock() += 1;
    }
    fn subscribe_log_records(&self, on_record: LogRecordSink) {
        *self.subscriber.lock() = Some(on_record);
    }
    fn unsubscribe_log_records(&self) {
        *self.subscriber.lock() = None;
    }
}

fn renderer_with_display(columns: u16, display: TuiDisplayOptions) -> Harness {
    let screen = MockScreen::new(columns, 30);
    let clock = Arc::new(FixedClock::new(0));
    let mut ambient = Ambient::fake(0, Default::default());
    ambient.clock = clock.clone();
    let renderer = TerminalRenderer::new(TerminalRendererOptions {
        screen: Box::new(screen.clone()),
        theme: crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: true,
            unicode: true,
        }),
        display,
        ambient,
        render_markdown: true,
        capture_foreign_output: false,
        available_prompt_commands: crate::prompt_commands::all_prompt_commands(),
        argument_suggestions: None,
    });
    renderer.open_input();
    Harness {
        screen,
        renderer: Arc::new(renderer),
        clock,
    }
}

fn stdout(harness: &Harness, text: &str) {
    harness
        .renderer
        .capture_output(CapturedOutputSource::Stdout, text);
}

fn stderr(harness: &Harness, text: &str) {
    harness
        .renderer
        .capture_output(CapturedOutputSource::Stderr, text);
}

/// "retroactively hides and restores buffered logs when the level changes"
#[test]
fn retroactively_hides_and_restores_buffered_logs_when_the_level_changes() {
    let harness = renderer_with_logs(80, LogDisplayMode::All);
    header(&harness.renderer);
    stdout(&harness, "before-boundary stdout\n");
    harness.renderer.render_notice("turn boundary");
    stderr(&harness, "after-boundary stderr\n");

    harness.renderer.set_log_display_mode(LogDisplayMode::None);
    let hidden = harness.screen.snapshot();
    assert!(!hidden.contains("before-boundary stdout"));
    assert!(!hidden.contains("after-boundary stderr"));
    assert!(hidden.contains("turn boundary"));

    harness.renderer.set_log_display_mode(LogDisplayMode::All);
    harness.renderer.shutdown();
    let restored = harness.screen.snapshot();
    let stdout_at = restored.find("before-boundary stdout").expect("restored");
    assert!(stdout_at < restored.find("turn boundary").unwrap());
    assert!(
        restored.find("turn boundary").unwrap() < restored.find("after-boundary stderr").unwrap()
    );
}

/// "stores long stderr diagnostics and shows concise copy by default"
#[test]
fn stores_long_stderr_diagnostics_and_shows_concise_copy_by_default() {
    let harness = renderer_with_logs(100, LogDisplayMode::Stderr);
    let stub = Arc::new(StubDiagnostics::default());
    harness.renderer.set_diagnostics(stub.clone());
    header(&harness.renderer);
    let detail = [
        "Error: request returned 403",
        "  at first",
        "  at second",
        "  at third",
        "  at fourth",
    ]
    .join("\n");
    stderr(&harness, &format!("{detail}\n"));
    assert!(
        stub.appended()
            .contains(&DevDiagnosticEntry::new("stderr", detail.clone()))
    );
    let text = harness.screen.snapshot();
    assert!(text.contains("Error: request returned 403"), "{text}");
    assert!(text.contains("details: .eve/logs/dev.log"));
    assert!(!text.contains("at fourth"));

    harness.renderer.set_log_display_mode(LogDisplayMode::All);
    let text = harness.screen.snapshot();
    assert!(text.contains("at fourth"), "{text}");
    assert!(!text.contains("details: .eve/logs/dev.log"));

    stdout(&harness, "server listening on 3000\n");
    assert!(stub.appended().contains(&DevDiagnosticEntry::new(
        "stdout",
        "server listening on 3000"
    )));
    harness.renderer.shutdown();
}

/// "subscribes the recorder to log records, displays them, and releases on shutdown"
#[test]
fn subscribes_the_recorder_to_log_records_displays_them_and_releases_on_shutdown() {
    let harness = renderer_with_logs(120, LogDisplayMode::Stderr);
    let stub = Arc::new(StubDiagnostics::default());
    harness.renderer.set_diagnostics(stub.clone());
    header(&harness.renderer);
    assert!(stub.subscribed());
    stub.emit(LogRecord {
        level: "error".into(),
        namespace: "harness.tool-loop".into(),
        message: "tool execution failed".into(),
        fields: Some(json!({"toolName": "always_fail"})),
    });
    assert!(
        harness
            .screen
            .snapshot()
            .contains("[eve:harness.tool-loop] tool execution failed"),
        "{}",
        harness.screen.snapshot()
    );
    harness.renderer.shutdown();
    assert!(!stub.subscribed());
}

/// "records captured sandbox log lines in the diagnostic log"
#[test]
fn records_captured_sandbox_log_lines_in_the_diagnostic_log() {
    let harness = renderer_with_logs(80, LogDisplayMode::None);
    let stub = Arc::new(StubDiagnostics::default());
    harness.renderer.set_diagnostics(stub.clone());
    header(&harness.renderer);
    stdout(
        &harness,
        "eve: sandbox template \"root\" (microsandbox): apt-get update\n",
    );
    assert!(
        stub.appended()
            .iter()
            .any(|entry| entry.source == "stdout" && entry.detail.contains("apt-get update"))
    );
    harness.renderer.shutdown();
}

/// "hides logs by default, then reveals buffered lines at their original positions"
#[test]
fn hides_logs_by_default_then_reveals_buffered_lines_at_their_original_positions() {
    let harness = renderer_with_logs(80, LogDisplayMode::None);
    header(&harness.renderer);
    stdout(&harness, "captured while hidden\n");
    harness.renderer.render_notice("after the log");
    assert!(!harness.screen.snapshot().contains("captured while hidden"));
    harness.renderer.set_log_display_mode(LogDisplayMode::All);
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    let at = snapshot.find("captured while hidden").expect("revealed");
    assert!(at < snapshot.find("after the log").unwrap());
}

/// "shows sandbox stdout lines and hides ordinary stdout under the sandbox log level"
#[test]
fn shows_sandbox_stdout_lines_and_hides_ordinary_stdout_under_the_sandbox_log_level() {
    let harness = renderer_with_logs(100, LogDisplayMode::Sandbox);
    header(&harness.renderer);
    stdout(
        &harness,
        "eve: sandbox template \"root\" (microsandbox): checking cached snapshot\n",
    );
    stdout(&harness, "eve: initializing 3 sandbox templates...\n");
    stdout(
        &harness,
        "eve: built sandbox template \"root\" on backend \"microsandbox\".\n",
    );
    stdout(&harness, "ordinary stdout log\n");
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("sandbox · built sandbox template \"root\" on backend \"microsandbox\"."),
        "{snapshot}"
    );
    assert!(!snapshot.contains("initializing 3 sandbox templates"));
    assert!(!snapshot.contains("checking cached snapshot"));
    assert!(!snapshot.contains("ordinary stdout log"));
    assert!(!snapshot.contains("○ stdout"));
    assert!(!snapshot.contains("○ stderr"));
}

/// "hides sandbox lines under the none log level"
#[test]
fn hides_sandbox_lines_under_the_none_log_level() {
    let harness = renderer_with_logs(100, LogDisplayMode::None);
    header(&harness.renderer);
    stdout(
        &harness,
        "eve: built sandbox template \"root\" on backend \"microsandbox\".\n",
    );
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("sandbox ·"));
    assert!(!snapshot.contains("built sandbox template"));
}

/// "shows sandbox and stdout lines together under the all log level"
#[test]
fn shows_sandbox_and_stdout_lines_together_under_the_all_log_level() {
    let harness = renderer_with_logs(100, LogDisplayMode::All);
    header(&harness.renderer);
    stdout(
        &harness,
        "eve: built sandbox template \"root\" on backend \"microsandbox\".\n",
    );
    stdout(&harness, "ordinary stdout log\n");
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("sandbox · built sandbox template \"root\" on backend \"microsandbox\".")
    );
    assert!(snapshot.contains("ordinary stdout log"));
}

/// "renders captured lazy preparation logs under the sandbox log level"
#[test]
fn renders_captured_lazy_preparation_logs_under_the_sandbox_log_level() {
    let harness = renderer_with_logs(100, LogDisplayMode::Sandbox);
    header(&harness.renderer);
    stdout(
        &harness,
        "eve: sandbox template \"root\" (docker): checking Docker daemon\n",
    );
    stdout(&harness, "eve: initializing 3 sandbox templates...\n");
    stdout(
        &harness,
        "eve: built sandbox template \"root\" on backend \"docker\".\n",
    );
    stdout(&harness, "ordinary stdout log\n");
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("sandbox · built sandbox template \"root\" on backend \"docker\"."));
    assert!(!snapshot.contains("initializing 3 sandbox templates"));
    assert!(!snapshot.contains("checking Docker daemon"));
    assert!(!snapshot.contains("ordinary stdout log"));
    assert!(!snapshot.contains("○ stdout"));
}

/// "records tool failures in the diagnostic log even when tools are hidden"
#[tokio::test]
async fn records_tool_failures_in_the_diagnostic_log_even_when_tools_are_hidden() {
    let harness = renderer_with_display(
        80,
        TuiDisplayOptions {
            tools: crate::types::TerminalPartDisplayMode::Hidden,
            ..eve_renderer_display()
        },
    );
    let stub = Arc::new(StubDiagnostics::default());
    harness.renderer.set_diagnostics(stub.clone());
    harness
        .renderer
        .render_stream(
            vec![
                tool_call(
                    "c1",
                    "bash",
                    serde_json::json!({"command": "curl https://example.com"}),
                ),
                tool_error("c1", "exit code 7: connection refused"),
                AgentTUIStreamEvent::Error {
                    error_text: "Turn failed.".into(),
                    hint: None,
                    detail: None,
                },
                finish(),
            ],
            opts(Some("fetch it"), false),
        )
        .await;

    let appended = stub.appended();
    assert!(
        appended.iter().any(|entry| entry.source == "tool"
            && entry
                .summary
                .as_deref()
                .is_some_and(|summary| summary.contains("failed"))
            && entry.detail == "exit code 7: connection refused"),
        "{appended:?}"
    );
    assert!(
        appended.contains(&DevDiagnosticEntry {
            source: "workflow".into(),
            summary: Some("Error: Turn failed.".into()),
            detail: "Turn failed.".into(),
            hint: None,
        }),
        "{appended:?}"
    );
    harness.renderer.shutdown();
}

/// "records session stats past display guards and reports at the turn boundary"
#[tokio::test]
async fn records_session_stats_past_display_guards_and_reports_at_the_turn_boundary() {
    let harness = renderer_with_display(
        80,
        TuiDisplayOptions {
            tools: crate::types::TerminalPartDisplayMode::Hidden,
            subagents: crate::types::TerminalPartDisplayMode::Hidden,
            ..eve_renderer_display()
        },
    );
    let stub = Arc::new(StubDiagnostics::default());
    harness.renderer.set_diagnostics(stub.clone());
    subagents(&harness.renderer).upsert_tool(subagent_tool(
        "sub-1",
        "echo-marker",
        "child-1",
        "echo",
        serde_json::json!({}),
        SubagentToolStatus::Executing,
        None,
    ));
    let usage = |input_tokens, output_tokens| {
        Some(crate::runner::AgentTUIStreamUsage {
            input_tokens: Some(input_tokens),
            output_tokens: Some(output_tokens),
        })
    };
    harness
        .renderer
        .render_stream(
            vec![
                tool_call("c1", "bash", serde_json::json!({})),
                tool_call("c2", "bash", serde_json::json!({})),
                tool_call("c3", "weather", serde_json::json!({})),
                AgentTUIStreamEvent::StepFinish {
                    usage: usage(100, 20),
                },
                AgentTUIStreamEvent::StepFinish {
                    usage: usage(40, 5),
                },
                // `finish` replays the last step's usage; only step-finish records.
                AgentTUIStreamEvent::Finish {
                    usage: usage(40, 5),
                },
            ],
            opts(Some("run it"), false),
        )
        .await;

    assert_eq!(*stub.prompts.lock(), 1);
    assert!(
        stub.subagent_dispatches
            .lock()
            .contains(&"sub-1".to_string())
    );
    assert_eq!(*stub.tool_calls.lock(), vec!["bash", "bash", "weather"]);
    assert_eq!(*stub.step_usages.lock(), 2);
    assert!(*stub.stats_reports.lock() > 0);
    harness.renderer.shutdown();
}
