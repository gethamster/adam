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
    fn subscribe_log_records(&self, on_record: LogRecordSink) {
        *self.subscriber.lock() = Some(on_record);
    }
    fn unsubscribe_log_records(&self) {
        *self.subscriber.lock() = None;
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

/// "records sandbox log lines in the diagnostic log"
#[test]
fn records_sandbox_log_lines_in_the_diagnostic_log() {
    let harness = make_renderer(80, 30);
    let stub = Arc::new(StubDiagnostics::default());
    harness.renderer.set_diagnostics(stub.clone());
    harness
        .renderer
        .render_sandbox_log("eve: sandbox template \"root\" (microsandbox): apt-get update");
    assert!(
        stub.appended()
            .iter()
            .any(|entry| entry.source == "sandbox")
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

/// "renders subscribed sandbox logs under the sandbox log level"
#[test]
fn renders_subscribed_sandbox_logs_under_the_sandbox_log_level() {
    let harness = renderer_with_logs(100, LogDisplayMode::Sandbox);
    header(&harness.renderer);
    let renderer = &harness.renderer;
    renderer.render_sandbox_log("eve: sandbox template \"root\" (docker): checking Docker daemon");
    renderer.render_sandbox_log("eve: initializing 3 sandbox templates...");
    renderer.render_sandbox_log("eve: built sandbox template \"root\" on backend \"docker\".");
    renderer.render_sandbox_log("ordinary stdout log");
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("sandbox · built sandbox template \"root\" on backend \"docker\"."));
    assert!(!snapshot.contains("initializing 3 sandbox templates"));
    assert!(!snapshot.contains("checking Docker daemon"));
    assert!(!snapshot.contains("ordinary stdout log"));
    assert!(!snapshot.contains("○ stdout"));
}
