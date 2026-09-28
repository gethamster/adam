//! eve's `terminal-renderer.test.ts`, continued: per-source stream sections, the Ctrl+L log-mode
//! hint, and the dev server's rebuild lifecycle (the in-place status row, the status-line build
//! segment and delayed rebuild errors), fed through [`TerminalRenderer::capture_output`] with the
//! watcher lines [`crate::dev_watcher_log`] formats.

use super::*;
use crate::dev_rebuild_status::{WatcherChangeEvent, WatcherEventKind};
use crate::dev_watcher_log::{
    AUTHORED_ARTIFACTS_UPDATED_LOG_LINE, STRUCTURAL_RELOAD_LOG_LINE,
    format_change_detected_log_line,
};
use crate::log_display_mode::LogDisplayMode;

fn renderer_with_logs(columns: u16, rows: u16, logs: LogDisplayMode) -> Harness {
    let screen = MockScreen::new(columns, rows);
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

fn change(path: &str) -> WatcherChangeEvent {
    WatcherChangeEvent {
        event: WatcherEventKind::Change,
        path: path.to_string(),
    }
}

fn changed(path: &str) -> String {
    format!(
        "{}\n",
        format_change_detected_log_line("/app", &[change(path)])
    )
}

/// JavaScript's `String.prototype.indexOf`: `-1` when absent.
fn index_of(haystack: &str, needle: &str) -> isize {
    haystack
        .find(needle)
        .map_or(-1, |index| isize::try_from(index).unwrap_or(isize::MAX))
}

fn advance(harness: &Harness, ms: i64) {
    harness.clock.advance(ms);
    harness.renderer.repaint();
}

// ---- per-source stream sections ----------------------------------------------------------------

/// "coalesces a source's writes into one section showing the newest write"
#[test]
fn coalesces_a_sources_writes_into_one_section_showing_the_newest_write() {
    let harness = renderer_with_logs(80, 30, LogDisplayMode::All);
    header(&harness.renderer);
    stdout(&harness, "weather lookup { city: 'NY' }\n");
    stdout(&harness, "weather lookup { city: 'LA' }\n");
    harness.renderer.render_notice("turn boundary");
    stdout(&harness, "post-turn line\n");
    harness.renderer.shutdown();

    let snapshot = harness.screen.snapshot();
    // A stream is continuous: every stdout write — the notice interleaving included — merges
    // into ONE section anchored at the newest write, showing only that write with the rest
    // behind the elided count.
    assert_eq!(count(&snapshot, "○ stdout"), 1, "{snapshot}");
    assert!(snapshot.contains("│ … (2 more)"), "{snapshot}");
    assert!(snapshot.contains("│ post-turn line"));
    assert!(!snapshot.contains("city: 'NY'"));
    // The section sits at the last write's position — after the notice.
    assert!(snapshot.find("○ stdout").unwrap() > snapshot.find("turn boundary").unwrap());
}

/// "keeps a hidden write out of the stream section until its filter shows it"
#[test]
fn keeps_a_hidden_write_out_of_the_stream_section_until_its_filter_shows_it() {
    let harness = renderer_with_logs(80, 30, LogDisplayMode::Stderr);
    header(&harness.renderer);
    stderr(&harness, "first stderr line\n");
    stdout(&harness, "interleaved stdout line\n");
    stderr(&harness, "second stderr line\n");

    // Both stderr writes merge into one stream section; the hidden stdout write contributes no
    // section of its own.
    let live = harness.screen.snapshot();
    assert_eq!(count(&live, "○ stderr"), 1, "{live}");
    assert!(!live.contains("○ stdout"));

    harness.renderer.set_log_display_mode(LogDisplayMode::All);
    harness.renderer.shutdown();

    // Once visible, stdout gets its own section; the stderr stream stays whole and ordered.
    let snapshot = harness.screen.snapshot();
    assert_eq!(count(&snapshot, "○ stderr"), 1, "{snapshot}");
    assert_eq!(count(&snapshot, "○ stdout"), 1, "{snapshot}");
    // eve compares `indexOf`s, so an elided first write (-1) still orders before the second.
    assert!(index_of(&snapshot, "first stderr line") < index_of(&snapshot, "second stderr line"));
    assert!(snapshot.contains("interleaved stdout line"));
}

// ---- the Ctrl+L hint ----------------------------------------------------------------------------

/// "cycles the log mode on Ctrl+L with a transient status hint that clears after 5s"
#[test]
fn cycles_the_log_mode_on_ctrl_l_with_a_transient_status_hint_that_clears_after_5s() {
    let harness = make_renderer(100, 30);
    harness.renderer.begin_prompt(None);

    // Ctrl+R only redraws — it must not cycle the mode or show the hint.
    harness.renderer.handle_key(&TerminalKey::CtrlR);
    assert_eq!(
        harness.renderer.log_display_mode(),
        Some(LogDisplayMode::None)
    );
    assert!(!harness.screen.snapshot().contains("logs:"));

    harness.renderer.handle_key(&TerminalKey::CtrlL); // none → all
    assert_eq!(
        harness.renderer.log_display_mode(),
        Some(LogDisplayMode::All)
    );
    assert!(harness.screen.snapshot().contains("logs: all"));

    harness.renderer.handle_key(&TerminalKey::CtrlL); // all → stderr
    assert_eq!(
        harness.renderer.log_display_mode(),
        Some(LogDisplayMode::Stderr)
    );
    assert!(harness.screen.snapshot().contains("logs: stderr"));

    // The hint clears after 5s of no further cycling; the mode itself stays.
    advance(&harness, 5_000);
    assert!(!harness.screen.snapshot().contains("logs:"));
    assert_eq!(
        harness.renderer.log_display_mode(),
        Some(LogDisplayMode::Stderr)
    );
    harness.renderer.shutdown();
}

// ---- dev rebuild status -------------------------------------------------------------------------

/// "shows delayed build progress and immediate completion when logs are hidden"
#[test]
fn shows_delayed_build_progress_and_immediate_completion_when_logs_are_hidden() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::None);
    header(&harness.renderer);

    stdout(&harness, &changed("/app/agent/instructions.md"));
    assert_eq!(
        harness.renderer.log_display_mode(),
        Some(LogDisplayMode::None)
    );
    assert!(
        !harness
            .screen
            .snapshot()
            .contains("agent/instructions.md changed")
    );
    assert!(!harness.screen.snapshot().contains("○ stdout"));

    advance(&harness, 250);
    assert!(
        harness
            .screen
            .snapshot()
            .contains("▪ agent/instructions.md updating…"),
        "{}",
        harness.screen.snapshot()
    );

    stdout(
        &harness,
        &format!("{AUTHORED_ARTIFACTS_UPDATED_LOG_LINE}\n"),
    );
    assert!(
        harness
            .screen
            .snapshot()
            .contains("✓ agent/instructions.md updated")
    );

    advance(&harness, 4_000);
    assert!(
        !harness
            .screen
            .snapshot()
            .contains("✓ agent/instructions.md updated")
    );

    stdout(&harness, &changed("/app/agent/agent.ts"));
    stdout(
        &harness,
        &format!("{AUTHORED_ARTIFACTS_UPDATED_LOG_LINE}\n"),
    );
    assert!(
        harness
            .screen
            .snapshot()
            .contains("✓ agent/agent.ts updated")
    );
    assert!(
        !harness
            .screen
            .snapshot()
            .contains("agent/agent.ts updating")
    );
    harness.renderer.shutdown();
}

/// "cycles dev rebuild log lines through one in-place status row"
#[test]
fn cycles_dev_rebuild_log_lines_through_one_in_place_status_row() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::All);
    header(&harness.renderer);

    stdout(&harness, &changed("/app/agent/agent.ts"));
    stdout(
        &harness,
        &format!("{AUTHORED_ARTIFACTS_UPDATED_LOG_LINE}\n"),
    );
    stdout(
        &harness,
        &changed("/outside/src/cli/dev/tui/setup-panel.ts"),
    );
    stdout(
        &harness,
        &format!("{AUTHORED_ARTIFACTS_UPDATED_LOG_LINE}\n"),
    );

    // Only the latest cycle shows: condensed, path shortened to its last two components, the
    // earlier cycle replaced in place.
    let live = harness.screen.snapshot();
    assert!(
        live.contains("tui/setup-panel.ts changed · rebuilt"),
        "{live}"
    );
    assert!(!live.contains("agent/agent.ts"), "{live}");
    assert!(!live.contains("change detected"));
    assert!(!live.contains("/outside/src"));
    assert_eq!(count(&live, "○ stdout"), 1, "{live}");

    // Shutdown settles the status row into scrollback instead of wiping it.
    harness.renderer.shutdown();
    assert!(
        harness
            .screen
            .snapshot()
            .contains("tui/setup-panel.ts changed · rebuilt")
    );
}

/// "updates the rebuild status before the watcher writes a newline"
#[test]
fn updates_the_rebuild_status_before_the_watcher_writes_a_newline() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::All);
    header(&harness.renderer);
    stdout(
        &harness,
        &format_change_detected_log_line("/app", &[change("/app/package.json")]),
    );
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("package.json changed · rebuilding…"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("[eve:dev] change detected"));
    harness.renderer.shutdown();
}

/// "flips the status row to reloading on a structural change"
#[test]
fn flips_the_status_row_to_reloading_on_a_structural_change() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::All);
    header(&harness.renderer);
    stdout(&harness, &changed("/app/.env.local"));
    stdout(&harness, &format!("{STRUCTURAL_RELOAD_LOG_LINE}\n"));
    harness.renderer.shutdown();

    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains(".env.local changed · reloading server…"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("Nitro worker"));
}

/// "settles a live rebuild cycle at stream end and starts the next one fresh"
#[tokio::test]
async fn settles_a_live_rebuild_cycle_at_stream_end_and_starts_the_next_one_fresh() {
    let harness = renderer_with_logs(100, 40, LogDisplayMode::All);
    header(&harness.renderer);

    // The rebuild line lands mid-stream, after the assistant block opened.
    let renderer = harness.renderer.clone();
    let events = async_stream::stream! {
        yield assistant("t1", "hello there");
        renderer.capture_output(CapturedOutputSource::Stdout, &changed("/app/agent/agent.ts"));
        yield finish();
    };
    harness
        .renderer
        .render_stream_result(
            AgentTUIStreamResult::from_stream(Box::pin(events)),
            opts(Some("hi"), true),
        )
        .await;

    // Stream-end finalize froze the cycle mid-"rebuilding"; the next change detected after it
    // opens a fresh row instead of rewriting the old one.
    stdout(&harness, &changed("/app/agent/tools/lookup.ts"));
    harness.renderer.shutdown();

    let snapshot = harness.screen.snapshot();
    let first = snapshot
        .find("agent/agent.ts changed · rebuilding…")
        .expect("the frozen cycle");
    assert!(
        first
            < snapshot
                .find("tools/lookup.ts changed · rebuilding…")
                .expect("the fresh cycle"),
        "{snapshot}"
    );
}

/// "settles the in-place rebuild status when other output interleaves"
#[test]
fn settles_the_in_place_rebuild_status_when_other_output_interleaves() {
    let harness = renderer_with_logs(100, 40, LogDisplayMode::All);
    header(&harness.renderer);

    stdout(&harness, &changed("/app/agent/agent.ts"));
    harness.renderer.render_notice("turn boundary");
    // The cycle was settled by the notice — the orphaned outcome line falls back to an ordinary
    // log line so it isn't lost…
    stdout(
        &harness,
        &format!("{AUTHORED_ARTIFACTS_UPDATED_LOG_LINE}\n"),
    );
    // …and the next change opens a fresh in-place cycle.
    stdout(&harness, &changed("/app/agent/tools/lookup.ts"));
    harness.renderer.shutdown();

    let snapshot = harness.screen.snapshot();
    let rebuilding = snapshot
        .find("agent/agent.ts changed · rebuilding…")
        .expect("the settled cycle");
    let boundary = snapshot.find("turn boundary").expect("the notice");
    assert!(rebuilding < boundary, "{snapshot}");
    assert!(
        boundary
            < snapshot
                .find(AUTHORED_ARTIFACTS_UPDATED_LOG_LINE)
                .expect("the orphaned outcome"),
        "{snapshot}"
    );
    // The orphaned outcome line is an ordinary write now — it rides the stream section at the
    // live edge, after the in-place status row.
    assert!(snapshot.contains("tools/lookup.ts changed · rebuilding…"));
}

/// "delays dev rebuild errors until explicitly flushed"
#[test]
fn delays_dev_rebuild_errors_until_explicitly_flushed() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::Stderr);
    header(&harness.renderer);
    stderr(
        &harness,
        "[eve:dev] rebuild failed: expected default export\n",
    );
    assert!(
        !harness
            .screen
            .snapshot()
            .contains("expected default export")
    );

    harness.renderer.flush_delayed_dev_build_errors();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("│ [eve:dev] rebuild failed"),
        "{snapshot}"
    );
    assert!(snapshot.contains("expected default export"));
    harness.renderer.shutdown();
}

/// "delays multi-line dev rebuild errors as one block"
#[test]
fn delays_multi_line_dev_rebuild_errors_as_one_block() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::Stderr);
    header(&harness.renderer);
    stderr(
        &harness,
        "[eve:dev] rebuild failed: first line\nsecond line\n",
    );
    assert!(!harness.screen.snapshot().contains("first line"));
    assert!(!harness.screen.snapshot().contains("second line"));

    harness.renderer.flush_delayed_dev_build_errors();
    assert!(harness.screen.snapshot().contains("first line"));
    assert!(harness.screen.snapshot().contains("second line"));
    harness.renderer.shutdown();
}

/// "drops delayed dev rebuild errors after a successful rebuild"
#[test]
fn drops_delayed_dev_rebuild_errors_after_a_successful_rebuild() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::Stderr);
    header(&harness.renderer);
    stderr(&harness, "[eve:dev] rebuild failed: missing export\n");
    stdout(
        &harness,
        &format!("{AUTHORED_ARTIFACTS_UPDATED_LOG_LINE}\n"),
    );
    harness.renderer.flush_delayed_dev_build_errors();
    assert!(!harness.screen.snapshot().contains("missing export"));
    harness.renderer.shutdown();
}

/// "shows dev rebuild errors immediately when all logs are enabled"
#[test]
fn shows_dev_rebuild_errors_immediately_when_all_logs_are_enabled() {
    let harness = renderer_with_logs(100, 30, LogDisplayMode::All);
    header(&harness.renderer);
    stderr(&harness, "[eve:dev] rebuild failed: missing export\n");
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("│ [eve:dev] rebuild failed"),
        "{snapshot}"
    );
    assert!(snapshot.contains("missing export"));
    harness.renderer.shutdown();
}
