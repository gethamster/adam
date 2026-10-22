//! 1:1 ports of eve's `cli/dev/tui/terminal-renderer.test.ts`.
//!
//! Each test carries the eve title verbatim in its doc comment. eve drives the renderer through
//! a `MockUserInput` byte stream and asserts on `MockScreen#snapshot()` (SGR-stripped text) or
//! `rawOutput()` (the ANSI bytes). adam's renderer builds ratatui [`Line`]s and hands them to a
//! [`crate::screen::Screen`]; [`MockScreen::snapshot`] is the same SGR-free text view, and
//! [`MockScreen::styled_text`] stands in for `rawOutput()` where eve pins a style (reverse video,
//! dim). Keys are pushed as decoded [`TerminalKey`]s — eve's byte decoder is crossterm's job in
//! adam (see `stream_format.rs`), so a byte-split paste arrives as one bracketed-paste key.
//! Fake timers become a [`FixedClock`] the test advances plus an explicit repaint (adam's paint
//! ticker is driven by its caller, not an internal `setInterval`).
//!
//! eve-only cases (no adam equivalent; see the Determinations rule in `docs/TEST-PARITY.md`):
//!
//! - "recovers from an unterminated bracketed paste instead of wedging input" and "does not treat
//!   an unterminated bracketed paste as a tool approval action": both advance eve's fake timers
//!   past a flush timeout inside eve's own hand-rolled escape-sequence parser once a bracketed
//!   paste starts but never terminates. crossterm owns that decoding in adam and only emits a
//!   `Paste` event once the terminator arrives, so there is no seam to inject a timeout-driven
//!   partial-paste flush without displacing crossterm's own parser.
//! - "reassembles an arrow key split across reads": crossterm's parser already resolves a split
//!   escape sequence internally before ever emitting a [`TerminalKey`], so there is no way for an
//!   adam test to inject a read-boundary mid-sequence the way eve's `MockUserInput` does.
//! - "renders a cataloged summary for a recognized stream error and logs the raw dump": eve's
//!   error catalog lives in its CLI package directly; adam's equivalent
//!   (`adam_harness::semantic_errors`) lives in a crate `adam-tui` is forbidden from depending on
//!   (`TUI_FORBIDDEN` in `xtask/src/main.rs`, `cargo xtask check-deps`), so the TUI cannot reach
//!   the catalog to reproduce this case.
//! - "restores the terminal when a forced process exit preempts teardown": eve's single
//!   `TerminalRenderer` class owns both the mockable screen/input and the real raw-mode/bracketed-
//!   paste toggle, so one `process.on("exit", ...)` backstop and one `MockUserInput` can observe
//!   both. adam splits that ownership on purpose: [`crate::screen::HostTerminalMode`] is the only
//!   thing that enters/exits raw mode and bracketed paste, and it gates entirely on
//!   `std::io::IsTerminal` — there is no mock seam for it (unlike [`TerminalRenderer`], which is
//!   deliberately real-terminal-agnostic so it can be unit-tested through [`MockScreen`]). A CI
//!   unit test never has a real tty, so there is no way to drive `HostTerminalMode` into raw mode
//!   and observe a forced-exit restore without a real terminal.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::json;

use super::*;
use crate::env::FixedClock;
use crate::mock::MockScreen;
use crate::runner::{AgentTUIRenderer, AgentTUIStreamEvent};
use crate::stream_format::{TerminalKey, TextFraming};
use crate::subagent_pump::{SubagentStepUpdate, SubagentToolStatus, SubagentToolUpdate};

mod commands;
mod logs;
mod questions;
mod rebuild;
mod setup;
mod startup;
mod status;
mod turns;

pub(super) struct Harness {
    pub screen: MockScreen,
    pub renderer: Arc<TerminalRenderer>,
    pub clock: Arc<FixedClock>,
}

pub(super) fn make_renderer_with(columns: u16, rows: u16, unicode: bool) -> Harness {
    make_renderer_full(columns, rows, unicode, None)
}

/// [`make_renderer_with`], plus eve's `argumentSuggestions` constructor option for the
/// `/model`/`/add` live argument-catalog tests.
pub(super) fn make_renderer_with_argument_suggestions(
    columns: u16,
    rows: u16,
    argument_suggestions: crate::terminal_renderer::ArgumentSuggestionsFn,
) -> Harness {
    make_renderer_full(columns, rows, true, Some(argument_suggestions))
}

fn make_renderer_full(
    columns: u16,
    rows: u16,
    unicode: bool,
    argument_suggestions: Option<crate::terminal_renderer::ArgumentSuggestionsFn>,
) -> Harness {
    let screen = MockScreen::new(columns, rows);
    let clock = Arc::new(FixedClock::new(0));
    let mut ambient = Ambient::fake(0, Default::default());
    ambient.clock = clock.clone();
    let renderer = TerminalRenderer::new(TerminalRendererOptions {
        screen: Box::new(screen.clone()),
        theme: crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: true,
            unicode,
        }),
        // eve's `TerminalRenderer` constructor defaults (`tools`, `reasoning` and `subagents`
        // all `auto-collapsed`, `connectionAuth` `full`).
        display: eve_renderer_display(),
        ambient,
        render_markdown: true,
        capture_foreign_output: false,
        available_prompt_commands: crate::prompt_commands::all_prompt_commands(),
        argument_suggestions,
    });
    renderer.open_input();
    Harness {
        screen,
        renderer: Arc::new(renderer),
        clock,
    }
}

pub(super) fn eve_renderer_display() -> TuiDisplayOptions {
    use crate::types::TerminalPartDisplayMode::AutoCollapsed;
    TuiDisplayOptions {
        tools: AutoCollapsed,
        reasoning: AutoCollapsed,
        subagents: AutoCollapsed,
        ..TuiDisplayOptions::default()
    }
}

pub(super) fn make_renderer(columns: u16, rows: u16) -> Harness {
    make_renderer_with(columns, rows, true)
}

pub(super) fn opts(prompt: Option<&str>, continue_session: bool) -> AgentTUISessionOptions {
    AgentTUISessionOptions {
        submitted_prompt: prompt.map(str::to_string),
        continue_session,
        ..AgentTUISessionOptions::default()
    }
}

pub(super) fn count(haystack: &str, needle: &str) -> usize {
    haystack.matches(needle).count()
}

pub(super) async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

pub(super) fn type_text(renderer: &TerminalRenderer, text: &str) {
    for character in text.chars() {
        renderer.push_key(TerminalKey::Text {
            value: character.to_string(),
            framing: TextFraming::Unframed,
        });
    }
}

pub(super) fn paste(renderer: &TerminalRenderer, text: &str) {
    renderer.push_key(TerminalKey::Text {
        value: text.to_string(),
        framing: TextFraming::BracketedPaste,
    });
}

pub(super) fn assistant(id: &str, delta: &str) -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::AssistantDelta {
        id: id.into(),
        delta: delta.into(),
    }
}

pub(super) fn assistant_complete(id: &str) -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::AssistantComplete {
        id: id.into(),
        text: None,
    }
}

pub(super) fn tool_call(id: &str, name: &str, input: serde_json::Value) -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::ToolCall {
        tool_call_id: id.into(),
        tool_name: name.into(),
        input,
    }
}

pub(super) fn tool_result(id: &str, output: serde_json::Value) -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::ToolResult {
        tool_call_id: id.into(),
        output,
    }
}

pub(super) fn tool_error(id: &str, error: &str) -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::ToolError {
        tool_call_id: id.into(),
        error_text: error.into(),
    }
}

pub(super) fn finish() -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::Finish { usage: None }
}

pub(super) fn header(renderer: &TerminalRenderer) {
    renderer.render_agent_header(AgentTUIAgentHeader {
        name: "Weather Agent".into(),
        server_url: "http://localhost:3000".into(),
        info: None,
    });
}

pub(super) type EventSender = futures::channel::mpsc::UnboundedSender<AgentTUIStreamEvent>;

/// eve's `new ReadableStream({ start(controller) { streamController = controller } })`: a live
/// stream the test feeds, with counting `cancel` and `abort` controls.
pub(super) fn live_stream() -> (
    EventSender,
    AgentTUIStreamResult,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let (sender, receiver) = futures::channel::mpsc::unbounded();
    let mut result = AgentTUIStreamResult::from_stream(Box::pin(receiver));
    let cancels = Arc::new(AtomicUsize::new(0));
    let aborts = Arc::new(AtomicUsize::new(0));
    let counted = cancels.clone();
    result.cancel = Some(Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    let counted = aborts.clone();
    result.abort = Some(Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    (sender, result, cancels, aborts)
}

pub(super) fn subagent_tool(
    call_id: &str,
    subagent: &str,
    child: &str,
    tool: &str,
    input: serde_json::Value,
    status: SubagentToolStatus,
    output: Option<serde_json::Value>,
) -> SubagentToolUpdate {
    SubagentToolUpdate {
        call_id: call_id.into(),
        subagent_name: subagent.into(),
        child_call_id: child.into(),
        tool_name: tool.into(),
        input,
        status,
        output,
        error_text: None,
    }
}

pub(super) fn subagents(renderer: &TerminalRenderer) -> &dyn crate::subagent_pump::SubagentView {
    AgentTUIRenderer::subagents(renderer).expect("subagent view")
}

/// A parting line looks like `☰eve  v<semver>`.
fn is_parting_line(line: &str) -> bool {
    line.strip_prefix("☰eve  v").is_some_and(|rest| {
        let version: String = rest.chars().take_while(|c| !c.is_whitespace()).collect();
        version.split('.').count() == 3
    })
}

async fn interrupt_prompt(harness: &Harness) {
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        harness.renderer.push_key(TerminalKey::CtrlC);
        harness.renderer.push_key(TerminalKey::CtrlC);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read, None, "Interrupted");
}

/// "prints the dim wordmark tag as the parting line after a Ctrl-C exit"
#[tokio::test]
async fn prints_the_dim_wordmark_tag_as_the_parting_line_after_a_ctrl_c_exit() {
    let harness = make_renderer(80, 30);
    interrupt_prompt(&harness).await;
    harness.renderer.shutdown();

    let snapshot = harness.screen.snapshot();
    let last = snapshot
        .trim_end()
        .lines()
        .last()
        .unwrap_or_default()
        .to_string();
    assert!(is_parting_line(&last), "{snapshot}");
    assert!(harness.screen.styled_text().contains("«dim»☰eve  v"));
    // Once, ever — repeated teardown must not repeat the tag.
    harness.renderer.shutdown();
    assert_eq!(count(&harness.screen.snapshot(), "☰eve"), 1);

    // A renderer that never went live exits silently.
    let idle = make_renderer(80, 30);
    idle.renderer.shutdown();
    assert!(!idle.screen.snapshot().contains("☰eve"));
}

/// "names the session in the parting line once the runner reports it"
#[tokio::test]
async fn names_the_session_in_the_parting_line_once_the_runner_reports_it() {
    let harness = make_renderer(80, 30);
    harness.renderer.set_session_id("ses_0123456789");
    interrupt_prompt(&harness).await;
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    let last = snapshot
        .trim_end()
        .lines()
        .last()
        .unwrap_or_default()
        .to_string();
    assert!(is_parting_line(&last));
    assert!(last.ends_with(" · session ses_0123456789"), "{last}");

    let latest = make_renderer(80, 30);
    latest.renderer.set_session_id("ses_first");
    latest.renderer.set_session_id("ses_second");
    interrupt_prompt(&latest).await;
    latest.renderer.shutdown();
    assert!(latest.screen.snapshot().contains("session ses_second"));
    assert!(!latest.screen.snapshot().contains("ses_first"));
}

/// "commits the startup card before the prompt"
#[test]
fn commits_the_startup_card_before_the_prompt() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains(&format!(
        "☰eve v{} · Weather Agent · Run /help for commands",
        env!("CARGO_PKG_VERSION")
    )));
    assert!(!snapshot.contains("http://localhost:3000"));
}

/// "streams an assistant message and a tool call into scrollback"
#[tokio::test]
async fn streams_an_assistant_message_and_a_tool_call_into_scrollback() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                tool_call("c1", "get_weather", json!({"city": "SF"})),
                tool_result("c1", json!({"tempF": 73})),
                assistant("t1", "It's **73°F** in SF."),
                assistant_complete("t1"),
                finish(),
            ],
            opts(Some("weather in SF?"), false),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("weather in SF?"));
    assert!(snapshot.contains("get_weather"));
    assert!(snapshot.contains("It's 73°F in SF."), "{snapshot}");
}

/// "replaces discarded retry text with the authoritative completed message"
#[tokio::test]
async fn replaces_discarded_retry_text_with_the_authoritative_completed_message() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                assistant("t1", "Discard this partial response."),
                assistant("t1", "Recovered answer."),
                AgentTUIStreamEvent::AssistantComplete {
                    id: "t1".into(),
                    text: Some("Recovered answer.".into()),
                },
                finish(),
            ],
            opts(Some("continue"), false),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("Discard this partial response."));
    assert_eq!(count(&snapshot, "Recovered answer."), 1);
}

/// "renders rejected tools as denied"
#[tokio::test]
async fn renders_rejected_tools_as_denied() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call("c1", "bash", json!({"command": "rm something"})),
                AgentTUIStreamEvent::ToolRejected {
                    tool_call_id: "c1".into(),
                    reason: "Denied by user.".into(),
                },
                finish(),
            ],
            opts(Some("remove it"), false),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("Run rm something"), "{snapshot}");
    assert!(snapshot.contains("denied"));
    assert!(!snapshot.contains("✓ Run"));
    harness.renderer.shutdown();
}

/// "renders web_fetch as a concise semantic activity"
#[tokio::test]
async fn renders_web_fetch_as_a_concise_semantic_activity() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call(
                    "fetch-1",
                    "web_fetch",
                    json!({"format": "markdown", "url": "https://github.com/vercel/eve/issues/648"}),
                ),
                tool_result("fetch-1", json!({"content": "large fetched page"})),
                finish(),
            ],
            opts(Some("fetch the issue"), false),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("Fetched https://github.com/vercel/eve/issues/648"));
    assert!(!snapshot.contains("format=markdown"));
    assert!(!snapshot.contains("large fetched page"));
}

/// "coalesces a same-status fetch cohort without merging call state"
#[tokio::test]
async fn coalesces_a_same_status_fetch_cohort_without_merging_call_state() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call(
                    "fetch-1",
                    "web_fetch",
                    json!({"url": "https://one.example"}),
                ),
                tool_call(
                    "fetch-2",
                    "web_fetch",
                    json!({"url": "https://two.example"}),
                ),
                tool_result("fetch-1", json!({"content": "one"})),
                tool_result("fetch-2", json!({"content": "two"})),
                finish(),
            ],
            opts(Some("call fetch twice in parallel"), false),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("│ call fetch twice in parallel\n\n  ▪ Fetched 2 URLs"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("https://one.example"));
    assert!(!snapshot.contains("https://two.example"));
}

/// "partitions a fetch cohort with interleaved failures into per-outcome groups"
#[tokio::test]
async fn partitions_a_fetch_cohort_with_interleaved_failures_into_per_outcome_groups() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call(
                    "fetch-1",
                    "web_fetch",
                    json!({"url": "https://one.example"}),
                ),
                tool_call(
                    "fetch-2",
                    "web_fetch",
                    json!({"url": "https://two.example"}),
                ),
                tool_call(
                    "fetch-3",
                    "web_fetch",
                    json!({"url": "https://three.example"}),
                ),
                tool_call(
                    "fetch-4",
                    "web_fetch",
                    json!({"url": "https://four.example"}),
                ),
                tool_result("fetch-1", json!({"content": "one"})),
                tool_error("fetch-2", "status 403"),
                tool_result("fetch-3", json!({"content": "three"})),
                tool_error("fetch-4", "status 429"),
                finish(),
            ],
            opts(Some("fetch four urls"), false),
        )
        .await;
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("▪ Fetched 2 URLs"), "{snapshot}");
    assert!(!snapshot.contains("https://one.example"));
    assert!(snapshot.contains(
        "  ⨯ Fetch 2 URLs\n  │ https://four.example status 429\n  │ https://two.example  status 403\n  └"
    ));
}

/// "renders a write as an all-added diff for a new file and a real diff after a read"
#[tokio::test]
async fn renders_a_write_as_an_all_added_diff_for_a_new_file_and_a_real_diff_after_a_read() {
    let harness = make_renderer(120, 60);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call(
                    "write-1",
                    "write_file",
                    json!({"filePath": "/workspace/knicks.txt", "content": "knicks\n"}),
                ),
                tool_result(
                    "write-1",
                    json!({"existed": false, "path": "/workspace/knicks.txt"}),
                ),
                tool_call(
                    "write-2",
                    "write_file",
                    json!({"filePath": "/workspace/knicks.txt", "content": "knicks\nnets\n"}),
                ),
                tool_result(
                    "write-2",
                    json!({"existed": true, "path": "/workspace/knicks.txt"}),
                ),
                finish(),
            ],
            opts(Some("write the teams"), false),
        )
        .await;
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("  ▪ Wrote /workspace/knicks.txt\n  │+ knicks\n  └"),
        "{snapshot}"
    );
    assert!(snapshot.contains("  │  knicks\n  │+ nets\n  └"));
}

/// "renders interleaved tool lifecycles in arrival order"
#[tokio::test]
async fn renders_interleaved_tool_lifecycles_in_arrival_order() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call("first", "first_search", json!({"query": "first"})),
                tool_result("first", json!({"result": "first result"})),
                tool_call("second", "second_search", json!({"query": "second"})),
                tool_result("second", json!({"result": "second result"})),
                finish(),
            ],
            opts(Some("run both searches"), false),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("▪ first_search"), "{snapshot}");
    assert!(snapshot.contains("first result"));
    assert!(snapshot.contains("▪ second_search"));
    assert!(snapshot.contains("second result"));
    assert!(snapshot.find("first_search") < snapshot.find("second_search"));
}

/// "renders a concurrent tool batch before any result arrives"
#[tokio::test]
async fn renders_a_concurrent_tool_batch_before_any_result_arrives() {
    let harness = make_renderer(120, 140);
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("search the tri-state area"), true));
    let driver = async {
        events
            .unbounded_send(AgentTUIStreamEvent::StepStart { model_id: None })
            .expect("send");
        for index in 1..=100 {
            events
                .unbounded_send(tool_call(
                    &format!("search-{index}"),
                    "web_search",
                    json!({"query": format!("tri-state-{index}")}),
                ))
                .expect("send");
        }
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("Search 100 queries"), "{snapshot}");
        let mentions = snapshot
            .match_indices("tri-state-")
            .filter(|(at, _)| {
                snapshot[at + "tri-state-".len()..]
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_digit())
            })
            .count();
        assert_eq!(mentions, 5);
        assert!(snapshot.contains("tri-state-100"));
        assert!(snapshot.contains("(95 more)"));
        assert!(!snapshot.contains("Searched"));
        assert!(!snapshot.contains("web_search"));
        drop(events);
    };
    tokio::join!(rendering, driver);
    harness.renderer.shutdown();
}

/// "shows a placeholder while a call's input streams, then upgrades it in place"
#[tokio::test]
async fn shows_a_placeholder_while_a_calls_input_streams_then_upgrades_it_in_place() {
    let harness = make_renderer(80, 30);
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("fetch the page"), true));
    let driver = async {
        events
            .unbounded_send(AgentTUIStreamEvent::StepStart { model_id: None })
            .expect("send");
        events
            .unbounded_send(AgentTUIStreamEvent::ToolCallPreparing {
                tool_call_id: "c1".into(),
                tool_name: "web_fetch".into(),
            })
            .expect("send");
        settle().await;
        harness.screen.expect_text("Fetch …");
        events
            .unbounded_send(tool_call(
                "c1",
                "web_fetch",
                json!({"url": "https://example.com"}),
            ))
            .expect("send");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(!snapshot.contains("Fetch …"));
        assert_eq!(count(&snapshot, "Fetch https://example.com"), 1);
        drop(events);
    };
    tokio::join!(rendering, driver);
    harness.renderer.shutdown();
}

/// "renders a preparing subagent tool row and upgrades it with the full call"
#[test]
fn renders_a_preparing_subagent_tool_row_and_upgrades_it_with_the_full_call() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    let view = subagents(&harness.renderer);
    view.upsert_tool(subagent_tool(
        "s1",
        "researcher",
        "cc1",
        "web_fetch",
        serde_json::Value::Null,
        SubagentToolStatus::Preparing,
        None,
    ));
    assert!(harness.screen.snapshot().contains("Fetch …"));
    view.upsert_tool(subagent_tool(
        "s1",
        "researcher",
        "cc1",
        "web_fetch",
        json!({"url": "https://example.com"}),
        SubagentToolStatus::Executing,
        None,
    ));
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("Fetch https://example.com"));
    assert!(!snapshot.contains("Fetch …"));
}

/// "omits the interrupt hint while waiting for the first stream event"
#[tokio::test]
async fn omits_the_interrupt_hint_while_waiting_for_the_first_stream_event() {
    let harness = make_renderer(80, 30);
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("hello"), true));
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("Thinking (0s)"), "{snapshot}");
        assert!(!snapshot.contains("Ctrl+C to interrupt"));
        drop(events);
    };
    tokio::join!(rendering, driver);
}

/// "keeps the authorization wait status while consuming a callback stream"
#[tokio::test]
async fn keeps_the_authorization_wait_status_while_consuming_a_callback_stream() {
    let harness = make_renderer(80, 30);
    harness.renderer.set_connection_auth_pending_count(1);
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(None, true));
    let driver = async {
        settle().await;
        assert!(harness.screen.snapshot().contains("Thinking (0s)"));
        drop(events);
    };
    tokio::join!(rendering, driver);
}

/// "uses an ASCII fallback for the turn pulse"
#[tokio::test]
async fn uses_an_ascii_fallback_for_the_turn_pulse() {
    let harness = make_renderer_with(80, 30, false);
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(&harness.renderer, "hello");
        harness.renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("hello"));
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("hello"), true));
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("* Thinking (0s)"), "{snapshot}");
        assert!(!snapshot.contains("⊙"));
        drop(events);
    };
    tokio::join!(rendering, driver);
}

/// "cooperatively cancels a running response on Ctrl+C and preserves the prompt"
#[tokio::test]
async fn cooperatively_cancels_a_running_response_on_ctrl_c_and_preserves_the_prompt() {
    let harness = make_renderer(80, 30);
    let (events, result, cancels, aborts) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("start a long response"), true));
    let driver = async {
        events
            .unbounded_send(assistant("t1", "partial response"))
            .expect("send");
        settle().await;
        harness.screen.expect_text("partial response");
        harness.renderer.push_key(TerminalKey::CtrlC);
        settle().await;
        assert_eq!(cancels.load(Ordering::SeqCst), 1);
        assert_eq!(aborts.load(Ordering::SeqCst), 0);
        harness.screen.expect_text("Cancelling turn…");
        events
            .unbounded_send(AgentTUIStreamEvent::TurnCancelled)
            .expect("send");
        drop(events);
    };
    let (outcome, ()) = tokio::join!(rendering, driver);
    assert_eq!(outcome, AgentTUIStreamOutcome::Completed);
    harness.screen.expect_text("Cancelled");

    // Control returns to the prompt rather than exiting; the next prompt works.
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(&harness.renderer, "still here");
        harness.renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("still here"));
    harness.renderer.shutdown();
}

/// "reassembles and renders a byte-split multi-line paste"
#[tokio::test]
async fn reassembles_and_renders_a_byte_split_multi_line_paste() {
    let harness = make_renderer(80, 30);
    let text = "first 😀\nsecond 界";
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        paste(&harness.renderer, text);
        settle().await;
        let snapshot = harness.screen.snapshot();
        let lines: Vec<&str> = snapshot.lines().collect();
        let first = lines.iter().position(|line| line.contains("first 😀"));
        let second = lines.iter().position(|line| line.contains("second 界"));
        assert!(first.is_some(), "{snapshot}");
        assert_eq!(second, first.map(|row| row + 1));
        assert!(!snapshot.contains("⏎"));
        harness.renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some(text));
}

/// "clears and arms on the first idle Ctrl+C, then exits on a second press"
#[tokio::test]
async fn clears_and_arms_on_the_first_idle_ctrl_c_then_exits_on_a_second_press() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let reading = renderer.read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(renderer, "draft message");
        renderer.push_key(TerminalKey::CtrlC);
        settle().await;
        assert!(!renderer.exit_requested());
        harness.screen.expect_text("Press Ctrl+C again to exit");
        type_text(renderer, "real message");
        settle().await;
        assert!(!harness.screen.contains("Press Ctrl+C again to exit"));
        renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("real message"));

    let reading = renderer.read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        renderer.push_key(TerminalKey::CtrlC);
        settle().await;
        assert!(!renderer.exit_requested());
        harness.screen.expect_text("Press Ctrl+C again to exit");
        renderer.push_key(TerminalKey::CtrlC);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read, None);
    assert!(renderer.exit_requested());
}

#[tokio::test]
async fn upstream_terminal_editing_prompt_deletes_previous_word() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let reading = renderer.read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(renderer, "one,  two_three 世界");
        renderer.push_key(crate::stream_format::terminal_key_from_event(
            KeyEvent::new(KeyCode::Backspace, KeyModifiers::ALT),
        ));
        renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("one,  two_three "));
}

/// "does not yank-pop after a controller-owned repaint key"
#[tokio::test]
async fn does_not_yank_pop_after_a_controller_owned_repaint_key() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let reading = renderer.read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(renderer, "one");
        renderer.push_key(TerminalKey::CtrlU);
        type_text(renderer, "two");
        renderer.push_key(TerminalKey::CtrlU);
        renderer.push_key(TerminalKey::CtrlY); // inserts "two"
        renderer.push_key(TerminalKey::CtrlR); // interrupts yank-pop
        renderer.push_key(TerminalKey::AltY); // must not replace it with "one"
        settle().await;
        renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("two"));
}

/// "windows a line longer than the terminal around the caret"
#[tokio::test]
async fn windows_a_line_longer_than_the_terminal_around_the_caret() {
    let harness = make_renderer(20, 30);
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(&harness.renderer, "abcdefghijklmnopqrstuvwxyz");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("xyz"));
        assert!(snapshot.contains('…'));
        assert!(!snapshot.contains("abcde"));
        harness.renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("abcdefghijklmnopqrstuvwxyz"));
}

/// "draws the block cursor over the character under it without inserting a cell"
#[tokio::test]
async fn draws_the_block_cursor_over_the_character_under_it_without_inserting_a_cell() {
    let harness = make_renderer(80, 30);
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(&harness.renderer, "hello");
        harness.renderer.push_key(TerminalKey::Left);
        harness.renderer.push_key(TerminalKey::Left);
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("hello"));
        assert!(!snapshot.contains('▏'));
        // eve asserts SGR 7 on the raw output; adam's styled view names it `inverse`.
        assert!(harness.screen.styled_text().contains("inverse»l"));
        harness.renderer.push_key(TerminalKey::Enter);
    };
    tokio::join!(reading, driver);
}

/// "inserts a newline on Shift+Enter and submits the whole multi-line buffer"
#[tokio::test]
async fn inserts_a_newline_on_shift_enter_and_submits_the_whole_multi_line_buffer() {
    let harness = make_renderer(80, 30);
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(&harness.renderer, "line one");
        harness.renderer.push_key(TerminalKey::Newline);
        type_text(&harness.renderer, "line two");
        harness.renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("line one\nline two"));
}

/// "moves the caret into the line above on ↑, then edits it"
#[tokio::test]
async fn moves_the_caret_into_the_line_above_on_up_then_edits_it() {
    let harness = make_renderer(80, 30);
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        paste(&harness.renderer, "ab\ncd");
        harness.renderer.push_key(TerminalKey::Up);
        type_text(&harness.renderer, "X");
        harness.renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("abX\ncd"));
}

/// "bounds a tall prompt and moves its viewport with the caret"
#[tokio::test]
async fn bounds_a_tall_prompt_and_moves_its_viewport_with_the_caret() {
    let harness = make_renderer(40, 8);
    let mut lines: Vec<String> = (1..=20).map(|index| format!("line {index}")).collect();
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let joined = lines.join("\n");
    let driver = async {
        settle().await;
        paste(&harness.renderer, &joined);
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.lines().count() <= 8, "{snapshot}");
        assert!(snapshot.contains("line 20"));
        assert!(snapshot.contains('…'));
        for _ in 0..15 {
            harness.renderer.push_key(TerminalKey::Up);
        }
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("line 5"), "{snapshot}");
        assert!(!snapshot.contains("line 20"));
        type_text(&harness.renderer, "X");
        harness.renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    lines[4].push('X');
    assert_eq!(read, Some(lines.join("\n")));
}

/// "renders reused stream block ids across separate prompt turns"
#[tokio::test]
async fn renders_reused_stream_block_ids_across_separate_prompt_turns() {
    let harness = make_renderer(80, 30);
    for (temp, answer, prompt) in [
        (72, "first answer", "first prompt"),
        (73, "second answer", "second prompt"),
    ] {
        harness
            .renderer
            .render_stream(
                vec![
                    tool_call("call_get_weather", "get_weather", json!({})),
                    tool_result("call_get_weather", json!({"tempF": temp})),
                    assistant("text:turn-0:0", answer),
                    assistant_complete("text:turn-0:0"),
                    finish(),
                ],
                opts(Some(prompt), true),
            )
            .await;
    }
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("first answer"));
    assert!(snapshot.contains("second answer"));
    assert_eq!(count(&snapshot, "get_weather"), 2);
}

/// "settles a tool block when its result arrives in a later stream pass"
#[tokio::test]
async fn settles_a_tool_block_when_its_result_arrives_in_a_later_stream_pass() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call("call_bash", "bash", json!({"command": "ls"})),
                finish(),
            ],
            opts(Some("list files"), true),
        )
        .await;
    assert!(harness.screen.snapshot().contains("Run ls"));
    assert!(!harness.screen.snapshot().contains("Ran ls"));
    harness
        .renderer
        .render_stream(
            vec![
                tool_result(
                    "call_bash",
                    json!({"exitCode": 0, "stderr": "", "stdout": "weather-codes.md\n"}),
                ),
                finish(),
            ],
            opts(None, true),
        )
        .await;
    harness.renderer.shutdown();
    assert!(harness.screen.snapshot().contains("▪ Ran ls"));
}

fn linear_auth(state: ConnectionAuthState) -> ConnectionAuthUpdate {
    ConnectionAuthUpdate {
        name: "linear".into(),
        description: "Authorization required for linear".into(),
        state,
        challenge: Some(crate::runner::ConnectionAuthChallenge {
            url: Some("https://connect.vercel.com/authorize/linear".into()),
            user_code: None,
            expires_at: None,
            instructions: None,
        }),
        reason: None,
    }
}

/// "settles an authorization block when its callback arrives in a later stream pass"
#[tokio::test]
async fn settles_an_authorization_block_when_its_callback_arrives_in_a_later_stream_pass() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("background", "researcher");
    subagents(renderer).background("background");
    renderer.upsert_connection_auth(linear_auth(ConnectionAuthState::Required));
    renderer
        .render_stream(vec![finish()], opts(None, true))
        .await;
    renderer.upsert_connection_auth(linear_auth(ConnectionAuthState::Pending));
    assert!(
        harness
            .screen
            .snapshot()
            .contains("linear · authorization · pending")
    );
    renderer
        .render_stream(vec![finish()], opts(None, true))
        .await;
    renderer.upsert_connection_auth(linear_auth(ConnectionAuthState::Settled(
        adam_protocol::message::AuthorizationOutcome::Authorized,
    )));
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert_eq!(count(&snapshot, "linear · authorization"), 1, "{snapshot}");
    assert!(snapshot.contains("linear · authorization · authorized"));
    assert!(snapshot.contains("Authorization complete"));
    assert!(!snapshot.contains("linear · authorization · required"));
    assert!(!snapshot.contains("linear · authorization · pending"));
    assert!(!snapshot.contains("Authorization required for linear"));
    assert!(!snapshot.contains("https://connect.vercel.com/authorize/linear"));
}

/// "does not commit partial live assistant rows while streaming over the viewport"
#[tokio::test]
async fn does_not_commit_partial_live_assistant_rows_while_streaming_over_the_viewport() {
    let harness = make_renderer(34, 8);
    let mut events: Vec<AgentTUIStreamEvent> = (1..=44)
        .map(|index| assistant("t1", &format!("word-{index:02} ")))
        .collect();
    events.push(assistant_complete("t1"));
    events.push(finish());
    harness
        .renderer
        .render_stream(events, opts(Some("overflow please"), false))
        .await;
    let snapshot = harness.screen.snapshot();
    assert_eq!(count(&snapshot, "word-01"), 1);
    assert_eq!(count(&snapshot, "word-22"), 1);
    assert_eq!(count(&snapshot, "word-44"), 1);
}

/// "strips terminal controls from streamed and out-of-band content"
#[tokio::test]
async fn strips_terminal_controls_from_streamed_and_out_of_band_content() {
    let harness = make_renderer(100, 40);
    let renderer = &harness.renderer;
    let osc = "\x1b]52;c;cGFzdGU=\x07";
    let dcs = "\x1bPqpayload\x1b\\";
    let c1_osc = "\u{9d}0;title\u{9c}";
    header(renderer);
    renderer.upsert_connection_auth(ConnectionAuthUpdate {
        name: format!("conn{osc}"),
        description: format!("desc {osc}"),
        state: ConnectionAuthState::Required,
        challenge: Some(crate::runner::ConnectionAuthChallenge {
            url: Some(format!("https://example.com/{osc}")),
            user_code: Some(format!("code{dcs}")),
            expires_at: None,
            instructions: Some(format!("follow {c1_osc}")),
        }),
        reason: Some(format!("because {osc}")),
    });
    let mut options = opts(None, true);
    options.reasoning = Some(crate::types::TerminalPartDisplayMode::Full);
    options.tools = Some(crate::types::TerminalPartDisplayMode::Full);
    renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::ReasoningDelta {
                    id: "r1".into(),
                    delta: format!("safe reason {osc}"),
                },
                AgentTUIStreamEvent::ReasoningComplete { id: "r1".into() },
                tool_call(
                    "c1",
                    &format!("get_weather{osc}"),
                    json!({ format!("city{osc}"): format!("SF{dcs}") }),
                ),
                tool_result("c1", json!({"text": format!("done {c1_osc}")})),
                assistant("t1", &format!("safe assistant {osc}")),
                assistant_complete("t1"),
                AgentTUIStreamEvent::Error {
                    error_text: format!("session failed {dcs}"),
                    hint: None,
                    detail: Some(format!("detail {osc}")),
                },
                finish(),
            ],
            options,
        )
        .await;
    subagents(renderer).upsert_step(SubagentStepUpdate {
        call_id: "s1".into(),
        subagent_name: format!("researcher{osc}"),
        section_key: 0,
        reasoning: format!("child reason {osc}"),
        message: format!("child message {dcs}"),
        finalized: true,
    });
    subagents(renderer).upsert_tool(subagent_tool(
        "s1",
        &format!("researcher{osc}"),
        "cc1",
        &format!("lookup{osc}"),
        json!({"query": format!("weather{dcs}")}),
        SubagentToolStatus::Done,
        Some(json!({"result": format!("clear{c1_osc}")})),
    ));
    let mut raw = String::new();
    for frame in harness.screen.frames() {
        raw.push_str(&frame.to_text());
    }
    raw.push_str(&harness.screen.snapshot());
    assert!(raw.contains("safe assistant"));
    assert!(raw.contains("safe reason"));
    assert!(raw.contains("get_weather"));
    assert!(raw.contains("session failed"));
    assert!(raw.contains("researcher"));
    assert!(raw.contains("conn"));
    for forbidden in ["\x1b]", "\x1bP", "\x1b\\", "\x07", "\u{9d}", "\u{9c}"] {
        let leaked: Vec<&str> = raw
            .lines()
            .filter(|line| line.contains(forbidden))
            .collect();
        assert!(leaked.is_empty(), "{forbidden:?} leaked: {leaked:?}");
    }
}

/// "nests subagent steps and tools under a subagent header"
#[test]
fn nests_subagent_steps_and_tools_under_a_subagent_header() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    let view = subagents(&harness.renderer);
    view.upsert_step(SubagentStepUpdate {
        call_id: "s1".into(),
        subagent_name: "researcher".into(),
        section_key: 0,
        reasoning: "comparing cities".into(),
        message: "Looking into NYC.".into(),
        finalized: true,
    });
    view.upsert_tool(subagent_tool(
        "s1",
        "researcher",
        "cc1",
        "get_weather",
        json!({"city": "NYC"}),
        SubagentToolStatus::Done,
        Some(json!({"tempF": 61})),
    ));
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("※ subagent(researcher)"), "{snapshot}");
    assert!(snapshot.contains("get_weather"));
}

/// "keeps late background child output inside its section across parent turns"
#[tokio::test]
async fn keeps_late_background_child_output_inside_its_section_across_parent_turns() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("s1", "researcher");
    subagents(renderer).background("s1");
    renderer
        .render_stream(
            vec![
                assistant("parent-1", "Research task started."),
                assistant_complete("parent-1"),
                finish(),
            ],
            opts(None, true),
        )
        .await;
    renderer
        .render_stream(
            vec![
                assistant("parent-2", "It is still running."),
                assistant_complete("parent-2"),
                finish(),
            ],
            opts(Some("cool"), true),
        )
        .await;
    subagents(renderer).upsert_tool(subagent_tool(
        "s1",
        "researcher",
        "dig-1",
        "dig",
        json!({"phase": "sources"}),
        SubagentToolStatus::Executing,
        None,
    ));
    let snapshot = harness.screen.snapshot();
    let at = |needle: &str| snapshot.find(needle);
    let header_at = at("※ subagent(researcher)");
    let first_parent = at("Research task started.");
    let user = at("cool");
    let second_parent = at("It is still running.");
    assert!(first_parent.is_some(), "{snapshot}");
    assert!(user > first_parent);
    assert!(second_parent > user);
    assert!(header_at > second_parent, "{snapshot}");
    let child = snapshot[header_at.unwrap_or(0)..].find("dig");
    assert!(child.is_some());
}

/// "swaps a dispatch's preparing placeholder for the section header"
#[tokio::test]
async fn swaps_a_dispatchs_preparing_placeholder_for_the_section_header() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    let (events, result, _, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(None, true));
    let driver = async {
        events
            .unbounded_send(AgentTUIStreamEvent::ToolCallPreparing {
                tool_call_id: "sub1".into(),
                tool_name: "agent".into(),
            })
            .expect("send");
        settle().await;
        harness.screen.expect_text("Delegate");
        subagents(renderer).mark_child_tool_call_id("sub1");
        subagents(renderer).begin("sub1", "agent");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("※ subagent(self)"), "{snapshot}");
        assert!(!snapshot.contains("Delegate"));
        drop(events);
    };
    tokio::join!(rendering, driver);
    renderer.shutdown();
    assert!(harness.screen.snapshot().contains("※ subagent(self)"));
}

/// "windows subagent children by latest activity, not announce order"
#[test]
fn windows_subagent_children_by_latest_activity_not_announce_order() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    let view = subagents(&harness.renderer);
    let names = ["web_fetch", "web_search", "bash", "read_file"];
    let upsert = |index: usize, done: bool| {
        view.upsert_tool(subagent_tool(
            "s1",
            "agent",
            &format!("c{index}"),
            names[index % names.len()],
            json!({"url": format!("u{index}"), "query": format!("q{index}"),
                   "command": format!("cmd{index}"), "filePath": format!("f{index}")}),
            if done {
                SubagentToolStatus::Done
            } else {
                SubagentToolStatus::Executing
            },
            done.then(|| json!({"ok": true})),
        ));
    };
    for index in 1..=8 {
        upsert(index, false);
    }
    upsert(1, true);
    upsert(2, true);
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("Ran cmd2"), "{snapshot}");
    assert!(snapshot.contains("(7 more)"));
    assert!(!snapshot.contains("cmd6"));
}

/// "collapses a completed section to its Done header and activity footnote"
#[test]
fn collapses_a_completed_section_to_its_done_header_and_activity_footnote() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    let view = subagents(&harness.renderer);
    view.upsert_step(SubagentStepUpdate {
        call_id: "s1".into(),
        subagent_name: "echo-marker".into(),
        section_key: 0,
        reasoning: String::new(),
        message: "SUBAGENT_TOKEN=echo-marker-9F2X".into(),
        finalized: true,
    });
    view.upsert_tool(subagent_tool(
        "s1",
        "echo-marker",
        "cc1",
        "web_fetch",
        json!({"url": "https://one.example"}),
        SubagentToolStatus::Done,
        Some(json!({"ok": true})),
    ));
    assert!(
        harness
            .screen
            .snapshot()
            .contains("Fetched https://one.example")
    );
    assert!(!harness.screen.snapshot().contains("Done"));
    view.complete("s1", true);
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("※ subagent(echo-marker)"));
    assert!(snapshot.contains("  └ Done. Fetched 1 URL"), "{snapshot}");
    assert!(!snapshot.contains("SUBAGENT_TOKEN=echo-marker-9F2X"));
}

/// "commits an authoritative background completion out of the live prompt region"
#[tokio::test]
async fn commits_an_authoritative_background_completion_out_of_the_live_prompt_region() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("s1", "researcher");
    subagents(renderer).background("s1");
    subagents(renderer).upsert_tool(subagent_tool(
        "s1",
        "researcher",
        "dig-1",
        "dig",
        json!({"phase": "sources"}),
        SubagentToolStatus::Done,
        Some(json!({"ok": true})),
    ));
    subagents(renderer).complete("s1", true);
    assert!(
        harness
            .screen
            .scrollback()
            .to_text()
            .contains("subagent(researcher)")
    );
    let reading = renderer.read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        type_text(renderer, "next message");
        settle().await;
        // eve slices the raw output after the commit; adam's live region is that repaint area.
        assert!(
            !harness
                .screen
                .live_region()
                .to_text()
                .contains("subagent(researcher)")
        );
        renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("next message"));
}
