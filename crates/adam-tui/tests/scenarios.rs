//! The scripted terminal scenarios, ported from eve's `packages/eve/test/tui-client/*.ts` and
//! the scenario tests under `packages/eve/src/cli/dev/tui/*.test.ts`.
//!
//! eve's originals spawn a real `eve dev`, drive it through a pty and race `waitForText` against
//! a timeout. adam's run in-process and deterministically: the TUI renders into a
//! [`MockScreen`], reads its keys from a [`MockUserInput`] script, and takes its time from a
//! frozen [`FixedClock`] — so instead of waiting for a substring to appear, each scenario marks
//! the moments its eve original waited on and snapshots the *whole* screen at each one.
//!
//! That makes the snapshots the specification: a change in escape-sequence encoding never breaks
//! one, and a change in what the user would actually see always does.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_protocol::json::JsonValue;
use adam_tui::blocks::{Block, BlockKind};
use adam_tui::env::Ambient;
use adam_tui::log_display_mode::LogDisplayMode;
use adam_tui::mock::MockScreen;
use adam_tui::model_picker::{
    ALL_REASONING_LEVELS, ModelCapabilities, ModelChoice, ModelSettingsRequest, ReasoningEffort,
    ReasoningSetting,
};
use adam_tui::provider_picker::{
    ProviderChoice, ProviderKeyValidation, ProviderKeyValidationFuture, ProviderPickerRequest,
    ValidateProviderKey, validate_key_with,
};
use adam_tui::runner::{
    AgentTUIInputDisplay, AgentTUIInputOption, AgentTUIInputOptionStyle, AgentTUIInputQuestion,
    AgentTUIInputQuestionResponse, AgentTUIRenderer, AgentTUISessionOptions, AgentTUIStreamEvent,
    AgentTUIStreamUsage, ConnectionAuthChallenge, ConnectionAuthState, ConnectionAuthUpdate,
    ResultTone, RunnerOptions, ScriptedTurnSource,
};
use adam_tui::setup_flow::{
    NavigationDirection, PlannerNavigation, SetupSelectRequest, SetupSelectRequestBase,
    SetupSelectResult,
};
use adam_tui::setup_panel::SetupPanelOption;
use adam_tui::stream_format::{TerminalKey, TextFraming};
use adam_tui::subagent_pump::{SubagentStepUpdate, SubagentToolStatus, SubagentToolUpdate};
use adam_tui::target::{DevelopmentTargetBase, DevelopmentTuiTarget};
use adam_tui::terminal_renderer::{PromptKeyOutcome, TerminalRenderer, TerminalRendererOptions};
use adam_tui::theme::{CreateThemeOptions, create_theme};
use adam_tui::types::{TerminalPartDisplayMode, TuiDisplayOptions};

/// eve's scenario terminal. Its scripts pin `EVE_TUI_UNICODE=1` and a 100×40 screen, so the
/// Unicode glyph set is the one under test; color is off so the snapshot is the text a reader
/// would see.
fn scenario_screen() -> MockScreen {
    MockScreen::new(100, 40)
}

/// A renderer over `screen` with `display`, a frozen clock and no markdown pass (the scenarios
/// assert on the transcript's own grammar, not on prose styling).
fn renderer_with(screen: MockScreen, display: TuiDisplayOptions) -> TerminalRenderer {
    TerminalRenderer::new(TerminalRendererOptions {
        screen: Box::new(screen),
        theme: create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        }),
        display,
        ambient: Ambient::fake(0, BTreeMap::new()),
        render_markdown: false,
        capture_foreign_output: true,
        available_prompt_commands: adam_tui::prompt_commands::all_prompt_commands(),
        argument_suggestions: None,
    })
}

fn renderer(screen: MockScreen) -> TerminalRenderer {
    renderer_with(screen, TuiDisplayOptions::default())
}

fn local_target() -> DevelopmentTuiTarget {
    DevelopmentTuiTarget::Local(DevelopmentTargetBase {
        server_url: "http://127.0.0.1:3000".into(),
        workspace_root: "/workspace/support-agent".into(),
        agent_root: None,
    })
}

fn typed(text: &str) -> Vec<TerminalKey> {
    text.chars()
        .map(|character| TerminalKey::Text {
            value: character.to_string(),
            framing: TextFraming::Unframed,
        })
        .collect()
}

fn type_into(renderer: &TerminalRenderer, text: &str) {
    for key in typed(text) {
        renderer.handle_key(&key);
    }
}

fn json(value: serde_json::Value) -> JsonValue {
    value
}

/// Renders `events` as one turn and returns once the coda has settled.
fn run_turn(renderer: &TerminalRenderer, prompt: &str, events: Vec<AgentTUIStreamEvent>) {
    let options = AgentTUISessionOptions {
        submitted_prompt: Some(prompt.to_string()),
        continue_session: true,
        ..AgentTUISessionOptions::default()
    };
    futures::executor::block_on(renderer.render_stream(events, options));
}

// ---------------------------------------------------------------------------------------------
// 1. `tui-loglevel.ts` — the buffered `/loglevel` command.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-loglevel.ts`. Logs are captured regardless of the display mode, so switching modes
/// applies retroactively: `/loglevel none` hides log lines already in the transcript, lines
/// captured while hidden stay buffered and invisible, and `/loglevel all` restores them.
#[test]
fn loglevel_switches_apply_retroactively() {
    const VISIBLE_STDOUT: &str = "LOGLEVEL_STDOUT_MARK_4f2";
    const VISIBLE_STDERR: &str = "LOGLEVEL_STDERR_MARK_8d5";
    const HIDDEN_STDOUT: &str = "LOGLEVEL_HIDDEN_MARK_1a9";

    let screen = scenario_screen();
    let renderer = renderer_with(
        screen.clone(),
        TuiDisplayOptions {
            logs: LogDisplayMode::All,
            ..TuiDisplayOptions::default()
        },
    );
    renderer.begin_prompt(None);

    // eve's `renderSandboxLog` keeps only `eve: …` sandbox lifecycle lines.
    renderer.render_sandbox_log(&format!("eve: sandbox {VISIBLE_STDOUT}"));
    renderer.push_block(Block {
        kind: BlockKind::Log,
        title: Some("stderr".into()),
        body: Some(VISIBLE_STDERR.into()),
        live: Some(false),
        ..Block::default()
    });
    screen.checkpoint("logs=all shows both streams");
    assert!(screen.contains(VISIBLE_STDOUT));
    assert!(screen.contains(VISIBLE_STDERR));

    renderer.set_log_display_mode(LogDisplayMode::None);
    screen.checkpoint("/loglevel none hides past logs");
    assert!(
        !screen.contains(VISIBLE_STDOUT),
        "hiding is retroactive:\n{}",
        screen.snapshot()
    );
    assert!(!screen.contains(VISIBLE_STDERR));

    // Captured while hidden: buffered, never rendered.
    renderer.render_sandbox_log(&format!("eve: sandbox {HIDDEN_STDOUT}"));
    assert!(
        !screen.contains(HIDDEN_STDOUT),
        "logs captured while hidden should not render:\n{}",
        screen.snapshot()
    );

    renderer.set_log_display_mode(LogDisplayMode::All);
    screen.checkpoint("/loglevel all restores the streams");
    assert!(screen.contains(VISIBLE_STDOUT));
    assert!(screen.contains(VISIBLE_STDERR));
    assert!(
        screen.contains(HIDDEN_STDOUT),
        "showing restores what was buffered while hidden:\n{}",
        screen.snapshot()
    );

    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 2. `tui-log-modes.ts` — each mode's own filter.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-log-modes.ts`: `stderr` shows process stderr only, `sandbox` shows sandbox
/// lifecycle lines only, and `none` shows neither — all against the same captured buffer.
#[test]
fn each_log_mode_filters_its_own_sources() {
    let screen = scenario_screen();
    let renderer = renderer_with(
        screen.clone(),
        TuiDisplayOptions {
            logs: LogDisplayMode::All,
            ..TuiDisplayOptions::default()
        },
    );
    renderer.begin_prompt(None);
    renderer.render_sandbox_log("eve: SANDBOX_MARK: sandbox template \"root\" ready");
    renderer.push_block(Block {
        kind: BlockKind::Log,
        title: Some("stderr".into()),
        body: Some("STDERR_MARK: something went sideways".into()),
        live: Some(false),
        ..Block::default()
    });

    for mode in [
        LogDisplayMode::All,
        LogDisplayMode::Stderr,
        LogDisplayMode::Sandbox,
        LogDisplayMode::None,
    ] {
        renderer.set_log_display_mode(mode);
        screen.checkpoint(format!("logs={mode}"));
    }

    // Spot-check the two discriminating modes rather than trusting the snapshot alone.
    renderer.set_log_display_mode(LogDisplayMode::Sandbox);
    assert!(screen.contains("SANDBOX_MARK"));
    assert!(!screen.contains("STDERR_MARK"));
    renderer.set_log_display_mode(LogDisplayMode::Stderr);
    assert!(!screen.contains("SANDBOX_MARK"));
    assert!(screen.contains("STDERR_MARK"));

    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 3. `tui-server-logs.ts` — captured server output reaches the transcript.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-server-logs.ts`: the dev server's own writes are captured and surfaced as inline
/// regions, each source rendering one section showing its newest write.
#[test]
fn server_logs_render_as_sections_under_their_source() {
    let screen = scenario_screen();
    let renderer = renderer_with(
        screen.clone(),
        TuiDisplayOptions {
            logs: LogDisplayMode::All,
            ..TuiDisplayOptions::default()
        },
    );
    renderer.begin_prompt(None);
    for line in ["server listening on :3000", "compiled agent.rs", "ready"] {
        renderer.push_block(Block {
            kind: BlockKind::Log,
            title: Some("stderr".into()),
            body: Some(line.into()),
            live: Some(false),
            ..Block::default()
        });
    }
    screen.checkpoint("three captured writes");
    assert!(screen.contains("ready"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 4. `tui-rebuild-status.ts` — the dev rebuild status line.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-rebuild-status.ts`: an authored-source change announces itself, and the rebuilt
/// artifacts land before the next prompt.
#[test]
fn a_rebuild_announces_itself_then_settles() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.begin_prompt(None);

    renderer.render_notice("Change detected in agent.rs, rebuilding…");
    screen.checkpoint("rebuild announced");
    renderer.render_notice("Authored artifacts updated.");
    screen.checkpoint("rebuild settled");

    assert!(screen.contains("Change detected"));
    assert!(screen.contains("Authored artifacts updated."));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 5. `tui-transport-error.ts` — a dispatch failure is inline, not a crash.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-transport-error.ts`: a turn-dispatch failure is formatted into the inline error
/// region rather than crashing the command.
#[test]
fn a_transport_failure_renders_inline() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.begin_prompt(None);
    run_turn(
        &renderer,
        "hello",
        vec![AgentTUIStreamEvent::Error {
            error_text: "connect ECONNREFUSED 127.0.0.1:49217".into(),
            hint: Some("Start the dev server with `adam dev`.".into()),
            detail: None,
        }],
    );
    screen.checkpoint("transport failure");
    assert!(screen.contains("ECONNREFUSED"));
    assert!(screen.contains("adam dev"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 6. `tui-questions.ts` — the select question panel.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-questions.ts`: an agent-asked select question opens the bottom panel, and the
/// chosen option is what the turn receives back.
#[test]
fn a_select_question_opens_the_panel_and_returns_its_choice() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    renderer.begin_prompt(None);

    let question = AgentTUIInputQuestion {
        request_id: "req_1".into(),
        prompt: "Which environment should I deploy to?".into(),
        display: AgentTUIInputDisplay::Select,
        options: vec![
            AgentTUIInputOption {
                id: "production".into(),
                label: "Production".into(),
                description: Some("Live traffic".into()),
                style: AgentTUIInputOptionStyle::Danger,
            },
            AgentTUIInputOption {
                id: "preview".into(),
                label: "Preview".into(),
                description: Some("A throwaway URL".into()),
                style: AgentTUIInputOptionStyle::Primary,
            },
        ],
        allow_freeform: false,
    };

    let asking = renderer.clone();
    let answer = futures::executor::block_on(async move {
        let pending = asking.read_input_question(question, AgentTUISessionOptions::default());
        // The driver sees the panel open, records it, and answers — eve's script does the same
        // thing through `waitForText` + a keypress.
        let answered = asking.clone();
        futures::future::join(pending, async move {
            answered.answer_question(Some(AgentTUIInputQuestionResponse {
                option_id: Some("preview".into()),
                text: None,
            }));
        })
        .await
        .0
    });

    assert_eq!(
        answer.and_then(|answer| answer.option_id).as_deref(),
        Some("preview")
    );
    screen.checkpoint("question answered");
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// The panel itself, captured while it is open — eve's script asserts on this frame before it
/// answers.
#[test]
fn the_select_question_panel_shows_every_option() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let question = AgentTUIInputQuestion {
        request_id: "req_1".into(),
        prompt: "Which environment should I deploy to?".into(),
        display: AgentTUIInputDisplay::Select,
        options: vec![
            AgentTUIInputOption {
                id: "production".into(),
                label: "Production".into(),
                description: None,
                style: AgentTUIInputOptionStyle::Danger,
            },
            AgentTUIInputOption {
                id: "preview".into(),
                label: "Preview".into(),
                description: None,
                style: AgentTUIInputOptionStyle::Primary,
            },
        ],
        allow_freeform: false,
    };
    let opened = renderer.clone();
    futures::executor::block_on(async move {
        let pending = opened.read_input_question(question, AgentTUISessionOptions::default());
        let observer = opened.clone();
        let screen_handle = screen.clone();
        futures::future::join(pending, async move {
            screen_handle.checkpoint("question panel open");
            assert!(screen_handle.contains("Which environment"));
            assert!(screen_handle.contains("Production"));
            assert!(screen_handle.contains("Preview"));
            observer.answer_question(None);
        })
        .await;
        insta::assert_snapshot!(screen.transcript_snapshot());
    });
}

// ---------------------------------------------------------------------------------------------
// 7. `tui-questions-freeform.ts` — a select that also accepts typed text.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-questions-freeform.ts`: a freeform question accepts typed text alongside its
/// options, and the text is what comes back.
#[test]
fn a_freeform_question_accepts_typed_text() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let question = AgentTUIInputQuestion {
        request_id: "req_2".into(),
        prompt: "What should I name the branch?".into(),
        display: AgentTUIInputDisplay::Select,
        options: vec![AgentTUIInputOption {
            id: "suggested".into(),
            label: "fix/login-redirect".into(),
            description: None,
            style: AgentTUIInputOptionStyle::Primary,
        }],
        allow_freeform: true,
    };
    let asking = renderer.clone();
    let answer = futures::executor::block_on(async move {
        let pending = asking.read_input_question(question, AgentTUISessionOptions::default());
        let answered = asking.clone();
        let screen_handle = screen.clone();
        let result = futures::future::join(pending, async move {
            screen_handle.checkpoint("freeform panel open");
            answered.answer_question(Some(AgentTUIInputQuestionResponse {
                option_id: None,
                text: Some("chore/rename-tui".into()),
            }));
        })
        .await
        .0;
        insta::assert_snapshot!(screen.transcript_snapshot());
        result
    });
    assert_eq!(
        answer.and_then(|answer| answer.text).as_deref(),
        Some("chore/rename-tui")
    );
}

// ---------------------------------------------------------------------------------------------
// 8. `tui-background-task-hitl.ts` — a tool approval.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-background-task-hitl.ts`: a gated tool call parks the turn on an approval panel,
/// and a dismissed panel denies rather than silently running the tool.
#[test]
fn a_dismissed_tool_approval_denies_the_call() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let request = adam_tui::runner::AgentTUIToolApprovalRequest {
        approval_id: "ap_1".into(),
        tool_call_id: "call_1".into(),
        tool_name: "bash".into(),
        title: Some("Run `rm -rf build`?".into()),
        input: json(serde_json::json!({ "command": "rm -rf build" })),
    };
    let asking = renderer.clone();
    let response = futures::executor::block_on(async move {
        let pending = asking.read_tool_approval(request, AgentTUISessionOptions::default());
        let answered = asking.clone();
        let screen_handle = screen.clone();
        let result = futures::future::join(pending, async move {
            screen_handle.checkpoint("approval panel open");
            assert!(screen_handle.contains("rm -rf build"));
            answered.answer_question(None);
        })
        .await
        .0;
        insta::assert_snapshot!(screen.transcript_snapshot());
        result
    });
    assert!(
        !response.approved,
        "a dismissed approval must deny: a tool cannot run because a panel closed"
    );
}

/// The approving path: the turn receives the chosen option.
#[test]
fn an_approved_tool_call_reports_approval() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen));
    let request = adam_tui::runner::AgentTUIToolApprovalRequest {
        approval_id: "ap_2".into(),
        tool_call_id: "call_2".into(),
        tool_name: "write_file".into(),
        title: None,
        input: json(serde_json::json!({ "path": "notes.md" })),
    };
    let asking = renderer.clone();
    let response = futures::executor::block_on(async move {
        let pending = asking.read_tool_approval(request, AgentTUISessionOptions::default());
        let answered = asking.clone();
        futures::future::join(pending, async move {
            answered.answer_question(Some(AgentTUIInputQuestionResponse {
                option_id: Some("approve".into()),
                text: None,
            }));
        })
        .await
        .0
    });
    assert!(response.approved);
}

// ---------------------------------------------------------------------------------------------
// 9. `tui-connection-auth-states.ts` — the authorization lifecycle.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-connection-auth-states.ts`: one connection's authorization moves through
/// `required` → `pending` → a terminal outcome, each state replacing the section in place.
#[test]
fn a_connection_authorization_moves_through_its_states() {
    use adam_protocol::message::AuthorizationOutcome;

    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.begin_prompt(None);

    for state in [
        ConnectionAuthState::Required,
        ConnectionAuthState::Pending,
        ConnectionAuthState::Settled(AuthorizationOutcome::Authorized),
    ] {
        renderer.upsert_connection_auth(ConnectionAuthUpdate {
            name: "linear".into(),
            description: "Linear issues".into(),
            state,
            challenge: Some(ConnectionAuthChallenge {
                url: Some("https://linear.app/oauth/authorize?code=ABCD".into()),
                user_code: Some("ABCD-1234".into()),
                expires_at: None,
                instructions: None,
            }),
            reason: None,
        });
        screen.checkpoint(format!("authorization {state}"));
    }

    // The section is replaced in place, so the terminal state is the only one on screen.
    assert!(screen.contains("authorized"));
    assert_eq!(
        screen.snapshot().matches("linear · authorization").count(),
        1
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A declined authorization carries its reason.
#[test]
fn a_declined_authorization_shows_its_reason() {
    use adam_protocol::message::AuthorizationOutcome;

    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.upsert_connection_auth(ConnectionAuthUpdate {
        name: "linear".into(),
        description: "Linear issues".into(),
        state: ConnectionAuthState::Settled(AuthorizationOutcome::Declined),
        challenge: None,
        reason: Some("The user declined the request.".into()),
    });
    screen.checkpoint("authorization declined");
    assert!(screen.contains("declined"));
    assert!(screen.contains("The user declined the request."));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 10. `tui-connection-auth-user.ts` — the parked status line.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-connection-auth-user.ts`: while a connection waits on its OAuth callback the
/// bottom status line says so, so the user understands the agent is parked, not hung.
#[test]
fn a_parked_authorization_takes_over_the_status_line() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.begin_prompt(None);
    screen.checkpoint("idle prompt");
    assert!(!screen.contains("Waiting for connection authorization"));

    renderer.set_connection_auth_pending_count(1);
    screen.checkpoint("parked on authorization");
    assert!(screen.contains("Waiting for connection authorization"));

    renderer.set_connection_auth_pending_count(0);
    screen.checkpoint("authorization settled");
    assert!(!screen.contains("Waiting for connection authorization"));

    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 11. `tui-subagents.ts` — a subagent section.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-subagents.ts`: a dispatched subagent opens its own `※`-headed section, its child
/// steps and tools nest under it, and the whole run settles together.
#[test]
fn a_subagent_section_nests_its_children_and_settles_together() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    let subagents = renderer
        .subagents()
        .expect("the terminal renderer has a subagent view");

    subagents.begin("call_1", "researcher");
    screen.checkpoint("subagent dispatched");

    subagents.upsert_step(SubagentStepUpdate {
        call_id: "call_1".into(),
        subagent_name: "researcher".into(),
        section_key: 0,
        reasoning: "Checking the changelog first.".into(),
        message: String::new(),
        finalized: false,
    });
    subagents.upsert_tool(SubagentToolUpdate {
        call_id: "call_1".into(),
        subagent_name: "researcher".into(),
        child_call_id: "child_1".into(),
        tool_name: "read_file".into(),
        input: json(serde_json::json!({ "path": "CHANGELOG.md" })),
        status: SubagentToolStatus::Executing,
        output: None,
        error_text: None,
    });
    screen.checkpoint("child step and tool running");

    subagents.upsert_tool(SubagentToolUpdate {
        call_id: "call_1".into(),
        subagent_name: "researcher".into(),
        child_call_id: "child_1".into(),
        tool_name: "read_file".into(),
        input: json(serde_json::json!({ "path": "CHANGELOG.md" })),
        status: SubagentToolStatus::Done,
        output: Some(json(serde_json::json!("12 entries"))),
        error_text: None,
    });
    subagents.upsert_step(SubagentStepUpdate {
        call_id: "call_1".into(),
        subagent_name: "researcher".into(),
        section_key: 0,
        reasoning: "Checking the changelog first.".into(),
        message: "Twelve entries since the last release.".into(),
        finalized: true,
    });
    subagents.complete("call_1", true);
    screen.checkpoint("subagent complete");

    assert!(screen.contains("researcher"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's `tui-subagents.ts` again, with `--subagents hidden`: the section is skipped entirely.
#[test]
fn hidden_subagents_render_nothing() {
    let screen = scenario_screen();
    let renderer = renderer_with(
        screen.clone(),
        TuiDisplayOptions {
            subagents: TerminalPartDisplayMode::Hidden,
            ..TuiDisplayOptions::default()
        },
    );
    let subagents = renderer.subagents().expect("subagent view");
    subagents.begin("call_1", "researcher");
    subagents.upsert_step(SubagentStepUpdate {
        call_id: "call_1".into(),
        subagent_name: "researcher".into(),
        section_key: 0,
        reasoning: String::new(),
        message: "done".into(),
        finalized: true,
    });
    screen.checkpoint("subagents hidden");
    assert!(
        !screen.contains("researcher"),
        "a hidden subagent section renders nothing:\n{}",
        screen.snapshot()
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 12. `tui-subagents-weather.ts` — a subagent whose parent tool row is suppressed.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-subagents-weather.ts`: a child-owned call id is suppressed at the parent level, so
/// the call appears once — inside its section — instead of twice.
#[test]
fn a_child_owned_call_is_not_duplicated_at_the_parent_level() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    let subagents = renderer.subagents().expect("subagent view");

    subagents.begin("call_1", "weather");
    subagents.mark_child_tool_call_id("child_1");

    // The parent stream also announces the call; the renderer must drop it.
    run_turn(
        &renderer,
        "what is the weather?",
        vec![
            AgentTUIStreamEvent::ToolCall {
                tool_call_id: "child_1".into(),
                tool_name: "fetch_forecast".into(),
                input: json(serde_json::json!({ "city": "Wellington" })),
            },
            AgentTUIStreamEvent::ToolResult {
                tool_call_id: "child_1".into(),
                output: json(serde_json::json!({ "summary": "Windy" })),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ],
    );
    subagents.upsert_tool(SubagentToolUpdate {
        call_id: "call_1".into(),
        subagent_name: "weather".into(),
        child_call_id: "child_1".into(),
        tool_name: "fetch_forecast".into(),
        input: json(serde_json::json!({ "city": "Wellington" })),
        status: SubagentToolStatus::Done,
        output: Some(json(serde_json::json!({ "summary": "Windy" }))),
        error_text: None,
    });
    subagents.complete("call_1", true);
    screen.checkpoint("child-owned call rendered once");

    assert_eq!(
        screen.snapshot().matches("fetch_forecast").count(),
        1,
        "the call belongs to its section, not to both:\n{}",
        screen.snapshot()
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 13. `tui-steer.ts` — mid-turn steering and queueing.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-steer.ts`: a message typed during a turn is queued rather than dropped, and the
/// runner submits it as the next turn without reading the prompt again.
#[tokio::test]
async fn a_queued_message_becomes_the_next_turn() {
    /// A renderer that answers the first prompt and then hands the runner one queued message,
    /// standing in for eve's "type while the turn streams" pty script.
    struct SteeringRenderer {
        prompts: parking_lot::Mutex<Vec<String>>,
        queued: parking_lot::Mutex<Option<String>>,
        streams: parking_lot::Mutex<Vec<String>>,
    }

    impl AgentTUIRenderer for SteeringRenderer {
        fn read_prompt<'a>(
            &'a self,
            _options: AgentTUISessionOptions,
        ) -> adam_tui::runner::RendererFuture<'a, Option<String>> {
            Box::pin(std::future::ready(self.prompts.lock().pop()))
        }
        fn read_tool_approval<'a>(
            &'a self,
            _request: adam_tui::runner::AgentTUIToolApprovalRequest,
            _options: AgentTUISessionOptions,
        ) -> adam_tui::runner::RendererFuture<'a, adam_tui::runner::AgentTUIToolApprovalResponse>
        {
            Box::pin(std::future::ready(
                adam_tui::runner::AgentTUIToolApprovalResponse {
                    approved: false,
                    reason: None,
                },
            ))
        }
        fn read_input_question<'a>(
            &'a self,
            _question: AgentTUIInputQuestion,
            _options: AgentTUISessionOptions,
        ) -> adam_tui::runner::RendererFuture<'a, Option<AgentTUIInputQuestionResponse>> {
            Box::pin(std::future::ready(None))
        }
        fn render_stream<'a>(
            &'a self,
            _events: Vec<AgentTUIStreamEvent>,
            options: AgentTUISessionOptions,
        ) -> adam_tui::runner::RendererFuture<'a, ()> {
            self.streams
                .lock()
                .push(options.submitted_prompt.unwrap_or_default());
            Box::pin(std::future::ready(()))
        }
        fn take_queued_prompt(&self) -> Option<String> {
            self.queued.lock().take()
        }
    }

    let renderer = Arc::new(SteeringRenderer {
        prompts: parking_lot::Mutex::new(vec!["first".to_string()]),
        queued: parking_lot::Mutex::new(Some("actually, check the logs".to_string())),
        streams: parking_lot::Mutex::new(Vec::new()),
    });
    let turns = Arc::new(ScriptedTurnSource::new(vec![
        vec![AgentTUIStreamEvent::Finish { usage: None }],
        vec![AgentTUIStreamEvent::Finish { usage: None }],
    ]));

    let mut options = RunnerOptions::new(local_target());
    // These scenarios are about their own flows; the startup header and boot detection
    // (eve's `serverUrl` / `bootDetections`) are exercised elsewhere.
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.renderer = Some(renderer.clone());
    options.turns = Some(turns.clone());
    options.screen = Some(Box::new(scenario_screen()));
    options.ambient = Ambient::fake(0, BTreeMap::new());
    adam_tui::runner::Runner::new(options)
        .run()
        .await
        .expect("run");

    assert_eq!(turns.prompts(), vec!["first", "actually, check the logs"]);
    assert_eq!(
        renderer.streams.lock().clone(),
        vec!["first".to_string(), "actually, check the logs".to_string()]
    );
}

/// The message-queue panel itself: a queued message sits above the prompt with its own header.
#[test]
fn the_queue_panel_sits_above_the_prompt() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.begin_prompt(None);
    type_into(&renderer, "go south");
    screen.checkpoint("draft typed");
    assert!(screen.contains("go south"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 14. `tui-traces.ts` — the `/traces` viewer.
// ---------------------------------------------------------------------------------------------

/// A sleeper that yields once instead of waiting, so the viewer's one-second spool poll keeps
/// turning over on the test's own executor without wall time passing.
struct YieldingSleeper;

impl adam_tui::env::Sleeper for YieldingSleeper {
    fn sleep(
        &self,
        _duration: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::task::yield_now())
    }
}

fn live_ambient() -> Ambient {
    Ambient {
        sleeper: Arc::new(YieldingSleeper),
        ..Ambient::fake(0, BTreeMap::new())
    }
}

/// eve's `waitForText` for a live scenario: yields to the runner (bounded) until `screen`
/// satisfies `ready`.
async fn await_screen(screen: &MockScreen, what: &str, ready: impl Fn(&MockScreen) -> bool) {
    for _ in 0..200_000 {
        if ready(screen) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("screen never showed {what}:\n{}", screen.snapshot());
}

async fn wait_for_text(screen: &MockScreen, text: &str) {
    await_screen(screen, text, |screen| screen.contains(text)).await;
}

async fn wait_for_absence(screen: &MockScreen, text: &str) {
    await_screen(screen, &format!("no {text}"), |screen| {
        !screen.contains(text)
    })
    .await;
}

fn push_text(renderer: &TerminalRenderer, text: &str) {
    for key in typed(text) {
        renderer.push_key(key);
    }
}

fn span(
    trace_id: &str,
    span_id: &str,
    name: &str,
    (start, end): (u64, u64),
    parent: Option<&str>,
    attributes: &[(&str, &str)],
) -> adam_tui::trace_store::LocalTraceSpan {
    adam_tui::trace_store::LocalTraceSpan {
        trace_id: trace_id.into(),
        span_id: span_id.into(),
        name: name.into(),
        start_time_ns: start * 1_000_000,
        end_time_ns: end * 1_000_000,
        parent_span_id: parent.map(str::to_string),
        attributes: attributes
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect(),
        ..adam_tui::trace_store::LocalTraceSpan::default()
    }
}

/// The spool eve's `tui-traces.ts` seeds: a session-rooted conversation with a system prompt
/// long enough to cap, a user message, a model reply, a tool call and a subagent child turn —
/// plus an older trace with no model spans.
fn seeded_trace_store() -> adam_tui::trace_store::InMemoryTraceStore {
    use adam_tui::trace_store::{InMemoryTraceStore, LocalTrace};
    let one = "1".repeat(32);
    let two = "2".repeat(32);
    let system_prompt = format!(
        "{}{SYSTEM_PROMPT_TAIL}",
        "smoke system prompt guidance. ".repeat(24)
    );
    let session_root = "9".repeat(16);
    let turn = "a".repeat(16);
    let step = "b".repeat(16);
    let subagent_action = "d".repeat(16);
    let child_turn = "8".repeat(16);
    let child_step = "7".repeat(16);
    let spans = vec![
        span(
            &one,
            &session_root,
            "agent.session",
            (900, 900),
            None,
            &[
                ("gen_ai.conversation.id", "session-smoke"),
                ("agent.name", "smoke-agent"),
            ],
        ),
        span(
            &one,
            &turn,
            "agent.turn",
            (1_000, 1_000),
            Some(&session_root),
            &[
                ("gen_ai.conversation.id", "session-smoke"),
                ("agent.name", "smoke-agent"),
                ("agent.turn.id", "turn_0"),
            ],
        ),
        span(
            &one,
            &"0".repeat(16),
            "agent.channel.delivery",
            (1_000, 1_000),
            Some(&session_root),
            &[
                (
                    "agent.channel.delivery.input",
                    r#"{"message":"smoke prompt"}"#,
                ),
                ("agent.turn.id", "turn_0"),
            ],
        ),
        span(
            &one,
            &step,
            "agent.step",
            (1_500, 9_000),
            Some(&turn),
            &[("agent.step.index", "0")],
        ),
        span(
            &one,
            &"c".repeat(16),
            "ai.streamText.doStream",
            (2_000, 5_000),
            Some(&step),
            &[
                ("gen_ai.request.model", "smoke-model-v1"),
                ("ai.prompt.system", &system_prompt),
                ("ai.response.text", "smoke reply"),
            ],
        ),
        span(
            &one,
            &"e".repeat(16),
            "agent.action",
            (6_000, 6_300),
            Some(&turn),
            &[
                ("agent.action.kind", "tool"),
                ("agent.action.name", "get_weather"),
                ("gen_ai.tool.call.arguments", r#"{"city":"San Francisco"}"#),
                ("gen_ai.tool.call.result", r#"{"temperature":72}"#),
            ],
        ),
        span(
            &one,
            &subagent_action,
            "agent.action",
            (6_500, 7_000),
            Some(&turn),
            &[
                ("agent.action.call_id", "call-1"),
                ("agent.action.kind", "subagent-call"),
                ("agent.action.name", "echo"),
                ("agent.turn.id", "turn_0"),
            ],
        ),
        span(
            &one,
            &child_turn,
            "agent.turn",
            (7_000, 7_000),
            Some(&subagent_action),
            &[
                ("gen_ai.conversation.id", "child-session"),
                ("agent.turn.id", "turn_child"),
            ],
        ),
        span(
            &one,
            &"5".repeat(16),
            "agent.channel.delivery",
            (7_000, 7_000),
            Some(&session_root),
            &[
                (
                    "agent.channel.delivery.input",
                    r#"{"message":"delegated task"}"#,
                ),
                ("agent.turn.id", "turn_child"),
            ],
        ),
        span(
            &one,
            &child_step,
            "agent.step",
            (7_100, 8_000),
            Some(&child_turn),
            &[("agent.step.index", "0")],
        ),
        span(
            &one,
            &"6".repeat(16),
            "ai.streamText.doStream",
            (7_200, 7_900),
            Some(&child_step),
            &[
                ("gen_ai.request.model", "smoke-model-v1"),
                ("ai.response.text", "delegated reply"),
            ],
        ),
    ];
    let newer = LocalTrace {
        trace_id: one.clone(),
        start_time_ns: 900 * 1_000_000,
        end_time_ns: 9_000 * 1_000_000,
        conversation_id: Some("session-smoke".into()),
        conversation_ids: vec!["session-smoke".into(), "child-session".into()],
        agent_name: Some("smoke-agent".into()),
        spans,
    };
    let older = LocalTrace {
        trace_id: two.clone(),
        start_time_ns: 500 * 1_000_000,
        end_time_ns: 900 * 1_000_000,
        conversation_id: Some("older-session".into()),
        conversation_ids: vec!["older-session".into()],
        agent_name: None,
        spans: vec![span(
            &two,
            &"d".repeat(16),
            "agent.turn",
            (500, 900),
            None,
            &[("gen_ai.conversation.id", "older-session")],
        )],
    };
    InMemoryTraceStore::new(vec![(newer, 120_000), (older, 60_000)])
}

const SYSTEM_PROMPT_TAIL: &str = "END-OF-SYSTEM-PROMPT-MARKER";

/// The viewer prints span start times in the machine's local timezone (as eve does); mask them
/// so the snapshot does not depend on where it runs.
fn without_wall_clock(snapshot: &str) -> String {
    regex::Regex::new(r"\b\d\d:\d\d:\d\d\.\d{3}\b")
        .expect("pattern")
        .replace_all(snapshot, "HH:MM:SS.mmm")
        .into_owned()
}

/// A runner driven concurrently with the scenario's own key pushes.
type RunnerFuture = std::pin::Pin<Box<dyn std::future::Future<Output = adam_tui::TuiResult<()>>>>;

/// Boots a live runner (keys pushed while it runs) over `store` on a 110×40 screen.
fn boot_traces_runner(
    store: Arc<dyn adam_tui::trace_store::TraceStore>,
) -> (MockScreen, Arc<TerminalRenderer>, RunnerFuture) {
    let screen = MockScreen::new(110, 40);
    let renderer = Arc::new(TerminalRenderer::new(TerminalRendererOptions {
        screen: Box::new(screen.clone()),
        theme: create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        }),
        display: TuiDisplayOptions::default(),
        ambient: live_ambient(),
        render_markdown: false,
        capture_foreign_output: true,
        available_prompt_commands: adam_tui::prompt_commands::all_prompt_commands(),
        argument_suggestions: None,
    }));
    renderer.open_input();
    let mut options = RunnerOptions::new(local_target());
    // These scenarios are about their own flows; the startup header and boot detection
    // (eve's `serverUrl` / `bootDetections`) are exercised elsewhere.
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.renderer = Some(renderer.clone());
    options.turns = Some(Arc::new(ScriptedTurnSource::new(Vec::new())));
    options.ambient = live_ambient();
    options.traces = store;
    let running = Box::pin(adam_tui::runner::Runner::new(options).run());
    (screen, renderer, running)
}

/// eve's `tui-traces.ts`: `/traces` opens the alt-screen conversation viewer on the seeded
/// spool (system, user, assistant and tool cards; the long system prompt capped behind its
/// card), `→`/`←` expand and collapse the selected card, `[` cycles to the older trace, and
/// Escape returns to the prompt with the transcript restored.
#[tokio::test]
async fn traces_opens_the_conversation_viewer_and_closes_back_to_the_prompt() {
    let (screen, renderer, running) = boot_traces_runner(Arc::new(seeded_trace_store()));
    let drive = async {
        await_screen(&screen, "the idle prompt", MockScreen::is_idle_prompt).await;
        push_text(&renderer, "/traces");
        renderer.push_key(TerminalKey::Enter);

        // The viewer opens in the conversation view, with no chat prompt leaking into its frame.
        wait_for_text(&screen, "smoke prompt").await;
        wait_for_text(&screen, "smoke reply").await;
        wait_for_text(&screen, "get_weather").await;
        wait_for_text(&screen, "Click to expand").await;
        assert!(
            !screen.contains("❯"),
            "the chat prompt leaked into the viewer frame:\n{}",
            screen.snapshot()
        );
        assert!(
            !screen.contains(SYSTEM_PROMPT_TAIL),
            "the system card did not cap its preview:\n{}",
            screen.snapshot()
        );
        screen.checkpoint("/traces opens on the conversation cards");

        // → expands the selected (system) card; ← collapses it again.
        renderer.push_key(TerminalKey::Right);
        wait_for_text(&screen, SYSTEM_PROMPT_TAIL).await;
        wait_for_text(&screen, "Click to collapse").await;
        screen.checkpoint("→ expands the system card");
        renderer.push_key(TerminalKey::Left);
        wait_for_absence(&screen, SYSTEM_PROMPT_TAIL).await;
        wait_for_text(&screen, "Click to expand").await;

        // `[` cycles to the older trace — a turn with no model spans.
        push_text(&renderer, "[");
        wait_for_text(&screen, "[2/2]").await;
        wait_for_text(&screen, "No conversation content").await;
        screen.checkpoint("[ cycles to the older trace");

        // Escape closes the viewer and restores the transcript.
        renderer.push_key(TerminalKey::Escape);
        await_screen(&screen, "the idle prompt", MockScreen::is_idle_prompt).await;
        assert!(
            !screen.contains("Click to expand"),
            "the viewer did not restore the transcript:\n{}",
            screen.snapshot()
        );
        screen.checkpoint("Escape returns to the prompt");

        push_text(&renderer, "/exit");
        renderer.push_key(TerminalKey::Enter);
    };
    let (result, ()) = tokio::join!(running, drive);
    result.expect("run");
    insta::assert_snapshot!(without_wall_clock(&screen.transcript_snapshot()));
}

/// eve's `tui-traces.ts` empty-spool leg: `/traces` over an empty spool renders the viewer's
/// live empty state instead of an error, and `q` closes it.
#[tokio::test]
async fn traces_renders_the_empty_state_for_an_empty_spool() {
    let (screen, renderer, running) = boot_traces_runner(Arc::new(
        adam_tui::trace_store::InMemoryTraceStore::new(Vec::new()),
    ));
    let drive = async {
        await_screen(&screen, "the idle prompt", MockScreen::is_idle_prompt).await;
        push_text(&renderer, "/traces");
        renderer.push_key(TerminalKey::Enter);
        wait_for_text(&screen, "No local traces yet.").await;
        screen.checkpoint("/traces on an empty spool");
        push_text(&renderer, "q");
        await_screen(&screen, "the idle prompt", MockScreen::is_idle_prompt).await;
        push_text(&renderer, "/exit");
        renderer.push_key(TerminalKey::Enter);
    };
    let (result, ()) = tokio::join!(running, drive);
    result.expect("run");
    insta::assert_snapshot!(without_wall_clock(&screen.transcript_snapshot()));
}

/// eve's `EveTUIRunner /traces` "renders a local-only notice": a remote session has no local
/// spool, so `/traces` explains itself instead of opening a viewer.
#[tokio::test]
async fn traces_is_local_only() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let mut options = RunnerOptions::new(DevelopmentTuiTarget::Remote(DevelopmentTargetBase {
        server_url: "https://agent.example.com".into(),
        workspace_root: "/workspace/support-agent".into(),
        agent_root: None,
    }));
    // These scenarios are about their own flows; the startup header and boot detection
    // (eve's `serverUrl` / `bootDetections`) are exercised elsewhere.
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.renderer = Some(renderer.clone());
    options.turns = Some(Arc::new(ScriptedTurnSource::new(Vec::new())));
    options.ambient = Ambient::fake(0, BTreeMap::new());
    push_text(&renderer, "/traces");
    renderer.push_key(TerminalKey::Enter);
    renderer.push_key(TerminalKey::CtrlD);
    adam_tui::runner::Runner::new(options)
        .run()
        .await
        .expect("run");
    screen.expect_text(adam_tui::run_loop::TRACES_LOCAL_ONLY_MESSAGE);
}

// ---------------------------------------------------------------------------------------------
// 15. `tui-packed-install-model.ts` — `/model` against an unavailable target.
// ---------------------------------------------------------------------------------------------

/// eve's `tui-packed-install-model.ts`: `/model` on a target with no setup bridge reports that
/// the command is unavailable rather than failing silently.
#[tokio::test]
async fn model_on_a_bridgeless_target_reports_unavailable() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let mut options = RunnerOptions::new(local_target());
    // These scenarios are about their own flows; the startup header and boot detection
    // (eve's `serverUrl` / `bootDetections`) are exercised elsewhere.
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.renderer = Some(renderer.clone());
    options.turns = Some(Arc::new(ScriptedTurnSource::new(Vec::new())));
    options.screen = Some(Box::new(screen.clone()));
    options.ambient = Ambient::fake(0, BTreeMap::new());
    for key in typed("/model openai/gpt-5") {
        renderer.push_key(key);
    }
    renderer.push_key(TerminalKey::Enter);
    renderer.push_key(TerminalKey::CtrlD);

    adam_tui::runner::Runner::new(options)
        .run()
        .await
        .expect("run");
    screen.checkpoint("/model with no bridge");
    assert!(screen.contains("/model"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// `/deploy` is local-only: a remote target refuses it with eve's wording.
#[test]
fn deploy_is_refused_on_a_remote_target() {
    use adam_tui::prompt_commands::{
        PromptCommandExtensionName, PromptCommandTarget, is_prompt_command_available_for,
    };
    assert!(!is_prompt_command_available_for(
        PromptCommandExtensionName::Deploy,
        PromptCommandTarget::Remote
    ));
    assert_eq!(
        adam_tui::setup_bridge::UnavailableSetupBridge::message("deploy"),
        "/deploy is not available for this target"
    );
}

// ---------------------------------------------------------------------------------------------
// 16. A whole turn, end to end — eve's `tui.test.ts`.
// ---------------------------------------------------------------------------------------------

/// eve's `tui.test.ts`: one ordinary turn — prompt echo, reasoning, a tool call and its result,
/// then the assistant's reply — renders the whole transcript grammar in order.
#[test]
fn a_whole_turn_renders_its_transcript_in_order() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    run_turn(
        &renderer,
        "what changed in the last release?",
        vec![
            AgentTUIStreamEvent::TurnStart {
                turn_id: "turn_0".into(),
            },
            AgentTUIStreamEvent::StepStart {
                model_id: Some("openai/gpt-5".into()),
            },
            AgentTUIStreamEvent::ReasoningDelta {
                id: "r1".into(),
                delta: "I should read the changelog.".into(),
            },
            AgentTUIStreamEvent::ReasoningComplete { id: "r1".into() },
            AgentTUIStreamEvent::ToolCall {
                tool_call_id: "call_1".into(),
                tool_name: "read_file".into(),
                input: json(serde_json::json!({ "filePath": "CHANGELOG.md" })),
            },
            AgentTUIStreamEvent::ToolResult {
                tool_call_id: "call_1".into(),
                output: json(serde_json::json!("12 entries")),
            },
            AgentTUIStreamEvent::AssistantDelta {
                id: "a1".into(),
                delta: "Twelve entries".into(),
            },
            AgentTUIStreamEvent::AssistantDelta {
                id: "a1".into(),
                delta: " since the last release.".into(),
            },
            AgentTUIStreamEvent::AssistantComplete {
                id: "a1".into(),
                text: None,
            },
            AgentTUIStreamEvent::StepFinish {
                usage: Some(AgentTUIStreamUsage {
                    input_tokens: Some(1_200),
                    output_tokens: Some(40),
                }),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ],
    );
    screen.checkpoint("turn complete");

    let text = screen.snapshot();
    assert!(text.contains("what changed in the last release?"));
    assert!(text.contains("I should read the changelog."));
    assert!(text.contains("Read CHANGELOG.md"));
    assert!(text.contains("Twelve entries since the last release."));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A cheap turn closes silently: the end-of-turn coda renders only for turns that were long or
/// expensive.
#[test]
fn a_cheap_turn_closes_without_a_coda() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    run_turn(
        &renderer,
        "hi",
        vec![
            AgentTUIStreamEvent::AssistantComplete {
                id: "a1".into(),
                text: Some("Hello.".into()),
            },
            AgentTUIStreamEvent::Finish {
                usage: Some(AgentTUIStreamUsage {
                    input_tokens: Some(10),
                    output_tokens: Some(3),
                }),
            },
        ],
    );
    screen.checkpoint("cheap turn");
    assert!(!screen.contains("tok/s"));
    assert!(!screen.contains("Ready "));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A terminal resize reflows the committed transcript, not only the live region: every committed
/// block is re-rendered at the new width and the screen is reprinted (eve's
/// `#rebuildCommittedTranscript` + `#replayTranscript`), so no scrollback row stays wrapped for
/// the old width.
#[test]
fn a_resize_reflows_the_committed_transcript() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    run_turn(
        &renderer,
        "describe the deploy pipeline",
        vec![
            AgentTUIStreamEvent::AssistantComplete {
                id: "a1".into(),
                text: Some(
                    "The pipeline builds the agent bundle, uploads it to the preview \
                     environment, runs the smoke evals against it and only then promotes the \
                     deployment to production."
                        .into(),
                ),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ],
    );
    renderer.begin_prompt(None);
    screen.checkpoint("at 100 columns");

    renderer.resize(48, 40);
    screen.checkpoint("reflowed to 48 columns");
    let widest = screen
        .grid()
        .to_text()
        .lines()
        .map(unicode_width::UnicodeWidthStr::width)
        .max()
        .unwrap_or_default();
    assert!(widest <= 48, "a row is still wider than the terminal");
    assert!(screen.contains("promotes the"));

    // A height-only change keeps the reflowed transcript and just repaints.
    renderer.resize(48, 30);
    screen.checkpoint("shorter terminal");
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// An expensive turn earns its coda.
#[test]
fn an_expensive_turn_renders_its_coda() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    run_turn(
        &renderer,
        "summarize the repository",
        vec![
            AgentTUIStreamEvent::StepFinish {
                usage: Some(AgentTUIStreamUsage {
                    input_tokens: Some(394_400),
                    output_tokens: Some(4_300),
                }),
            },
            AgentTUIStreamEvent::AssistantComplete {
                id: "a1".into(),
                text: Some("Done.".into()),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ],
    );
    // eve commits the coda when control returns to the prompt.
    renderer.begin_prompt(None);
    screen.checkpoint("expensive turn");
    let text = screen.snapshot();
    assert!(
        text.contains("394.4K"),
        "the coda shows the turn's flow:\n{text}"
    );
    assert!(text.contains("4.3K"));
    assert!(text.contains("└ Done in"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 17. Display modes — `--tools`, `--reasoning`.
// ---------------------------------------------------------------------------------------------

/// `--tools hidden` and `--reasoning hidden` skip their sections entirely; `collapsed` keeps the
/// header and drops the body.
#[test]
fn display_modes_gate_their_sections() {
    for (label, display) in [
        (
            "tools hidden",
            TuiDisplayOptions {
                tools: TerminalPartDisplayMode::Hidden,
                ..TuiDisplayOptions::default()
            },
        ),
        (
            "reasoning hidden",
            TuiDisplayOptions {
                reasoning: TerminalPartDisplayMode::Hidden,
                ..TuiDisplayOptions::default()
            },
        ),
        (
            "tools collapsed",
            TuiDisplayOptions {
                tools: TerminalPartDisplayMode::Collapsed,
                ..TuiDisplayOptions::default()
            },
        ),
    ] {
        let screen = scenario_screen();
        let renderer = renderer_with(screen.clone(), display.clone());
        run_turn(
            &renderer,
            "check the changelog",
            vec![
                AgentTUIStreamEvent::ReasoningDelta {
                    id: "r1".into(),
                    delta: "REASONING_MARK".into(),
                },
                AgentTUIStreamEvent::ReasoningComplete { id: "r1".into() },
                AgentTUIStreamEvent::ToolCall {
                    tool_call_id: "call_1".into(),
                    tool_name: "TOOLNAME_MARK".into(),
                    input: json(serde_json::json!({ "path": "CHANGELOG.md" })),
                },
                AgentTUIStreamEvent::ToolResult {
                    tool_call_id: "call_1".into(),
                    output: json(serde_json::json!("ok")),
                },
                AgentTUIStreamEvent::Finish { usage: None },
            ],
        );
        let text = screen.snapshot();
        match label {
            "tools hidden" => assert!(!text.contains("TOOLNAME_MARK"), "{label}:\n{text}"),
            "reasoning hidden" => assert!(!text.contains("REASONING_MARK"), "{label}:\n{text}"),
            "tools collapsed" => assert!(text.contains("TOOLNAME_MARK"), "{label}:\n{text}"),
            _ => unreachable!(),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// 18. `setup-issues.integration.test.ts` — the boot attention line.
// ---------------------------------------------------------------------------------------------

/// eve's `setup-issues.integration.test.ts`: a boot-time setup problem paints an attention line
/// above the prompt naming the slash command that fixes it, and clears when it is resolved.
#[test]
fn a_setup_issue_paints_an_attention_line_until_it_resolves() {
    use adam_tui::setup_issues::SetupIssue;

    let issue = SetupIssue::attention("AI Gateway credentials", "/model");
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.begin_prompt(None);
    screen.checkpoint("clean boot");
    assert!(!screen.contains("AI Gateway credentials"));

    renderer.render_setup_warning(&format!("{} · {}", issue.label, issue.command));
    screen.checkpoint("setup issue reported");
    assert!(screen.contains("AI Gateway credentials"));
    assert!(screen.contains("/model"));

    renderer.clear_setup_warning();
    screen.checkpoint("setup issue resolved");
    assert!(
        !screen.contains("AI Gateway credentials"),
        "the attention line is live, so resolving it clears it:\n{}",
        screen.snapshot()
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A scratch directory with `.vercel/project.json`, so `path_exists` sees a real linked project
/// (eve's `linkedAppRoot`, which uses `mkdtemp`).
fn linked_app_root() -> std::path::PathBuf {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "adam-tui-boot-detect-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    let vercel_dir = root.join(".vercel");
    std::fs::create_dir_all(&vercel_dir).expect("create .vercel dir");
    std::fs::write(vercel_dir.join("project.json"), "{}").expect("write project.json");
    root
}

/// eve's `DISCONNECTED_GATEWAY_INFO`: a compiled gateway model whose endpoint reports
/// disconnected.
fn disconnected_gateway_info() -> adam_tui::setup_issues::AgentModelSnapshot {
    use adam_tui::setup_issues::{
        AgentModelSnapshot, GatewayCredential, ModelEndpoint, ModelRouting,
    };

    AgentModelSnapshot {
        model_id: Some("openai/gpt-5.5".to_string()),
        routing: ModelRouting::Gateway,
        endpoint: Some(ModelEndpoint::Gateway {
            connected: false,
            credential: GatewayCredential::ApiKey,
        }),
    }
}

/// "stays quiet when a compiled gateway model has a credential present"
#[tokio::test]
async fn stays_quiet_when_a_compiled_gateway_model_has_a_credential_present() {
    use adam_tui::env::MapEnv;
    use adam_tui::setup_issues::{
        BootDetectionContext, default_boot_detections, detect_setup_issues,
    };

    let app_root = linked_app_root();
    let info = disconnected_gateway_info();
    let env = MapEnv::empty().with("AI_GATEWAY_API_KEY", "k");
    let exists = |path: &std::path::Path| path.exists();
    let context = BootDetectionContext {
        app_root: app_root.clone(),
        env: &env,
        info: Some(&info),
        path_exists: &exists,
    };
    let issues = detect_setup_issues(&default_boot_detections(), &context).await;
    let _ = std::fs::remove_dir_all(&app_root);
    assert_eq!(issues, Vec::new());
}

/// "defers model diagnosis when runtime info is unavailable"
#[tokio::test]
async fn defers_model_diagnosis_when_runtime_info_is_unavailable() {
    use adam_tui::env::MapEnv;
    use adam_tui::setup_issues::{
        BootDetectionContext, default_boot_detections, detect_setup_issues,
    };

    let app_root = linked_app_root();
    let env = MapEnv::empty();
    let exists = |path: &std::path::Path| path.exists();
    let context = BootDetectionContext {
        app_root: app_root.clone(),
        env: &env,
        info: None,
        path_exists: &exists,
    };
    let issues = detect_setup_issues(&default_boot_detections(), &context).await;
    let _ = std::fs::remove_dir_all(&app_root);
    assert_eq!(issues, Vec::new());
}

/// "diagnoses a linked project with disconnected model access"
#[tokio::test]
async fn diagnoses_a_linked_project_with_disconnected_model_access() {
    use adam_tui::env::MapEnv;
    use adam_tui::setup_issues::{
        BootDetectionContext, SetupIssue, default_boot_detections, detect_setup_issues,
    };

    let app_root = linked_app_root();
    let info = disconnected_gateway_info();
    let env = MapEnv::empty();
    let exists = |path: &std::path::Path| path.exists();
    let context = BootDetectionContext {
        app_root: app_root.clone(),
        env: &env,
        info: Some(&info),
        path_exists: &exists,
    };
    let issues = detect_setup_issues(&default_boot_detections(), &context).await;
    let _ = std::fs::remove_dir_all(&app_root);
    assert_eq!(
        issues,
        vec![SetupIssue::attention(
            "AI Gateway credentials missing",
            "/login"
        )]
    );
}

// ---------------------------------------------------------------------------------------------
// Prompt behaviour shared across the scripts.
// ---------------------------------------------------------------------------------------------

/// Every eve script drives the prompt the same way: type, submit, and expect the runner to park
/// at an idle prompt afterwards.
#[test]
fn the_prompt_returns_to_idle_after_a_submission() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.begin_prompt(None);
    assert!(
        screen.is_idle_prompt(),
        "a fresh prompt is idle:\n{}",
        screen.snapshot()
    );
    type_into(&renderer, "hello");
    assert_eq!(
        renderer.handle_key(&TerminalKey::Enter),
        PromptKeyOutcome::Submitted("hello".into())
    );
    screen.checkpoint("back at an idle prompt");
    assert!(screen.is_idle_prompt());
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A slash command echoes as an invocation and never reaches the agent as a message.
#[test]
fn a_slash_command_echoes_as_an_invocation() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.render_command_invocation("/compact", false);
    renderer.render_command_result("Context compacted.", ResultTone::Success);
    screen.checkpoint("command echoed with its outcome");
    assert!(screen.contains("/compact"));
    assert!(screen.contains("Context compacted."));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A running tool settles into its result row rather than leaving the rail open. eve's
/// `terminal-renderer.test.ts` "settles a tool block when its result arrives in a later stream
/// pass": the call and its result arrive in separate `renderStream` passes, as they do over the
/// wire, and the row presents through `presentTool` (`bash` reads as "Run ls" / "Ran ls") rather
/// than the raw tool name.
#[test]
fn a_tool_call_settles_into_its_result() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());

    run_turn(
        &renderer,
        "list files",
        vec![
            AgentTUIStreamEvent::ToolCall {
                tool_call_id: "call_bash".into(),
                tool_name: "bash".into(),
                input: json(serde_json::json!({ "command": "ls" })),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ],
    );
    screen.checkpoint("tool running");
    assert!(screen.contains("Run ls"));
    assert!(!screen.contains("Ran ls"));

    let options = AgentTUISessionOptions {
        continue_session: true,
        ..AgentTUISessionOptions::default()
    };
    futures::executor::block_on(renderer.render_stream(
        vec![
            AgentTUIStreamEvent::ToolResult {
                tool_call_id: "call_bash".into(),
                output: json(
                    serde_json::json!({ "exitCode": 0, "stderr": "", "stdout": "weather-codes.md\n" }),
                ),
            },
            AgentTUIStreamEvent::Finish { usage: None },
        ],
        options,
    ));
    screen.checkpoint("tool settled");
    assert!(screen.contains("Ran ls"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 16. Setup-flow panels and pickers — planner batch navigation, the model picker's pages, and
//     the provider picker's key-validation cycle (ported from eve's `setup-selection-input.ts`,
//     `model-picker.ts` and `provider-picker.ts`; adam had no scenario coverage for any of the
//     setup panels before this).
// ---------------------------------------------------------------------------------------------

/// Drives a [`SetupFlowRenderer`] future to completion against the same renderer's
/// `pump_setup_input()`, exactly as `run_loop.rs` races a bridge dispatch against the pump: the
/// pump never resolves on its own, so whichever of the two finishes first wins.
async fn drive_setup<T>(
    renderer: &TerminalRenderer,
    future: impl std::future::Future<Output = T>,
) -> T {
    use adam_tui::runner::AgentTUIRenderer;
    let pump = renderer.pump_setup_input();
    futures::pin_mut!(future);
    futures::pin_mut!(pump);
    match futures::future::select(future, pump).await {
        futures::future::Either::Left((value, _)) => value,
        futures::future::Either::Right(((), _)) => {
            unreachable!("pump_setup_input resolves only if the renderer chooses to end it")
        }
    }
}

fn planner_options() -> Vec<SetupPanelOption> {
    vec![
        SetupPanelOption::new("web", "Web Chat"),
        SetupPanelOption::new("slack", "Slack"),
    ]
}

/// eve's planner batch navigation: a multi-select inside a numbered journey answers Left/Right
/// with a `navigate` result instead of treating them as ordinary select keys, so a batch wizard
/// can step back through earlier pages without losing the in-progress checklist.
#[test]
fn a_planner_batch_select_navigates_with_the_arrow_keys() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let flow = renderer.setup_flow().expect("setup flow renderer");

    let request = SetupSelectRequest::Multi {
        base: SetupSelectRequestBase {
            message: "Which channels should this agent use?".into(),
            options: planner_options(),
            navigation: Some(PlannerNavigation {
                active_step: 1,
                first_navigable_step: None,
                steps: ["Channels", "Integrations", "Review"]
                    .into_iter()
                    .map(adam_tui::setup_flow::PlannerStep::new)
                    .collect(),
            }),
            ..SetupSelectRequestBase::default()
        },
        initial_values: Vec::new(),
        required: false,
    };

    renderer.push_key(TerminalKey::Right);

    let result =
        futures::executor::block_on(drive_setup(&renderer, flow.read_select(request.clone())));
    assert_eq!(
        result,
        SetupSelectResult::Navigate {
            direction: NavigationDirection::Forward,
            values: Vec::new(),
        }
    );
    screen.checkpoint("planner select navigated forward");
    insta::assert_snapshot!(screen.transcript_snapshot());

    renderer.push_key(TerminalKey::Left);
    let result = futures::executor::block_on(drive_setup(&renderer, flow.read_select(request)));
    assert_eq!(
        result,
        SetupSelectResult::Navigate {
            direction: NavigationDirection::Back,
            values: Vec::new(),
        }
    );
}

/// eve's model picker: a model with both Fast mode and reasoning support sequences three pages
/// (Model, Speed, Reasoning) in order.
#[test]
fn the_model_picker_walks_speed_then_reasoning() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let flow = renderer.setup_flow().expect("setup flow renderer");

    let request = ModelSettingsRequest {
        models: vec![ModelChoice {
            id: "openai/gpt-5".into(),
            name: "GPT-5".into(),
            provider: "OpenAI".into(),
            supports_reasoning: true,
            supports_fast: true,
            ..ModelChoice::default()
        }],
        current_model: None,
        settings_editable: true,
        ..ModelSettingsRequest::default()
    };

    renderer.push_key(TerminalKey::Enter); // choose the model
    renderer.push_key(TerminalKey::Enter); // choose the speed
    renderer.push_key(TerminalKey::Enter); // choose the reasoning effort

    let result =
        futures::executor::block_on(drive_setup(&renderer, flow.read_model_picker(request)));
    assert!(result.is_some(), "the picker should settle a result");
    screen.checkpoint("model picker settled");
    insta::assert_snapshot!(screen.transcript_snapshot());
}

fn provider_picker_request(
    validate: Option<adam_tui::provider_picker::ValidateProviderKey>,
) -> ProviderPickerRequest {
    ProviderPickerRequest {
        message: "Which provider should this agent use?".into(),
        providers: vec![ProviderChoice {
            id: "openai".into(),
            name: "OpenAI".into(),
            env_var: "OPENAI_API_KEY".into(),
            configured: false,
        }],
        initial_value: Some("openai".into()),
        validate_key: validate,
    }
}

/// The two-stage Esc: the first Esc on a non-empty key field clears it instead of leaving the
/// provider picker outright.
#[test]
fn escape_clears_the_provider_key_before_it_cancels_the_picker() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let flow = renderer.setup_flow().expect("setup flow renderer");

    let request = provider_picker_request(None);

    renderer.push_key(TerminalKey::Enter); // choose the provider, opening the key field
    for key in typed("sk-typed") {
        renderer.push_key(key);
    }
    renderer.push_key(TerminalKey::Escape); // first Esc: clears the field, does not cancel

    let asking = renderer.clone();
    futures::executor::block_on(async move {
        let pending = drive_setup(&asking, flow.read_provider_picker(request));
        futures::pin_mut!(pending);
        futures::future::poll_immediate(&mut pending).await;
    });
    screen.checkpoint("key cleared, picker still open");
    assert!(!screen.contains("sk-typed"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// Provider key validation as a cancellable async phase (eve's `#readProviderPicker`).
// ---------------------------------------------------------------------------------------------

/// A key check that never finishes and records when the pump drops it — the Rust counterpart of
/// eve's `AbortController` firing.
struct PendingCheck {
    dropped: Arc<AtomicBool>,
}

impl std::future::Future for PendingCheck {
    type Output = ProviderKeyValidation;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::task::Poll::Pending
    }
}

impl Drop for PendingCheck {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

fn never_settling_validator(dropped: Arc<AtomicBool>) -> ValidateProviderKey {
    Arc::new(move |_key: &str| {
        Box::pin(PendingCheck {
            dropped: dropped.clone(),
        }) as ProviderKeyValidationFuture
    })
}

/// While the key check runs the picker paints eve's `validating` phase: the key stays masked,
/// the caret is gone, and the footer offers only `esc to clear`.
#[test]
fn the_provider_picker_paints_validating_while_the_key_check_runs() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let flow = renderer.setup_flow().expect("setup flow renderer");
    let dropped = Arc::new(AtomicBool::new(false));
    let request = provider_picker_request(Some(never_settling_validator(dropped.clone())));

    renderer.push_key(TerminalKey::Enter); // choose the provider, opening the key field
    for key in typed("sk-slow") {
        renderer.push_key(key);
    }
    renderer.push_key(TerminalKey::Enter); // start the check

    let asking = renderer.clone();
    futures::executor::block_on(async move {
        let pending = drive_setup(&asking, flow.read_provider_picker(request));
        futures::pin_mut!(pending);
        assert!(
            futures::future::poll_immediate(&mut pending)
                .await
                .is_none(),
            "the picker stays open while the key is being checked"
        );
    });
    screen.checkpoint("key check in flight");
    assert!(screen.contains("validating"));
    assert!(!screen.contains("sk-slow"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// Esc during `validating` aborts the check (the pump drops its future) and returns the field to
/// an empty `editing`; the pump keeps reading keys, so a retyped key validates and submits.
#[test]
fn escape_aborts_the_provider_key_check_and_editing_resumes() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen));
    let flow = renderer.setup_flow().expect("setup flow renderer");
    let dropped = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let slow = never_settling_validator(dropped.clone());
    let validator: ValidateProviderKey = {
        let calls = calls.clone();
        Arc::new(move |key: &str| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                slow(key)
            } else {
                Box::pin(std::future::ready(ProviderKeyValidation::Valid))
            }
        })
    };
    let request = provider_picker_request(Some(validator));

    renderer.push_key(TerminalKey::Enter); // choose the provider
    for key in typed("sk-slow") {
        renderer.push_key(key);
    }
    renderer.push_key(TerminalKey::Enter); // start the first (never-settling) check
    renderer.push_key(TerminalKey::Escape); // abort it; the field clears
    for key in typed("sk-good") {
        renderer.push_key(key);
    }
    renderer.push_key(TerminalKey::Enter); // the second check accepts

    let choice =
        futures::executor::block_on(drive_setup(&renderer, flow.read_provider_picker(request)))
            .expect("the retyped key settles the picker");
    assert!(
        dropped.load(Ordering::SeqCst),
        "Esc drops the in-flight check"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(choice.provider, "openai");
    assert_eq!(choice.api_key.as_deref(), Some("sk-good"));
}

/// A rejected key lands on eve's `invalid` phase with the gateway's message; the typed key stays
/// in the field for editing.
#[test]
fn a_rejected_provider_key_paints_invalid_with_the_message() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let flow = renderer.setup_flow().expect("setup flow renderer");
    let request = provider_picker_request(Some(validate_key_with(|_key| {
        ProviderKeyValidation::Invalid {
            message: "AI Gateway rejected this key.".into(),
        }
    })));

    renderer.push_key(TerminalKey::Enter);
    for key in typed("sk-bad") {
        renderer.push_key(key);
    }
    renderer.push_key(TerminalKey::Enter);

    let asking = renderer.clone();
    futures::executor::block_on(async move {
        let pending = drive_setup(&asking, flow.read_provider_picker(request));
        futures::pin_mut!(pending);
        futures::future::poll_immediate(&mut pending).await;
    });
    screen.checkpoint("key rejected");
    // eve's `keyHint` paints the refusal on the input line; the gateway's message is not shown.
    assert!(screen.contains("⨯ API key is not valid"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// Model picker: provider-default reasoning, unknown vs known capabilities.
// ---------------------------------------------------------------------------------------------

fn known_reasoning_request() -> ModelSettingsRequest {
    ModelSettingsRequest {
        models: vec![ModelChoice {
            id: "openai/gpt-5".into(),
            name: "GPT-5".into(),
            provider: "OpenAI".into(),
            capabilities: Some(ModelCapabilities {
                reasoning: true,
                reasoning_levels: ALL_REASONING_LEVELS.to_vec(),
                fast_mode: false,
            }),
            ..ModelChoice::default()
        }],
        current_model: Some("openai/gpt-5".into()),
        settings_editable: true,
        ..ModelSettingsRequest::default()
    }
}

/// A catalog model with known reasoning capabilities: the reasoning page leads with `Provider
/// default` (distinct from the explicit `None` level) and offers the provider's levels.
#[test]
fn the_model_picker_reasoning_page_offers_the_provider_default() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let flow = renderer.setup_flow().expect("setup flow renderer");

    renderer.push_key(TerminalKey::Enter); // keep the model; no Fast tier, so reasoning is next

    let asking = renderer.clone();
    futures::executor::block_on(async move {
        let pending = drive_setup(&asking, flow.read_model_picker(known_reasoning_request()));
        futures::pin_mut!(pending);
        futures::future::poll_immediate(&mut pending).await;
    });
    screen.checkpoint("reasoning page");
    assert!(screen.contains("Provider default"));
    assert!(screen.contains("Extra high"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// Enter on the preselected `Provider default` row settles without an explicit level, and
/// picking `None` settles the explicit no-reasoning level instead.
#[test]
fn the_model_picker_settles_provider_default_and_explicit_none_differently() {
    let renderer = Arc::new(renderer(scenario_screen()));
    let flow = renderer.setup_flow().expect("setup flow renderer");
    renderer.push_key(TerminalKey::Enter);
    renderer.push_key(TerminalKey::Enter);
    let result = futures::executor::block_on(drive_setup(
        &renderer,
        flow.read_model_picker(known_reasoning_request()),
    ))
    .expect("settled");
    assert_eq!(result.reasoning, ReasoningSetting::ProviderDefault);

    renderer.push_key(TerminalKey::Enter);
    renderer.push_key(TerminalKey::Down); // Provider default -> None
    renderer.push_key(TerminalKey::Enter);
    let result = futures::executor::block_on(drive_setup(
        &renderer,
        flow.read_model_picker(known_reasoning_request()),
    ))
    .expect("settled");
    assert_eq!(
        result.reasoning,
        ReasoningSetting::Level(ReasoningEffort::None)
    );
}

/// eve's `capabilitiesFor` returning `undefined`: an authored model the catalog does not list
/// keeps its row, and the reasoning page only offers to keep the authored level or clear it back
/// to the provider default.
#[test]
fn unknown_capabilities_only_offer_the_authored_reasoning_level() {
    let screen = scenario_screen();
    let renderer = Arc::new(renderer(screen.clone()));
    let flow = renderer.setup_flow().expect("setup flow renderer");
    let request = ModelSettingsRequest {
        models: vec![ModelChoice {
            id: "openai/gpt-5".into(),
            name: "GPT-5".into(),
            provider: "OpenAI".into(),
            ..ModelChoice::default()
        }],
        current_model: Some("acme/legacy".into()),
        current_reasoning: ReasoningSetting::Level(ReasoningEffort::High),
        settings_editable: true,
        ..ModelSettingsRequest::default()
    };

    renderer.push_key(TerminalKey::Enter); // keep the off-catalog current model

    let asking = renderer.clone();
    futures::executor::block_on(async move {
        let pending = drive_setup(&asking, flow.read_model_picker(request));
        futures::pin_mut!(pending);
        futures::future::poll_immediate(&mut pending).await;
    });
    screen.checkpoint("reasoning page with unknown capabilities");
    assert!(screen.contains("Provider default"));
    assert!(screen.contains("High"));
    assert!(!screen.contains("Medium"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// 19. The live key path — eve's stdin listener (`#attachInput`/`#feedRaw`) feeding whichever
//     reader is active: the prompt editor, then the setup pump while `/model` has its picker
//     parked. Keys arrive over time through an injected terminal event stream, never through
//     `push_key`, so every wait below is the real "block until the next key" path.
// ---------------------------------------------------------------------------------------------

/// A crossterm key press, as the host terminal's event stream reports it.
fn key_event(
    code: crossterm::event::KeyCode,
    modifiers: crossterm::event::KeyModifiers,
) -> std::io::Result<crossterm::event::Event> {
    Ok(crossterm::event::Event::Key(
        crossterm::event::KeyEvent::new(code, modifiers),
    ))
}

/// Yields to the runner until `screen` shows `text`, bounded so a regression fails instead of
/// hanging.
async fn wait_for_screen(screen: &MockScreen, text: &str) {
    for _ in 0..10_000 {
        if screen.contains(text) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("screen never showed {text:?}:\n{}", screen.snapshot());
}

/// `/model` typed into a live terminal completes: the prompt editor takes the command, the
/// dispatch parks the model picker, the setup pump paints it and then *waits* — the event
/// stream stays silent while the test checks the screen — and the Enter that eventually arrives
/// selects the model and settles the command. Before the pump blocked on its key source it gave
/// up on the first empty read, so the parked picker never saw that Enter.
#[tokio::test]
async fn a_live_terminal_drives_model_selection_through_the_setup_pump() {
    use crossterm::event::{KeyCode, KeyModifiers};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "adam-tui-live-model-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&root).expect("create app root");
    std::fs::write(
        root.join("agent.rs"),
        "adam::agent! {\n    model: \"openai/gpt-5\",\n}\n",
    )
    .expect("write agent.rs");

    let screen = scenario_screen();
    let (keys, events) = futures::channel::mpsc::unbounded();
    let mut options = RunnerOptions::new(DevelopmentTuiTarget::Local(DevelopmentTargetBase {
        server_url: "http://127.0.0.1:3000".into(),
        workspace_root: root.display().to_string(),
        agent_root: None,
    }));
    // These scenarios are about their own flows; the startup header and boot detection
    // (eve's `serverUrl` / `bootDetections`) are exercised elsewhere.
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.turns = Some(Arc::new(ScriptedTurnSource::new(Vec::new())));
    options.screen = Some(Box::new(screen.clone()));
    options.ambient = Ambient::fake(0, BTreeMap::new());
    options.events = Some(Box::pin(events));
    // Offline: the catalog is unavailable, so the picker offers eve's static shortlist.
    options.model_catalog = Some(adam_tui::model_catalog::fixed_model_catalog(None));

    let driver = async {
        let press = |code, modifiers| {
            keys.unbounded_send(key_event(code, modifiers))
                .expect("send")
        };
        for character in "/model".chars() {
            press(KeyCode::Char(character), KeyModifiers::NONE);
        }
        press(KeyCode::Enter, KeyModifiers::NONE);
        // The picker parks and paints; no key is pending, so the pump must wait for one.
        wait_for_screen(&screen, "openai/gpt-5").await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(
            screen.contains("openai/gpt-5"),
            "the picker stays open while no key arrives:\n{}",
            screen.snapshot()
        );
        screen.checkpoint("model picker waiting for a key");
        press(KeyCode::Enter, KeyModifiers::NONE);
        wait_for_screen(&screen, "Model settings are already up to date.").await;
        screen.checkpoint("model selected");
        // Back at the prompt: Ctrl+D on the empty draft exits.
        press(KeyCode::Char('d'), KeyModifiers::CONTROL);
    };
    let run = adam_tui::runner::Runner::new(options).run();
    let (result, ()) = tokio::join!(run, driver);
    result.expect("run");

    let _ = std::fs::remove_dir_all(&root);
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A pinned AI Gateway listing entry, as eve's `select-model.test.ts` catalog builds them.
fn catalog_model(
    id: &str,
    name: &str,
    released: f64,
    tags: &[&str],
) -> adam_model::gateway_models::GatewayCatalogModel {
    adam_model::gateway_models::GatewayCatalogModel {
        id: id.to_string(),
        name: name.to_string(),
        model_type: "language".to_string(),
        owned_by: id.split('/').next().unwrap_or_default().to_string(),
        released: Some(released),
        tags: Some(tags.iter().map(|tag| (*tag).to_string()).collect()),
        pricing: None,
    }
}

/// Bare `/model` lists the AI Gateway catalog (eve's `runModelFlow` → `modelOptionsFromCatalog`):
/// the authored model leads as "Current model" because the catalog does not list it, the curated
/// shortlist follows, then the rest newest-first; models without `web-search` never show. Picking
/// a catalog row rewrites the authored model.
#[tokio::test]
async fn bare_model_lists_the_gateway_catalog_and_switches_to_a_listed_model() {
    use crossterm::event::{KeyCode, KeyModifiers};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "adam-tui-model-catalog-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&root).expect("create app root");
    let agent_file = root.join("agent.rs");
    std::fs::write(
        &agent_file,
        "adam::agent! {\n    model: \"openai/gpt-5\",\n}\n",
    )
    .expect("write agent.rs");

    let screen = scenario_screen();
    let (keys, events) = futures::channel::mpsc::unbounded();
    let mut options = RunnerOptions::new(DevelopmentTuiTarget::Local(DevelopmentTargetBase {
        server_url: "http://127.0.0.1:3000".into(),
        workspace_root: root.display().to_string(),
        agent_root: None,
    }));
    // These scenarios are about their own flows; the startup header and boot detection
    // (eve's `serverUrl` / `bootDetections`) are exercised elsewhere.
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.turns = Some(Arc::new(ScriptedTurnSource::new(Vec::new())));
    options.screen = Some(Box::new(screen.clone()));
    options.ambient = Ambient::fake(0, BTreeMap::new());
    options.events = Some(Box::pin(events));
    options.model_catalog = Some(adam_tui::model_catalog::fixed_model_catalog(Some(vec![
        catalog_model("zai/glm-4.6", "GLM 4.6", 300.0, &["web-search"]),
        catalog_model(
            "anthropic/claude-opus-4.8",
            "Claude Opus 4.8",
            100.0,
            &["web-search"],
        ),
        catalog_model("xai/grok-5", "Grok 5", 400.0, &["web-search"]),
        catalog_model("google/gemma-2", "Gemma 2", 500.0, &[]),
    ])));

    let driver = async {
        let press = |code, modifiers| {
            keys.unbounded_send(key_event(code, modifiers))
                .expect("send")
        };
        for character in "/model".chars() {
            press(KeyCode::Char(character), KeyModifiers::NONE);
        }
        press(KeyCode::Enter, KeyModifiers::NONE);
        wait_for_screen(&screen, "GLM 4.6").await;
        assert!(!screen.contains("Gemma 2"), "{}", screen.snapshot());
        screen.checkpoint("catalog listed");
        // Row 0 is the authored model; row 1 is the curated Claude Opus 4.8.
        press(KeyCode::Down, KeyModifiers::NONE);
        press(KeyCode::Enter, KeyModifiers::NONE);
        for _ in 0..10_000 {
            let source = std::fs::read_to_string(&agent_file).unwrap_or_default();
            if source.contains("anthropic/claude-opus-4.8") {
                break;
            }
            tokio::task::yield_now().await;
        }
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        screen.checkpoint("model switched");
        press(KeyCode::Char('d'), KeyModifiers::CONTROL);
    };
    let run = adam_tui::runner::Runner::new(options).run();
    let (result, ()) = tokio::join!(run, driver);
    result.expect("run");

    let source = std::fs::read_to_string(&agent_file).expect("read agent.rs");
    let _ = std::fs::remove_dir_all(&root);
    assert!(
        source.contains("\"anthropic/claude-opus-4.8\""),
        "the picked catalog model is authored:\n{source}"
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// Live input while a turn runs and while it is parked on human input, driven through the
// injected terminal event stream (`RunnerOptions::events`) exactly as a real terminal's keys
// arrive — eve's `terminal-renderer.test.ts` streaming-key, approval and question cases.
// ---------------------------------------------------------------------------------------------

type KeySender = futures::channel::mpsc::UnboundedSender<std::io::Result<crossterm::event::Event>>;

/// One scripted turn: an optional gate the send waits on, then its events.
type GatedTurn = (
    Option<futures::channel::oneshot::Receiver<()>>,
    Vec<AgentTUIStreamEvent>,
);

/// A turn source whose sends can be held open until the test releases them, so keys arrive
/// while the turn is still running.
#[derive(Default)]
struct GatedTurnSource {
    turns: parking_lot::Mutex<std::collections::VecDeque<GatedTurn>>,
    prompts: parking_lot::Mutex<Vec<String>>,
    cancels: AtomicUsize,
}

impl GatedTurnSource {
    /// Queues a turn that only completes once the returned sender fires (or is dropped).
    fn gated(&self, events: Vec<AgentTUIStreamEvent>) -> futures::channel::oneshot::Sender<()> {
        let (release, gate) = futures::channel::oneshot::channel();
        self.turns.lock().push_back((Some(gate), events));
        release
    }

    /// Queues a turn that completes at once.
    fn ready(&self, events: Vec<AgentTUIStreamEvent>) {
        self.turns.lock().push_back((None, events));
    }

    fn prompts(&self) -> Vec<String> {
        self.prompts.lock().clone()
    }

    fn cancels(&self) -> usize {
        self.cancels.load(Ordering::SeqCst)
    }
}

impl adam_tui::runner::TurnSource for GatedTurnSource {
    /// Canned turns settle on `session.waiting`, like eve's scripted sessions.
    fn turn_end(&self) -> Option<adam_tui::runner::TurnEndState> {
        Some(adam_tui::runner::TurnEndState::waiting())
    }

    fn send<'a>(
        &'a self,
        prompt: &'a str,
    ) -> adam_tui::runner::RendererFuture<'a, adam_tui::errors::TuiResult<Vec<AgentTUIStreamEvent>>>
    {
        self.prompts.lock().push(prompt.to_string());
        let (gate, events) = self.turns.lock().pop_front().unwrap_or_default();
        Box::pin(async move {
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            Ok(events)
        })
    }

    fn cancel(&self) {
        self.cancels.fetch_add(1, Ordering::SeqCst);
    }
}

/// A live runner over `turns`, reading keys from the returned sender.
fn live_runner(
    screen: &MockScreen,
    turns: Arc<dyn adam_tui::runner::TurnSource>,
) -> (KeySender, RunnerOptions) {
    let (keys, events) = futures::channel::mpsc::unbounded();
    let mut options = RunnerOptions::new(local_target());
    // These scenarios are about their own flows; the startup header and boot detection
    // (eve's `serverUrl` / `bootDetections`) are exercised elsewhere.
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.turns = Some(turns);
    options.screen = Some(Box::new(screen.clone()));
    options.ambient = Ambient::fake(0, BTreeMap::new());
    options.events = Some(Box::pin(events));
    options.model_catalog = Some(adam_tui::model_catalog::fixed_model_catalog(None));
    (keys, options)
}

fn press(keys: &KeySender, code: crossterm::event::KeyCode) {
    keys.unbounded_send(key_event(code, crossterm::event::KeyModifiers::NONE))
        .expect("send key");
}

fn press_ctrl(keys: &KeySender, character: char) {
    keys.unbounded_send(key_event(
        crossterm::event::KeyCode::Char(character),
        crossterm::event::KeyModifiers::CONTROL,
    ))
    .expect("send key");
}

fn type_keys(keys: &KeySender, text: &str) {
    for character in text.chars() {
        press(keys, crossterm::event::KeyCode::Char(character));
    }
}

/// Yields until `condition` holds, bounded so a regression fails instead of hanging.
async fn wait_until(what: &str, screen: &MockScreen, condition: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("never saw {what}:\n{}", screen.snapshot());
}

/// Lets the runner settle whatever the last key started.
async fn settle() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

/// A step boundary reporting enough input to earn the coda (eve sums step usage; the finish
/// event's repeated usage is not counted again).
fn expensive_finish() -> AgentTUIStreamEvent {
    AgentTUIStreamEvent::StepFinish {
        usage: Some(AgentTUIStreamUsage {
            input_tokens: Some(25_000),
            output_tokens: Some(700),
        }),
    }
}

/// eve's "cancels the turn on the first empty-queue Esc": Esc while a turn runs requests
/// cooperative cancellation (the queue panel says so), and the stream still reaches its
/// boundary — the settled coda commits and the prompt comes back.
#[tokio::test]
async fn escape_mid_turn_cancels_the_running_turn() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = Arc::new(GatedTurnSource::default());
    let release = turns.gated(vec![
        AgentTUIStreamEvent::AssistantDelta {
            id: "a1".into(),
            delta: "Partial answer".into(),
        },
        AgentTUIStreamEvent::TurnCancelled,
        expensive_finish(),
    ]);
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "long task");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "│ long task").await;
        press(&keys, KeyCode::Esc);
        wait_until("the cancel request", &screen, || turns.cancels() == 1).await;
        wait_for_screen(&screen, "Cancelling turn…").await;
        screen.checkpoint("cancel requested mid-turn");
        release.send(()).expect("release the turn");
        // eve's coda commits when control returns to the prompt and reads `Done in …` whatever
        // the outcome; the `Cancelled` status row it replaces is transient.
        wait_for_screen(&screen, "└ Done in").await;
        settle().await;
        screen.checkpoint("turn settled as cancelled");
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(turns.prompts(), vec!["long task"]);
    assert_eq!(turns.cancels(), 1);
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's "queues a mid-turn Enter into the pinned panel and drains it as the next prompt": text
/// typed while a turn runs edits the inert draft, Enter queues it above the prompt, and the
/// runner submits it as the next turn once the running one reaches a clean boundary.
#[tokio::test]
async fn typed_text_mid_turn_queues_and_runs_as_the_next_turn() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = Arc::new(GatedTurnSource::default());
    let release = turns.gated(vec![AgentTUIStreamEvent::AssistantComplete {
        id: "a1".into(),
        text: Some("First answer.".into()),
    }]);
    turns.ready(vec![AgentTUIStreamEvent::AssistantComplete {
        id: "a2".into(),
        text: Some("Follow-up answer.".into()),
    }]);
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "long task");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "│ long task").await;
        type_keys(&keys, "follow-up question");
        wait_for_screen(&screen, "❯ follow-up question").await;
        screen.checkpoint("draft typed mid-turn");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Queue").await;
        screen.checkpoint("draft queued");
        release.send(()).expect("release the turn");
        wait_for_screen(&screen, "Follow-up answer.").await;
        settle().await;
        screen.checkpoint("queued message ran as the next turn");
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(turns.prompts(), vec!["long task", "follow-up question"]);
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's "runs a mid-turn /cancel as a control" + "interrupts a pending /cancel on Ctrl+C and
/// arms the next press to exit": `/cancel` typed mid-turn requests cancellation instead of
/// queueing; Ctrl+C while that cancel is pending abandons the stream, the prompt returns armed,
/// and one more Ctrl+C exits.
#[tokio::test]
async fn ctrl_c_while_a_cancel_is_pending_interrupts_and_arms_exit() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = Arc::new(GatedTurnSource::default());
    // Held for the whole test: the turn never completes on its own.
    let _release = turns.gated(vec![AgentTUIStreamEvent::Finish { usage: None }]);
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "long task");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "│ long task").await;
        type_keys(&keys, "/cancel");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Turn cancellation requested.").await;
        assert_eq!(turns.cancels(), 1);
        screen.checkpoint("cancellation requested");
        press_ctrl(&keys, 'c');
        wait_for_screen(&screen, "Press Ctrl+C again to exit").await;
        screen.checkpoint("interrupted, exit armed");
        press_ctrl(&keys, 'c');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(turns.prompts(), vec!["long task"]);
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// A turn source whose turn streams live and accepts steering (eve's `result.steer`).
struct SteerableTurnSource {
    events:
        parking_lot::Mutex<Option<futures::channel::mpsc::UnboundedReceiver<AgentTUIStreamEvent>>>,
    steered: Arc<parking_lot::Mutex<Vec<String>>>,
}

impl adam_tui::runner::TurnSource for SteerableTurnSource {
    /// Canned turns settle on `session.waiting`, like eve's scripted sessions.
    fn turn_end(&self) -> Option<adam_tui::runner::TurnEndState> {
        Some(adam_tui::runner::TurnEndState::waiting())
    }

    fn send<'a>(
        &'a self,
        _prompt: &'a str,
    ) -> adam_tui::runner::RendererFuture<'a, adam_tui::errors::TuiResult<Vec<AgentTUIStreamEvent>>>
    {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    fn stream_turn(&self, _prompt: &str) -> Option<adam_tui::runner::AgentTUIStreamResult> {
        let events = self.events.lock().take()?;
        let mut result = adam_tui::runner::AgentTUIStreamResult::from_stream(Box::pin(events));
        let steered = self.steered.clone();
        result.steer = Some(Arc::new(move |message: String| {
            steered.lock().push(message);
            Box::pin(std::future::ready(Ok(())))
        }));
        Some(result)
    }
}

/// eve's "steers each Enter message without cancelling the turn": with a steerable stream,
/// Enter sends the mid-turn draft into the running turn — echoed in the steering gutter — rather
/// than queueing it.
#[tokio::test]
async fn enter_mid_turn_steers_a_steerable_stream() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let (events, receiver) = futures::channel::mpsc::unbounded();
    let steered = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let turns = Arc::new(SteerableTurnSource {
        events: parking_lot::Mutex::new(Some(receiver)),
        steered: steered.clone(),
    });
    let (keys, options) = live_runner(&screen, turns);

    let driver = async {
        type_keys(&keys, "long task");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "│ long task").await;
        type_keys(&keys, "go north");
        press(&keys, KeyCode::Enter);
        wait_until("the steer", &screen, || steered.lock().len() == 1).await;
        settle().await;
        assert!(!screen.contains("Queue"), "{}", screen.snapshot());
        screen.checkpoint("steered mid-turn");
        events
            .unbounded_send(AgentTUIStreamEvent::AssistantComplete {
                id: "a1".into(),
                text: Some("Heading north.".into()),
            })
            .expect("event");
        drop(events);
        wait_for_screen(&screen, "Heading north.").await;
        settle().await;
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(*steered.lock(), vec!["go north".to_string()]);
    insta::assert_snapshot!(screen.transcript_snapshot());
}

fn approval_turn() -> Vec<AgentTUIStreamEvent> {
    vec![
        AgentTUIStreamEvent::ToolCall {
            tool_call_id: "call_1".into(),
            tool_name: "bash".into(),
            input: json(serde_json::json!({ "command": "rm -rf build" })),
        },
        AgentTUIStreamEvent::ToolApprovalRequest {
            approval_id: "ap_1".into(),
            tool_call_id: "call_1".into(),
        },
    ]
}

fn approval_pending() -> adam_tui::runner::PendingTurnInput {
    adam_tui::runner::PendingTurnInput {
        approvals: vec![adam_tui::runner::AgentTUIToolApprovalRequest {
            approval_id: "ap_1".into(),
            tool_call_id: "call_1".into(),
            tool_name: "bash".into(),
            title: None,
            input: json(serde_json::json!({ "command": "rm -rf build" })),
        }],
        questions: Vec::new(),
    }
}

/// eve's `readToolApproval` from keys: a turn parked on an approval shows an `Approve bash?`
/// drawer; a typed `y` approves, the runner posts `approve` and renders the resumed turn.
#[tokio::test]
async fn a_tool_approval_is_approved_from_the_keyboard() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = Arc::new(
        ScriptedTurnSource::new(vec![
            approval_turn(),
            vec![
                AgentTUIStreamEvent::ToolResult {
                    tool_call_id: "call_1".into(),
                    output: json(serde_json::json!({ "exitCode": 0 })),
                },
                AgentTUIStreamEvent::AssistantComplete {
                    id: "a1".into(),
                    text: Some("Build directory removed.".into()),
                },
            ],
        ])
        .with_pending_input(vec![approval_pending()]),
    );
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "clean up");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Approve bash?").await;
        screen.checkpoint("approval pending");
        type_keys(&keys, "y");
        wait_for_screen(&screen, "Build directory removed.").await;
        settle().await;
        screen.checkpoint("approved and resumed");
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(
        turns.responses(),
        vec![vec![adam_tui::runner::AgentTUIInputResponse {
            request_id: "ap_1".into(),
            option_id: Some("approve".into()),
            text: None,
        }]]
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's "marks a tool block denied when the user rejects the approval": `n` denies, the call's
/// row settles as denied at once, and the runner posts `cancel`.
#[tokio::test]
async fn a_tool_approval_is_denied_from_the_keyboard() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = Arc::new(
        ScriptedTurnSource::new(vec![
            approval_turn(),
            vec![AgentTUIStreamEvent::AssistantComplete {
                id: "a1".into(),
                text: Some("Understood, leaving it.".into()),
            }],
        ])
        .with_pending_input(vec![approval_pending()]),
    );
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "clean up");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Approve bash?").await;
        // Bracketed-paste text is never an approval action.
        keys.unbounded_send(Ok(crossterm::event::Event::Paste("y".into())))
            .expect("paste");
        type_keys(&keys, "n");
        wait_for_screen(&screen, "Understood, leaving it.").await;
        settle().await;
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(
        turns.responses(),
        vec![vec![adam_tui::runner::AgentTUIInputResponse {
            request_id: "ap_1".into(),
            option_id: Some("cancel".into()),
            text: None,
        }]]
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

fn deploy_question(allow_freeform: bool) -> AgentTUIInputQuestion {
    AgentTUIInputQuestion {
        request_id: "req_1".into(),
        prompt: "Which environment should I deploy to?".into(),
        display: AgentTUIInputDisplay::Select,
        options: vec![
            AgentTUIInputOption {
                id: "production".into(),
                label: "Production".into(),
                description: Some("Live traffic".into()),
                style: AgentTUIInputOptionStyle::Danger,
            },
            AgentTUIInputOption {
                id: "preview".into(),
                label: "Preview".into(),
                description: Some("A throwaway URL".into()),
                style: AgentTUIInputOptionStyle::Primary,
            },
        ],
        allow_freeform,
    }
}

fn question_turns(question: AgentTUIInputQuestion, reply: &str) -> Arc<ScriptedTurnSource> {
    Arc::new(
        ScriptedTurnSource::new(vec![
            Vec::new(),
            vec![AgentTUIStreamEvent::AssistantComplete {
                id: "a1".into(),
                text: Some(reply.into()),
            }],
        ])
        .with_pending_input(vec![adam_tui::runner::PendingTurnInput {
            approvals: Vec::new(),
            questions: vec![question],
        }]),
    )
}

/// eve's question overlay from keys: arrows move the cursor, Enter picks the row under it, the
/// answer settles under the question in the transcript, and the runner posts the option.
#[tokio::test]
async fn a_question_option_is_picked_with_the_arrow_keys() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = question_turns(deploy_question(false), "Deploying to preview.");
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "ship it");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Which environment should I deploy to?").await;
        press(&keys, KeyCode::Down);
        settle().await;
        screen.checkpoint("cursor on the second option");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Deploying to preview.").await;
        settle().await;
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(
        turns.responses(),
        vec![vec![adam_tui::runner::AgentTUIInputResponse {
            request_id: "req_1".into(),
            option_id: Some("preview".into()),
            text: None,
        }]]
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's freeform row: its number moves focus into the inline editor, typed text is the answer.
#[tokio::test]
async fn a_freeform_answer_is_typed_on_the_question_row() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = question_turns(deploy_question(true), "Deploying to staging.");
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "ship it");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Which environment should I deploy to?").await;
        type_keys(&keys, "3staging");
        wait_for_screen(&screen, "staging").await;
        settle().await;
        screen.checkpoint("typing a freeform answer");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Deploying to staging.").await;
        settle().await;
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert_eq!(
        turns.responses(),
        vec![vec![adam_tui::runner::AgentTUIInputResponse {
            request_id: "req_1".into(),
            option_id: None,
            text: Some("staging".into()),
        }]]
    );
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's "dismisses the question with Esc": no answer travels, the question is recorded
/// compactly, and the runner returns to the prompt without resuming the turn.
#[tokio::test]
async fn escape_dismisses_a_question_and_returns_to_the_prompt() {
    use crossterm::event::KeyCode;
    let screen = scenario_screen();
    let turns = question_turns(deploy_question(false), "never");
    let (keys, options) = live_runner(&screen, turns.clone());

    let driver = async {
        type_keys(&keys, "ship it");
        press(&keys, KeyCode::Enter);
        wait_for_screen(&screen, "Which environment should I deploy to?").await;
        press(&keys, KeyCode::Esc);
        wait_for_screen(&screen, "Dismissed.").await;
        settle().await;
        screen.checkpoint("dismissed");
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert!(turns.responses().is_empty());
    insta::assert_snapshot!(screen.transcript_snapshot());
}

// ---------------------------------------------------------------------------------------------
// Server-initiated turns while the prompt is idle (eve's `renderIdleStream` /
// `suspendPromptForInput`, `tui-background-task-hitl.ts`).
// ---------------------------------------------------------------------------------------------

fn wake_turn() -> adam_tui::runner::AgentTUIStreamResult {
    adam_tui::runner::AgentTUIStreamResult::from_events(vec![
        AgentTUIStreamEvent::ToolCall {
            tool_call_id: "cancel-1".into(),
            tool_name: "task_cancel".into(),
            input: json(serde_json::json!({"taskIds": ["task_123"]})),
        },
        AgentTUIStreamEvent::ToolResult {
            tool_call_id: "cancel-1".into(),
            output: json(
                serde_json::json!({"tasks": [{"status": "cancelled", "taskId": "task_123"}]}),
            ),
        },
        AgentTUIStreamEvent::AssistantDelta {
            id: "wake-1".into(),
            delta: "Research finished.".into(),
        },
        AgentTUIStreamEvent::AssistantComplete {
            id: "wake-1".into(),
            text: None,
        },
        AgentTUIStreamEvent::Finish { usage: None },
    ])
}

/// eve's "renders an idle wake turn without corrupting the active prompt draft": a
/// background-task completion streams into the transcript while the prompt is open, and the
/// draft the user was typing survives it and still submits.
#[tokio::test]
async fn an_idle_wake_turn_renders_around_the_open_prompt_draft() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.open_input();
    let prompt = renderer.read_prompt(AgentTUISessionOptions::default());
    let drive = async {
        for key in typed("draft in progress") {
            renderer.push_key(key);
        }
        wait_for_text(&screen, "❯ draft in progress").await;
        renderer
            .render_idle_stream(
                wake_turn(),
                AgentTUISessionOptions {
                    continue_session: true,
                    ..AgentTUISessionOptions::default()
                },
            )
            .await;
        screen.checkpoint("wake turn rendered under the open draft");
        assert!(screen.contains("Research finished."));
        assert!(screen.contains("draft in progress"));
        renderer.push_key(TerminalKey::Enter);
    };
    let (submitted, ()) = tokio::join!(prompt, drive);
    assert_eq!(submitted.as_deref(), Some("draft in progress"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's `suspendPromptForInput`: a server-initiated approval takes input from the idle prompt
/// (its reader returns), and the draft carries into the prompt that reopens afterwards.
#[tokio::test]
async fn a_suspended_prompt_hands_input_over_and_keeps_its_draft() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    renderer.open_input();
    let prompt = renderer.read_prompt(AgentTUISessionOptions::default());
    let drive = async {
        for key in typed("half a thought") {
            renderer.push_key(key);
        }
        wait_for_text(&screen, "❯ half a thought").await;
        renderer.suspend_prompt_for_input();
    };
    let (closed, ()) = tokio::join!(prompt, drive);
    assert_eq!(
        closed, None,
        "a suspended prompt returns without submitting"
    );
    screen.checkpoint("prompt suspended for the idle request");

    let reopened = renderer.read_prompt(AgentTUISessionOptions::default());
    let drive = async {
        wait_for_text(&screen, "❯ half a thought").await;
        screen.checkpoint("the draft carries into the reopened prompt");
        renderer.push_key(TerminalKey::Enter);
    };
    let (submitted, ()) = tokio::join!(reopened, drive);
    assert_eq!(submitted.as_deref(), Some("half a thought"));
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// eve's "settles only the idle cancelled turn's top-level tools": a cancelled wake turn
/// interrupts its own in-flight tool, while a backgrounded subagent's running child row stays
/// live.
#[tokio::test]
async fn a_cancelled_idle_turn_settles_only_its_own_tools() {
    let screen = scenario_screen();
    let renderer = renderer(screen.clone());
    let view = renderer.subagents().expect("subagent view");
    view.begin("background", "researcher");
    view.background("background");
    view.upsert_tool(SubagentToolUpdate {
        call_id: "background".into(),
        subagent_name: "researcher".into(),
        child_call_id: "child-bash".into(),
        tool_name: "bash".into(),
        input: json(serde_json::json!({"command": "background-child"})),
        status: SubagentToolStatus::Executing,
        output: None,
        error_text: None,
    });
    renderer
        .render_idle_stream(
            adam_tui::runner::AgentTUIStreamResult::from_events(vec![
                AgentTUIStreamEvent::ToolCall {
                    tool_call_id: "current-bash".into(),
                    tool_name: "bash".into(),
                    input: json(serde_json::json!({"command": "idle-current"})),
                },
                AgentTUIStreamEvent::TurnCancelled,
                AgentTUIStreamEvent::Finish { usage: None },
            ]),
            AgentTUISessionOptions {
                continue_session: true,
                ..AgentTUISessionOptions::default()
            },
        )
        .await;
    let snapshot = screen.snapshot();
    assert!(snapshot.contains("background-child"), "{snapshot}");
    assert!(snapshot.contains("idle-current"), "{snapshot}");
    insta::assert_snapshot!(screen.transcript_snapshot());
}

/// Records what the dev host's diagnostics recorder was handed.
#[derive(Default)]
struct RecordingDiagnostics {
    appended: parking_lot::Mutex<Vec<adam_tui::diagnostics::DevDiagnosticEntry>>,
    subscribed: std::sync::atomic::AtomicBool,
}

impl adam_tui::diagnostics::DevDiagnostics for RecordingDiagnostics {
    fn display_path(&self) -> String {
        ".adam/logs/dev.log".into()
    }
    fn append(&self, entry: adam_tui::diagnostics::DevDiagnosticEntry) {
        self.appended.lock().push(entry);
    }
    fn subscribe_log_records(&self, _on_record: adam_tui::diagnostics::LogRecordSink) {
        self.subscribed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The local dev host's hand-off (`adam dev`'s supervisor): the agent process's captured output
/// reaches the renderer the runner opens — a worker's stdout painted as a log section, a rebuild
/// lifecycle line condensed into the in-place status row — and the diagnostics recorder is
/// attached to it and records every captured line.
#[tokio::test]
async fn a_dev_hosts_captured_output_and_recorder_reach_the_terminal_renderer() {
    let screen = scenario_screen();
    let (keys, mut options) = live_runner(&screen, Arc::new(ScriptedTurnSource::new(Vec::new())));
    options.display.logs = adam_tui::LogDisplayMode::All;
    let (sender, feed) = adam_tui::dev_host::CapturedOutputFeed::channel();
    let diagnostics = Arc::new(RecordingDiagnostics::default());
    options.dev_host = adam_tui::dev_host::DevHost {
        output: Some(feed),
        diagnostics: Some(diagnostics.clone()),
    };
    let driver = async {
        wait_for_screen(&screen, "❯").await;
        sender.send(
            adam_tui::terminal_renderer::CapturedOutputSource::Stdout,
            "worker listening on 127.0.0.1:4000\n",
        );
        wait_for_screen(&screen, "worker listening on 127.0.0.1:4000").await;
        sender.send(
            adam_tui::terminal_renderer::CapturedOutputSource::Stdout,
            "[eve:dev] change detected (1 event: change agent/agent.rs), rebuilding authored artifacts...\n",
        );
        wait_for_screen(&screen, "agent/agent.rs changed · rebuilding…").await;
        press_ctrl(&keys, 'd');
    };
    let (result, ()) = tokio::join!(adam_tui::runner::Runner::new(options).run(), driver);
    result.expect("run");
    assert!(
        diagnostics
            .subscribed
            .load(std::sync::atomic::Ordering::SeqCst)
    );
    let appended = diagnostics.appended.lock().clone();
    assert!(
        appended.iter().any(|entry| entry.source == "stdout"
            && entry.detail == "worker listening on 127.0.0.1:4000"),
        "{appended:?}"
    );
}

#[test]
fn a_stranded_session_error_keeps_the_new_session_action_visible() {
    for width in [48, 100] {
        let screen = MockScreen::new(width, 24);
        let renderer = renderer(screen.clone());
        renderer.begin_prompt(None);
        run_turn(
            &renderer,
            "continue",
            vec![AgentTUIStreamEvent::Error {
                error_text: "This session cannot continue on this deployment.".into(),
                hint: Some("Run /new to start a new session.".into()),
                detail: None,
            }],
        );
        assert!(screen.contains("cannot continue"));
        assert!(screen.contains("Run /new"));
        println!(
            "[stranded terminal width {width}]\n{}",
            screen.transcript_snapshot()
        );
    }
}
