//! eve's `terminal-renderer.test.ts`, continued: tool approvals, banners and resets, command
//! echo spacing, and the command typeahead.
//!
//! eve's `readPrompt` pushes the echoed invocation line itself; adam's run loop does it right after
//! the prompt resolves (`run_loop.rs`, `render_command_invocation`), so the echo cases call it the
//! same way ([`read_command`]).

use super::turns::read_prompt_with;
use super::*;
use crate::runner::{AgentTUIToolApprovalRequest, AgentTUIToolApprovalResponse};

fn delete_files_approval() -> AgentTUIToolApprovalRequest {
    AgentTUIToolApprovalRequest {
        approval_id: "a1".into(),
        tool_call_id: "c1".into(),
        tool_name: "delete_files".into(),
        title: None,
        input: json!({"path": "/"}),
    }
}

fn denied() -> AgentTUIToolApprovalResponse {
    AgentTUIToolApprovalResponse {
        approved: false,
        reason: Some("Denied by user.".into()),
    }
}

async fn approve_with<F, Fut>(harness: &Harness, drive: F) -> AgentTUIToolApprovalResponse
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let approving = harness
        .renderer
        .read_tool_approval(delete_files_approval(), AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        drive().await;
    };
    let (response, ()) = tokio::join!(approving, driver);
    response
}

/// Reads a prompt, then echoes a command invocation the way the run loop does.
async fn read_command(harness: &Harness, typed: &str, keys: &[TerminalKey]) -> Option<String> {
    let renderer = &harness.renderer;
    let read = read_prompt_with(harness, || async {
        type_text(renderer, typed);
        for key in keys {
            renderer.push_key(key.clone());
        }
    })
    .await;
    if let Some(prompt) = &read
        && crate::prompt_commands::is_prompt_control_command(prompt)
    {
        renderer.render_command_invocation(prompt, false);
    }
    read
}

fn remote_renderer() -> Harness {
    let harness = make_renderer(80, 30);
    let commands = crate::prompt_commands::prompt_commands_for(
        crate::prompt_commands::PromptCommandTarget::Remote,
    );
    harness.renderer.state.lock().available_prompt_commands = commands;
    harness
}

/// "marks a tool block denied when the user rejects the approval"
#[tokio::test]
async fn marks_a_tool_block_denied_when_the_user_rejects_the_approval() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer
        .render_stream(
            vec![
                tool_call("c1", "delete_files", json!({"path": "/"})),
                AgentTUIStreamEvent::ToolApprovalRequest {
                    approval_id: "a1".into(),
                    tool_call_id: "c1".into(),
                },
            ],
            opts(Some("clean up"), true),
        )
        .await;
    let response = approve_with(&harness, || async {
        type_text(renderer, "n");
    })
    .await;
    assert_eq!(response, denied());
    assert!(
        harness.screen.snapshot().contains("Thinking (0s)"),
        "{}",
        harness.screen.snapshot()
    );
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("delete_files"));
    assert!(snapshot.contains("→ denied"), "{snapshot}");
}

/// "does not treat bracketed-paste text as a tool approval action"
#[tokio::test]
async fn does_not_treat_bracketed_paste_text_as_a_tool_approval_action() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let response = approve_with(&harness, || async {
        paste(renderer, "y");
        type_text(renderer, "n");
    })
    .await;
    assert_eq!(response, denied());
}

/// "commits a dim recovery notice to scrollback"
#[test]
fn commits_a_dim_recovery_notice_to_scrollback() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    harness
        .renderer
        .render_notice("Session ended — started a new session.");
    harness.renderer.shutdown();
    assert!(
        harness
            .screen
            .snapshot()
            .contains("Session ended — started a new session.")
    );
}

/// "does not repeat the banner when a source reload re-sends an unchanged header"
#[test]
fn does_not_repeat_the_banner_when_a_source_reload_re_sends_an_unchanged_header() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    harness.renderer.render_notice("previous transcript");
    header(&harness.renderer);
    harness.renderer.shutdown();
    assert_eq!(count(&harness.screen.snapshot(), "☰eve v"), 1);
}

/// "reset clears committed transcript rows"
#[test]
fn reset_clears_committed_transcript_rows() {
    let harness = make_renderer(80, 30);
    header(&harness.renderer);
    harness.renderer.render_notice("previous transcript");
    assert!(harness.screen.snapshot().contains("previous transcript"));
    harness.renderer.reset();
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("previous transcript"), "{snapshot}");
    assert!(!snapshot.contains("Weather Agent"));
}

/// "gives the echoed command the same air as a user message, with the result tight under it"
#[tokio::test]
async fn gives_the_echoed_command_the_same_air_as_a_user_message_with_the_result_tight_under_it() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_notice("assistant said something");
    read_command(&harness, "/connect", &[TerminalKey::Enter]).await;
    // adapted: `/connect` is not in the current registry, so neither eve's readPrompt nor adam's
    // run loop classifies it as a command; the echo is pushed explicitly to pin the spacing.
    harness
        .renderer
        .render_command_invocation("/connect", false);
    harness
        .renderer
        .render_command_result("Project linked.", ResultTone::Neutral);
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    let lines: Vec<&str> = snapshot.lines().collect();
    let echo = lines
        .iter()
        .position(|line| line.contains("│ /connect"))
        .unwrap_or_else(|| panic!("{snapshot}"));
    assert!(echo > 0);
    assert_eq!(lines[echo - 1], "");
    let result = lines
        .iter()
        .position(|line| line.contains("⎿  Project linked."))
        .unwrap_or_else(|| panic!("{snapshot}"));
    assert_eq!(result, echo + 1, "{snapshot}");
}

/// "offers command suggestions while the draft is a lone slash token"
#[tokio::test]
async fn offers_command_suggestions_while_the_draft_is_a_lone_slash_token() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("/help"), "{snapshot}");
        assert!(snapshot.contains("Show available commands"));
        assert!(snapshot.contains("Choose a model, speed, and reasoning"));
        let prompt_line = snapshot.lines().find(|line| line.contains("❯ /"));
        assert!(prompt_line.is_some_and(|line| line.starts_with("❯ /")));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model"));
}

/// "collapses a complete command into an inline argument hint"
#[tokio::test]
async fn collapses_a_complete_command_into_an_inline_argument_hint() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/model");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("/model"));
        assert!(snapshot.contains("[provider/model]"), "{snapshot}");
        assert!(!snapshot.contains("Choose a model, speed, and reasoning"));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model"));
}

/// "tab completes the highlighted command without submitting"
#[tokio::test]
async fn tab_completes_the_highlighted_command_without_submitting() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/mo");
        renderer.push_key(TerminalKey::Tab);
        type_text(renderer, "anthropic/claude-opus-4.8");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model anthropic/claude-opus-4.8"));
}

/// "enter completes and submits the highlighted command from a prefix"
#[tokio::test]
async fn enter_completes_and_submits_the_highlighted_command_from_a_prefix() {
    let harness = make_renderer(80, 30);
    let read = read_command(&harness, "/ad", &[TerminalKey::Enter]).await;
    assert_eq!(read.as_deref(), Some("/add"));
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("│ /add"));
    assert!(!snapshot.contains("❯ /add"));
}

/// "submits an alias as typed instead of canonicalizing it"
#[tokio::test]
async fn submits_an_alias_as_typed_instead_of_canonicalizing_it() {
    let harness = make_renderer(80, 30);
    let read = read_command(&harness, "/quit", &[TerminalKey::Enter]).await;
    assert_eq!(read.as_deref(), Some("/quit"));
    harness.renderer.shutdown();
    assert!(harness.screen.snapshot().contains("│ /quit"));
}

/// "moves the suggestion highlight with arrows instead of recalling history"
#[tokio::test]
async fn moves_the_suggestion_highlight_with_arrows_instead_of_recalling_history() {
    let harness = make_renderer(80, 30);
    let first = read_command(&harness, "an earlier prompt", &[TerminalKey::Enter]).await;
    assert_eq!(first.as_deref(), Some("an earlier prompt"));
    let second = read_command(&harness, "/", &[TerminalKey::Down, TerminalKey::Enter]).await;
    assert_eq!(second.as_deref(), Some("/reset"));
}

/// "escape dismisses the suggestions until the draft changes"
#[tokio::test]
async fn escape_dismisses_the_suggestions_until_the_draft_changes() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/");
        settle().await;
        assert!(
            harness
                .screen
                .snapshot()
                .contains("Show available commands")
        );
        renderer.push_key(TerminalKey::Escape);
        settle().await;
        assert!(
            !harness
                .screen
                .snapshot()
                .contains("Show available commands")
        );
        type_text(renderer, "m");
        settle().await;
        assert!(
            harness
                .screen
                .snapshot()
                .contains("Choose a model, speed, and reasoning")
        );
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model"));
}

/// "keeps suggestions away from question text input"
#[tokio::test]
async fn keeps_suggestions_away_from_question_text_input() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let asking = renderer.read_input_question(
        crate::runner::AgentTUIInputQuestion {
            request_id: "q1".into(),
            prompt: "Anything else?".into(),
            display: crate::runner::AgentTUIInputDisplay::Text,
            options: Vec::new(),
            allow_freeform: false,
        },
        AgentTUISessionOptions::default(),
    );
    let driver = async {
        settle().await;
        type_text(renderer, "/");
        settle().await;
        assert!(
            !harness
                .screen
                .snapshot()
                .contains("Show available commands")
        );
        renderer.push_key(TerminalKey::Enter);
    };
    tokio::join!(asking, driver);
}

/// "uses the target-specific command list for typeahead"
#[tokio::test]
async fn uses_the_target_specific_command_list_for_typeahead() {
    let harness = remote_renderer();
    let renderer = &harness.renderer;
    read_prompt_with(&harness, || async {
        type_text(renderer, "/");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(!snapshot.contains("Authenticate with Vercel"));
        assert!(!snapshot.contains("Choose a model, speed, and reasoning"));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
}

/// "echoes a known unavailable command as a command, not chat"
#[tokio::test]
async fn echoes_a_known_unavailable_command_as_a_command_not_chat() {
    let harness = remote_renderer();
    let read = read_command(&harness, "/model", &[TerminalKey::Enter]).await;
    assert_eq!(read.as_deref(), Some("/model"));
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("│ /model"), "{snapshot}");
    assert!(!snapshot.contains("❯ /model"));
}
