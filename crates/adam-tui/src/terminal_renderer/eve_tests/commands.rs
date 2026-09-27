//! eve's `terminal-renderer.test.ts`, continued: tool approvals, banners and resets, command
//! echo spacing, and the command typeahead.
//!
//! eve's `readPrompt` pushes the echoed invocation line itself; adam's run loop does it right after
//! the prompt resolves (`run_loop.rs`, `render_command_invocation`), so the echo cases call it the
//! same way ([`read_command`]).

use super::make_renderer_with_argument_suggestions;
use super::turns::read_prompt_with;
use super::*;
use crate::argument_typeahead::PromptArgumentSuggestion;
use crate::runner::{AgentTUIToolApprovalRequest, AgentTUIToolApprovalResponse};
use crate::terminal_renderer::ArgumentSuggestionsFn;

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
        && !matches!(
            crate::prompt_commands::parse_prompt_command(prompt),
            Some(
                crate::prompt_commands::PromptCommand::Help
                    | crate::prompt_commands::PromptCommand::Info
            )
        )
    {
        // `/help`/`/info` already got their own live echo from `read_prompt`'s Enter handling
        // (settled only by their own transient drawer closing); every other command still needs
        // this helper's manual echo, since eve's `readPrompt` pushes it itself but adam's run
        // loop does (`render_command_invocation`).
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

fn random_color_approval() -> AgentTUIToolApprovalRequest {
    AgentTUIToolApprovalRequest {
        approval_id: "a1".into(),
        tool_call_id: "c1".into(),
        tool_name: "random_color".into(),
        title: None,
        input: json!({}),
    }
}

/// "renders tool approval in a drawer"
#[tokio::test]
async fn renders_tool_approval_in_a_drawer() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let approving =
        renderer.read_tool_approval(random_color_approval(), AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("\n\n─"), "{snapshot}");
        assert!(snapshot.contains("Approve random_color?"), "{snapshot}");
        let yes = snapshot.lines().find(|line| line.contains("Yes"));
        assert_eq!(yes, Some("     Yes"));
        assert!(snapshot.contains("No"));
        assert!(snapshot.contains("y yes · n no · Ctrl-C cancel"));
        assert!(!snapshot.contains("(y/n)"));

        renderer.push_key(TerminalKey::Down);
        settle().await;
        let snapshot = harness.screen.snapshot();
        let no = snapshot.lines().find(|line| line.contains("No"));
        assert_eq!(no, Some("     No"));

        renderer.push_key(TerminalKey::Up);
        settle().await;
        renderer.push_key(TerminalKey::Enter);
    };
    let (response, ()) = tokio::join!(approving, driver);
    assert_eq!(
        response,
        AgentTUIToolApprovalResponse {
            approved: true,
            reason: None
        }
    );
    renderer.shutdown();
}

/// "clears a pending approval drawer when interrupted externally"
#[tokio::test]
async fn clears_a_pending_approval_drawer_when_interrupted_externally() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let approving =
        renderer.read_tool_approval(random_color_approval(), AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        assert!(harness.screen.snapshot().contains("Approve random_color?"));
        renderer.request_interrupt();
    };
    tokio::join!(approving, driver);
    assert!(!harness.screen.snapshot().contains("Approve random_color?"));

    let reading = renderer.read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        renderer.request_interrupt();
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read, None);
    renderer.shutdown();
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

/// "stops the turn ticker while a later human-input request is open"
///
/// eve's fake-timer `#tickTimer` keeps running across a blocking human-input request unless it is
/// explicitly stopped; adam has no internal interval to leave running by mistake (see the
/// `eve_tests::turns` ticker tests), so a request being open is asserted the adam way: nothing
/// repaints the screen while it waits for a key, so [`Harness::screen`]'s frame count holds still
/// across an idle clock advance.
#[tokio::test]
async fn stops_the_turn_ticker_while_a_later_human_input_request_is_open() {
    use crate::runner::{
        AgentTUIInputDisplay, AgentTUIInputOption, AgentTUIInputOptionStyle, AgentTUIInputQuestion,
    };

    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;

    let first_approval = renderer.read_tool_approval(
        AgentTUIToolApprovalRequest {
            approval_id: "a1".into(),
            tool_call_id: "c1".into(),
            tool_name: "read_file".into(),
            title: None,
            input: json!({"path": "README.md"}),
        },
        AgentTUISessionOptions::default(),
    );
    let driver = async {
        settle().await;
        type_text(renderer, "y");
    };
    tokio::join!(first_approval, driver);

    let asking = renderer.read_input_question(
        AgentTUIInputQuestion {
            request_id: "q1".into(),
            prompt: "Continue?".into(),
            display: AgentTUIInputDisplay::Select,
            options: vec![AgentTUIInputOption {
                id: "yes".into(),
                label: "Yes".into(),
                description: None,
                style: AgentTUIInputOptionStyle::default(),
            }],
            allow_freeform: false,
        },
        AgentTUISessionOptions::default(),
    );
    let driver = async {
        settle().await;
        let frames_before = harness.screen.frames().len();
        harness.clock.advance(300);
        assert_eq!(harness.screen.frames().len(), frames_before);
        renderer.push_key(TerminalKey::Enter);
    };
    tokio::join!(asking, driver);

    let second_approval = renderer.read_tool_approval(
        AgentTUIToolApprovalRequest {
            approval_id: "a2".into(),
            tool_call_id: "c2".into(),
            tool_name: "write_file".into(),
            title: None,
            input: json!({"path": "README.md"}),
        },
        AgentTUISessionOptions::default(),
    );
    let driver = async {
        settle().await;
        let frames_before = harness.screen.frames().len();
        harness.clock.advance(300);
        assert_eq!(harness.screen.frames().len(), frames_before);
        type_text(renderer, "n");
    };
    tokio::join!(second_approval, driver);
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
        // eve's `promptInputRows`: a slash draft previews the gutter it will echo under once
        // submitted, not the live-input caret.
        let prompt_line = snapshot.lines().find(|line| line.contains("│ /"));
        assert!(prompt_line.is_some_and(|line| line.starts_with("│ /")));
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

/// "delays loading until model argument suggestions remain pending"
#[tokio::test]
async fn delays_loading_until_model_argument_suggestions_remain_pending() {
    let (tx, rx) = tokio::sync::oneshot::channel::<Vec<PromptArgumentSuggestion>>();
    let rx = std::sync::Arc::new(parking_lot::Mutex::new(Some(rx)));
    let fetch: ArgumentSuggestionsFn = std::sync::Arc::new(move |_command: &str| {
        let rx = rx.clone();
        Box::pin(async move {
            let rx = rx.lock().take().expect("fetched once");
            rx.await.unwrap_or_default()
        })
    });
    let harness = make_renderer_with_argument_suggestions(80, 30, fetch);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/model ");
        settle().await;
        assert!(!harness.screen.snapshot().contains("Loading models…"));

        harness.clock.advance(500);
        renderer.repaint();
        settle().await;
        assert!(
            harness.screen.snapshot().contains("Loading models…"),
            "{}",
            harness.screen.snapshot()
        );

        tx.send(vec![PromptArgumentSuggestion::new("openai/gpt-5", "GPT-5")])
            .expect("send");
        settle().await;
        assert!(
            harness.screen.snapshot().contains("openai/gpt-5"),
            "{}",
            harness.screen.snapshot()
        );
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model openai/gpt-5"));
}

/// "does not paint loading when argument suggestions resolve within the delay"
#[tokio::test]
async fn does_not_paint_loading_when_argument_suggestions_resolve_within_the_delay() {
    let fetch: ArgumentSuggestionsFn = std::sync::Arc::new(|_command: &str| {
        Box::pin(async { vec![PromptArgumentSuggestion::new("openai/gpt-5", "GPT-5")] })
    });
    let harness = make_renderer_with_argument_suggestions(80, 30, fetch);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/model ");
        settle().await;
        harness.clock.advance(499);
        renderer.repaint();
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("openai/gpt-5"), "{snapshot}");
        assert!(!snapshot.contains("Loading models…"));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model openai/gpt-5"));
}

/// "advances to reasoning after selecting a model with reasoning choices"
#[tokio::test]
async fn advances_to_reasoning_after_selecting_a_model_with_reasoning_choices() {
    let fetch: ArgumentSuggestionsFn = std::sync::Arc::new(|_command: &str| {
        Box::pin(async {
            vec![PromptArgumentSuggestion {
                value: "openai/gpt-6-sol".into(),
                label: "openai/gpt-6-sol".into(),
                hint: None,
                next: vec![PromptArgumentSuggestion::new("high", "high")],
            }]
        })
    });
    let harness = make_renderer_with_argument_suggestions(80, 30, fetch);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/model sol");
        settle().await;
        assert!(
            harness.screen.snapshot().contains("openai/gpt-6-sol"),
            "{}",
            harness.screen.snapshot()
        );
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        let snapshot = harness.screen.snapshot();
        // adam's `MockScreen` trims each row's trailing whitespace (unlike eve's, which preserves
        // the trailing space this completion appends), so the draft's own gutter and text are
        // checked without it.
        assert!(snapshot.contains("│ /model openai/gpt-6-sol"), "{snapshot}");
        assert!(snapshot.contains("high"));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model openai/gpt-6-sol high"));
}

/// "completes a model argument from its inline catalog"
#[tokio::test]
async fn completes_a_model_argument_from_its_inline_catalog() {
    let fetch: ArgumentSuggestionsFn = std::sync::Arc::new(|command: &str| {
        let suggestions = if command == "model" {
            vec![PromptArgumentSuggestion {
                value: "anthropic/claude-sonnet-5".into(),
                label: "Claude Sonnet 5".into(),
                hint: Some("Anthropic".into()),
                next: Vec::new(),
            }]
        } else {
            Vec::new()
        };
        Box::pin(async move { suggestions })
    });
    let harness = make_renderer_with_argument_suggestions(80, 30, fetch);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/model claude");
        settle().await;
        assert!(
            harness
                .screen
                .snapshot()
                .contains("anthropic/claude-sonnet-5"),
            "{}",
            harness.screen.snapshot()
        );
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/model anthropic/claude-sonnet-5"));
}

/// "completes an add argument from its inline registry catalog"
#[tokio::test]
async fn completes_an_add_argument_from_its_inline_registry_catalog() {
    let fetch: ArgumentSuggestionsFn = std::sync::Arc::new(|command: &str| {
        let suggestions = if command == "add" {
            vec![PromptArgumentSuggestion {
                value: "channel/slack".into(),
                label: "Slack".into(),
                hint: Some("Slack channel".into()),
                next: Vec::new(),
            }]
        } else {
            Vec::new()
        };
        Box::pin(async move { suggestions })
    });
    let harness = make_renderer_with_argument_suggestions(80, 30, fetch);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/add slack");
        settle().await;
        assert!(
            harness.screen.snapshot().contains("channel/slack"),
            "{}",
            harness.screen.snapshot()
        );
        renderer.push_key(TerminalKey::Tab);
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/add channel/slack"));
}

fn is_divider(line: &str) -> bool {
    line.chars().count() >= 20 && line.chars().all(|c| c == '─')
}

/// "keeps a submitted /help invocation above its transient drawer"
#[tokio::test]
async fn keeps_a_submitted_help_invocation_above_its_transient_drawer() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/help");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/help"));

    let choosing = renderer.choose_prompt_command(crate::prompt_commands::all_prompt_commands());
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        let lines: Vec<&str> = snapshot.lines().collect();
        let help_lines: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|line| line.starts_with("│ /help"))
            .collect();
        assert_eq!(help_lines, vec!["│ /help"], "{snapshot}");
        let help_index = lines
            .iter()
            .position(|line| line.starts_with("│ /help"))
            .unwrap();
        let divider_index = lines.iter().position(|line| is_divider(line)).unwrap();
        assert!(help_index < divider_index, "{snapshot}");
        renderer.push_key(TerminalKey::Escape);
    };
    let (choice, ()) = tokio::join!(choosing, driver);
    assert_eq!(choice, None);
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("Show available commands"));
    assert!(!snapshot.contains("│ /help"));

    renderer.begin_command_echo("/model anthropic/claude-opus-4.8");
    renderer.finish_command(CommandFinish::Result {
        message: Some(String::new()),
        summary: Some("Model set to anthropic/claude-opus-4.8".into()),
    });
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("Model set to anthropic/claude-opus-4.8"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("/help"));
}

/// "lets /help choose a command without retaining the drawer"
#[tokio::test]
async fn lets_help_choose_a_command_without_retaining_the_drawer() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let choosing = renderer.choose_prompt_command(crate::prompt_commands::all_prompt_commands());
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(!snapshot.contains("┃ Commands"));
        assert!(snapshot.contains("/model"));
        assert!(snapshot.contains("↑/↓ move · Enter select · Esc close"));
        let divider_count = snapshot.lines().filter(|line| is_divider(line)).count();
        assert_eq!(divider_count, 2, "{snapshot}");
        assert!(!snapshot.contains("1. /model"));
        renderer.push_key(TerminalKey::Down);
        renderer.push_key(TerminalKey::Enter);
    };
    let (choice, ()) = tokio::join!(choosing, driver);
    assert_eq!(choice.as_deref(), Some("/reset"));
    assert!(
        !harness
            .screen
            .snapshot()
            .contains("Choose a model, speed, and reasoning")
    );
    renderer.shutdown();
}

/// "restores a help selection as a command-gutter composer with argument suggestions"
#[tokio::test]
async fn restores_a_help_selection_as_a_command_gutter_composer_with_argument_suggestions() {
    let fetch: ArgumentSuggestionsFn = std::sync::Arc::new(|_command: &str| {
        Box::pin(async { vec![PromptArgumentSuggestion::new("openai/gpt-5", "GPT-5")] })
    });
    let harness = make_renderer_with_argument_suggestions(80, 30, fetch);
    let renderer = &harness.renderer;
    let choosing = renderer.choose_prompt_command(crate::prompt_commands::all_prompt_commands());
    let driver = async {
        settle().await;
        renderer.push_key(TerminalKey::Enter);
    };
    let (selection, ()) = tokio::join!(choosing, driver);
    assert_eq!(selection.as_deref(), Some("/model "));

    let reading = renderer.read_prompt(AgentTUISessionOptions {
        initial_draft: selection,
        ..AgentTUISessionOptions::default()
    });
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("openai/gpt-5"), "{snapshot}");
        assert!(snapshot.contains("│ /model"), "{snapshot}");
        assert!(!snapshot.contains("❯ /model"));
        renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("/model openai/gpt-5"));
    renderer.shutdown();
}

/// "keeps the selected help command visible on short terminals"
#[tokio::test]
async fn keeps_the_selected_help_command_visible_on_short_terminals() {
    let harness = make_renderer(80, 10);
    let renderer = &harness.renderer;
    let choosing = renderer.choose_prompt_command(crate::prompt_commands::all_prompt_commands());
    let driver = async {
        settle().await;
        for _ in 0..8 {
            renderer.push_key(TerminalKey::Down);
            settle().await;
        }
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("/traces"), "{snapshot}");
        assert!(!snapshot.contains("┃ Commands"));
        renderer.push_key(TerminalKey::Enter);
    };
    let (choice, ()) = tokio::join!(choosing, driver);
    assert_eq!(choice.as_deref(), Some("/traces "));
    renderer.shutdown();
}

/// "keeps a submitted /info invocation above its transient drawer"
#[tokio::test]
async fn keeps_a_submitted_info_invocation_above_its_transient_drawer() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/info");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/info"));

    let panel = renderer.show_info_panel("Application");
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        let lines: Vec<&str> = snapshot.lines().collect();
        let info_lines: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|line| line.contains("/info"))
            .collect();
        assert_eq!(info_lines, vec!["│ /info"], "{snapshot}");
        let info_index = lines
            .iter()
            .position(|line| line.contains("/info"))
            .unwrap();
        let divider_index = lines.iter().position(|line| is_divider(line)).unwrap();
        assert!(info_index < divider_index, "{snapshot}");
        renderer.push_key(TerminalKey::Escape);
    };
    tokio::join!(panel, driver);
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("Application"));
    assert!(!snapshot.contains("│ /info"));

    renderer.begin_command_echo("/model anthropic/claude-opus-4.8");
    renderer.finish_command(CommandFinish::Result {
        message: Some(String::new()),
        summary: Some("Model set to anthropic/claude-opus-4.8".into()),
    });
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("Model set to anthropic/claude-opus-4.8"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("/info"));
}

/// "closes the transient info panel without retaining its contents"
#[tokio::test]
async fn closes_the_transient_info_panel_without_retaining_its_contents() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let panel =
        renderer.show_info_panel("\x1b[36mApplication\x1b[39m\n\x1b[1mAgent\x1b[22m: Weather");
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(!snapshot.contains("┃ Application info"));
        assert!(snapshot.contains("Application"), "{snapshot}");
        assert!(snapshot.contains("Agent: Weather"), "{snapshot}");
        assert!(snapshot.contains("Esc to close"));
        let divider_count = snapshot.lines().filter(|line| is_divider(line)).count();
        assert_eq!(divider_count, 2, "{snapshot}");
        assert!(!snapshot.contains("[36m"));
        renderer.push_key(TerminalKey::Escape);
    };
    tokio::join!(panel, driver);
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("Application"));
    assert!(!snapshot.contains("Agent: Weather"));
    renderer.shutdown();
}

/// "scrolls long info drawers within the terminal before closing"
#[tokio::test]
async fn scrolls_long_info_drawers_within_the_terminal_before_closing() {
    let harness = make_renderer(60, 10);
    let renderer = &harness.renderer;
    let text = (0..12)
        .map(|i| format!("Entry {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    let panel = renderer.show_info_panel(&text);
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("Entry 0"), "{snapshot}");
        assert!(snapshot.contains("↑/↓ scroll · Esc close"), "{snapshot}");
        for _ in 0..10 {
            renderer.push_key(TerminalKey::Down);
            settle().await;
        }
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("Entry 11"), "{snapshot}");
        assert!(!snapshot.contains("Entry 0"));
        renderer.push_key(TerminalKey::Escape);
    };
    tokio::join!(panel, driver);
    assert!(!harness.screen.snapshot().contains("Entry 11"));
    renderer.shutdown();
}

/// "resolves an open transient drawer on shutdown"
#[tokio::test]
async fn resolves_an_open_transient_drawer_on_shutdown() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let choosing = renderer.choose_prompt_command(crate::prompt_commands::all_prompt_commands());
    let driver = async {
        settle().await;
        renderer.shutdown();
    };
    let (choice, ()) = tokio::join!(choosing, driver);
    assert_eq!(choice, None);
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

/// "leaves transient commands and setup drawers out of prompt history"
#[tokio::test]
async fn leaves_transient_commands_and_setup_drawers_out_of_prompt_history() {
    let harness = make_renderer(80, 30);
    for text in [
        "an earlier prompt",
        "/model anthropic/claude-opus-4.6 default",
        "/help",
        "/info",
        "/add connection/linear",
        "/login chatgpt",
        "/loglevel all",
        "/traces",
    ] {
        let read = read_command(&harness, text, &[TerminalKey::Enter]).await;
        assert_eq!(read.as_deref(), Some(text));
    }
    let recalled = read_prompt_with(&harness, || async {
        harness.renderer.push_key(TerminalKey::Up);
        harness.renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(recalled.as_deref(), Some("an earlier prompt"));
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
