//! eve's `terminal-renderer.test.ts`, continued: steering and queue provenance, initial drafts,
//! the HITL question overlay, placeholder sweeps, and command painting.

use super::turns::read_prompt_with;
use super::*;
use crate::runner::{
    AgentTUIInputDisplay, AgentTUIInputOption, AgentTUIInputOptionStyle, AgentTUIInputQuestion,
    AgentTUIInputQuestionResponse,
};

fn option(id: &str, label: &str, description: Option<&str>) -> AgentTUIInputOption {
    AgentTUIInputOption {
        id: id.into(),
        label: label.into(),
        description: description.map(str::to_string),
        style: AgentTUIInputOptionStyle::default(),
    }
}

fn question(
    prompt: &str,
    display: AgentTUIInputDisplay,
    options: Vec<AgentTUIInputOption>,
    allow_freeform: bool,
) -> AgentTUIInputQuestion {
    AgentTUIInputQuestion {
        request_id: "q1".into(),
        prompt: prompt.into(),
        display,
        options,
        allow_freeform,
    }
}

fn access_question(allow_freeform: bool, descriptions: bool) -> AgentTUIInputQuestion {
    question(
        "Choose access",
        AgentTUIInputDisplay::Select,
        vec![
            option(
                "gateway",
                "AI Gateway",
                descriptions.then_some("Managed access"),
            ),
            option(
                "external",
                "Other providers",
                descriptions.then_some("Direct access"),
            ),
        ],
        allow_freeform,
    )
}

fn text_question(prompt: &str) -> AgentTUIInputQuestion {
    question(prompt, AgentTUIInputDisplay::Text, Vec::new(), false)
}

fn picked(option_id: &str) -> Option<AgentTUIInputQuestionResponse> {
    Some(AgentTUIInputQuestionResponse {
        option_id: Some(option_id.into()),
        text: None,
    })
}

fn typed(text: &str) -> Option<AgentTUIInputQuestionResponse> {
    Some(AgentTUIInputQuestionResponse {
        option_id: None,
        text: Some(text.into()),
    })
}

/// Asks `question` while `drive` feeds keys.
async fn ask<F, Fut>(
    harness: &Harness,
    question: AgentTUIInputQuestion,
    drive: F,
) -> Option<AgentTUIInputQuestionResponse>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let asking = harness
        .renderer
        .read_input_question(question, AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        drive().await;
    };
    let (answer, ()) = tokio::join!(asking, driver);
    answer
}

/// "renders steered and queued prompts without provenance arrow rows"
#[tokio::test]
async fn renders_steered_and_queued_prompts_without_provenance_arrow_rows() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, mut result, _, _) = live_stream();
    let steered = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let recorded = steered.clone();
    result.steer = Some(Arc::new(move |message: String| {
        recorded.lock().push(message);
        Box::pin(async { Ok(()) })
    }));
    let first = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        type_text(renderer, "go north");
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        assert_eq!(*steered.lock(), vec!["go north".to_string()]);
        assert!(!harness.screen.snapshot().contains("Queue 1/5"));
        events.unbounded_send(finish()).expect("send");
        drop(events);
    };
    tokio::join!(first, driver);
    assert_eq!(renderer.take_queued_prompt(), None);

    let (events, result, _, _) = live_stream();
    let second = renderer.render_stream_result(result, opts(Some("another task"), true));
    let driver = async {
        settle().await;
        assert!(harness.screen.snapshot().contains("Thinking ("));
        type_text(renderer, "go south");
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        assert!(harness.screen.snapshot().contains("Queue 1/5"));
        drop(events);
    };
    tokio::join!(second, driver);
    let queued = renderer.take_queued_prompt();
    assert_eq!(queued.as_deref(), Some("go south"));
    renderer
        .render_stream(vec![], opts(queued.as_deref(), true))
        .await;
    let snapshot = harness.screen.snapshot();
    let lines: Vec<&str> = snapshot.lines().collect();
    for needle in ["│ go south", "│ long task"] {
        let index = lines
            .iter()
            .position(|line| line.contains(needle))
            .unwrap_or_else(|| panic!("{needle}\n{snapshot}"));
        assert_ne!(lines.get(index + 1).map(|line| line.trim()), Some("↑"));
        assert_ne!(
            index
                .checked_sub(1)
                .and_then(|above| lines.get(above))
                .map(|line| line.trim()),
            Some("↑")
        );
    }
}

/// "restores undrained queued messages into the next prompt's buffer"
#[tokio::test]
async fn restores_undrained_queued_messages_into_the_next_prompts_buffer() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, result, _, aborts) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        type_text(renderer, "first");
        renderer.push_key(TerminalKey::Enter);
        type_text(renderer, "second");
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        assert!(harness.screen.snapshot().contains("Queue 2/5"));
        // A lifecycle interruption skips the runner's queue drain…
        renderer.request_interrupt();
    };
    tokio::join!(rendering, driver);
    drop(events);
    assert_eq!(aborts.load(Ordering::SeqCst), 1);
    // …so the prompt folds the undelivered messages back into the buffer. (adam's
    // `request_interrupt` also requests exit, so the draft is read back directly.)
    renderer.begin_prompt(None);
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("first") && snapshot.contains("second"));
    assert_eq!(renderer.draft(), "first\n\nsecond");
}

/// "waitForIdlePrompt ignores the pending prompt and resolves only at idle"
#[tokio::test]
async fn wait_for_idle_prompt_ignores_the_pending_prompt_and_resolves_only_at_idle() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, result, _, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        assert!(harness.screen.snapshot().contains('❯'));
        assert!(!harness.screen.is_idle_prompt());
        drop(events);
    };
    tokio::join!(rendering, driver);
    let read = read_prompt_with(&harness, || async {
        harness.screen.expect_idle_prompt();
        renderer.push_key(TerminalKey::CtrlC);
        renderer.push_key(TerminalKey::CtrlC);
    })
    .await;
    assert_eq!(read, None);
}

/// "seeds the editable buffer with an initial draft without auto-submitting"
#[tokio::test]
async fn seeds_the_editable_buffer_with_an_initial_draft_without_auto_submitting() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let reading = renderer.read_prompt(AgentTUISessionOptions {
        initial_draft: Some("hello world".into()),
        ..AgentTUISessionOptions::default()
    });
    let driver = async {
        settle().await;
        assert!(harness.screen.snapshot().contains("hello world"));
        assert!(!harness.screen.snapshot().contains("Type to chat"));
        type_text(renderer, "!");
        renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("hello world!"));
}

/// "strips control characters from an initial draft"
#[tokio::test]
async fn strips_control_characters_from_an_initial_draft() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let reading = renderer.read_prompt(AgentTUISessionOptions {
        initial_draft: Some("safe\u{1b}[2Jafter\nnext\tvalue\u{7f}".into()),
        ..AgentTUISessionOptions::default()
    });
    let driver = async {
        settle().await;
        renderer.push_key(TerminalKey::Enter);
    };
    let (read, ()) = tokio::join!(reading, driver);
    assert_eq!(read.as_deref(), Some("safe[2Jafternextvalue"));
}

/// "keeps the placeholder away from freeform question input"
#[tokio::test]
async fn keeps_the_placeholder_away_from_freeform_question_input() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    ask(&harness, text_question("Anything else?"), || async {
        assert!(!harness.screen.snapshot().contains("Type to chat"));
        type_text(renderer, "no");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert!(
        harness.screen.snapshot().contains("Thinking (0s)"),
        "{}",
        harness.screen.snapshot()
    );
}

/// "breathes between an answered question and the next tool block"
#[tokio::test]
async fn breathes_between_an_answered_question_and_the_next_tool_block() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    ask(
        &harness,
        text_question("Which framework do you mean?"),
        || async {
            type_text(renderer, "eve");
            renderer.push_key(TerminalKey::Enter);
        },
    )
    .await;
    renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                tool_call("t1", "web_search", json!({"query": "eve framework"})),
                finish(),
            ],
            opts(None, true),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("⎿  eve\n\n"), "{snapshot}");
}

/// "preserves bracketed multi-line paste in freeform question input"
#[tokio::test]
async fn preserves_bracketed_multi_line_paste_in_freeform_question_input() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(
        &harness,
        question(
            "What city are you in?",
            AgentTUIInputDisplay::Text,
            Vec::new(),
            true,
        ),
        || async {
            paste(renderer, "New\nYork");
            renderer.push_key(TerminalKey::Enter);
        },
    )
    .await;
    assert_eq!(answer, typed("New\nYork"));
}

/// "renders the question drawer with shared option rows"
#[tokio::test]
async fn renders_the_question_drawer_with_shared_option_rows() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(&harness, access_question(false, true), || async {
        let snapshot = harness.screen.snapshot();
        let lines: Vec<&str> = snapshot.lines().collect();
        let selected = lines
            .iter()
            .find(|line| line.contains("AI Gateway"))
            .copied()
            .unwrap_or_default();
        assert_eq!(selected, "     AI Gateway", "{snapshot}");
        assert!(!selected.contains('↵'));
        assert!(!selected.contains('›'));
        let styled = harness.screen.live_region().to_styled_text();
        assert!(!styled.contains("inverse"));
        assert!(styled.contains("bold"));
        assert!(lines.contains(&"     Managed access"), "{snapshot}");
        assert!(lines.contains(&"     Direct access"));
        assert!(snapshot.contains("Esc to dismiss"));
        assert!(!snapshot.contains("Enter to select"));
        assert_eq!(count(&snapshot, "Esc to"), 1);
        type_text(renderer, "j");
        settle().await;
        let snapshot = harness.screen.snapshot();
        let unselected = snapshot
            .lines()
            .find(|line| line.contains("AI Gateway"))
            .unwrap_or_default();
        assert!(unselected.contains("AI Gateway"));
        assert!(!unselected.contains('›'));
        type_text(renderer, "k");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(answer, picked("gateway"));
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("? Choose access"), "{snapshot}");
    assert!(snapshot.contains("⎿  AI Gateway"));
}

/// "dismisses the question with Esc, recording it compactly"
#[tokio::test]
async fn dismisses_the_question_with_esc_recording_it_compactly() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(&harness, access_question(false, true), || async {
        assert!(harness.screen.snapshot().contains("Esc to dismiss"));
        renderer.push_key(TerminalKey::Escape);
    })
    .await;
    assert_eq!(answer, None);
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("? Choose access"), "{snapshot}");
    assert!(snapshot.contains("⎿  Dismissed."));
    assert!(!snapshot.contains("Managed access"));
    assert!(!snapshot.contains("Enter to select"));
}

/// "clears a freeform draft on the first Esc and dismisses on the second"
#[tokio::test]
async fn clears_a_freeform_draft_on_the_first_esc_and_dismisses_on_the_second() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(
        &harness,
        question(
            "Choose access",
            AgentTUIInputDisplay::Select,
            vec![option("gateway", "AI Gateway", None)],
            true,
        ),
        || async {
            type_text(renderer, "2");
            type_text(renderer, "draft answer");
            settle().await;
            assert!(
                harness.screen.snapshot().contains("⎿ draft answer"),
                "{}",
                harness.screen.snapshot()
            );
            renderer.push_key(TerminalKey::Escape);
            settle().await;
            assert!(!harness.screen.snapshot().contains("draft answer"));
            assert!(harness.screen.snapshot().contains("Esc to dismiss"));
            renderer.push_key(TerminalKey::Escape);
        },
    )
    .await;
    assert_eq!(answer, None);
    assert!(harness.screen.snapshot().contains("⎿  Dismissed."));
}

/// "sweeps a preparing placeholder whose call never parses"
#[tokio::test]
async fn sweeps_a_preparing_placeholder_whose_call_never_parses() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                AgentTUIStreamEvent::ToolCallPreparing {
                    tool_call_id: "ghost-1".into(),
                    tool_name: "web_search".into(),
                },
                AgentTUIStreamEvent::StepFinish {
                    usage: turns::usage(10, 5),
                },
                AgentTUIStreamEvent::StepStart { model_id: None },
                tool_call("retry-1", "web_search", json!({"query": "eve framework"})),
                tool_result("retry-1", json!({"results": []})),
                AgentTUIStreamEvent::StepFinish {
                    usage: turns::usage(10, 5),
                },
                finish(),
            ],
            opts(Some("search"), false),
        )
        .await;
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("Searched eve framework"), "{snapshot}");
    assert!(!snapshot.contains("Search …"));
}

/// "suppresses the tool block for ask_question calls"
#[tokio::test]
async fn suppresses_the_tool_block_for_ask_question_calls() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                tool_call("ask-1", "ask_question", json!({"prompt": "Pick a color."})),
                finish(),
            ],
            opts(Some("ask me"), false),
        )
        .await;
    harness.renderer.shutdown();
    assert!(!harness.screen.snapshot().contains("Ask Pick a color."));
}

/// "selects a question option directly by its number key"
#[tokio::test]
async fn selects_a_question_option_directly_by_its_number_key() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(&harness, access_question(false, false), || async {
        type_text(renderer, "2");
    })
    .await;
    assert_eq!(answer, picked("external"));
}

/// "focuses the freeform editor when the cursor reaches its row"
#[tokio::test]
async fn focuses_the_freeform_editor_when_the_cursor_reaches_its_row() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(&harness, access_question(true, false), || async {
        assert!(
            harness
                .screen
                .snapshot()
                .contains("3. Type your own answer"),
            "{}",
            harness.screen.snapshot()
        );
        type_text(renderer, "3");
        type_text(renderer, "neither");
        settle().await;
        assert!(harness.screen.snapshot().contains("⎿ neither"));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(answer, typed("neither"));
}

/// "dismisses a text question with Esc once its draft is cleared"
#[tokio::test]
async fn dismisses_a_text_question_with_esc_once_its_draft_is_cleared() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(&harness, text_question("What city are you in?"), || async {
        type_text(renderer, "New York");
        renderer.push_key(TerminalKey::Escape);
        settle().await;
        assert!(
            harness
                .screen
                .snapshot()
                .contains("? What city are you in?")
        );
        renderer.push_key(TerminalKey::Escape);
    })
    .await;
    assert_eq!(answer, None);
    assert!(harness.screen.snapshot().contains("⎿  Dismissed."));
}

/// "edits freeform question input across lines"
#[tokio::test]
async fn edits_freeform_question_input_across_lines() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let answer = ask(&harness, text_question("What should I know?"), || async {
        type_text(renderer, "first");
        renderer.push_key(TerminalKey::Newline);
        type_text(renderer, "second");
        renderer.push_key(TerminalKey::Up);
        type_text(renderer, "!");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(answer, typed("first!\nsecond"));
}

/// "leaves a fully typed known command as plain text in the input line"
#[tokio::test]
async fn leaves_a_fully_typed_known_command_as_plain_text_in_the_input_line() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    read_prompt_with(&harness, || async {
        type_text(renderer, "/add");
        settle().await;
        let styled = harness.screen.live_region().to_styled_text();
        assert!(!styled.contains("blue»/add"), "{styled}");
        assert!(!styled.contains("bold»/add"), "{styled}");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
}

/// "leaves unknown input unstyled in the input line"
#[tokio::test]
async fn leaves_unknown_input_unstyled_in_the_input_line() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    read_prompt_with(&harness, || async {
        for character in "/lin is not a command".chars() {
            type_text(renderer, &character.to_string());
            settle().await;
            let styled = harness.screen.live_region().to_styled_text();
            assert!(!styled.contains("blue»/"), "{styled}");
        }
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
}

/// "echoes slash commands as command lines, never as user messages"
#[tokio::test]
async fn echoes_slash_commands_as_command_lines_never_as_user_messages() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "/reset");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("/reset"));
    // adapted: eve's `readPrompt` pushes the invocation line itself; adam's run loop does it
    // (`run_loop.rs`, `render_command_invocation`) right after the prompt resolves.
    renderer.render_command_invocation("/reset", false);
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("│ /reset"), "{snapshot}");
    assert!(!snapshot.contains("❯ /reset"));
}

/// "inserts text at the caret after moving left"
#[tokio::test]
async fn inserts_text_at_the_caret_after_moving_left() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "helo");
        renderer.push_key(TerminalKey::Left);
        type_text(renderer, "l");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("hello"));
}
