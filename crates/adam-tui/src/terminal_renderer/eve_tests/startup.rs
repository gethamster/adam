//! eve's `terminal-renderer.test.ts`, continued: the startup draft (`beginStartupDraft` /
//! `finishStartupDraft`) — an editable, queueing prompt before the agent is ready.
//!
//! eve's `onExitRequest` callback is adam's `exit_requested()` flag.

use super::setup::{Drive, base, flow, opt};
use super::*;
use crate::runner::StartupPhase;
use crate::setup_flow::{
    SetupFlowIndicator, SetupFlowStatus, SetupSelectRequest, SetupSelectResult,
};

fn snapshot(harness: &Harness) -> String {
    harness.screen.snapshot()
}

/// "queues startup messages until the agent is ready"
#[test]
fn queues_startup_messages_until_the_agent_is_ready() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_startup_draft(Some("weather"), "weather-agent");
    let text = snapshot(&harness);
    assert!(text.contains("weather-agent"), "{text}");
    assert!(text.contains("Run /help for commands"));
    assert!(!text.contains("model"));
    assert!(!text.contains("loading"));
    assert!(text.contains("Starting agent"));
    assert!(text.contains("weather"));

    type_text(renderer, " tomorrow");
    renderer.push_key(TerminalKey::Enter);
    let text = snapshot(&harness);
    assert!(text.contains("Queue 1/5"), "{text}");
    assert!(text.contains("└ weather tomorrow"));
    assert!(!text.contains("❯ weather tomorrow"));

    type_text(renderer, "and next week");
    renderer.push_key(TerminalKey::Enter);
    let text = snapshot(&harness);
    assert!(text.contains("Queue 2/5"), "{text}");
    assert!(text.contains("│ weather tomorrow"));
    assert!(text.contains("└ and next week"));

    assert_eq!(
        renderer.finish_startup_draft(),
        StartupDraft {
            draft: String::new(),
            queued_prompt: Some("weather tomorrow\n\nand next week".into()),
        }
    );
    renderer.begin_prompt(None);
    assert!(!snapshot(&harness).contains("Queue 1/5"));
    renderer.shutdown();
}

/// "defers startup warnings until connection readiness at %i columns"
#[test]
fn defers_startup_warnings_until_connection_readiness() {
    for columns in [32, 80] {
        let harness = make_renderer(columns, 30);
        let renderer = &harness.renderer;
        renderer.begin_startup_draft(Some("Hello Alice"), "Agent");
        renderer.render_setup_warning("Model disconnected · /login");
        assert!(!snapshot(&harness).contains("Model disconnected"));
        renderer.set_startup_phase(Some(StartupPhase::Connecting));
        assert!(
            snapshot(&harness).contains("Reading saved connection"),
            "{columns}: {}",
            snapshot(&harness)
        );
        assert!(!snapshot(&harness).contains("Model disconnected"));
        assert_eq!(
            renderer.finish_startup_draft(),
            StartupDraft {
                draft: "Hello Alice".into(),
                queued_prompt: None,
            }
        );
        renderer.set_startup_phase(None);
        assert!(
            snapshot(&harness).contains("Model disconnected"),
            "{columns}"
        );
        renderer.shutdown();
    }
}

fn row_of(text: &str, needle: &str) -> Option<usize> {
    text.lines().position(|line| line.contains(needle))
}

/// "keeps startup editable across connection work and questions at %i columns"
#[test]
fn keeps_startup_editable_across_connection_work_and_questions() {
    for columns in [32, 80] {
        let harness = make_renderer(columns, 30);
        let renderer = &harness.renderer;
        renderer.begin_startup_draft(Some("Hello"), "Agent");
        let composer_row = row_of(&snapshot(&harness), "Hello");
        renderer.set_startup_phase(Some(StartupPhase::Connecting));
        let flow = flow(&harness);
        flow.begin("Connect a model", SetupFlowIndicator::Pulse);
        let mut interrupt = Drive::new(renderer, flow.wait_for_interrupt(true));
        assert!(interrupt.step().is_none());
        flow.set_status(Some(SetupFlowStatus::Working(
            "Connecting with Vercel…".into(),
        )));
        let text = snapshot(&harness);
        assert!(text.contains("Connecting with Vercel"), "{columns}: {text}");
        assert!(!text.contains("Connect a model"));
        assert!(!text.contains("Working"));
        assert_eq!(row_of(&text, "Hello"), composer_row);
        type_text(renderer, " 世界");
        assert!(snapshot(&harness).contains("Hello 世界"));
        drop(interrupt);

        let mut answer = Drive::new(
            renderer,
            flow.read_select(SetupSelectRequest::Search {
                base: base(
                    "Connect a model",
                    vec![
                        opt("vercel", "Vercel Account"),
                        opt("openai", "OpenAI API Key"),
                    ],
                ),
                task_list_layout: false,
                initial_value: None,
                placeholder: None,
                search_action: None,
            }),
        );
        assert!(answer.step().is_none());
        let text = snapshot(&harness);
        assert!(text.contains("Connect a model"), "{columns}: {text}");
        assert!(!text.contains("Hello 世界"));
        type_text(renderer, "OpenAI");
        renderer.push_key(TerminalKey::Enter);
        assert_eq!(
            answer.settled(),
            SetupSelectResult::Chosen(vec!["openai".into()])
        );

        flow.set_status(Some(SetupFlowStatus::Working(
            "Checking connection…".into(),
        )));
        type_text(renderer, "!");
        assert!(
            snapshot(&harness).contains("Hello 世界!"),
            "{}",
            snapshot(&harness)
        );
        renderer.push_key(TerminalKey::Enter);
        renderer.set_startup_phase(Some(StartupPhase::Updating));
        flow.set_status(Some(SetupFlowStatus::Working(
            "Loading selected model…".into(),
        )));
        type_text(renderer, "Next message");
        assert!(snapshot(&harness).contains("Loading selected model"));
        assert!(!snapshot(&harness).contains("Working"));
        flow.end(false);
        type_text(renderer, " too");
        assert_eq!(
            renderer.finish_startup_draft(),
            StartupDraft {
                draft: "Next message too".into(),
                queued_prompt: Some("Hello 世界!".into()),
            }
        );
        renderer.set_startup_phase(None);
        renderer.shutdown();
    }
}

/// "restores the startup draft after a masked key question is cancelled"
#[test]
fn restores_the_startup_draft_after_a_masked_key_question_is_cancelled() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_startup_draft(Some("My message"), "Agent");
    let flow = flow(&harness);
    flow.begin("Connect a model", SetupFlowIndicator::Pulse);
    let mut answer = Drive::new(
        renderer,
        flow.read_text("API key".into(), None, None, true, vec![], None),
    );
    assert!(answer.step().is_none());
    type_text(renderer, "private-test-key");
    assert!(answer.step().is_none());
    assert!(!snapshot(&harness).contains("private-test-key"));
    renderer.push_key(TerminalKey::Escape);
    assert_eq!(answer.settled(), None);
    flow.end(false);
    assert!(snapshot(&harness).contains("My message"));
    assert_eq!(renderer.finish_startup_draft().draft, "My message");
    renderer.set_startup_phase(None);
    renderer.shutdown();
}

/// "lets Ctrl-C stop an editing-only startup draft"
#[test]
fn lets_ctrl_c_stop_an_editing_only_startup_draft() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_startup_draft(None, "weather-agent");
    renderer.push_key(TerminalKey::CtrlC);
    assert!(renderer.exit_requested());
    renderer.shutdown();
}
