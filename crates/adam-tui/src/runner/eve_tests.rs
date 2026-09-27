//! 1:1 ports of eve's `cli/dev/tui/runner.test.ts` (the pure-function cases; the runner-loop
//! cases that need eve's fake client and session are tracked in `docs/TEST-PARITY.md`).

use serde_json::json;

mod commands;
mod idle;
mod registry;
mod remote;
mod session;
mod setup_attention;
mod setup_issues_integration;
mod startup;

use crate::client_turns::registry_handoff_address;
use crate::prompt_commands::{PromptCommand, PromptCommandExtensionName, parse_prompt_command};

fn model(argument: &str) -> Option<PromptCommand> {
    Some(PromptCommand::Extension {
        name: PromptCommandExtensionName::Model,
        argument: argument.into(),
    })
}

/// "accepts only a terminal handoff from the self-modification registry tool"
#[test]
fn accepts_only_a_terminal_handoff_from_the_self_modification_registry_tool() {
    let terminal = json!({"status": "needs-terminal", "address": "channel/slack"});
    assert_eq!(
        registry_handoff_address(
            Some("self-modification__agent"),
            Some("registry_add"),
            &terminal
        )
        .as_deref(),
        Some("channel/slack")
    );
    assert_eq!(
        registry_handoff_address(Some("other__agent"), Some("registry_add"), &terminal),
        None
    );
    assert_eq!(
        registry_handoff_address(
            Some("self-modification__agent"),
            Some("registry_add"),
            &json!({"status": "installed", "address": "extension/browserbase"}),
        ),
        None
    );
    assert_eq!(
        registry_handoff_address(
            Some("self-modification__agent"),
            Some("other_tool"),
            &terminal
        ),
        None
    );
}

/// "parses /model with a provider/model slug"
#[test]
fn parses_model_with_a_provider_model_slug() {
    assert_eq!(
        parse_prompt_command("/model anthropic/claude-opus-4.6"),
        model("anthropic/claude-opus-4.6")
    );
}

/// "trims whitespace around the command and slug"
#[test]
fn trims_whitespace_around_the_command_and_slug() {
    assert_eq!(
        parse_prompt_command("  /model   anthropic/claude-opus-4.6  "),
        model("anthropic/claude-opus-4.6")
    );
}

/// "parses bare /model as an empty slug"
#[test]
fn parses_bare_model_as_an_empty_slug() {
    assert_eq!(parse_prompt_command("/model"), model(""));
}

/// "recognizes /reset, /cancel, /clear, /compact, /exit, and /quit"
#[test]
fn recognizes_reset_cancel_clear_compact_exit_and_quit() {
    for (prompt, expected) in [
        ("/reset", PromptCommand::Reset),
        ("/cancel", PromptCommand::Cancel),
        ("/clear", PromptCommand::Clear),
        ("/compact", PromptCommand::Compact),
        ("/exit", PromptCommand::Exit),
        ("/quit", PromptCommand::Exit),
    ] {
        assert_eq!(parse_prompt_command(prompt), Some(expected), "{prompt}");
    }
}

/// "does not match near-misses or normal messages"
#[test]
fn does_not_match_near_misses_or_normal_messages() {
    assert_eq!(parse_prompt_command("hello"), None);
    assert_eq!(parse_prompt_command("/models"), None);
    assert_eq!(parse_prompt_command("what does /model do?"), None);
}

/// "parses %j as %j"
#[test]
fn parses_each_prompt_as_its_command() {
    let deploy = Some(PromptCommand::Extension {
        name: PromptCommandExtensionName::Deploy,
        argument: String::new(),
    });
    for (prompt, expected) in [
        ("/reset", Some(PromptCommand::Reset)),
        ("/new", Some(PromptCommand::Clear)),
        ("/exit", Some(PromptCommand::Exit)),
        ("/quit", Some(PromptCommand::Exit)),
        ("/deploy", deploy),
        ("  /channels  ", None),
        ("/vercel", None),
        ("/links", None),
        ("deploy", None),
        ("tell me about /channels", None),
    ] {
        assert_eq!(parse_prompt_command(prompt), expected, "{prompt}");
    }
}
