//! 1:1 ports of eve's `cli/dev/tui/prompt-commands.test.ts`.

use super::*;

fn ext(name: PromptCommandExtensionName, argument: &str) -> Option<PromptCommand> {
    Some(PromptCommand::Extension {
        name,
        argument: argument.into(),
    })
}

fn names(target: PromptCommandTarget) -> Vec<&'static str> {
    prompt_commands_for(target)
        .iter()
        .map(|spec| spec.name)
        .collect()
}

/// "parses /reset"
#[test]
fn parses_reset() {
    assert_eq!(parse_prompt_command("/reset"), Some(PromptCommand::Reset));
}

/// "parses /cancel"
#[test]
fn parses_cancel() {
    assert_eq!(parse_prompt_command("/cancel"), Some(PromptCommand::Cancel));
}

/// "parses /new as a context clear"
#[test]
fn parses_new_as_a_context_clear() {
    assert_eq!(parse_prompt_command("/new"), Some(PromptCommand::Reset));
}

/// "parses /exit and its /quit alias"
#[test]
fn parses_exit_and_its_quit_alias() {
    assert_eq!(parse_prompt_command("/exit"), Some(PromptCommand::Exit));
    assert_eq!(parse_prompt_command("/quit"), Some(PromptCommand::Exit));
}

/// "parses bare /model with an empty argument"
#[test]
fn parses_bare_model_with_an_empty_argument() {
    assert_eq!(
        parse_prompt_command("/model"),
        ext(PromptCommandExtensionName::Model, "")
    );
}

/// "parses /model with a trimmed argument"
#[test]
fn parses_model_with_a_trimmed_argument() {
    assert_eq!(
        parse_prompt_command("/model  anthropic/claude-opus-4.8 "),
        ext(
            PromptCommandExtensionName::Model,
            "anthropic/claude-opus-4.8"
        )
    );
}

/// "parses the setup commands"
#[test]
fn parses_the_setup_commands() {
    assert_eq!(parse_prompt_command("/vc:install"), None);
    assert_eq!(parse_prompt_command("/vc:login"), None);
    assert_eq!(
        parse_prompt_command("/deploy"),
        ext(PromptCommandExtensionName::Deploy, "")
    );
    assert_eq!(
        parse_prompt_command("/add"),
        ext(PromptCommandExtensionName::Add, "")
    );
}

/// "parses /add with a trimmed registry address"
#[test]
fn parses_add_with_a_trimmed_registry_address() {
    assert_eq!(
        parse_prompt_command("/add channel/slack"),
        ext(PromptCommandExtensionName::Add, "channel/slack")
    );
    assert_eq!(
        parse_prompt_command("/add  extension/agent-browser "),
        ext(PromptCommandExtensionName::Add, "extension/agent-browser")
    );
}

/// "parses the typeahead's completed /add, which carries a trailing space"
#[test]
fn parses_the_typeaheads_completed_add_which_carries_a_trailing_space() {
    assert_eq!(
        parse_prompt_command("/add "),
        ext(PromptCommandExtensionName::Add, "")
    );
}

/// "parses bare /loglevel and /loglevel with a mode argument"
#[test]
fn parses_bare_loglevel_and_loglevel_with_a_mode_argument() {
    let level = |argument: &str| {
        Some(PromptCommand::LogLevel {
            argument: argument.into(),
        })
    };
    assert_eq!(parse_prompt_command("/loglevel"), level(""));
    assert_eq!(parse_prompt_command("/loglevel none"), level("none"));
    assert_eq!(parse_prompt_command("/loglevel  stderr "), level("stderr"));
}

/// "parses /help and /info without arguments"
#[test]
fn parses_help_and_info_without_arguments() {
    assert_eq!(parse_prompt_command("/help"), Some(PromptCommand::Help));
    assert_eq!(parse_prompt_command("/info"), Some(PromptCommand::Info));
    assert_eq!(parse_prompt_command("/info verbose"), None);
    assert_eq!(parse_prompt_command("/help model"), None);
}

/// "trims surrounding whitespace before matching"
#[test]
fn trims_surrounding_whitespace_before_matching() {
    assert_eq!(
        parse_prompt_command("  /reset  "),
        Some(PromptCommand::Reset)
    );
}

/// "rejects near-misses and ordinary prompts"
#[test]
fn rejects_near_misses_and_ordinary_prompts() {
    for prompt in [
        "/models",
        "/vercel",
        "/vc",
        "/vc:auth",
        "/channels",
        "tell me about /channels",
        "/",
        "",
        "hello",
    ] {
        assert_eq!(parse_prompt_command(prompt), None, "{prompt}");
    }
    assert_eq!(
        parse_prompt_command("/login"),
        ext(PromptCommandExtensionName::Login, "")
    );
}

/// "exposes project commands only for local sessions"
#[test]
fn exposes_project_commands_only_for_local_sessions() {
    let local = names(PromptCommandTarget::Local);
    for name in ["info", "model", "add", "deploy"] {
        assert!(local.contains(&name), "{name}");
    }
    for name in ["vc:install", "vc:login", "vc:auth"] {
        assert!(!local.contains(&name), "{name}");
    }
}

/// "leads remote sessions with help and hides local setup commands"
#[test]
fn leads_remote_sessions_with_help_and_hides_local_setup_commands() {
    let remote = names(PromptCommandTarget::Remote);
    assert_eq!(remote.first(), Some(&"help"));
    for name in [
        "vc:install",
        "vc:login",
        "vc:auth",
        "info",
        "model",
        "add",
        "deploy",
    ] {
        assert!(!remote.contains(&name), "{name}");
    }
}

/// "filters discovery and rejects the obsolete remote auth command"
#[test]
fn filters_discovery_and_rejects_the_obsolete_remote_auth_command() {
    let remote = prompt_commands_for(PromptCommandTarget::Remote);
    assert_eq!(parse_prompt_command("/vc:auth"), None);
    assert_eq!(
        parse_prompt_command("/model"),
        ext(PromptCommandExtensionName::Model, "")
    );
    let help = format_prompt_command_help(&remote);
    assert!(!help.contains("/vc:login"));
    assert!(!help.contains("/vc:auth"));
    assert!(!help.contains("/model"));
}

/// "is true exactly for recognized commands"
#[test]
fn is_true_exactly_for_recognized_commands() {
    assert!(is_prompt_control_command("/reset"));
    assert!(is_prompt_control_command("/new"));
    assert!(is_prompt_control_command("/model gpt-5"));
    assert!(!is_prompt_control_command("/unknown"));
    assert!(!is_prompt_control_command("hello"));
}

/// "keeps names and aliases unique"
#[test]
fn keeps_names_and_aliases_unique() {
    let tokens: Vec<&str> = PROMPT_COMMANDS
        .iter()
        .flat_map(|spec| std::iter::once(spec.name).chain(spec.aliases.iter().copied()))
        .collect();
    let unique: std::collections::BTreeSet<&str> = tokens.iter().copied().collect();
    assert_eq!(unique.len(), tokens.len());
}

/// "describes every command"
#[test]
fn describes_every_command() {
    for spec in PROMPT_COMMANDS {
        assert!(!spec.description.is_empty(), "{}", spec.name);
    }
}

/// "only gives argument hints to commands that accept arguments"
#[test]
fn only_gives_argument_hints_to_commands_that_accept_arguments() {
    for spec in PROMPT_COMMANDS {
        if spec.argument_hint.is_some() {
            assert!(spec.takes_argument, "{}", spec.name);
        }
    }
}

/// "builds a command every spec's own tokens parse to"
#[test]
fn builds_a_command_every_specs_own_tokens_parse_to() {
    for spec in PROMPT_COMMANDS {
        for alias in std::iter::once(spec.name).chain(spec.aliases.iter().copied()) {
            assert_eq!(
                parse_prompt_command(&format!("/{alias}")),
                Some(spec.build("")),
                "{alias}"
            );
        }
    }
}

/// "leads with /model so a bare slash opens model selection"
#[test]
fn leads_with_model_so_a_bare_slash_opens_model_selection() {
    assert_eq!(PROMPT_COMMANDS.first().map(|spec| spec.name), Some("model"));
}

/// "lists every command with its hint and aliases"
#[test]
fn lists_every_command_with_its_hint_and_aliases() {
    let help = format_prompt_command_help(&all_prompt_commands());
    for spec in PROMPT_COMMANDS {
        assert!(help.contains(&format!("/{}", spec.name)));
        assert!(help.contains(spec.description));
        if let Some(hint) = spec.argument_hint {
            assert!(help.contains(hint));
        }
        for alias in spec.aliases {
            assert!(help.contains(&format!("(/{alias})")));
        }
    }
    assert_eq!(help.split('\n').count(), PROMPT_COMMANDS.len());
}
