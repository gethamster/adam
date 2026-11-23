//! Port of eve's `cli/dev/tui/prompt-commands.ts`: the slash-command registry.
//!
//! The registry *describes* commands — their names, aliases, and discovery copy — it never
//! executes them: dispatch stays with the runner and [`crate::prompt_command_handler`].

/// The extension commands the prompt dispatches outside the runner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PromptCommandExtensionName {
    /// `/login`.
    Login,
    /// `/model`.
    Model,
    /// `/add`.
    Add,
    /// `/deploy`.
    Deploy,
}

impl PromptCommandExtensionName {
    /// The command name without the slash.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Login => "login",
            Self::Model => "model",
            Self::Add => "add",
            Self::Deploy => "deploy",
        }
    }
}

impl std::fmt::Display for PromptCommandExtensionName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Which kind of development target a command runs against.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PromptCommandTarget {
    /// A local `adam dev` server.
    Local,
    /// An existing remote server.
    Remote,
}

/// The slash commands the prompt accepts (eve's `PromptCommand`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromptCommand {
    /// `/new` (`/reset`) — start a fresh session.
    Reset,
    /// `/cancel` — stop the running turn.
    Cancel,
    /// `/clear` — clear the current session context.
    Clear,
    /// `/compact` — queue context compaction.
    Compact,
    /// `/exit` (`/quit`) — quit the TUI.
    Exit,
    /// `/help` — show available commands.
    Help,
    /// `/info` — show application and messaging information.
    Info,
    /// `/loglevel [all|stderr|sandbox|none]`.
    LogLevel {
        /// The trailing argument, trimmed; empty when bare.
        argument: String,
    },
    /// `/traces [trace]`.
    Traces {
        /// The trailing argument, trimmed; empty when bare.
        argument: String,
    },
    /// An extension command dispatched outside the runner.
    Extension {
        /// Which extension.
        name: PromptCommandExtensionName,
        /// The trailing argument, trimmed; empty when bare.
        argument: String,
    },
}

/// How a recognized invocation becomes a [`PromptCommand`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Build {
    Reset,
    Cancel,
    Clear,
    Compact,
    Exit,
    Help,
    Info,
    LogLevel,
    Traces,
    Extension(PromptCommandExtensionName),
}

impl Build {
    fn build(self, argument: &str) -> PromptCommand {
        let argument = argument.to_string();
        match self {
            Self::Reset => PromptCommand::Reset,
            Self::Cancel => PromptCommand::Cancel,
            Self::Clear => PromptCommand::Clear,
            Self::Compact => PromptCommand::Compact,
            Self::Exit => PromptCommand::Exit,
            Self::Help => PromptCommand::Help,
            Self::Info => PromptCommand::Info,
            Self::LogLevel => PromptCommand::LogLevel { argument },
            Self::Traces => PromptCommand::Traces { argument },
            Self::Extension(name) => PromptCommand::Extension { name, argument },
        }
    }
}

/// A command's live argument-completion catalog (eve's `PromptCommandSpec["typeahead"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandArgumentTypeahead {
    /// How many space-separated arguments the command accepts before the drawer stops opening.
    pub max_arguments: usize,
    /// Noun shown in the "Loading …" indicator while the catalog fetches.
    pub loading_label: &'static str,
}

/// Metadata for one slash command (eve's `PromptCommandSpec`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PromptCommandSpec {
    /// Canonical name without the slash, e.g. `model`.
    pub name: &'static str,
    /// Alternative spellings, without the slash.
    pub aliases: &'static [&'static str],
    /// One-line discovery copy shown by the typeahead.
    pub description: &'static str,
    /// Optional argument shape shown dim after the name, e.g. `[provider/model]`.
    pub argument_hint: Option<&'static str>,
    /// Accepts a trailing argument (enables `/name <arg>` parsing).
    pub takes_argument: bool,
    /// A live, fetched catalog for this command's argument (eve's `PROMPT_COMMANDS[n].typeahead`).
    pub typeahead: Option<CommandArgumentTypeahead>,
    /// Never recorded in prompt history, even on success (eve's `history: "omit"`).
    pub omit_from_history: bool,
    build: Build,
    targets: &'static [PromptCommandTarget],
}

impl PromptCommandSpec {
    /// Maps a recognized invocation to its parsed command.
    #[must_use]
    pub fn build(&self, argument: &str) -> PromptCommand {
        self.build.build(argument)
    }

    /// Whether this command runs against `target`.
    #[must_use]
    pub fn supports(&self, target: PromptCommandTarget) -> bool {
        self.targets.contains(&target)
    }
}

use PromptCommandTarget::{Local, Remote};

/// Every slash command the prompt accepts, in typeahead display order.
///
/// One module owns the command list so the runner's dispatch, the renderer's transcript-echo
/// suppression, and command discovery cannot drift apart.
pub const PROMPT_COMMANDS: &[PromptCommandSpec] = &[
    PromptCommandSpec {
        name: "model",
        aliases: &[],
        description: "Choose a model, speed, and reasoning",
        argument_hint: Some("[provider/model]"),
        takes_argument: true,
        typeahead: Some(CommandArgumentTypeahead {
            max_arguments: 2,
            loading_label: "models",
        }),
        omit_from_history: true,
        build: Build::Extension(PromptCommandExtensionName::Model),
        targets: &[Local],
    },
    PromptCommandSpec {
        name: "new",
        aliases: &["reset"],
        description: "Start a fresh session",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: false,
        build: Build::Reset,
        targets: &[Local, Remote],
    },
    PromptCommandSpec {
        name: "clear",
        aliases: &[],
        description: "Clear the current session context",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: false,
        build: Build::Clear,
        targets: &[Local, Remote],
    },
    PromptCommandSpec {
        name: "compact",
        aliases: &[],
        description: "Compact the current session context",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: false,
        build: Build::Compact,
        targets: &[Local, Remote],
    },
    PromptCommandSpec {
        name: "cancel",
        aliases: &[],
        description: "Cancel the running turn",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: false,
        build: Build::Cancel,
        targets: &[Local, Remote],
    },
    PromptCommandSpec {
        name: "login",
        aliases: &[],
        description: "Connect a model provider",
        argument_hint: Some("[connection]"),
        takes_argument: true,
        typeahead: Some(CommandArgumentTypeahead {
            max_arguments: 1,
            loading_label: "connections",
        }),
        omit_from_history: true,
        build: Build::Extension(PromptCommandExtensionName::Login),
        targets: &[Local],
    },
    PromptCommandSpec {
        name: "add",
        aliases: &[],
        description: "Add an integration from the registry",
        argument_hint: None,
        takes_argument: true,
        typeahead: Some(CommandArgumentTypeahead {
            max_arguments: 1,
            loading_label: "registry",
        }),
        omit_from_history: true,
        build: Build::Extension(PromptCommandExtensionName::Add),
        targets: &[Local],
    },
    PromptCommandSpec {
        name: "deploy",
        aliases: &[],
        description: "Deploy the agent",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: false,
        build: Build::Extension(PromptCommandExtensionName::Deploy),
        targets: &[Local],
    },
    PromptCommandSpec {
        name: "traces",
        aliases: &[],
        description: "Open the local trace viewer",
        argument_hint: Some("[trace]"),
        takes_argument: true,
        typeahead: None,
        omit_from_history: true,
        build: Build::Traces,
        targets: &[Local],
    },
    PromptCommandSpec {
        name: "loglevel",
        aliases: &[],
        description: "Show or hide captured stdout/stderr/sandbox logs",
        argument_hint: Some("[all|stderr|sandbox|none]"),
        takes_argument: true,
        typeahead: Some(CommandArgumentTypeahead {
            max_arguments: 1,
            loading_label: "log levels",
        }),
        omit_from_history: true,
        build: Build::LogLevel,
        targets: &[Local, Remote],
    },
    PromptCommandSpec {
        name: "info",
        aliases: &[],
        description: "Show application and messaging information",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: true,
        build: Build::Info,
        targets: &[Local],
    },
    PromptCommandSpec {
        name: "help",
        aliases: &[],
        description: "Show available commands",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: true,
        build: Build::Help,
        targets: &[Local, Remote],
    },
    PromptCommandSpec {
        name: "exit",
        aliases: &["quit"],
        description: "Quit the TUI",
        argument_hint: None,
        takes_argument: false,
        typeahead: None,
        omit_from_history: false,
        build: Build::Exit,
        targets: &[Local, Remote],
    },
];

/// eve's `promptCommandsFor`: the commands available against `target`, in display order.
///
/// Remote sessions have no model picker, so `/help` is hoisted to keep bare `/` from defaulting
/// to `/reset`.
#[must_use]
pub fn prompt_commands_for(target: PromptCommandTarget) -> Vec<&'static PromptCommandSpec> {
    let commands: Vec<&'static PromptCommandSpec> = PROMPT_COMMANDS
        .iter()
        .filter(|definition| definition.supports(target))
        .collect();
    if target == PromptCommandTarget::Remote {
        let mut ordered: Vec<&'static PromptCommandSpec> = commands
            .iter()
            .copied()
            .filter(|command| command.name == "help")
            .collect();
        ordered.extend(
            commands
                .iter()
                .copied()
                .filter(|command| command.name != "help"),
        );
        return ordered;
    }
    commands
}

/// eve's `isPromptCommandAvailableFor`: whether an extension command runs against this target —
/// the one authority dispatch shares with discovery.
#[must_use]
pub fn is_prompt_command_available_for(
    name: PromptCommandExtensionName,
    target: PromptCommandTarget,
) -> bool {
    PROMPT_COMMANDS
        .iter()
        .find(|entry| entry.name == name.as_str())
        .is_some_and(|entry| entry.supports(target))
}

/// eve's `parsePromptCommand`: recognizes the slash commands the prompt accepts.
///
/// `/new` (and `/reset`) starts a fresh session; `/cancel` stops the running turn;
/// `/clear` clears the current session context; `/compact` queues context compaction; `/exit` (and `/quit`) terminate
/// the TUI like Ctrl+C; extension commands are dispatched outside the runner. Anything else —
/// including unknown `/text` — is a normal message.
#[must_use]
pub fn parse_prompt_command(prompt: &str) -> Option<PromptCommand> {
    let (spec, argument) = prompt_command_spec_for(prompt)?;
    Some(spec.build(argument))
}

/// The spec a submitted prompt names, and its trailing argument — eve's `promptCommandSpec`,
/// narrowed to what [`parse_prompt_command`] and the history-omit check both need: the spec
/// itself, not yet built into a [`PromptCommand`].
#[must_use]
fn prompt_command_spec_for(prompt: &str) -> Option<(&'static PromptCommandSpec, &str)> {
    let trimmed = prompt.trim();
    if !trimmed.starts_with('/') {
        return None;
    }
    for spec in PROMPT_COMMANDS {
        for alias in std::iter::once(&spec.name).chain(spec.aliases.iter()) {
            let token = format!("/{alias}");
            if trimmed == token {
                return Some((spec, ""));
            }
            if spec.takes_argument
                && let Some(rest) = trimmed.strip_prefix(&format!("{token} "))
            {
                return Some((spec, rest.trim()));
            }
        }
    }
    None
}

/// eve's `promptCommandSpec(prompt)?.spec.history !== "omit"`: whether a submitted prompt should
/// be recorded in prompt history at all. Anything that is not a recognized command (an ordinary
/// chat message) always keeps its history.
#[must_use]
pub fn keeps_prompt_history(prompt: &str) -> bool {
    prompt_command_spec_for(prompt).is_none_or(|(spec, _)| !spec.omit_from_history)
}

/// eve's `isPromptControlCommand`: true for prompts that are commands, which never echo as user
/// messages.
#[must_use]
pub fn is_prompt_control_command(prompt: &str) -> bool {
    parse_prompt_command(prompt).is_some()
}

/// eve's `formatPromptCommandHelp`: the table `/help` prints — one line per command: slash name,
/// argument hint, and aliases padded into a column, description after.
#[must_use]
pub fn format_prompt_command_help(commands: &[&PromptCommandSpec]) -> String {
    let entries: Vec<(String, &str)> = commands
        .iter()
        .map(|spec| {
            let hint = spec
                .argument_hint
                .map(|hint| format!(" {hint}"))
                .unwrap_or_default();
            let aliases: String = spec
                .aliases
                .iter()
                .map(|alias| format!(" (/{alias})"))
                .collect();
            (format!("/{}{hint}{aliases}", spec.name), spec.description)
        })
        .collect();
    let column = entries
        .iter()
        .map(|(invocation, _)| invocation.chars().count())
        .max()
        .unwrap_or(0)
        + 2;
    entries
        .iter()
        .map(|(invocation, description)| {
            let pad = column.saturating_sub(invocation.chars().count());
            format!("{invocation}{}{description}", " ".repeat(pad))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The full command table, for `/help` with no target filter.
#[must_use]
pub fn all_prompt_commands() -> Vec<&'static PromptCommandSpec> {
    PROMPT_COMMANDS.iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_commands_and_aliases_parse() {
        assert_eq!(parse_prompt_command("/reset"), Some(PromptCommand::Reset));
        assert_eq!(parse_prompt_command("  /new  "), Some(PromptCommand::Reset));
        assert_eq!(parse_prompt_command("/quit"), Some(PromptCommand::Exit));
        assert_eq!(parse_prompt_command("/help"), Some(PromptCommand::Help));
    }

    #[test]
    fn arguments_are_trimmed_and_only_taken_where_allowed() {
        assert_eq!(
            parse_prompt_command("/loglevel  stderr "),
            Some(PromptCommand::LogLevel {
                argument: "stderr".into()
            })
        );
        assert_eq!(
            parse_prompt_command("/model openai/gpt-5"),
            Some(PromptCommand::Extension {
                name: PromptCommandExtensionName::Model,
                argument: "openai/gpt-5".into()
            })
        );
        // `/reset` takes no argument, so `/reset now` is an ordinary message.
        assert_eq!(parse_prompt_command("/reset now"), None);
    }

    #[test]
    fn non_commands_stay_messages() {
        assert_eq!(parse_prompt_command("hello"), None);
        assert_eq!(parse_prompt_command("/unknown"), None);
        assert!(!is_prompt_control_command("what is /reset"));
        assert!(is_prompt_control_command("/compact"));
    }

    #[test]
    fn remote_targets_hoist_help_and_drop_local_only_commands() {
        let remote = prompt_commands_for(PromptCommandTarget::Remote);
        assert_eq!(remote.first().map(|spec| spec.name), Some("help"));
        assert!(!remote.iter().any(|spec| spec.name == "model"));
        assert!(!remote.iter().any(|spec| spec.name == "traces"));
        assert!(remote.iter().any(|spec| spec.name == "loglevel"));

        let local = prompt_commands_for(PromptCommandTarget::Local);
        assert_eq!(local.first().map(|spec| spec.name), Some("model"));
        assert_eq!(local.len(), PROMPT_COMMANDS.len());
    }

    #[test]
    fn availability_matches_the_registry() {
        assert!(is_prompt_command_available_for(
            PromptCommandExtensionName::Model,
            PromptCommandTarget::Local
        ));
        assert!(!is_prompt_command_available_for(
            PromptCommandExtensionName::Model,
            PromptCommandTarget::Remote
        ));
        assert!(!is_prompt_command_available_for(
            PromptCommandExtensionName::Deploy,
            PromptCommandTarget::Remote
        ));
    }

    #[test]
    fn help_pads_into_one_column() {
        let help = format_prompt_command_help(&all_prompt_commands());
        let lines: Vec<&str> = help.lines().collect();
        assert_eq!(lines.len(), PROMPT_COMMANDS.len());
        assert!(lines[0].starts_with("/model [provider/model]"));
        assert!(help.contains("/new (/reset)"));
        assert!(help.contains("/exit (/quit)"));
        let column = lines[0].find("Choose a model").expect("description column");
        for line in &lines {
            let description_start = line.len() - line.trim_start_matches(|_| false).len();
            let _ = description_start;
            let trimmed = line.trim_end();
            assert!(trimmed.len() >= column || trimmed.is_empty());
        }
    }
}

#[cfg(test)]
mod eve_tests;
