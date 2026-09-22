//! The coding-agent-aware onboarding text `adam init` hands off to a driving
//! coding agent (eve `cli/commands/agent-instructions.ts`).
//!
//! The two coding-agent prompts are one onboarding flow in two phases,
//! composed from the section files in `templates/agent-prompt/`. The setup
//! guide runs before anything is scaffolded (malformed init input prevents
//! the command from running); the handoff runs once a project exists (after
//! `adam init`, or when seeding a REPL). Both reuse the `collect-intent`,
//! `vercel-connect`, and `build-and-verify` sections verbatim, so guidance
//! authored once reaches both. `{{devCommand}}` is rendered per caller;
//! `{{workingDirectory}}` is post-scaffold only and lives in the handoff
//! intro. The shared sections use paths relative to the project directory so
//! the setup guide, which has no working directory yet, can reuse them
//! unchanged.

use std::path::Path;

use crate::models::DEFAULT_AGENT_MODEL_ID;

const INTRO_SETUP: &str = include_str!("../templates/agent-prompt/intro-setup.md");
const INTRO_HANDOFF: &str = include_str!("../templates/agent-prompt/intro-handoff.md");
const COLLECT_INTENT: &str = include_str!("../templates/agent-prompt/collect-intent.md");
const VERCEL_CONNECT: &str = include_str!("../templates/agent-prompt/vercel-connect.md");
const SCAFFOLD: &str = include_str!("../templates/agent-prompt/scaffold.md");
const BUILD_AND_VERIFY: &str = include_str!("../templates/agent-prompt/build-and-verify.md");

/// Ordered sections composed into the pre-scaffold setup guide (eve's
/// `SETUP_SECTIONS`).
const SETUP_SECTIONS: &[&str] = &[
    INTRO_SETUP,
    COLLECT_INTENT,
    VERCEL_CONNECT,
    SCAFFOLD,
    BUILD_AND_VERIFY,
];

/// Ordered sections composed into the post-scaffold handoff (eve's
/// `HANDOFF_SECTIONS`).
const HANDOFF_SECTIONS: &[&str] = &[
    INTRO_HANDOFF,
    COLLECT_INTENT,
    VERCEL_CONNECT,
    BUILD_AND_VERIFY,
];

fn compose(sections: &[&str], dev_command: &str, working_directory: Option<&str>) -> String {
    let prompt = sections
        .iter()
        .map(|section| section.trim())
        .collect::<Vec<_>>()
        .join("\n\n")
        .replace("{{devCommand}}", dev_command);
    match working_directory {
        Some(working_directory) => prompt.replace("{{workingDirectory}}", working_directory),
        None => prompt,
    }
}

/// The pre-scaffold setup guide shown after malformed coding-agent input. It
/// scaffolds from scratch, so it renders with the universal `adam dev` rather
/// than a launcher-specific command.
pub fn init_agent_instructions() -> String {
    compose(SETUP_SECTIONS, "adam dev", None)
}

/// Concise scaffold facts printed only when a coding agent launched `adam
/// init`.
pub fn init_agent_ready_summary(
    model: Option<&str>,
    project_path: &Path,
    workspace: bool,
) -> String {
    let selected_model = model.unwrap_or(DEFAULT_AGENT_MODEL_ID);
    let default_label = if model.is_none() {
        " (adam default)"
    } else {
        ""
    };
    let authored_files = if workspace {
        format!("\u{2713} Agents {}", project_path.join("agents").display())
    } else {
        format!(
            "\u{2713} Instructions {}",
            project_path.join("agent/instructions.md").display()
        )
    };
    format!("\u{2713} Model {selected_model}{default_label}\n{authored_files}")
}

/// The post-scaffold handoff printed after a coding agent runs `adam init`.
pub fn init_agent_dev_handoff(project_path: &Path, dev_command: &str) -> String {
    compose(
        HANDOFF_SECTIONS,
        dev_command,
        Some(&project_path.display().to_string()),
    )
}

/// The initial prompt for a coding-agent REPL opened inside the scaffolded
/// project.
pub fn init_agent_repl_prompt(dev_command: &str) -> String {
    compose(HANDOFF_SECTIONS, dev_command, Some("."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_and_handoff_sections_name_exactly_the_files_present() {
        // Keeps the section list from drifting: every embedded section must
        // actually appear in one of the two ordered lists.
        for section in [
            INTRO_SETUP,
            INTRO_HANDOFF,
            COLLECT_INTENT,
            VERCEL_CONNECT,
            SCAFFOLD,
            BUILD_AND_VERIFY,
        ] {
            assert!(
                SETUP_SECTIONS.contains(&section) || HANDOFF_SECTIONS.contains(&section),
                "section missing from both SETUP_SECTIONS and HANDOFF_SECTIONS"
            );
        }
    }

    #[test]
    fn setup_instructions_render_the_universal_dev_command() {
        let text = init_agent_instructions();
        assert!(text.contains("adam dev"));
        assert!(!text.contains("{{devCommand}}"));
        assert!(text.starts_with("# Set up an adam agent"));
    }

    #[test]
    fn dev_handoff_renders_the_working_directory_and_command() {
        let text = init_agent_dev_handoff(Path::new("/tmp/my-agent"), "adam dev");
        assert!(text.contains("/tmp/my-agent"));
        assert!(text.contains("adam dev --no-ui"));
        assert!(!text.contains("{{workingDirectory}}"));
        assert!(text.starts_with("# Build this adam agent with the user"));
    }

    #[test]
    fn repl_prompt_uses_a_relative_working_directory() {
        let text = init_agent_repl_prompt("adam dev");
        assert!(text.contains("The project at `.` is already scaffolded"));
    }

    #[test]
    fn ready_summary_reports_the_default_model_when_none_was_chosen() {
        let summary = init_agent_ready_summary(None, Path::new("/tmp/my-agent"), false);
        assert!(summary.contains(DEFAULT_AGENT_MODEL_ID));
        assert!(summary.contains("(adam default)"));
        assert!(summary.contains("agent/instructions.md"));
    }

    #[test]
    fn ready_summary_reports_a_chosen_model_without_the_default_label() {
        let summary = init_agent_ready_summary(
            Some("anthropic/claude-sonnet-5"),
            Path::new("/tmp/a"),
            false,
        );
        assert!(summary.contains("anthropic/claude-sonnet-5"));
        assert!(!summary.contains("(adam default)"));
    }

    #[test]
    fn ready_summary_names_agents_directory_for_a_workspace_scaffold() {
        let summary = init_agent_ready_summary(None, Path::new("/tmp/a"), true);
        assert!(summary.contains("agents"));
        assert!(!summary.contains("agent/instructions.md"));
    }
}
