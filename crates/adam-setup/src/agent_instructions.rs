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
//!
//! eve's `agent-instructions.test.ts` case "routes both channels and
//! connections through Vercel Connect" is **adapted**: adam is self-hosted
//! and has no Vercel Connect product (or `@vercel/connect/eve` package) to
//! route channel/connection credentials through — see
//! `templates/agent-prompt/vercel-connect.md` and `collect-intent.md`, which
//! point at `adam add` and adam's own credential store instead. Every other
//! case in that file is ported below.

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

/// Pre-scaffold guide for a coding agent that ran `adam extension init` with no target. Mirrors
/// [`init_agent_instructions`]: collect a package name, then re-run with it. adam's `init_extension`
/// neither installs dependencies nor initializes Git (see the module doc on
/// `adam_extension::init`), so unlike eve's text this never claims either.
pub fn init_extension_instructions() -> String {
    [
        "You are scaffolding an adam extension crate (a reusable package of tools,",
        "connections, skills, and hooks that a consuming agent mounts under",
        "agent/extensions/).",
        "",
        "Ask the user for a package directory name, then run:",
        "",
        "    adam extension init <name>",
        "",
        "That creates the crate. It prints what was set up and how to author, build,",
        "and mount the extension — it does not start `adam dev` (extensions are not",
        "standalone agents).",
        "",
        "Build with `adam extension build`.",
    ]
    .join("\n")
}

/// Post-scaffold handoff after `adam extension init`. Same text for human and coding-agent
/// launches: what was written and what to do next. Never assumes `adam dev`.
pub fn init_extension_handoff(package_name: &str, project_path: &Path) -> String {
    let mount_ident = package_name.replace('-', "_");
    [
        String::new(),
        "What we set up:".to_string(),
        "  - Cargo.toml with the adam and adam-build dependencies".to_string(),
        "  - extension/extension.rs (required by `adam extension build`)".to_string(),
        "  - build.rs → adam extension build".to_string(),
        String::new(),
        "Next:".to_string(),
        "  - Add tools, connections, skills, or hooks under extension/".to_string(),
        "  - adam extension build   # builds the extension's distributable".to_string(),
        "  - Mount from a consumer agent:".to_string(),
        format!("      // agent/extensions/{package_name}.rs"),
        format!("      adam::mount!({mount_ident});"),
        String::new(),
        format!("Working directory: {}", project_path.display()),
    ]
    .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Filenames backing [`SETUP_SECTIONS`], in the same order (eve's `SETUP_SECTIONS` names the
    /// files directly; adam's holds their content, so the on-disk check in
    /// `references_exactly_the_section_files_present_in_agent_prompt` needs a parallel filename
    /// list).
    const SETUP_SECTION_FILES: &[&str] = &[
        "intro-setup.md",
        "collect-intent.md",
        "vercel-connect.md",
        "scaffold.md",
        "build-and-verify.md",
    ];

    /// Filenames backing [`HANDOFF_SECTIONS`], in the same order.
    const HANDOFF_SECTION_FILES: &[&str] = &[
        "intro-handoff.md",
        "collect-intent.md",
        "vercel-connect.md",
        "build-and-verify.md",
    ];

    /// eve's "collects intent one question at a time and scaffolds with a universal command".
    /// eve's two npm-path-specific assertions (`"node_modules/eve/docs/"` and the installed-package
    /// resolution sentence) have no adam equivalent — adam has no `node_modules`, and its docs ship
    /// bundled with the crate (see `build-and-verify.md`'s "full docs are bundled" sentence, checked
    /// below instead).
    #[test]
    fn collects_intent_one_question_at_a_time_and_scaffolds_with_a_universal_command() {
        let instructions = init_agent_instructions();

        assert!(instructions.contains("questions one at a time"));
        assert!(instructions.contains("What should the agent do?"));
        assert!(instructions.contains("ask the user to confirm it"));
        assert!(instructions.contains("Web Chat"));
        assert!(instructions.contains("--channel-web"));
        assert!(instructions.contains("--model provider/model-id"));
        assert!(instructions.contains("--reasoning effort"));
        assert!(instructions.contains("adam init <name>"));
        assert!(instructions.contains("adam extension init <name>"));
        assert!(instructions.contains("full docs are bundled"));
        assert!(instructions.contains("adam dev --no-ui"));
        assert!(!instructions.contains("npm run dev"));
        assert!(!instructions.contains("starts the dev server"));
        assert!(!instructions.contains("{{"));
        assert!(instructions.starts_with("# Set up an adam agent"));
    }

    /// eve's "reports the model and generated instructions path". No `stripAnsi` is needed: unlike
    /// eve's `pc.green`/`pc.dim`, adam's summary is a plain `format!` with no ANSI codes.
    #[test]
    fn reports_the_model_and_generated_instructions_path() {
        let default_summary = init_agent_ready_summary(None, Path::new("/app"), false);
        assert_eq!(
            default_summary,
            format!(
                "\u{2713} Model {DEFAULT_AGENT_MODEL_ID} (adam default)\n\u{2713} Instructions /app/agent/instructions.md"
            )
        );

        let chosen_summary =
            init_agent_ready_summary(Some("openai/gpt-5.5"), Path::new("/app"), false);
        assert!(chosen_summary.contains("\u{2713} Model openai/gpt-5.5\n"));
    }

    /// eve's "reports the agents directory for a workspace".
    #[test]
    fn reports_the_agents_directory_for_a_workspace() {
        let summary = init_agent_ready_summary(None, Path::new("/app"), true);
        assert_eq!(
            summary,
            format!(
                "\u{2713} Model {DEFAULT_AGENT_MODEL_ID} (adam default)\n\u{2713} Agents /app/agents"
            )
        );
    }

    /// eve's "composes the shared sections and keeps verification headless". eve's `"Vercel
    /// Connect"`, `"@vercel/connect/eve"`, `"defineTool"` and `"HMR development server"` assertions
    /// have no adam equivalent: adam is self-hosted with no Vercel product, tools are declared with
    /// `#[adam::tool]` rather than `defineTool`, and adam's dev server has no Vite-style HMR.
    #[test]
    fn composes_the_shared_sections_and_keeps_verification_headless() {
        let handoff = init_agent_dev_handoff(Path::new("/tmp/triage-bot"), "adam dev");

        assert!(handoff.contains("The project at `/tmp/triage-bot` is already scaffolded"));
        assert!(handoff.contains("full docs are bundled"));
        assert!(handoff.contains("agent/instructions.md"));
        assert!(handoff.contains("`adam registry search <query>`"));
        assert!(handoff.contains("`adam registry list`"));
        assert!(handoff.contains("`adam registry view <item>`"));
        assert!(handoff.contains("`adam add <item>`"));
        assert!(!handoff.contains("/tmp/triage-bot/"));

        assert!(handoff.contains("What should the agent do?"));
        assert!(handoff.contains("does not start or control this coding-agent session"));
        assert!(handoff.contains("controllable background process"));
        assert!(handoff.contains("adam dev --no-ui"));
        assert!(handoff.contains("give them the interactive"));
        assert!(handoff.contains("command to run"));
        assert!(!handoff.contains("{{"));
        assert!(handoff.starts_with("# Build this adam agent with the user"));
    }

    /// eve's "uses the shared guidance without interpolating the project path into the launch
    /// argument".
    #[test]
    fn uses_the_shared_guidance_without_interpolating_the_project_path_into_the_launch_argument() {
        let prompt = init_agent_repl_prompt("adam dev");

        assert!(prompt.contains("The project at `.` is already scaffolded."));
        assert!(prompt.contains("What should the agent do?"));
        assert!(prompt.contains("`adam registry search <query>`"));
        assert!(prompt.contains("adam dev --no-ui"));
        assert!(!prompt.contains("{{"));
    }

    /// eve's "points coding agents at extension init with a package name".
    #[test]
    fn points_coding_agents_at_extension_init_with_a_package_name() {
        let instructions = init_extension_instructions();

        assert!(instructions.contains("adam extension init <name>"));
        assert!(instructions.contains("adam extension build"));
        assert!(instructions.contains("does not start `adam dev`"));
        assert!(!instructions.contains("{{"));
    }

    /// eve's "describes the scaffold and mount next steps without eve dev".
    #[test]
    fn describes_the_scaffold_and_mount_next_steps_without_adam_dev() {
        let handoff = init_extension_handoff("my-crm", Path::new("/tmp/my-crm"));

        assert!(handoff.contains("extension/extension.rs"));
        assert!(handoff.contains("adam extension build"));
        assert!(handoff.contains("adam::mount!(my_crm);"));
        assert!(handoff.contains("agent/extensions/my-crm.rs"));
        assert!(handoff.contains("/tmp/my-crm"));
        assert!(!handoff.contains("adam dev"));
    }

    /// eve's "references exactly the section files present in agent-prompt/". Reads the directory
    /// on disk (not just the embedded `&str` constants) so a file present but unreferenced by either
    /// list — eve's actual regression target — fails here too.
    #[test]
    fn references_exactly_the_section_files_present_in_agent_prompt() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("templates/agent-prompt");
        let mut on_disk: Vec<String> = std::fs::read_dir(&dir)
            .unwrap_or_else(|error| panic!("reading {}: {error}", dir.display()))
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".md"))
            .collect();
        on_disk.sort();

        let mut referenced: Vec<&str> = SETUP_SECTION_FILES
            .iter()
            .chain(HANDOFF_SECTION_FILES)
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        referenced.sort_unstable();

        assert_eq!(referenced, on_disk);
    }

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
}
