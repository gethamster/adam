//! `adam init --agents <names>` and `adam init <name>` inside an `agents/` workspace (eve
//! `cli/commands/init-agent-workspace.ts`, `cli/option-parsers.ts` `parseAgentNamesOption`).
//!
//! An agent workspace is one framework package (the root `Cargo.toml`) whose agents live under
//! `agents/<name>/`, each holding its own `agent/` directory and no package manifest of its own
//! (`adam_discover::project_context` classifies it). A fresh `adam init <dir> --agents a,b`
//! scaffolds the base project and then moves its `agent/` to `agents/a/agent` and writes the
//! agent files for every other name; `adam init <name>` (or `--agents`) run from an existing
//! workspace root writes only the new agents' files.
//!
//! eve also rewrites `tsconfig.json`'s `agent/**/*.ts` include to `agents/**/*.ts`; a Rust
//! scaffold has no include list, so there is nothing to rewrite.

use std::path::Path;

use adam_discover::DiscoverContext;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_context::{
    ProjectContext, assert_valid_public_agent_name, find_project_context,
};
use adam_discover::project_source::DiskProjectSource;
use anyhow::anyhow;

/// eve `parseAgentNamesOption`: a comma-separated list of at least one non-empty name.
pub fn parse_agent_names_option(value: &str) -> Result<Vec<String>, String> {
    let names: Vec<String> = value
        .split(',')
        .map(|name| name.trim().to_string())
        .collect();
    if names.is_empty() || names.iter().any(String::is_empty) {
        return Err(
            "--agents requires a comma-separated list of at least one agent name.".to_string(),
        );
    }
    Ok(names)
}

/// The inputs eve's `InitCommandOptions` carries into the workspace helpers.
pub struct WorkspaceAgentOptions<'a> {
    pub model: &'a str,
    pub reasoning: Option<&'a str>,
    /// `--channel-web` (eve `--channel-web-nextjs`).
    pub with_web_chat: bool,
}

/// eve `validateAgentNames`.
pub fn validate_agent_names(names: &[String]) -> Result<(), String> {
    if names.is_empty() {
        return Err("--agents requires at least one agent name.".to_string());
    }
    let mut unique = std::collections::BTreeSet::new();
    for name in names {
        assert_valid_public_agent_name(name, "Agent").map_err(|error| error.to_string())?;
        if !unique.insert(name.as_str()) {
            return Err(format!(
                "Agent name {} is repeated.",
                serde_json::to_string(name).unwrap_or_default()
            ));
        }
    }
    Ok(())
}

fn quoted(name: &str) -> String {
    serde_json::to_string(name).unwrap_or_default()
}

fn agent_exists_message(name: &str, app_root: &Path) -> String {
    format!(
        "Cannot create agent {} because {} already exists.",
        quoted(name),
        app_root.display()
    )
}

/// eve `writeWorkspaceAgent`: `agents/<name>/agent/{agent.rs,instructions.md}`.
fn write_workspace_agent(
    workspace_root: &Path,
    name: &str,
    options: &WorkspaceAgentOptions<'_>,
) -> anyhow::Result<()> {
    let app_root = workspace_root.join("agents").join(name);
    if app_root.exists() {
        return Err(anyhow!(agent_exists_message(name, &app_root)));
    }
    let files = adam_setup::scaffold::create::project::agent_template_files(
        options.model,
        options.reasoning,
        false,
    )
    .map_err(|error| anyhow!(error.to_string()))?;
    for (path, content) in files {
        let destination = app_root.join(path);
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(destination, content)?;
    }
    Ok(())
}

/// eve `convertScaffoldToAgentWorkspace`: turns a freshly scaffolded single-agent project into an
/// `agents/` workspace named by `names`.
pub fn convert_scaffold_to_agent_workspace(
    project_root: &Path,
    names: &[String],
    options: &WorkspaceAgentOptions<'_>,
) -> anyhow::Result<()> {
    validate_agent_names(names).map_err(|message| anyhow!(message))?;
    if options.with_web_chat {
        return Err(anyhow!("--channel-web cannot be combined with --agents."));
    }
    let (first, remaining) = names.split_first().expect("validated non-empty");
    let first_root = project_root.join("agents").join(first);
    std::fs::create_dir_all(&first_root)?;
    std::fs::rename(project_root.join("agent"), first_root.join("agent"))?;
    for name in remaining {
        write_workspace_agent(project_root, name, options)?;
    }
    Ok(())
}

/// What [`add_agents_to_workspace`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum WorkspaceAddition {
    /// `workspace_root` is not an agent workspace; run the ordinary init.
    NotAWorkspace,
    /// These agents were written under `agents/`.
    Added(Vec<String>),
}

/// eve `addAgentsToWorkspace`: when `workspace_root` is an agent workspace, adds the agents named
/// by `target` or `agents` (or asked for on a terminal) and reports them.
///
/// `ask_name` is eve's `createPrompter().text({ message: "Name the new agent" })`, `None` when
/// there is no interactive terminal. `validate_model` is eve's `validateModelSlug`.
pub fn add_agents_to_workspace(
    workspace_root: &Path,
    target: Option<&str>,
    agents: Option<&[String]>,
    options: &WorkspaceAgentOptions<'_>,
    model_override: Option<&str>,
    ask_name: Option<&dyn Fn() -> anyhow::Result<String>>,
    validate_model: &dyn Fn(&str) -> Option<String>,
) -> anyhow::Result<WorkspaceAddition> {
    let grammar = ModuleGrammar::rust();
    let source = DiskProjectSource;
    let context = find_project_context(
        DiscoverContext::new(&source, &grammar),
        &workspace_root.to_string_lossy(),
    )
    .ok()
    .flatten();
    if !matches!(context, Some(ProjectContext::Workspace { .. })) {
        return Ok(WorkspaceAddition::NotAWorkspace);
    }
    if options.with_web_chat {
        return Err(anyhow!(
            "--channel-web is not supported when adding a workspace agent."
        ));
    }
    if target.is_some() && agents.is_some() {
        return Err(anyhow!("Pass either an agent name or --agents, not both."));
    }
    let names: Vec<String> = match (agents, target) {
        (Some(agents), _) => agents.to_vec(),
        (None, Some(target)) => vec![target.to_string()],
        (None, None) => match ask_name {
            Some(ask) => vec![ask()?],
            None => {
                return Err(anyhow!(
                    "This directory is an adam agent workspace. Pass an agent name, for example: adam init billing."
                ));
            }
        },
    };
    validate_agent_names(&names).map_err(|message| anyhow!(message))?;
    if let Some(model) = model_override
        && let Some(rejection) = validate_model(model)
    {
        return Err(anyhow!(rejection));
    }
    for name in &names {
        let app_root = workspace_root.join("agents").join(name);
        if app_root.exists() {
            return Err(anyhow!(agent_exists_message(name, &app_root)));
        }
    }
    for name in &names {
        write_workspace_agent(workspace_root, name, options)?;
    }
    Ok(WorkspaceAddition::Added(names))
}

#[cfg(test)]
mod tests {
    //! Ports eve `init.integration.test.ts`'s workspace cases and the `--agents` parser.

    use super::*;

    const OPTIONS: WorkspaceAgentOptions<'static> = WorkspaceAgentOptions {
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        with_web_chat: false,
    };

    fn names(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    fn workspace() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"workspace\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n\n[dependencies]\nadam = \"0\"\n",
        )
        .unwrap();
        std::fs::create_dir_all(dir.path().join("agents/support/agent")).unwrap();
        std::fs::write(
            dir.path().join("agents/support/agent/agent.rs"),
            "adam::agent! {}\n",
        )
        .unwrap();
        dir
    }

    fn no_model_rejection(_: &str) -> Option<String> {
        None
    }

    fn add(
        root: &Path,
        target: Option<&str>,
        agents: Option<&[String]>,
    ) -> anyhow::Result<WorkspaceAddition> {
        add_agents_to_workspace(
            root,
            target,
            agents,
            &OPTIONS,
            None,
            None,
            &no_model_rejection,
        )
    }

    #[test]
    fn parses_comma_separated_agent_names() {
        assert_eq!(
            parse_agent_names_option("foreman, researcher").unwrap(),
            names(&["foreman", "researcher"])
        );
        for invalid in ["", "a,,b", "a, "] {
            assert_eq!(
                parse_agent_names_option(invalid).unwrap_err(),
                "--agents requires a comma-separated list of at least one agent name."
            );
        }
    }

    #[test]
    fn validates_agent_names() {
        assert_eq!(
            validate_agent_names(&[]).unwrap_err(),
            "--agents requires at least one agent name."
        );
        assert_eq!(
            validate_agent_names(&names(&["a", "a"])).unwrap_err(),
            "Agent name \"a\" is repeated."
        );
        assert!(
            validate_agent_names(&names(&["Billing"]))
                .unwrap_err()
                .starts_with("Agent \"Billing\" is invalid.")
        );
    }

    #[test]
    fn creates_an_agent_workspace_from_comma_separated_names() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("agent")).unwrap();
        std::fs::write(root.join("agent/agent.rs"), "// root agent\n").unwrap();

        convert_scaffold_to_agent_workspace(root, &names(&["foreman", "researcher"]), &OPTIONS)
            .unwrap();

        assert_eq!(
            std::fs::read_to_string(root.join("agents/foreman/agent/agent.rs")).unwrap(),
            "// root agent\n"
        );
        assert!(root.join("agents/researcher/agent/agent.rs").exists());
        assert!(
            root.join("agents/researcher/agent/instructions.md")
                .exists()
        );
        assert!(!root.join("agent").exists());
    }

    #[test]
    fn refuses_web_chat_with_agents() {
        let dir = tempfile::tempdir().unwrap();
        let error = convert_scaffold_to_agent_workspace(
            dir.path(),
            &names(&["foreman"]),
            &WorkspaceAgentOptions {
                with_web_chat: true,
                ..OPTIONS
            },
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "--channel-web cannot be combined with --agents."
        );
    }

    #[test]
    fn adds_only_agent_files_to_an_existing_workspace() {
        let dir = workspace();
        let before = std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap();

        let added = add(dir.path(), Some("billing"), None).unwrap();

        assert_eq!(added, WorkspaceAddition::Added(names(&["billing"])));
        assert!(dir.path().join("agents/billing/agent/agent.rs").exists());
        assert_eq!(
            std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap(),
            before
        );
    }

    #[test]
    fn reports_a_target_conflict_when_a_workspace_agent_already_exists() {
        let dir = workspace();
        let error = add(dir.path(), Some("support"), None).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("Cannot create agent \"support\" because"),
            "{error}"
        );
    }

    #[test]
    fn workspace_input_refusals() {
        let dir = workspace();
        let agents = names(&["billing"]);
        assert_eq!(
            add(dir.path(), Some("ops"), Some(&agents))
                .unwrap_err()
                .to_string(),
            "Pass either an agent name or --agents, not both."
        );
        assert_eq!(
            add(dir.path(), None, None).unwrap_err().to_string(),
            "This directory is an adam agent workspace. Pass an agent name, for example: adam init billing."
        );
        let error = add_agents_to_workspace(
            dir.path(),
            Some("billing"),
            None,
            &WorkspaceAgentOptions {
                with_web_chat: true,
                ..OPTIONS
            },
            None,
            None,
            &no_model_rejection,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "--channel-web is not supported when adding a workspace agent."
        );
        let error = add_agents_to_workspace(
            dir.path(),
            Some("billing"),
            None,
            &OPTIONS,
            Some("nope"),
            None,
            &|_| Some("Unknown model nope.".to_string()),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Unknown model nope.");
        assert!(!dir.path().join("agents/billing").exists());
    }

    #[test]
    fn asks_for_a_name_on_a_terminal() {
        let dir = workspace();
        let ask = || Ok("billing".to_string());
        let added = add_agents_to_workspace(
            dir.path(),
            None,
            None,
            &OPTIONS,
            None,
            Some(&ask),
            &no_model_rejection,
        )
        .unwrap();
        assert_eq!(added, WorkspaceAddition::Added(names(&["billing"])));
    }

    #[test]
    fn a_standalone_project_is_not_a_workspace() {
        let dir = workspace();
        std::fs::create_dir_all(dir.path().join("agent")).unwrap();
        assert_eq!(
            add(dir.path(), Some("billing"), None).unwrap(),
            WorkspaceAddition::NotAWorkspace
        );
    }
}
