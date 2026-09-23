//! `--agent <name>` workspace-agent selection for agent-scoped commands (eve
//! `cli/agent-command.ts`).
//!
//! eve wraps every agent-scoped command in `agentCommand`, whose `preAction` hook classifies the
//! project root (`resolveEveProjectContext`) and, at an `agents/` workspace root, swaps the
//! command's root for the selected member's app root. adam's commands all take the project root
//! as a string, so [`resolve_agent_root`] returns the root the command should run against.

use adam_discover::DiscoverContext;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_context::{AgentWorkspace, ProjectContext, find_project_context};
use adam_discover::project_source::DiskProjectSource;
use anyhow::anyhow;

/// eve `createPrompter().select({ message: "Select an agent", ... })`: given the member names,
/// returns the chosen one. `None` when there is no interactive terminal.
pub type AgentPrompt<'a> = Option<&'a dyn Fn(&[String]) -> anyhow::Result<String>>;

/// Classifies `root` (eve `resolveEveProjectContext`); `None` when no adam project contains it.
pub fn project_context(root: &str) -> Option<ProjectContext> {
    let grammar = ModuleGrammar::rust();
    let source = DiskProjectSource;
    find_project_context(DiscoverContext::new(&source, &grammar), root)
        .ok()
        .flatten()
}

/// What a bare `adam` (no subcommand) runs (eve `runCli`'s default action).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BareCommand {
    /// Inside a resolvable project or an `agents/` workspace: `adam dev`.
    Dev,
    /// Anywhere else: `adam init`.
    Init,
}

/// eve `runCli`'s default action: `dev` inside an adam project (an `agents/` workspace root
/// included, for a selected member), `init` otherwise.
pub fn bare_command(root: &str) -> BareCommand {
    let workspace = matches!(
        project_context(root),
        Some(ProjectContext::Workspace { .. })
    );
    if workspace || crate::project::resolve_project(root).is_ok() {
        BareCommand::Dev
    } else {
        BareCommand::Init
    }
}

/// eve `selectWorkspaceAgent`: the app root of the member named by `requested`, the only member,
/// or the one picked on a terminal.
pub fn select_workspace_agent(
    workspace: &AgentWorkspace,
    requested: Option<&str>,
    prompt: AgentPrompt<'_>,
) -> anyhow::Result<String> {
    let names: Vec<String> = workspace
        .members
        .iter()
        .map(|member| member.name.clone())
        .collect();
    if let Some(requested) = requested {
        return workspace
            .members
            .iter()
            .find(|candidate| candidate.name == requested)
            .map(|member| member.app_root.clone())
            .ok_or_else(|| {
                anyhow!(
                    "Unknown agent {}. Available agents: {}.",
                    serde_json::to_string(requested).unwrap_or_default(),
                    names.join(", ")
                )
            });
    }
    if let [only] = workspace.members.as_slice() {
        return Ok(only.app_root.clone());
    }
    let Some(prompt) = prompt else {
        return Err(anyhow!(
            "This command requires a specific agent. Pass --agent <name>. Available agents: {}.",
            names.join(", ")
        ));
    };
    let name = prompt(&names)?;
    workspace
        .members
        .iter()
        .find(|member| member.name == name)
        .map(|member| member.app_root.clone())
        .ok_or_else(|| anyhow!("Unknown agent {name:?}."))
}

/// eve `agentCommand`'s `preAction` hook: the root an agent-scoped command runs against.
///
/// `targets_local_agent` is eve's `requirement` (false for a remote URL target, which refuses
/// `--agent`). At a workspace root the selected member's app root replaces `root`; inside a member
/// `--agent` may only name that member; a standalone project refuses `--agent`. A root no adam
/// project contains is returned unchanged so the command reports it the way it always has.
pub fn resolve_agent_root(
    root: &str,
    requested: Option<&str>,
    targets_local_agent: bool,
    prompt: AgentPrompt<'_>,
) -> anyhow::Result<String> {
    if !targets_local_agent {
        if requested.is_some() {
            return Err(anyhow!(
                "--agent cannot be combined with a remote URL target."
            ));
        }
        return Ok(root.to_string());
    }
    match project_context(root) {
        Some(ProjectContext::Workspace { workspace, .. }) => {
            select_workspace_agent(&workspace, requested, prompt)
        }
        Some(ProjectContext::WorkspaceMember { member, .. })
            if requested.is_none_or(|name| name == member.name) =>
        {
            Ok(root.to_string())
        }
        _ if requested.is_some() => Err(anyhow!(
            "--agent can only select a member of the enclosing agents/ workspace."
        )),
        _ => Ok(root.to_string()),
    }
}

/// The terminal prompt `adam` offers when a multi-agent workspace command runs without
/// `--agent` (eve `createPrompter().select`, searchable past eight agents).
pub fn terminal_agent_prompt(names: &[String]) -> anyhow::Result<String> {
    use adam_setup::Prompter as _;
    use adam_setup::prompter::{PromptOption, SelectCommon, SingleSelectOptions};
    let options = SingleSelectOptions {
        common: SelectCommon {
            message: "Select an agent".to_string(),
            options: names
                .iter()
                .map(|name| PromptOption {
                    value: name.clone(),
                    label: name.clone(),
                    ..Default::default()
                })
                .collect(),
            search: names.len() > 8,
            ..Default::default()
        },
        ..Default::default()
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime
        .block_on(adam_setup::PlainPrompter::stdio().select(options))
        .map_err(|error| anyhow!(error.to_string()))
}

#[cfg(test)]
mod tests {
    //! Ports eve `cli/agent-command.test.ts` against a real `agents/` workspace on disk.

    use std::path::Path;

    use super::*;

    fn write(path: &Path, text: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    const MANIFEST: &str = "[package]\nname = \"repo\"\nversion = \"0.0.0\"\n\n[package.metadata.adam]\n\n[dependencies]\nadam = \"0\"\n";

    fn workspace(members: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("Cargo.toml"), MANIFEST);
        for member in members {
            write(
                &dir.path()
                    .join(format!("agents/{member}/agent/instructions.md")),
                "Help.\n",
            );
        }
        dir
    }

    fn root(dir: &tempfile::TempDir) -> String {
        std::fs::canonicalize(dir.path())
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn reuses_the_initial_standalone_selection() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("Cargo.toml"), MANIFEST);
        write(&dir.path().join("agent/instructions.md"), "Help.\n");
        let root = root(&dir);
        assert_eq!(resolve_agent_root(&root, None, true, None).unwrap(), root);
        assert_eq!(
            resolve_agent_root(&root, Some("support"), true, None)
                .unwrap_err()
                .to_string(),
            "--agent can only select a member of the enclosing agents/ workspace."
        );
    }

    #[test]
    fn resolves_an_explicit_workspace_agent_before_the_action() {
        let dir = workspace(&["research", "support"]);
        let root = root(&dir);
        assert_eq!(
            resolve_agent_root(&root, Some("support"), true, None).unwrap(),
            format!("{root}/agents/support")
        );
    }

    #[test]
    fn reports_available_agents_for_an_unknown_name() {
        let dir = workspace(&["research", "support"]);
        assert_eq!(
            resolve_agent_root(&root(&dir), Some("missing"), true, None)
                .unwrap_err()
                .to_string(),
            "Unknown agent \"missing\". Available agents: research, support."
        );
    }

    #[test]
    fn requires_agent_for_a_multi_agent_workspace_without_a_tty() {
        let dir = workspace(&["research", "support"]);
        assert!(
            resolve_agent_root(&root(&dir), None, true, None)
                .unwrap_err()
                .to_string()
                .contains("Pass --agent <name>. Available agents: research, support.")
        );
    }

    #[test]
    fn automatically_selects_the_only_workspace_agent() {
        let dir = workspace(&["support"]);
        let root = root(&dir);
        assert_eq!(
            resolve_agent_root(&root, None, true, None).unwrap(),
            format!("{root}/agents/support")
        );
    }

    #[test]
    fn asks_on_a_terminal_when_the_workspace_has_several_agents() {
        let dir = workspace(&["research", "support"]);
        let root = root(&dir);
        let asked = std::cell::RefCell::new(Vec::new());
        let prompt = |names: &[String]| -> anyhow::Result<String> {
            asked.borrow_mut().extend(names.iter().cloned());
            Ok("research".to_string())
        };
        assert_eq!(
            resolve_agent_root(&root, None, true, Some(&prompt)).unwrap(),
            format!("{root}/agents/research")
        );
        assert_eq!(*asked.borrow(), ["research", "support"]);
    }

    #[test]
    fn a_member_directory_accepts_only_its_own_name() {
        let dir = workspace(&["research", "support"]);
        let member = format!("{}/agents/support", root(&dir));
        assert_eq!(
            resolve_agent_root(&member, None, true, None).unwrap(),
            member
        );
        assert_eq!(
            resolve_agent_root(&member, Some("support"), true, None).unwrap(),
            member
        );
        assert_eq!(
            resolve_agent_root(&member, Some("research"), true, None)
                .unwrap_err()
                .to_string(),
            "--agent can only select a member of the enclosing agents/ workspace."
        );
    }

    #[test]
    fn a_remote_url_target_refuses_agent() {
        let dir = workspace(&["research", "support"]);
        let root = root(&dir);
        assert_eq!(resolve_agent_root(&root, None, false, None).unwrap(), root);
        assert_eq!(
            resolve_agent_root(&root, Some("support"), false, None)
                .unwrap_err()
                .to_string(),
            "--agent cannot be combined with a remote URL target."
        );
    }
}
