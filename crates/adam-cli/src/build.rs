//! `adam build`: compiles the agent binary, then freezes the compiled manifest.
//!
//! At an `agents/` workspace root (eve `cli/commands/build.ts`'s `workspace` branch, which builds
//! every member) the one workspace binary is built once and every member's manifest is frozen.
//! `--agent <name>` narrows that to one member. A whole-workspace build also writes the
//! multi-agent summary (`createMultiAgentSummary`) to `<root>/.adam/agent-summary.json`, indexing
//! each member's public route prefix (`/eve/<name>`, where `serve --workspace` mounts it) and its
//! frozen manifest.

use std::path::{Path, PathBuf};

use adam_discover::project_context::{AgentWorkspace, ProjectContext};

use crate::agent_command::{project_context, resolve_agent_root};
use crate::dev_environment::process_development_environment;
use crate::project::{adam_compile_with_env, cargo_build_with_env, resolve_project};
use crate::ui::{Theme, Tone, render_tagged_line};

/// eve `VERCEL_EVE_MULTI_AGENT_SUMMARY_KIND`.
pub const MULTI_AGENT_SUMMARY_KIND: &str = "vercel-eve-multi-agent-summary";
/// eve `VERCEL_EVE_MULTI_AGENT_SUMMARY_VERSION`.
pub const MULTI_AGENT_SUMMARY_VERSION: u32 = 1;
/// Where a workspace build writes the multi-agent summary, relative to the workspace root.
pub const MULTI_AGENT_SUMMARY_PATH: &str = ".adam/agent-summary.json";

fn relative_to(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

/// eve `createMultiAgentSummary`: one entry per member with its public route prefix and the path
/// (relative to the workspace root) of its per-agent summary — for adam, the frozen compiled
/// manifest `adam build` just wrote.
pub fn create_multi_agent_summary(
    workspace: &AgentWorkspace,
    manifests: &[(String, PathBuf)],
) -> serde_json::Value {
    let root = Path::new(&workspace.root);
    let agents: Vec<serde_json::Value> = workspace
        .members
        .iter()
        .map(|member| {
            let summary_path = manifests
                .iter()
                .find(|(name, _)| *name == member.name)
                .map(|(_, manifest)| relative_to(root, manifest))
                .unwrap_or_else(|| relative_to(root, &Path::new(&member.app_root).join(".adam")));
            serde_json::json!({
                "name": member.name,
                "routePrefix": format!("/eve/{}", member.name),
                "summaryPath": summary_path,
            })
        })
        .collect();
    serde_json::json!({
        "agents": agents,
        "generatorVersion": env!("CARGO_PKG_VERSION"),
        "kind": MULTI_AGENT_SUMMARY_KIND,
        "schemaVersion": MULTI_AGENT_SUMMARY_VERSION,
    })
}

/// Writes [`create_multi_agent_summary`] to `<root>/.adam/agent-summary.json`.
pub fn write_multi_agent_summary(
    workspace: &AgentWorkspace,
    manifests: &[(String, PathBuf)],
) -> anyhow::Result<PathBuf> {
    let path = Path::new(&workspace.root).join(MULTI_AGENT_SUMMARY_PATH);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let summary = create_multi_agent_summary(workspace, manifests);
    std::fs::write(
        &path,
        format!("{}\n", serde_json::to_string_pretty(&summary)?),
    )?;
    Ok(path)
}

pub fn run(root: &str, release: bool, agent: Option<&str>) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let mut whole_workspace = None;
    let app_roots: Vec<String> = match (project_context(root), agent) {
        (Some(ProjectContext::Workspace { workspace, .. }), None) => {
            if workspace.members.is_empty() {
                anyhow::bail!(
                    "The agents/ workspace at {} has no agents. Add one with `adam init <name>`.",
                    workspace.root
                );
            }
            let roots = workspace
                .members
                .iter()
                .map(|member| member.app_root.clone())
                .collect();
            whole_workspace = Some(workspace);
            roots
        }
        _ => vec![resolve_agent_root(root, agent, true, None)?],
    };
    let mut manifests = Vec::new();
    let mut executable = None;
    for (index, app_root) in app_roots.iter().enumerate() {
        let project = resolve_project(app_root)?;
        let app_root = Path::new(&project.app_root);
        // eve `build`: load the development env files before building.
        let environment = process_development_environment(app_root);
        let built = match &executable {
            Some(built) => std::path::PathBuf::clone(built),
            None => cargo_build_with_env(app_root, release, false, &environment)?,
        };
        let manifest = adam_compile_with_env(&built, app_root, &environment)?;
        if executable.is_none() {
            println!(
                "{}",
                render_tagged_line(
                    &theme,
                    "build",
                    Tone::Success,
                    &format!("built output at {}", built.display())
                )
            );
        }
        println!(
            "{}",
            render_tagged_line(
                &theme,
                "build",
                Tone::Muted,
                &format!("compiled manifest at {}", manifest.display())
            )
        );
        if let Some(member) = whole_workspace
            .as_ref()
            .and_then(|workspace| workspace.members.get(index))
        {
            manifests.push((member.name.clone(), manifest));
        }
        executable = Some(built);
    }
    if let Some(workspace) = &whole_workspace {
        let summary = write_multi_agent_summary(workspace, &manifests)?;
        println!(
            "{}",
            render_tagged_line(
                &theme,
                "build",
                Tone::Muted,
                &format!("multi-agent summary at {}", summary.display())
            )
        );
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_discover::project_context::AgentWorkspaceMember;

    fn workspace() -> AgentWorkspace {
        AgentWorkspace {
            root: "/repo".to_string(),
            members: ["research", "support"]
                .into_iter()
                .map(|name| AgentWorkspaceMember {
                    app_root: format!("/repo/agents/{name}"),
                    name: name.to_string(),
                })
                .collect(),
        }
    }

    #[test]
    fn the_multi_agent_summary_indexes_each_member_under_its_public_prefix() {
        let summary = create_multi_agent_summary(
            &workspace(),
            &[
                (
                    "research".to_string(),
                    PathBuf::from("/repo/agents/research/.adam/compiled/manifest.json"),
                ),
                (
                    "support".to_string(),
                    PathBuf::from("/repo/agents/support/.adam/compiled/manifest.json"),
                ),
            ],
        );
        assert_eq!(summary["kind"], "vercel-eve-multi-agent-summary");
        assert_eq!(summary["schemaVersion"], 1);
        assert_eq!(
            summary["agents"],
            serde_json::json!([
                {
                    "name": "research",
                    "routePrefix": "/eve/research",
                    "summaryPath": "agents/research/.adam/compiled/manifest.json",
                },
                {
                    "name": "support",
                    "routePrefix": "/eve/support",
                    "summaryPath": "agents/support/.adam/compiled/manifest.json",
                },
            ])
        );
    }

    #[test]
    fn the_summary_is_written_under_the_workspace_state_directory() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = AgentWorkspace {
            root: dir.path().to_string_lossy().into_owned(),
            members: vec![AgentWorkspaceMember {
                app_root: dir
                    .path()
                    .join("agents/support2")
                    .to_string_lossy()
                    .into_owned(),
                name: "support2".to_string(),
            }],
        };
        let path = write_multi_agent_summary(&workspace, &[]).unwrap();
        assert_eq!(path, dir.path().join(".adam/agent-summary.json"));
        let written: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(written["agents"][0]["routePrefix"], "/eve/support2");
        assert_eq!(written["agents"][0]["summaryPath"], "agents/support2/.adam");
    }
}
