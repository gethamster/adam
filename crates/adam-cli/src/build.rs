//! `adam build`: compiles the agent binary, then freezes the compiled manifest.
//!
//! At an `agents/` workspace root (eve `cli/commands/build.ts`'s `workspace` branch, which builds
//! every member) the one workspace binary is built once and every member's manifest is frozen.
//! `--agent <name>` narrows that to one member.

use std::path::Path;

use adam_discover::project_context::ProjectContext;

use crate::agent_command::{project_context, resolve_agent_root};
use crate::project::{adam_compile, cargo_build, resolve_project};
use crate::ui::{Theme, Tone, render_tagged_line};

pub fn run(root: &str, release: bool, agent: Option<&str>) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let app_roots: Vec<String> = match (project_context(root), agent) {
        (Some(ProjectContext::Workspace { workspace, .. }), None) => {
            if workspace.members.is_empty() {
                anyhow::bail!(
                    "The agents/ workspace at {} has no agents. Add one with `adam init <name>`.",
                    workspace.root
                );
            }
            workspace
                .members
                .into_iter()
                .map(|member| member.app_root)
                .collect()
        }
        _ => vec![resolve_agent_root(root, agent, true, None)?],
    };
    let mut executable = None;
    for app_root in &app_roots {
        let project = resolve_project(app_root)?;
        let app_root = Path::new(&project.app_root);
        let built = match &executable {
            Some(built) => std::path::PathBuf::clone(built),
            None => cargo_build(app_root, release, false)?,
        };
        let manifest = adam_compile(&built, app_root)?;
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
        executable = Some(built);
    }
    Ok(0)
}
