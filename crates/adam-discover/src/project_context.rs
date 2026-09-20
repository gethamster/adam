//! Project-root and workspace classification (`internal/eve-project-root.ts`,
//! `internal/project-context.ts`, `internal/agent-name.ts`).

use std::sync::LazyLock;

use regex::Regex;

use crate::collate::locale_compare;
use crate::context::DiscoverContext;
use crate::error::{DiscoverError, DiscoverResult};
use crate::filesystem::{get_directory_entry_type, is_discoverable_agent_root_entry};
use crate::package_manifest::PackageManifest;
use crate::path;
use crate::project_source::ProjectSourceEntryKind;

static PUBLIC_AGENT_NAME_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z0-9](?:[a-z0-9_-]*[a-z0-9])?$").expect("valid regex"));

/// Whether a name is safe to expose as a public route segment.
pub fn is_valid_public_agent_name(name: &str) -> bool {
    PUBLIC_AGENT_NAME_PATTERN.is_match(name)
}

/// Asserts that an authored agent name is safe to expose publicly.
pub fn assert_valid_public_agent_name(name: &str, subject: &str) -> DiscoverResult<()> {
    if is_valid_public_agent_name(name) {
        return Ok(());
    }
    Err(DiscoverError::Project(format!(
        "{subject} {} is invalid. Use lowercase letters, numbers, hyphens, or underscores, beginning and ending with a letter or number.",
        serde_json::to_string(name).expect("string serializes")
    )))
}

fn package_declares_framework(
    cx: DiscoverContext<'_>,
    package_json_path: &str,
) -> DiscoverResult<bool> {
    let text = cx.source.read_text_file(package_json_path)?;
    let manifest = PackageManifest::parse(cx.grammar, &text).map_err(|_| {
        DiscoverError::Manifest(format!(
            "The {} at {package_json_path} is not valid JSON.",
            cx.grammar.package_manifest_file_name
        ))
    })?;
    if !manifest.is_object() {
        return Ok(false);
    }
    Ok(manifest.declares_framework())
}

/// Whether `root` holds a package manifest that depends on the framework.
pub fn is_framework_project_root(cx: DiscoverContext<'_>, root: &str) -> DiscoverResult<bool> {
    let package_json_path =
        path::join2(&path::resolve(root), cx.grammar.package_manifest_file_name);
    if cx.source.stat(&package_json_path) != ProjectSourceEntryKind::File {
        return Ok(false);
    }
    package_declares_framework(cx, &package_json_path)
}

/// Finds the nearest package boundary and returns it only when it owns a framework project.
pub fn find_framework_project_root(
    cx: DiscoverContext<'_>,
    start_path: &str,
) -> DiscoverResult<Option<String>> {
    let resolved_start_path = path::resolve(start_path);
    let mut current_directory =
        if cx.source.stat(&resolved_start_path) == ProjectSourceEntryKind::Directory {
            resolved_start_path
        } else {
            path::dirname(&resolved_start_path)
        };

    loop {
        let package_json_path =
            path::join2(&current_directory, cx.grammar.package_manifest_file_name);
        if cx.source.stat(&package_json_path) == ProjectSourceEntryKind::File {
            return Ok(if package_declares_framework(cx, &package_json_path)? {
                Some(current_directory)
            } else {
                None
            });
        }
        let parent_directory = path::dirname(&current_directory);
        if parent_directory == current_directory {
            return Ok(None);
        }
        current_directory = parent_directory;
    }
}

/// One `agents/<name>/` member of an agent workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentWorkspaceMember {
    pub app_root: String,
    pub name: String,
}

/// An `agents/` workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentWorkspace {
    pub members: Vec<AgentWorkspaceMember>,
    pub root: String,
}

/// How a start path relates to its owning framework project.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProjectContext {
    Workspace {
        workspace: AgentWorkspace,
        environment_root: String,
    },
    WorkspaceMember {
        workspace: AgentWorkspace,
        environment_root: String,
        member: AgentWorkspaceMember,
    },
    Standalone {
        app_root: String,
        environment_root: String,
    },
}

impl ProjectContext {
    pub fn environment_root(&self) -> &str {
        match self {
            Self::Workspace {
                environment_root, ..
            }
            | Self::WorkspaceMember {
                environment_root, ..
            }
            | Self::Standalone {
                environment_root, ..
            } => environment_root,
        }
    }
}

fn contains_path(parent: &str, child: &str) -> bool {
    let relative_path = path::relative(parent, child);
    relative_path.is_empty()
        || (!relative_path.starts_with("..") && !path::is_absolute(&relative_path))
}

fn has_flat_agent_root(cx: DiscoverContext<'_>, root: &str) -> DiscoverResult<bool> {
    let entries = cx.source.read_directory(root)?;
    Ok(entries.iter().any(|entry| {
        is_discoverable_agent_root_entry(cx.grammar, &entry.name, get_directory_entry_type(entry))
    }))
}

fn is_workspace_owned_agent_root(cx: DiscoverContext<'_>, app_root: &str) -> DiscoverResult<bool> {
    if cx.source.stat(&path::join2(
        app_root,
        cx.grammar.package_manifest_file_name,
    )) == ProjectSourceEntryKind::File
    {
        return Ok(false);
    }
    if cx.source.stat(&path::join2(app_root, "agent")) == ProjectSourceEntryKind::Directory {
        return Ok(true);
    }
    has_flat_agent_root(cx, app_root)
}

fn resolve_workspace(cx: DiscoverContext<'_>, root: &str) -> DiscoverResult<AgentWorkspace> {
    let agents_root = path::join2(root, "agents");
    let mut entries: Vec<_> = cx
        .source
        .read_directory(&agents_root)?
        .into_iter()
        .filter(|entry| entry.is_directory() && !entry.name.starts_with('.'))
        .collect();
    entries.sort_by(|left, right| locale_compare(&left.name, &right.name));
    let mut members = Vec::new();
    for entry in entries {
        let app_root = path::join2(&agents_root, &entry.name);
        if !is_workspace_owned_agent_root(cx, &app_root)? {
            continue;
        }
        assert_valid_public_agent_name(&entry.name, "Agent workspace member")?;
        members.push(AgentWorkspaceMember {
            app_root,
            name: entry.name,
        });
    }
    Ok(AgentWorkspace {
        members,
        root: root.to_string(),
    })
}

/// Tries to resolve the owning framework package and classify the input path within it.
pub fn find_project_context(
    cx: DiscoverContext<'_>,
    start_path: &str,
) -> DiscoverResult<Option<ProjectContext>> {
    let resolved_start_path = path::resolve(start_path);
    let search_directory =
        if cx.source.stat(&resolved_start_path) == ProjectSourceEntryKind::Directory {
            resolved_start_path
        } else {
            path::dirname(&resolved_start_path)
        };
    let Some(project_root) = find_framework_project_root(cx, &search_directory)? else {
        return Ok(None);
    };

    let has_agent =
        cx.source.stat(&path::join2(&project_root, "agent")) == ProjectSourceEntryKind::Directory;
    let has_agents =
        cx.source.stat(&path::join2(&project_root, "agents")) == ProjectSourceEntryKind::Directory;
    if has_agent {
        return Ok(Some(ProjectContext::Standalone {
            app_root: project_root.clone(),
            environment_root: project_root,
        }));
    }

    if has_agents {
        let workspace = resolve_workspace(cx, &project_root)?;
        if !workspace.members.is_empty() {
            let member = workspace
                .members
                .iter()
                .find(|candidate| contains_path(&candidate.app_root, &search_directory))
                .cloned();
            let environment_root = workspace.root.clone();
            return Ok(Some(match member {
                Some(member) => ProjectContext::WorkspaceMember {
                    workspace,
                    environment_root,
                    member,
                },
                None => ProjectContext::Workspace {
                    workspace,
                    environment_root,
                },
            }));
        }
    }

    if has_flat_agent_root(cx, &project_root)? {
        return Ok(Some(ProjectContext::Standalone {
            app_root: project_root.clone(),
            environment_root: project_root,
        }));
    }
    if has_agents {
        return Ok(Some(ProjectContext::Workspace {
            workspace: AgentWorkspace {
                members: vec![],
                root: project_root.clone(),
            },
            environment_root: project_root,
        }));
    }
    Err(DiscoverError::Project(format!(
        "Invalid eve project at {project_root}: found no agent files."
    )))
}

/// Resolves the owning framework project, failing when the path has no package owner.
pub fn resolve_project_context(
    cx: DiscoverContext<'_>,
    start_path: &str,
) -> DiscoverResult<ProjectContext> {
    find_project_context(cx, start_path)?.ok_or_else(|| {
        DiscoverError::Project(format!(
            "No eve project contains {}.",
            path::resolve(start_path)
        ))
    })
}
