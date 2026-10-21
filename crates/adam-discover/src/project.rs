//! Resolving the app root and agent root from an arbitrary start path (`discover/project.ts`).

use crate::context::DiscoverContext;
use crate::diagnostics::{DISCOVER_PROJECT_NOT_FOUND, create_discover_error_diagnostic};
use crate::error::{DiscoverError, DiscoverResult};
use crate::filesystem::{
    get_directory_entry_type, is_discoverable_agent_root_entry, is_project_marker_entry,
};
use crate::path;
use crate::project_context::{ProjectContext, find_project_context};
use crate::project_source::{DirectoryEntryType, ProjectSourceEntryKind};

/// Supported project layouts for filesystem-based agents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscoveryProjectLayout {
    Flat,
    Nested,
}

/// Resolved discovery roots for the current application.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedDiscoveryProject {
    pub agent_root: String,
    pub app_root: String,
    pub layout: DiscoveryProjectLayout,
}

/// Resolves the nearest app root and agent root from an arbitrary starting path.
pub fn resolve_discovery_project(
    cx: DiscoverContext<'_>,
    start_path: &str,
) -> DiscoverResult<ResolvedDiscoveryProject> {
    let start_directory = resolve_search_directory(cx, start_path);
    let mut current_directory = start_directory.clone();

    loop {
        if let Some(project) =
            try_resolve_nested_project_from_agent_directory(cx, &current_directory)?
        {
            return Ok(project);
        }
        if let Some(project) = try_resolve_nested_project_from_app_root(cx, &current_directory)? {
            return Ok(project);
        }
        if is_flat_agent_root(cx, &current_directory)? {
            return Ok(ResolvedDiscoveryProject {
                agent_root: current_directory.clone(),
                app_root: current_directory,
                layout: DiscoveryProjectLayout::Flat,
            });
        }
        let parent_directory = path::dirname(&current_directory);
        if parent_directory == current_directory {
            break;
        }
        current_directory = parent_directory;
    }

    Err(DiscoverError::ProjectResolution(
        create_discover_error_diagnostic(
            DISCOVER_PROJECT_NOT_FOUND,
            format!("Could not resolve an eve agent root from \"{start_directory}\"."),
            start_directory,
        ),
    ))
}

fn resolve_search_directory(cx: DiscoverContext<'_>, start_path: &str) -> String {
    let resolved_path = path::resolve(start_path);
    if cx.source.stat(&resolved_path) == ProjectSourceEntryKind::Directory {
        resolved_path
    } else {
        path::dirname(&resolved_path)
    }
}

fn try_resolve_nested_project_from_agent_directory(
    cx: DiscoverContext<'_>,
    directory_path: &str,
) -> DiscoverResult<Option<ResolvedDiscoveryProject>> {
    if path::basename(directory_path) != "agent" || has_project_markers(cx, directory_path)? {
        return Ok(None);
    }
    let parent_directory = path::dirname(directory_path);
    if !is_nested_project_root(cx, &parent_directory)? {
        return Ok(None);
    }
    Ok(Some(ResolvedDiscoveryProject {
        agent_root: directory_path.to_string(),
        app_root: parent_directory,
        layout: DiscoveryProjectLayout::Nested,
    }))
}

fn try_resolve_nested_project_from_app_root(
    cx: DiscoverContext<'_>,
    directory_path: &str,
) -> DiscoverResult<Option<ResolvedDiscoveryProject>> {
    if !is_nested_project_root(cx, directory_path)? {
        return Ok(None);
    }
    let agent_directory = path::join2(directory_path, "agent");
    if cx.source.stat(&agent_directory) != ProjectSourceEntryKind::Directory {
        return Ok(None);
    }
    Ok(Some(ResolvedDiscoveryProject {
        agent_root: agent_directory,
        app_root: directory_path.to_string(),
        layout: DiscoveryProjectLayout::Nested,
    }))
}

fn is_nested_project_root(cx: DiscoverContext<'_>, directory_path: &str) -> DiscoverResult<bool> {
    if has_project_markers(cx, directory_path)? {
        return Ok(true);
    }
    let context = find_project_context(cx, directory_path)?;
    Ok(matches!(
        context,
        Some(ProjectContext::WorkspaceMember { member, .. }) if member.app_root == directory_path
    ))
}

fn is_flat_agent_root(cx: DiscoverContext<'_>, directory_path: &str) -> DiscoverResult<bool> {
    Ok(read_directory_entry_types(cx, directory_path)?
        .iter()
        .any(|(name, entry_type)| is_discoverable_agent_root_entry(cx.grammar, name, *entry_type)))
}

fn has_project_markers(cx: DiscoverContext<'_>, directory_path: &str) -> DiscoverResult<bool> {
    Ok(read_directory_entry_types(cx, directory_path)?
        .iter()
        .any(|(name, entry_type)| is_project_marker_entry(cx.grammar, name, *entry_type)))
}

fn read_directory_entry_types(
    cx: DiscoverContext<'_>,
    directory_path: &str,
) -> DiscoverResult<Vec<(String, DirectoryEntryType)>> {
    if cx.source.stat(directory_path) != ProjectSourceEntryKind::Directory {
        return Ok(vec![]);
    }
    Ok(cx
        .source
        .read_directory(directory_path)?
        .iter()
        .map(|entry| (entry.name.clone(), get_directory_entry_type(entry)))
        .collect())
}
