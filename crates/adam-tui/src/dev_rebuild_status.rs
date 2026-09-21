//! Port of eve's `cli/dev/tui/dev-rebuild-status.ts`.
//!
//! Condensed display form of the dev server's rebuild lifecycle. The renderer cycles these
//! strings through one in-place status block instead of stacking the watcher's full log lines:
//! changed paths shrink to their last two components and each lifecycle phase renders as one
//! short clause.
//!
//! eve imports `WatcherChangeEvent` from `#internal/nitro/host/dev-watcher-log.js`, a file
//! outside this port's scope (and not backed by any crate `adam-tui` depends on). The type below
//! carries only what this module reads from it: a change kind and a path.

/// A file-system change kind (eve's inline `"add" | "addDir" | "change" | "unlink" |
/// "unlinkDir"` union on `WatcherChangeEvent.event`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatcherEventKind {
    /// A file was created.
    Add,
    /// A directory was created.
    AddDir,
    /// A file's contents changed.
    Change,
    /// A file was deleted.
    Unlink,
    /// A directory was deleted.
    UnlinkDir,
}

/// The subset of eve's `WatcherChangeEvent` this module reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatcherChangeEvent {
    /// What kind of change this was.
    pub event: WatcherEventKind,
    /// The changed path, as the watcher reported it (absolute or relative).
    pub path: String,
}

/// The dev server's rebuild lifecycle phase (eve's `DevRebuildPhase`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DevRebuildPhase {
    /// The bundler is re-running.
    Rebuilding,
    /// The bundler finished; the server has not yet picked it up.
    Rebuilt,
    /// The dev server is restarting to pick up the rebuild.
    Reloading,
}

/// A summary shows at most this many distinct paths before folding the rest into `+N more`
/// (eve's `MAX_SUMMARY_PATHS`).
const MAX_SUMMARY_PATHS: usize = 3;

/// Summarizes one batch of watcher change events as `<paths> <verb>` — e.g. `tui/setup-panel.ts
/// changed`. Paths shrink to their last two components, duplicates collapse, and everything past
/// [`MAX_SUMMARY_PATHS`] folds into a `+N more` (combined with `more`, the count the watcher
/// already truncated from its own log line).
#[must_use]
pub fn summarize_changed_files(events: &[WatcherChangeEvent], more: usize) -> String {
    let mut paths: Vec<String> = Vec::new();
    for event in events {
        let shortened = last_path_components(&event.path);
        if !paths.contains(&shortened) {
            paths.push(shortened);
        }
    }
    let shown_count = paths.len().min(MAX_SUMMARY_PATHS);
    let shown = &paths[..shown_count];
    let hidden = paths.len() - shown_count + more;
    let suffix = if hidden > 0 {
        format!(" +{hidden} more")
    } else {
        String::new()
    };
    format!("{}{suffix} {}", shown.join(", "), change_verb(events))
}

/// Renders the status line body for one lifecycle phase, e.g. `tui/setup-panel.ts changed ·
/// rebuilding…`.
#[must_use]
pub fn format_dev_rebuild_status(summary: &str, phase: DevRebuildPhase) -> String {
    match phase {
        DevRebuildPhase::Rebuilding => format!("{summary} · rebuilding…"),
        DevRebuildPhase::Rebuilt => format!("{summary} · rebuilt"),
        DevRebuildPhase::Reloading => format!("{summary} · reloading server…"),
    }
}

fn change_verb(events: &[WatcherChangeEvent]) -> &'static str {
    let mut kinds: Vec<WatcherEventKind> = Vec::new();
    for event in events {
        if !kinds.contains(&event.event) {
            kinds.push(event.event);
        }
    }
    if kinds
        .iter()
        .all(|kind| matches!(kind, WatcherEventKind::Add | WatcherEventKind::AddDir))
    {
        "added"
    } else if kinds
        .iter()
        .all(|kind| matches!(kind, WatcherEventKind::Unlink | WatcherEventKind::UnlinkDir))
    {
        "removed"
    } else {
        "changed"
    }
}

fn last_path_components(path: &str) -> String {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let start = parts.len().saturating_sub(2);
    parts[start..].join("/")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: WatcherEventKind, path: &str) -> WatcherChangeEvent {
        WatcherChangeEvent {
            event: kind,
            path: path.to_string(),
        }
    }

    #[test]
    fn shortens_an_absolute_path_to_its_last_two_components() {
        let summary = summarize_changed_files(
            &[event(
                WatcherEventKind::Change,
                "/Users/me/wrk/eve/src/cli/dev/tui/setup-panel.ts",
            )],
            0,
        );
        assert_eq!(summary, "tui/setup-panel.ts changed");
    }

    #[test]
    fn keeps_an_already_short_relative_path_as_is() {
        assert_eq!(
            summarize_changed_files(&[event(WatcherEventKind::Change, "agent/agent.ts")], 0),
            "agent/agent.ts changed"
        );
        assert_eq!(
            summarize_changed_files(&[event(WatcherEventKind::Change, "package.json")], 0),
            "package.json changed"
        );
    }

    #[test]
    fn collapses_duplicate_paths_reported_under_different_events() {
        let summary = summarize_changed_files(
            &[
                event(WatcherEventKind::Add, "agent/tools/lookup.ts"),
                event(WatcherEventKind::Change, "agent/tools/lookup.ts"),
            ],
            0,
        );
        assert_eq!(summary, "tools/lookup.ts changed");
    }

    #[test]
    fn caps_the_path_list_and_folds_the_rest_into_the_watchers_remainder() {
        let events: Vec<WatcherChangeEvent> = (0..5)
            .map(|index| event(WatcherEventKind::Change, &format!("agent/file-{index}.ts")))
            .collect();
        assert_eq!(
            summarize_changed_files(&events, 2),
            "agent/file-0.ts, agent/file-1.ts, agent/file-2.ts +4 more changed"
        );
    }

    #[test]
    fn picks_the_verb_from_the_event_kinds() {
        assert_eq!(
            summarize_changed_files(&[event(WatcherEventKind::Add, "agent/new.ts")], 0),
            "agent/new.ts added"
        );
        assert_eq!(
            summarize_changed_files(&[event(WatcherEventKind::Unlink, "agent/old.ts")], 0),
            "agent/old.ts removed"
        );
        assert_eq!(
            summarize_changed_files(
                &[
                    event(WatcherEventKind::Add, "agent/new.ts"),
                    event(WatcherEventKind::Unlink, "agent/old.ts"),
                ],
                0
            ),
            "agent/new.ts, agent/old.ts changed"
        );
    }

    #[test]
    fn renders_each_lifecycle_phase_as_one_short_clause() {
        assert_eq!(
            format_dev_rebuild_status("agent/agent.ts changed", DevRebuildPhase::Rebuilding),
            "agent/agent.ts changed · rebuilding…"
        );
        assert_eq!(
            format_dev_rebuild_status("agent/agent.ts changed", DevRebuildPhase::Rebuilt),
            "agent/agent.ts changed · rebuilt"
        );
        assert_eq!(
            format_dev_rebuild_status("agent/agent.ts changed", DevRebuildPhase::Reloading),
            "agent/agent.ts changed · reloading server…"
        );
    }

    #[test]
    fn an_empty_batch_of_kinds_vacuously_matches_added() {
        // Mirrors a quirk in eve's own `changeVerb`: `[].every(...)` is vacuously `true` in
        // JavaScript, so an empty kind set satisfies the "every kind is add/addDir" check before
        // it ever reaches the "removed" or "changed" fallbacks.
        assert_eq!(summarize_changed_files(&[], 0), " added");
    }
}
