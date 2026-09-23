//! Port of eve's `internal/nitro/host/dev-watcher-log.ts`: the dev watcher's rebuild log-line
//! grammar.
//!
//! This module owns both sides of the contract: the formatting the dev supervisor uses to print
//! rebuild lifecycle lines, and the parsing the dev TUI uses to condense those lines into one
//! in-place status row. Keeping format and parse in one file is what stops the two from drifting
//! apart. The lines keep eve's `[eve:dev]` prefix (wire names stay `eve`).

use crate::dev_rebuild_status::{WatcherChangeEvent, WatcherEventKind};

/// A rebuild lifecycle update parsed back out of one dev-server log line (eve's
/// `DevRebuildLogUpdate`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DevRebuildLogUpdate {
    /// A batch of changes started a rebuild.
    Rebuilding {
        /// The changes the line listed.
        events: Vec<WatcherChangeEvent>,
        /// How many more changes the line folded into `+N more`.
        more: usize,
    },
    /// The rebuild failed.
    Failed {
        /// The failure message.
        message: String,
    },
    /// The authored artifacts were rebuilt in place.
    Rebuilt,
    /// A structural change is reloading the server.
    Reloading,
}

/// The watcher lists at most this many changes before folding the rest (eve's
/// `MAX_LOGGED_CHANGE_EVENTS`).
const MAX_LOGGED_CHANGE_EVENTS: usize = 6;

/// eve's `AUTHORED_ARTIFACTS_UPDATED_LOG_LINE`.
pub const AUTHORED_ARTIFACTS_UPDATED_LOG_LINE: &str = "[eve:dev] authored artifacts updated.";

/// eve's `STRUCTURAL_RELOAD_LOG_LINE`.
pub const STRUCTURAL_RELOAD_LOG_LINE: &str =
    "[eve:dev] structural change detected, reloading Nitro worker...";

const CHANGE_DETECTED_PREFIX: &str = "[eve:dev] change detected (";
const CHANGE_DETECTED_SUFFIX: &str = "), rebuilding authored artifacts...";

/// The watcher's spelling of a change kind.
#[must_use]
pub fn watcher_event_name(kind: WatcherEventKind) -> &'static str {
    match kind {
        WatcherEventKind::Add => "add",
        WatcherEventKind::AddDir => "addDir",
        WatcherEventKind::Change => "change",
        WatcherEventKind::Unlink => "unlink",
        WatcherEventKind::UnlinkDir => "unlinkDir",
    }
}

/// Reads a change kind back from its spelling; anything unrecognized is a plain change.
#[must_use]
pub fn watcher_event_kind(name: &str) -> WatcherEventKind {
    match name {
        "add" => WatcherEventKind::Add,
        "addDir" => WatcherEventKind::AddDir,
        "unlink" => WatcherEventKind::Unlink,
        "unlinkDir" => WatcherEventKind::UnlinkDir,
        _ => WatcherEventKind::Change,
    }
}

/// eve's `formatChangeDetectedLogLine`: e.g. `[eve:dev] change detected (1 event: change
/// agent/agent.ts), rebuilding authored artifacts...`. Paths inside the app root display relative
/// to it; paths outside it stay absolute.
#[must_use]
pub fn format_change_detected_log_line(app_root: &str, events: &[WatcherChangeEvent]) -> String {
    format!(
        "{CHANGE_DETECTED_PREFIX}{}{CHANGE_DETECTED_SUFFIX}",
        format_change_event_list(app_root, events)
    )
}

/// eve's `formatRebuildFailedLogLine` shape (`[eve:dev] rebuild failed: <message>`).
#[must_use]
pub fn format_rebuild_failed_log_line(message: &str) -> String {
    format!("[eve:dev] rebuild failed: {message}")
}

/// eve's `parseDevRebuildLogLine`: recognizes one rebuild lifecycle line and returns its
/// structured form, or `None` for every other log line.
#[must_use]
pub fn parse_dev_rebuild_log_line(line: &str) -> Option<DevRebuildLogUpdate> {
    if line == AUTHORED_ARTIFACTS_UPDATED_LOG_LINE {
        return Some(DevRebuildLogUpdate::Rebuilt);
    }
    if line == STRUCTURAL_RELOAD_LOG_LINE {
        return Some(DevRebuildLogUpdate::Reloading);
    }
    for prefix in [
        "[eve:dev] rebuild failed: ",
        "[eve:dev] rebuild queue error: ",
    ] {
        if let Some(message) = line.strip_prefix(prefix)
            && !message.is_empty()
        {
            return Some(DevRebuildLogUpdate::Failed {
                message: message.to_string(),
            });
        }
    }
    let list = line
        .strip_prefix(CHANGE_DETECTED_PREFIX)?
        .strip_suffix(CHANGE_DETECTED_SUFFIX)?;
    // `\d+ events?: (.+)`
    let (count, items) = list.split_once(": ")?;
    let (digits, noun) = count.split_once(' ')?;
    if digits.is_empty()
        || !digits.chars().all(|c| c.is_ascii_digit())
        || !matches!(noun, "event" | "events")
        || items.is_empty()
    {
        return None;
    }
    let mut events = Vec::new();
    let mut more = 0usize;
    for item in items.split(", ") {
        if let Some(count) = item
            .strip_prefix('+')
            .and_then(|rest| rest.strip_suffix(" more"))
            && !count.is_empty()
            && count.chars().all(|c| c.is_ascii_digit())
        {
            more += count.parse::<usize>().unwrap_or(0);
            continue;
        }
        let (event, path) = item.split_once(' ')?;
        events.push(WatcherChangeEvent {
            event: watcher_event_kind(event),
            path: path.to_string(),
        });
    }
    if events.is_empty() {
        return None;
    }
    Some(DevRebuildLogUpdate::Rebuilding { events, more })
}

fn format_change_event_list(app_root: &str, events: &[WatcherChangeEvent]) -> String {
    let prefix = format!(
        "{} event{}",
        events.len(),
        if events.len() == 1 { "" } else { "s" }
    );
    let mut displayed: Vec<String> = events
        .iter()
        .take(MAX_LOGGED_CHANGE_EVENTS)
        .map(|event| {
            format!(
                "{} {}",
                watcher_event_name(event.event),
                format_change_event_path(app_root, &event.path)
            )
        })
        .collect();
    let remaining = events.len() - displayed.len();
    if remaining > 0 {
        displayed.push(format!("+{remaining} more"));
    }
    format!("{prefix}: {}", displayed.join(", "))
}

fn format_change_event_path(app_root: &str, changed_path: &str) -> String {
    let root = std::path::Path::new(app_root);
    let path = std::path::Path::new(changed_path);
    let display = match path.strip_prefix(root) {
        Ok(relative) if !relative.as_os_str().is_empty() => relative.to_string_lossy().to_string(),
        _ => changed_path.to_string(),
    };
    display.replace('\\', "/")
}

#[cfg(test)]
mod eve_tests {
    use super::*;

    fn change(path: &str) -> WatcherChangeEvent {
        WatcherChangeEvent {
            event: WatcherEventKind::Change,
            path: path.to_string(),
        }
    }

    /// "displays paths inside the app root relative to it"
    #[test]
    fn displays_paths_inside_the_app_root_relative_to_it() {
        assert_eq!(
            format_change_detected_log_line("/app", &[change("/app/agent/agent.ts")]),
            "[eve:dev] change detected (1 event: change agent/agent.ts), rebuilding authored artifacts..."
        );
    }

    /// "keeps paths outside the app root absolute"
    #[test]
    fn keeps_paths_outside_the_app_root_absolute() {
        let line = format_change_detected_log_line("/app", &[change("/elsewhere/src/prompter.ts")]);
        assert!(line.contains("change /elsewhere/src/prompter.ts"), "{line}");
    }

    /// "caps the displayed list and reports the remainder"
    #[test]
    fn caps_the_displayed_list_and_reports_the_remainder() {
        let events: Vec<_> = (0..8)
            .map(|index| change(&format!("/app/file-{index}.ts")))
            .collect();
        let line = format_change_detected_log_line("/app", &events);
        assert!(line.contains("8 events:"), "{line}");
        assert!(line.contains("+2 more"), "{line}");
    }

    /// "round-trips a single-event line through the formatter"
    #[test]
    fn round_trips_a_single_event_line_through_the_formatter() {
        let line = format_change_detected_log_line("/app", &[change("/app/agent/agent.ts")]);
        assert_eq!(
            parse_dev_rebuild_log_line(&line),
            Some(DevRebuildLogUpdate::Rebuilding {
                events: vec![change("agent/agent.ts")],
                more: 0,
            })
        );
    }

    /// "round-trips a capped multi-event line including the remainder"
    #[test]
    fn round_trips_a_capped_multi_event_line_including_the_remainder() {
        let events: Vec<_> = (0..8)
            .map(|index| change(&format!("/app/file-{index}.ts")))
            .collect();
        match parse_dev_rebuild_log_line(&format_change_detected_log_line("/app", &events)) {
            Some(DevRebuildLogUpdate::Rebuilding { events, more }) => {
                assert_eq!(more, 2);
                assert_eq!(events.len(), 6);
            }
            other => panic!("{other:?}"),
        }
    }

    /// "recognizes the lifecycle outcome lines"
    #[test]
    fn recognizes_the_lifecycle_outcome_lines() {
        assert_eq!(
            parse_dev_rebuild_log_line(AUTHORED_ARTIFACTS_UPDATED_LOG_LINE),
            Some(DevRebuildLogUpdate::Rebuilt)
        );
        assert_eq!(
            parse_dev_rebuild_log_line(STRUCTURAL_RELOAD_LOG_LINE),
            Some(DevRebuildLogUpdate::Reloading)
        );
        assert_eq!(
            parse_dev_rebuild_log_line("[eve:dev] rebuild failed: boom"),
            Some(DevRebuildLogUpdate::Failed {
                message: "boom".into()
            })
        );
        assert_eq!(
            parse_dev_rebuild_log_line("[eve:dev] rebuild queue error: queue boom"),
            Some(DevRebuildLogUpdate::Failed {
                message: "queue boom".into()
            })
        );
    }

    /// "returns undefined for every other log line"
    #[test]
    fn returns_undefined_for_every_other_log_line() {
        assert_eq!(
            parse_dev_rebuild_log_line("weather lookup { city: 'NY' }"),
            None
        );
        assert_eq!(parse_dev_rebuild_log_line(""), None);
    }
}
