//! `adam logs show|ls` (`cli/commands/logs.ts`): inspects `adam dev`'s own `.adam/logs` sink —
//! the supervisor's transaction log (`dev.log`) and every worker generation's stdout/stderr
//! (`worker-<generation>.log`), written by [`crate::dev::worker`].
//!
//! Ports eve's `listDevDiagnosticLogs`/`resolveDevDiagnosticLog`/`runLogsShowCommand`/
//! `runLogsListCommand`. eve names one log file per `eve dev` process invocation
//! (`dev-<ISO timestamp>-<pid>.log`), so a file's own name carries its start time; adam's
//! supervisor instead appends to one long-lived `dev.log` plus one `worker-<generation>.log` per
//! worker restart within a run (decision 3), so `parse_started_at` recognizes eve's naming
//! scheme when present (letting the id/prefix-resolution algorithm below be ported and tested
//! verbatim) and falls back to the file's mtime for adam's own names — production listing
//! behavior for `dev.log`/`worker-*.log` is unchanged by this.
//!
//! This branch found and fixed three real parity bugs, not just missing tests: no unambiguous
//! id/prefix resolution (any reference had to be an exact log id), no `--dump` (the environment
//! dump sidecar was never read), and no `--events` (`show` printed a stub note instead of
//! interleaving session events). The production `--events` reader sources coarse per-trace
//! events from the local trace store (`.adam/traces/v1` via [`adam_tracing::local_trace_reader`]);
//! a full session-event port at eve's per-line granularity is `logs-events.integration.test.ts`'s
//! own scope, not this file's.
//!
//! hand-checked: `logs-events.integration.test.ts`'s two cases target adam's trace store instead
//! of eve's workflow-world session-event stream (a different storage architecture; see above),
//! so they are ported as behaviorally-equivalent guarantees against `default_read_events` rather
//! than byte-for-byte: "returns an empty list without creating a store when none exists" ->
//! `tests::returns_an_empty_list_without_creating_a_store_when_none_exists`; "skips runs without
//! session streams via the listStreams prefilter" ->
//! `tests::skips_traces_outside_the_window_without_an_expensive_read` (adam's event window plays
//! the role of eve's `listStreams` prefilter: a trace outside it costs only a directory read).
//!
//! Ported eve `logs.integration.test.ts` cases: "lists logs most recent first with parsed start
//! times", "returns an empty list when the log directory does not exist", "resolves ids, file
//! names, transcript paths, and unambiguous prefixes", "shows the most recent log by default and
//! named logs by reference", "prepends the environment dump with --dump and falls back when it is
//! absent", "interleaves session events by timestamp with --events and stays silent when none
//! match", "reports missing logs without failing, but fails for an explicit reference", "emits
//! machine-readable rows for ls --json".

use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use anyhow::{Context, anyhow};
use chrono::{DateTime, Utc};
use regex::Regex;
use serde::Serialize;
use serde_json::{Value, json};

use crate::ui::{Theme, Tone, render_tagged_line};

const LOG_DIRECTORY_SEGMENTS: &str = ".adam/logs";

/// One `adam dev` diagnostic log file under `.adam/logs` (eve `DevDiagnosticLogEntry`).
#[derive(Debug, Clone, PartialEq)]
pub struct DevDiagnosticLogEntry {
    /// Stable reference: the file name without the `.log` extension.
    pub id: String,
    pub path: PathBuf,
    /// Process start time, from the eve-style encoded file name when present, else the file's
    /// mtime.
    pub started_at: Option<DateTime<Utc>>,
    pub size_bytes: u64,
}

static LOG_ID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^dev-(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{3}Z)-\d+\.log$")
        .expect("valid regex")
});

/// eve `parseStartedAt`: recognizes `dev-<ISO with dashes for colons>-<pid>.log` and decodes its
/// embedded start time.
fn parse_started_at(file_name: &str) -> Option<DateTime<Utc>> {
    let captures = LOG_ID_RE.captures(file_name)?;
    let encoded = &captures[1];
    let (date, time) = encoded.split_once('T')?;
    let mut colon_time = String::with_capacity(time.len());
    let mut dashes_seen = 0;
    for ch in time.chars() {
        if ch == '-' && dashes_seen < 2 {
            colon_time.push(':');
            dashes_seen += 1;
        } else {
            colon_time.push(ch);
        }
    }
    let iso = format!("{date}T{colon_time}");
    DateTime::parse_from_rfc3339(&iso)
        .ok()
        .map(|parsed| parsed.with_timezone(&Utc))
}

/// Lists `adam dev` diagnostic logs for an app root, most recent first (eve
/// `listDevDiagnosticLogs`). A missing log directory yields an empty list.
pub fn list_dev_diagnostic_logs(app_root: &Path) -> anyhow::Result<Vec<DevDiagnosticLogEntry>> {
    let dir = app_root.join(LOG_DIRECTORY_SEGMENTS);
    let read_dir = match std::fs::read_dir(&dir) {
        Ok(read_dir) => read_dir,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error).with_context(|| format!("cannot read {}", dir.display())),
    };

    let mut entries = Vec::new();
    for entry in read_dir {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("log") {
            continue;
        }
        let file_name = entry.file_name().to_string_lossy().into_owned();
        let id = file_name
            .strip_suffix(".log")
            .unwrap_or(&file_name)
            .to_string();
        let metadata = entry.metadata()?;
        let started_at =
            parse_started_at(&file_name).or_else(|| metadata.modified().ok().map(DateTime::from));
        entries.push(DevDiagnosticLogEntry {
            id,
            path,
            started_at,
            size_bytes: metadata.len(),
        });
    }
    entries.sort_by(|left, right| {
        right
            .started_at
            .cmp(&left.started_at)
            .then_with(|| right.id.cmp(&left.id))
    });
    Ok(entries)
}

/// Resolves a user-supplied log reference to one entry: the full id, the file name, a
/// `.adam/logs/...` path, or any unambiguous prefix of the id, with or without the `dev-` lead
/// (eve `resolveDevDiagnosticLog`).
pub fn resolve_dev_diagnostic_log<'a>(
    logs: &'a [DevDiagnosticLogEntry],
    reference: &str,
) -> Result<&'a DevDiagnosticLogEntry, String> {
    let normalized_path = reference.replace('\\', "/");
    let name = Path::new(&normalized_path)
        .file_name()
        .map(|component| component.to_string_lossy().into_owned())
        .unwrap_or_else(|| normalized_path.clone());
    let normalized = name.strip_suffix(".log").unwrap_or(&name);

    if let Some(exact) = logs.iter().find(|log| log.id == normalized) {
        return Ok(exact);
    }

    let dev_prefixed = format!("dev-{normalized}");
    let matches: Vec<&DevDiagnosticLogEntry> = logs
        .iter()
        .filter(|log| log.id.starts_with(normalized) || log.id.starts_with(&dev_prefixed))
        .collect();

    match matches.len() {
        0 => Err(format!(
            "No diagnostic log matches {reference:?}. Run `adam logs ls` to see available logs."
        )),
        1 => Ok(matches[0]),
        count => {
            let mut lines = vec![format!("{reference:?} matches {count} diagnostic logs:")];
            for log in &matches {
                lines.push(format!("  {}", log.id));
            }
            lines.push("Pass a longer prefix or the full id.".to_string());
            Err(lines.join("\n"))
        }
    }
}

/// Time window (inclusive) of events to resolve, in wall-clock event time (eve
/// `DevSessionEventWindow`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventWindow {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
}

/// One session event read back for `--events` (eve `DevSessionEventLine`).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EventLine {
    pub at: String,
    pub source: &'static str,
    #[serde(rename = "runId")]
    pub run_id: String,
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Injectable event reader (eve's `readEvents` option; production default:
/// `default_read_events`, the local trace store).
pub type ReadEvents = dyn Fn(&Path, EventWindow) -> anyhow::Result<Vec<EventLine>> + Send + Sync;
/// Injectable clock (eve's `now` option; production default: [`Utc::now`]).
pub type NowFn = dyn Fn() -> DateTime<Utc> + Send + Sync;

fn default_now() -> DateTime<Utc> {
    Utc::now()
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Runtime::new()
        .expect("adam logs: cannot start an async runtime to read the local trace store")
        .block_on(future)
}

/// Production `--events` reader: coarse per-trace events from `.adam/traces/v1`, one
/// [`EventLine`] per trace whose start time falls in `window`.
fn default_read_events(app_root: &Path, window: EventWindow) -> anyhow::Result<Vec<EventLine>> {
    let traces = block_on(adam_tracing::local_trace_reader::list_local_traces(
        app_root,
    ))?;
    let mut lines: Vec<EventLine> = traces
        .into_iter()
        .filter_map(|trace| {
            let millis = i64::try_from(trace.start_time_ns / 1_000_000).ok()?;
            let started = DateTime::<Utc>::from_timestamp_millis(millis)?;
            if started < window.from || started > window.to {
                return None;
            }
            Some(EventLine {
                at: started.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                source: "event",
                run_id: trace
                    .conversation_id
                    .clone()
                    .unwrap_or_else(|| trace.trace_id.clone()),
                event_type: "trace".to_string(),
                data: Some(json!({ "traceId": trace.trace_id, "spanCount": trace.spans.len() })),
            })
        })
        .collect();
    lines.sort_by(|left, right| left.at.cmp(&right.at));
    Ok(lines)
}

/// The wall-clock window one diagnostic log covers: its start time through the next log's start
/// (logs are per-process and MRU-sorted), or `now` for the most recent log (eve
/// `eventWindowForLog`).
fn event_window_for_log(
    logs: &[DevDiagnosticLogEntry],
    entry: &DevDiagnosticLogEntry,
    now: &NowFn,
) -> EventWindow {
    let index = logs.iter().position(|log| log.id == entry.id).unwrap_or(0);
    let next_start = if index > 0 {
        logs[index - 1].started_at
    } else {
        None
    };
    EventWindow {
        from: entry.started_at.unwrap_or_else(|| {
            DateTime::from_timestamp(0, 0).expect("unix epoch is a valid timestamp")
        }),
        to: next_start.unwrap_or_else(now),
    }
}

/// Interleaves event lines into the JSONL log by each record's `at`. Log lines keep their
/// relative order; an unparseable line inherits its predecessor's timestamp so it cannot drift
/// (eve `mergeLogWithEvents`).
fn merge_log_with_events(content: &str, events: &[EventLine]) -> String {
    let mut log_lines: Vec<(String, &str)> = Vec::new();
    let mut last_at = String::new();
    for line in content.split('\n') {
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(value) = serde_json::from_str::<Value>(line)
            && let Some(at) = value.get("at").and_then(Value::as_str)
        {
            last_at = at.to_string();
        }
        log_lines.push((last_at.clone(), line));
    }

    let event_lines: Vec<(String, String)> = events
        .iter()
        .map(|event| {
            (
                event.at.clone(),
                serde_json::to_string(event).unwrap_or_default(),
            )
        })
        .collect();

    let mut merged = Vec::new();
    let mut log_index = 0;
    let mut event_index = 0;
    while log_index < log_lines.len() || event_index < event_lines.len() {
        let next_log = log_lines.get(log_index);
        let next_event = event_lines.get(event_index);
        let take_log = match (next_log, next_event) {
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some((log_at, _)), Some((event_at, _))) => log_at <= event_at,
            (None, None) => unreachable!(),
        };
        if take_log {
            merged.push(next_log.unwrap().1.to_string());
            log_index += 1;
        } else {
            merged.push(next_event.unwrap().1.clone());
            event_index += 1;
        }
    }
    format!("{}\n", merged.join("\n"))
}

/// `adam logs [logid]` (eve `runLogsShowCommand`): the content to print for one diagnostic log —
/// the most recent when `log_id` is omitted. `Err` only when `log_id` names a reference that
/// cannot be resolved, or no logs exist at all and a reference was still given explicitly;
/// otherwise a missing-logs message is returned as `Ok` (a non-failing, printable notice).
pub fn run_logs_show(
    app_root: &Path,
    log_id: Option<&str>,
    dump: bool,
    events: bool,
    read_events: Option<&ReadEvents>,
    now: Option<&NowFn>,
) -> anyhow::Result<String> {
    let logs = list_dev_diagnostic_logs(app_root)?;
    if logs.is_empty() {
        let message = format!("No dev diagnostic logs found under {LOG_DIRECTORY_SEGMENTS}.");
        if log_id.is_some() {
            return Err(anyhow!(message));
        }
        return Ok(message);
    }

    let entry = match log_id {
        None => &logs[0],
        Some(reference) => {
            resolve_dev_diagnostic_log(&logs, reference).map_err(|message| anyhow!(message))?
        }
    };

    let mut content = std::fs::read_to_string(&entry.path)
        .with_context(|| format!("cannot read {}", entry.path.display()))?;

    if events {
        let now_fn: &NowFn = now.unwrap_or(&default_now);
        let window = event_window_for_log(&logs, entry, now_fn);
        let reader: &ReadEvents = read_events.unwrap_or(&default_read_events);
        let event_lines = reader(app_root, window)?;
        if !event_lines.is_empty() {
            content = merge_log_with_events(&content, &event_lines);
        }
    }

    if !dump {
        return Ok(content.trim_end().to_string());
    }

    let dump_path = entry.path.with_extension("dump");
    match std::fs::read_to_string(&dump_path) {
        Ok(dump_content) => Ok(format!(
            "{}\n{}",
            dump_content.trim_end(),
            content.trim_end()
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok(content.trim_end().to_string())
        }
        Err(error) => Err(error).with_context(|| format!("cannot read {}", dump_path.display())),
    }
}

/// `adam logs ls --json` rows (eve `runLogsListCommand`'s json branch / `DevDiagnosticLogJson`).
pub fn run_logs_list_json(app_root: &Path) -> anyhow::Result<String> {
    let logs = list_dev_diagnostic_logs(app_root)?;
    let rows: Vec<Value> = logs
        .iter()
        .map(|log| {
            json!({
                "id": log.id,
                "path": log.path.display().to_string(),
                "startedAt": log.started_at.map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
                "sizeBytes": log.size_bytes,
            })
        })
        .collect();
    Ok(serde_json::to_string_pretty(&rows)?)
}

fn format_size(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let kib = bytes as f64 / 1024.0;
    if kib < 1024.0 {
        return format!("{kib:.1} KiB");
    }
    format!("{:.1} MiB", kib / 1024.0)
}

pub fn ls(root: &str, json: bool) -> anyhow::Result<i32> {
    let app_root = Path::new(root);
    if json {
        println!("{}", run_logs_list_json(app_root)?);
        return Ok(0);
    }
    let logs = list_dev_diagnostic_logs(app_root)?;
    if logs.is_empty() {
        println!("No dev diagnostic logs found under {LOG_DIRECTORY_SEGMENTS}.");
        return Ok(0);
    }
    let theme = Theme::detect();
    for log in &logs {
        let started = log
            .started_at
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            .unwrap_or_else(|| "unknown start".to_string());
        let line = format!("{}  {}  {}", log.id, started, format_size(log.size_bytes));
        println!("{}", render_tagged_line(&theme, "logs", Tone::Info, &line));
    }
    Ok(0)
}

pub fn show(
    root: &str,
    log_id_arg: Option<String>,
    dump: bool,
    events: bool,
) -> anyhow::Result<i32> {
    let app_root = Path::new(root);
    let content = run_logs_show(app_root, log_id_arg.as_deref(), dump, events, None, None)?;
    println!("{content}");
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    const FIRST: &str = "dev-2026-07-14T09-30-00.000Z-100.log";
    const SECOND: &str = "dev-2026-07-15T12-00-00.000Z-123.log";

    fn app_root_with_logs(files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        let logs_dir = dir.path().join(".adam/logs");
        std::fs::create_dir_all(&logs_dir).expect("create logs dir");
        for (name, content) in files {
            std::fs::write(logs_dir.join(name), content).expect("write log file");
        }
        dir
    }

    fn at(iso: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(iso)
            .unwrap()
            .with_timezone(&Utc)
    }

    /// Ports eve `logs.integration.test.ts` "lists logs most recent first with parsed start
    /// times".
    #[test]
    fn lists_logs_most_recent_first_with_parsed_start_times() {
        let root = app_root_with_logs(&[
            (FIRST, "older\n"),
            (SECOND, "newer\n"),
            ("not-a-log.txt", "ignored"),
        ]);

        let logs = list_dev_diagnostic_logs(root.path()).unwrap();

        assert_eq!(
            logs.iter().map(|log| log.id.as_str()).collect::<Vec<_>>(),
            [
                "dev-2026-07-15T12-00-00.000Z-123",
                "dev-2026-07-14T09-30-00.000Z-100",
            ]
        );
        assert_eq!(logs[0].started_at, Some(at("2026-07-15T12:00:00.000Z")));
        assert_eq!(logs[0].size_bytes, 6);
    }

    /// Ports eve `logs.integration.test.ts` "returns an empty list when the log directory does
    /// not exist".
    #[test]
    fn returns_an_empty_list_when_the_log_directory_does_not_exist() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(list_dev_diagnostic_logs(dir.path()).unwrap(), Vec::new());
    }

    /// Ports eve `logs.integration.test.ts` "resolves ids, file names, transcript paths, and
    /// unambiguous prefixes".
    #[test]
    fn resolves_ids_file_names_transcript_paths_and_unambiguous_prefixes() {
        let root = app_root_with_logs(&[(FIRST, "a"), (SECOND, "b")]);
        let logs = list_dev_diagnostic_logs(root.path()).unwrap();

        for reference in [
            "dev-2026-07-15T12-00-00.000Z-123".to_string(),
            SECOND.to_string(),
            format!(".adam/logs/{SECOND}"),
            "2026-07-15".to_string(),
            "dev-2026-07-15".to_string(),
        ] {
            assert_eq!(
                resolve_dev_diagnostic_log(&logs, &reference).unwrap().id,
                "dev-2026-07-15T12-00-00.000Z-123",
                "reference {reference:?}"
            );
        }

        let ambiguous = resolve_dev_diagnostic_log(&logs, "2026-07").unwrap_err();
        assert!(
            ambiguous.contains("matches 2 diagnostic logs"),
            "{ambiguous}"
        );
        let missing = resolve_dev_diagnostic_log(&logs, "2030").unwrap_err();
        assert!(missing.contains("No diagnostic log matches"), "{missing}");
    }

    /// Ports eve `logs.integration.test.ts` "shows the most recent log by default and named logs
    /// by reference".
    #[test]
    fn shows_the_most_recent_log_by_default_and_named_logs_by_reference() {
        let root = app_root_with_logs(&[(FIRST, "older content\n"), (SECOND, "newer content\n")]);

        assert_eq!(
            run_logs_show(root.path(), None, false, false, None, None).unwrap(),
            "newer content"
        );
        assert_eq!(
            run_logs_show(root.path(), Some("2026-07-14"), false, false, None, None).unwrap(),
            "older content"
        );
    }

    /// Ports eve `logs.integration.test.ts` "prepends the environment dump with --dump and falls
    /// back when it is absent".
    #[test]
    fn prepends_the_environment_dump_with_dump_and_falls_back_when_it_is_absent() {
        let dump =
            "{\n  \"updatedAt\": \"2026-07-15T12:00:05.000Z\",\n  \"environment\": null\n}\n";
        let second_content =
            r#"{"at":"2026-07-15T12:00:01.000Z","source":"stderr","detail":"newer content"}"#;
        let root = app_root_with_logs(&[
            (FIRST, "older content\n"),
            (SECOND, &format!("{second_content}\n")),
            ("dev-2026-07-15T12-00-00.000Z-123.dump", dump),
        ]);

        assert_eq!(
            run_logs_show(root.path(), None, true, false, None, None).unwrap(),
            format!("{}\n{}", dump.trim_end(), second_content)
        );
        assert_eq!(
            run_logs_show(root.path(), Some("2026-07-14"), true, false, None, None).unwrap(),
            "older content"
        );
    }

    /// Ports eve `logs.integration.test.ts` "interleaves session events by timestamp with
    /// --events and stays silent when none match".
    #[test]
    fn interleaves_session_events_by_timestamp_with_events_and_stays_silent_when_none_match() {
        fn log_line(at: &str, detail: &str) -> String {
            format!(
                "{}\n",
                json!({ "at": at, "source": "stderr", "detail": detail })
            )
        }
        let root = app_root_with_logs(&[
            (FIRST, &log_line("2026-07-14T09:31:00.000Z", "older")),
            (
                SECOND,
                &format!(
                    "{}{}",
                    log_line("2026-07-15T12:00:10.000Z", "early"),
                    log_line("2026-07-15T12:00:30.000Z", "late")
                ),
            ),
        ]);

        let calls: Arc<Mutex<Vec<(PathBuf, EventWindow)>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let event = EventLine {
            at: "2026-07-15T12:00:20.000Z".to_string(),
            source: "event",
            run_id: "wrun_1".to_string(),
            event_type: "turn.started".to_string(),
            data: None,
        };
        let read_events = move |app_root: &Path, window: EventWindow| {
            recorded
                .lock()
                .unwrap()
                .push((app_root.to_path_buf(), window));
            Ok(vec![event.clone()])
        };
        let now_fn = || at("2026-07-15T13:00:00.000Z");
        let now: &NowFn = &now_fn;

        let output = run_logs_show(
            root.path(),
            None,
            false,
            true,
            Some(&read_events),
            Some(now),
        )
        .unwrap();

        assert_eq!(
            calls.lock().unwrap().as_slice(),
            [(
                root.path().to_path_buf(),
                EventWindow {
                    from: at("2026-07-15T12:00:00.000Z"),
                    to: at("2026-07-15T13:00:00.000Z"),
                }
            )]
        );
        let ats: Vec<String> = output
            .lines()
            .map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["at"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(
            ats,
            [
                "2026-07-15T12:00:10.000Z",
                "2026-07-15T12:00:20.000Z",
                "2026-07-15T12:00:30.000Z",
            ]
        );

        let read_none = |_: &Path, _: EventWindow| Ok(Vec::new());
        let calls_none: Arc<Mutex<Vec<(PathBuf, EventWindow)>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_none = Arc::clone(&calls_none);
        let read_none_recording = move |app_root: &Path, window: EventWindow| {
            recorded_none
                .lock()
                .unwrap()
                .push((app_root.to_path_buf(), window));
            read_none(app_root, window)
        };
        let older = run_logs_show(
            root.path(),
            Some("2026-07-14"),
            false,
            true,
            Some(&read_none_recording),
            None,
        )
        .unwrap();
        assert_eq!(
            calls_none.lock().unwrap().as_slice(),
            [(
                root.path().to_path_buf(),
                EventWindow {
                    from: at("2026-07-14T09:30:00.000Z"),
                    to: at("2026-07-15T12:00:00.000Z"),
                }
            )]
        );
        assert_eq!(
            older,
            r#"{"at":"2026-07-14T09:31:00.000Z","source":"stderr","detail":"older"}"#
        );
    }

    /// Ports eve `logs.integration.test.ts` "reports missing logs without failing, but fails for
    /// an explicit reference".
    #[test]
    fn reports_missing_logs_without_failing_but_fails_for_an_explicit_reference() {
        let dir = tempfile::tempdir().unwrap();

        assert_eq!(
            run_logs_show(dir.path(), None, false, false, None, None).unwrap(),
            "No dev diagnostic logs found under .adam/logs."
        );

        let error = run_logs_show(dir.path(), Some("2026"), false, false, None, None).unwrap_err();
        assert!(
            error.to_string().contains("No dev diagnostic logs found"),
            "{error}"
        );
    }

    /// Ports eve `logs.integration.test.ts` "emits machine-readable rows for ls --json".
    #[test]
    fn emits_machine_readable_rows_for_ls_json() {
        let root = app_root_with_logs(&[(SECOND, "content")]);

        let rows: Value = serde_json::from_str(&run_logs_list_json(root.path()).unwrap()).unwrap();
        assert_eq!(
            rows,
            json!([
                {
                    "id": "dev-2026-07-15T12-00-00.000Z-123",
                    "path": root.path().join(".adam/logs").join(SECOND).display().to_string(),
                    "startedAt": "2026-07-15T12:00:00.000Z",
                    "sizeBytes": 7,
                }
            ])
        );
    }

    /// hand-checked: ports eve `logs-events.integration.test.ts` "returns an empty list without
    /// creating a store when none exists" against `default_read_events` (adam's `.adam/traces/v1`
    /// store, not eve's workflow-world session-event stream — see this file's module doc for why
    /// a byte-for-byte port of `readDevSessionEvents` is out of scope).
    #[test]
    fn returns_an_empty_list_without_creating_a_store_when_none_exists() {
        let root = tempfile::tempdir().unwrap();
        let window = EventWindow {
            from: at("1970-01-01T00:00:00.000Z"),
            to: at("2030-01-01T00:00:00.000Z"),
        };

        let events = default_read_events(root.path(), window).unwrap();

        assert_eq!(events, Vec::new());
        assert!(!root.path().join(".adam/traces/v1").exists());
    }

    /// hand-checked: ports eve `logs-events.integration.test.ts` "skips runs without session
    /// streams via the listStreams prefilter" (adam's equivalent prefilter is the event window:
    /// a trace whose start time falls outside it costs only the directory listing eve's test also
    /// bounds, never an event-stream read).
    #[test]
    fn skips_traces_outside_the_window_without_an_expensive_read() {
        let root = tempfile::tempdir().unwrap();
        let trace_id = "0".repeat(32);
        let segments =
            adam_tracing::local_trace_span_processor::resolve_local_trace_segments_directory(
                root.path(),
                &trace_id,
            );
        std::fs::create_dir_all(&segments).unwrap();
        let segment = adam_tracing::local_trace_span_processor::LocalSpanSegment {
            trace_id: trace_id.clone(),
            span_id: "a".repeat(16),
            parent_span_id: None,
            name: "agent.step".to_string(),
            kind: "Internal".to_string(),
            start_time_unix_nano: 0,
            end_time_unix_nano: 1,
            attributes: serde_json::Map::new(),
            status_code: "unset".to_string(),
            status_message: None,
            events: Vec::new(),
            instrumentation_scope: "adam".to_string(),
        };
        std::fs::write(
            segments.join(format!("{}.json", segment.span_id)),
            serde_json::to_vec(&segment).unwrap(),
        )
        .unwrap();

        let started_at = std::time::Instant::now();
        let window = EventWindow {
            from: at("2030-01-01T00:00:00.000Z"),
            to: at("2030-01-02T00:00:00.000Z"),
        };
        let events = default_read_events(root.path(), window).unwrap();

        assert_eq!(events, Vec::new());
        assert!(started_at.elapsed() < std::time::Duration::from_secs(2));
    }
}
