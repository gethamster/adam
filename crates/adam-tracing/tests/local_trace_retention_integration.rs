//! 1:1 port of eve's `tracing/local-trace-retention.integration.test.ts`: `prune_local_trace_store`
//! against a real on-disk trace store in a temporary app root, with directory mtimes set to the
//! instant each trace last received a span. No case is adapted.

use std::collections::HashSet;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use adam_tracing::{
    LocalTracePruneReason, LocalTracePruneResult, PruneLocalTraceStoreInput, RetentionBound,
    prune_local_trace_store, resolve_local_trace_schema_directory,
    resolve_local_trace_segments_directory,
};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const HOUR: Duration = Duration::from_secs(60 * 60);

fn now() -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(1_700_000_000_000)
}

fn set_mtime(path: &Path, at: SystemTime) {
    let time = filetime::FileTime::from_system_time(at);
    filetime::set_file_times(path, time, time).unwrap();
}

/// Writes one trace whose segments directory carries `modified_at`.
fn write_trace(app_root: &Path, trace_id: &str, modified_at: SystemTime, segment_bytes: usize) {
    let segments = resolve_local_trace_segments_directory(app_root, trace_id);
    std::fs::create_dir_all(&segments).unwrap();
    std::fs::write(
        segments.join("aaaaaaaaaaaaaaaa.otlp.json"),
        "x".repeat(segment_bytes),
    )
    .unwrap();
    set_mtime(&segments, modified_at);
}

fn list_trace_ids(app_root: &Path) -> Vec<String> {
    let mut ids: Vec<String> = std::fs::read_dir(resolve_local_trace_schema_directory(app_root))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    ids.sort();
    ids
}

struct Prune {
    active: HashSet<String>,
    max_age: RetentionBound<Duration>,
    max_total_bytes: RetentionBound<u64>,
    retain_count: RetentionBound<u32>,
}

impl Default for Prune {
    /// eve's defaults when a bound is not passed.
    fn default() -> Self {
        Self {
            active: HashSet::new(),
            max_age: RetentionBound::Value(adam_tracing::LOCAL_TRACE_MAX_AGE),
            max_total_bytes: RetentionBound::Value(adam_tracing::LOCAL_TRACE_MAX_TOTAL_BYTES),
            retain_count: RetentionBound::Value(adam_tracing::LOCAL_TRACE_RETAIN_COUNT),
        }
    }
}

async fn prune(app_root: &Path, options: Prune) -> LocalTracePruneResult {
    prune_local_trace_store(PruneLocalTraceStoreInput {
        app_root,
        active_trace_ids: &options.active,
        max_age: options.max_age,
        max_total_bytes: options.max_total_bytes,
        retain_count: options.retain_count,
        now: now(),
    })
    .await
}

fn active(ids: &[&str]) -> HashSet<String> {
    ids.iter().map(|id| (*id).to_string()).collect()
}

#[tokio::test]
async fn treats_a_missing_store_as_a_no_op() {
    let root = tempfile::tempdir().unwrap();
    let result = prune(root.path(), Prune::default()).await;
    assert_eq!(result.reclaimed_bytes, 0);
    assert_eq!(result.removed_traces, 0);
}

#[tokio::test]
async fn evicts_traces_past_the_age_bound() {
    let root = tempfile::tempdir().unwrap();
    write_trace(root.path(), "old", now() - 30 * DAY, 8);
    write_trace(root.path(), "recent", now() - DAY, 8);
    let result = prune(
        root.path(),
        Prune {
            max_age: RetentionBound::Value(7 * DAY),
            retain_count: RetentionBound::Value(1),
            ..Prune::default()
        },
    )
    .await;
    assert_eq!(result.removed_traces, 1);
    assert!(result.reasons.contains(&LocalTracePruneReason::MaxAge));
    assert_eq!(list_trace_ids(root.path()), ["recent"]);
}

#[tokio::test]
async fn keeps_the_newest_traces_even_when_every_one_is_past_the_age_bound() {
    let root = tempfile::tempdir().unwrap();
    for index in 0..4u32 {
        write_trace(
            root.path(),
            &format!("trace-{index}"),
            now() - (30 + index) * DAY,
            8,
        );
    }
    prune(
        root.path(),
        Prune {
            max_age: RetentionBound::Value(7 * DAY),
            retain_count: RetentionBound::Value(2),
            ..Prune::default()
        },
    )
    .await;
    assert_eq!(list_trace_ids(root.path()), ["trace-0", "trace-1"]);
}

#[tokio::test]
async fn evicts_oldest_first_under_the_size_budget_without_breaching_the_floor() {
    let root = tempfile::tempdir().unwrap();
    for index in 0..4u32 {
        write_trace(
            root.path(),
            &format!("trace-{index}"),
            now() - HOUR - Duration::from_secs(u64::from(index)),
            1_000,
        );
    }
    let result = prune(
        root.path(),
        Prune {
            max_age: RetentionBound::Off,
            max_total_bytes: RetentionBound::Value(1_500),
            retain_count: RetentionBound::Value(2),
            ..Prune::default()
        },
    )
    .await;
    assert!(
        result
            .reasons
            .contains(&LocalTracePruneReason::MaxTotalBytes)
    );
    // The budget wants one trace; the floor guarantees two.
    assert_eq!(list_trace_ids(root.path()), ["trace-0", "trace-1"]);
}

#[tokio::test]
async fn never_evicts_a_trace_whose_session_is_still_open() {
    let root = tempfile::tempdir().unwrap();
    write_trace(root.path(), "live", now() - 90 * DAY, 8);
    write_trace(root.path(), "finished", now() - 91 * DAY, 8);
    prune(
        root.path(),
        Prune {
            active: active(&["live"]),
            max_age: RetentionBound::Value(Duration::ZERO),
            max_total_bytes: RetentionBound::Value(0),
            retain_count: RetentionBound::Value(0),
        },
    )
    .await;
    assert_eq!(list_trace_ids(root.path()), ["live"]);
}

#[tokio::test]
async fn reaps_temp_files_abandoned_by_a_killed_writer() {
    let root = tempfile::tempdir().unwrap();
    write_trace(root.path(), "current", now(), 8);
    let segments = resolve_local_trace_segments_directory(root.path(), "current");
    let abandoned = segments.join("bbbbbbbbbbbbbbbb.otlp.json.tmp-123-abc");
    std::fs::write(&abandoned, "orphan").unwrap();
    set_mtime(&abandoned, now() - HOUR);
    prune(root.path(), Prune::default()).await;
    let names: Vec<String> = std::fs::read_dir(&segments)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, ["aaaaaaaaaaaaaaaa.otlp.json"]);
}

#[tokio::test]
async fn leaves_a_temp_file_alone_while_its_atomic_write_is_still_in_flight() {
    let root = tempfile::tempdir().unwrap();
    write_trace(root.path(), "current", now(), 8);
    let segments = resolve_local_trace_segments_directory(root.path(), "current");
    let in_flight = segments.join("cccccccccccccccc.otlp.json.tmp-123-abc");
    std::fs::write(&in_flight, "half-written").unwrap();
    set_mtime(&in_flight, now());
    prune(
        root.path(),
        Prune {
            active: active(&["current"]),
            ..Prune::default()
        },
    )
    .await;
    assert!(in_flight.exists());
}

#[tokio::test]
async fn bounds_a_trace_directory_that_never_grew_a_segments_directory() {
    let root = tempfile::tempdir().unwrap();
    let partial = resolve_local_trace_schema_directory(root.path()).join("partial");
    std::fs::create_dir_all(&partial).unwrap();
    set_mtime(&partial, now() - 30 * DAY);
    prune(
        root.path(),
        Prune {
            max_age: RetentionBound::Value(7 * DAY),
            retain_count: RetentionBound::Value(0),
            ..Prune::default()
        },
    )
    .await;
    assert!(!partial.exists());
}

#[tokio::test]
async fn keeps_sweeping_when_stray_files_sit_where_directories_are_expected() {
    let root = tempfile::tempdir().unwrap();
    write_trace(root.path(), "old", now() - 30 * DAY, 8);
    let schema = resolve_local_trace_schema_directory(root.path());
    // Finder leaves these behind in any browsed directory; a sweep that failed on one would
    // stop bounding the store forever.
    std::fs::write(schema.join(".DS_Store"), "junk").unwrap();
    let occupied = schema.join("occupied");
    std::fs::create_dir_all(&occupied).unwrap();
    let stray = occupied.join("segments");
    std::fs::write(&stray, "not a directory").unwrap();
    set_mtime(&stray, now() - 30 * DAY);
    set_mtime(&occupied, now() - 30 * DAY);
    let result = prune(
        root.path(),
        Prune {
            max_age: RetentionBound::Value(7 * DAY),
            retain_count: RetentionBound::Value(0),
            ..Prune::default()
        },
    )
    .await;
    // Both aged-out entries go, and the stray file is simply not a trace.
    assert_eq!(result.removed_traces, 2);
    assert_eq!(list_trace_ids(root.path()), [".DS_Store"]);
}

#[tokio::test]
async fn never_evicts_a_trace_written_inside_the_quiescence_window() {
    let root = tempfile::tempdir().unwrap();
    // Another dev worker could still be writing this one: liveness is tracked per process, so
    // recency is the only cross-process signal.
    write_trace(root.path(), "draining", now() - Duration::from_secs(1), 8);
    write_trace(root.path(), "settled", now() - HOUR, 8);
    prune(
        root.path(),
        Prune {
            max_age: RetentionBound::Value(Duration::ZERO),
            max_total_bytes: RetentionBound::Value(0),
            retain_count: RetentionBound::Value(0),
            ..Prune::default()
        },
    )
    .await;
    assert_eq!(list_trace_ids(root.path()), ["draining"]);
}

#[tokio::test]
async fn counts_temp_files_left_behind_toward_the_size_budget() {
    let root = tempfile::tempdir().unwrap();
    write_trace(root.path(), "bloated", now() - HOUR, 10);
    let segments = resolve_local_trace_segments_directory(root.path(), "bloated");
    // Recent enough to survive reaping, so its bytes must still be counted.
    let temp = segments.join("dddddddddddddddd.otlp.json.tmp-1-a");
    std::fs::write(&temp, "x".repeat(5_000)).unwrap();
    set_mtime(&temp, now());
    // Writing into the directory bumped its mtime; restore the settled age.
    set_mtime(&segments, now() - HOUR);
    let result = prune(
        root.path(),
        Prune {
            max_age: RetentionBound::Off,
            max_total_bytes: RetentionBound::Value(1_000),
            retain_count: RetentionBound::Value(0),
            ..Prune::default()
        },
    )
    .await;
    assert_eq!(
        result.reasons,
        HashSet::from([LocalTracePruneReason::MaxTotalBytes])
    );
    assert!(result.reclaimed_bytes > 5_000, "{}", result.reclaimed_bytes);
    assert!(list_trace_ids(root.path()).is_empty());
}
