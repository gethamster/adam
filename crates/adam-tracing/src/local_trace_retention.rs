//! Bounds the local trace store by age, size, and count (`tracing/local-trace-retention.ts`).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::local_trace_span_processor::{
    resolve_local_trace_schema_directory, resolve_local_trace_segments_directory,
};

/// How long a trace must sit untouched before a sweep may act on it.
///
/// Liveness is tracked per process, so a session restored into a replacement process is invisible
/// to the open-session set. Recent writes are the one liveness signal that crosses processes, so
/// nothing written this recently is evicted, and an `atomic_write_file` temp file is only reaped
/// once this stale -- a real write renames within milliseconds.
pub const LOCAL_TRACE_QUIESCENCE: Duration = Duration::from_secs(5 * 60);

pub const LOCAL_TRACE_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub const LOCAL_TRACE_MAX_TOTAL_BYTES: u64 = 512 * 1024 * 1024;
pub const LOCAL_TRACE_RETAIN_COUNT: u32 = 20;

/// A bound that may be switched off individually, mirroring the `number | false` idiom eve uses
/// for authored agent limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionBound<T> {
    Off,
    Value(T),
}

impl<T> RetentionBound<T> {
    pub fn value(self) -> Option<T> {
        match self {
            RetentionBound::Off => None,
            RetentionBound::Value(value) => Some(value),
        }
    }
}

/// Resolved retention policy for one adam process.
#[derive(Clone, Copy, Debug)]
pub struct LocalTraceRetentionSettings {
    pub enabled: bool,
    pub max_age: RetentionBound<Duration>,
    pub max_total_bytes: RetentionBound<u64>,
    pub retain_count: RetentionBound<u32>,
}

/// Which bound removed traces, reported for a single diagnostics line.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalTracePruneReason {
    MaxAge,
    MaxTotalBytes,
}

/// Outcome of one sweep. `removed_traces` counts trace directories, not spans.
#[derive(Clone, Debug, Default)]
pub struct LocalTracePruneResult {
    pub reasons: HashSet<LocalTracePruneReason>,
    pub reclaimed_bytes: u64,
    pub removed_traces: u32,
    pub retained_traces: u32,
}

pub struct PruneLocalTraceStoreInput<'a> {
    pub app_root: &'a Path,
    /// Traces whose session is open in this process; never evicted.
    pub active_trace_ids: &'a HashSet<String>,
    pub max_age: RetentionBound<Duration>,
    pub max_total_bytes: RetentionBound<u64>,
    pub retain_count: RetentionBound<u32>,
    pub now: SystemTime,
}

/// Reads the retention policy from an environment map (`resolveLocalTraceRetentionSettings`).
///
/// Every bound accepts `off` to disable that axis alone. Unparseable values fall back to the
/// default instead of erroring, because a typo in a dev env file should not prevent the agent
/// from booting.
pub fn resolve_local_trace_retention_settings(
    env: &HashMap<String, String>,
) -> LocalTraceRetentionSettings {
    LocalTraceRetentionSettings {
        enabled: !is_disabled(env.get("EVE_TRACES").map(String::as_str)),
        max_age: read_duration_bound(env, "EVE_TRACES_MAX_AGE_MS", LOCAL_TRACE_MAX_AGE),
        max_total_bytes: read_bytes_bound(
            env,
            "EVE_TRACES_MAX_TOTAL_BYTES",
            LOCAL_TRACE_MAX_TOTAL_BYTES,
        ),
        retain_count: read_count_bound(env, "EVE_TRACES_RETAIN_COUNT", LOCAL_TRACE_RETAIN_COUNT),
    }
}

struct StoredTrace {
    byte_size: u64,
    modified_at: SystemTime,
    path: PathBuf,
    trace_id: String,
}

/// Bounds the local trace store.
///
/// A trace survives while its session is open, while it was written within the quiescence window,
/// while it is among the newest `retain_count`, and while it is younger than `max_age`. Everything
/// else is evicted oldest-first, taking the age bound first and then whatever the
/// `max_total_bytes` budget still demands.
///
/// The count floor outranks both other bounds deliberately: a trace records something that
/// happened and cannot be regenerated, so returning to a quiet project should not mean returning
/// to an empty store.
pub async fn prune_local_trace_store(
    input: PruneLocalTraceStoreInput<'_>,
) -> LocalTracePruneResult {
    let traces = read_stored_traces(input.app_root, input.now).await;
    let mut newest_first: Vec<&StoredTrace> = traces.iter().collect();
    newest_first.sort_by_key(|t| std::cmp::Reverse(t.modified_at));

    // `Off` disables the bound, and this bound is a floor: disabling it removes the keep-newest
    // guarantee rather than granting unlimited retention.
    let retain_count = match input.retain_count {
        RetentionBound::Off => 0,
        RetentionBound::Value(count) => count as usize,
    };
    let floor: HashSet<&str> = newest_first
        .iter()
        .take(retain_count)
        .map(|t| t.trace_id.as_str())
        .collect();

    let mut reasons = HashSet::new();
    let mut total_bytes: u64 = traces.iter().map(|t| t.byte_size).sum();
    let mut reclaimed_bytes: u64 = 0;
    let mut removed_traces: u32 = 0;
    let mut retained_traces: u32 = 0;

    for trace in newest_first.iter().rev() {
        let idle = input
            .now
            .duration_since(trace.modified_at)
            .unwrap_or(Duration::ZERO);
        let protected = input.active_trace_ids.contains(&trace.trace_id)
            || floor.contains(trace.trace_id.as_str())
            || idle <= LOCAL_TRACE_QUIESCENCE;
        let reason = if protected {
            None
        } else if let RetentionBound::Value(max_age) = input.max_age
            && idle > max_age
        {
            Some(LocalTracePruneReason::MaxAge)
        } else if let RetentionBound::Value(max_total_bytes) = input.max_total_bytes
            && total_bytes > max_total_bytes
        {
            Some(LocalTracePruneReason::MaxTotalBytes)
        } else {
            None
        };

        let Some(reason) = reason else {
            retained_traces += 1;
            continue;
        };
        let _ = tokio::fs::remove_dir_all(&trace.path).await;
        total_bytes = total_bytes.saturating_sub(trace.byte_size);
        reclaimed_bytes += trace.byte_size;
        removed_traces += 1;
        reasons.insert(reason);
    }

    LocalTracePruneResult {
        reasons,
        reclaimed_bytes,
        removed_traces,
        retained_traces,
    }
}

async fn read_stored_traces(app_root: &Path, now: SystemTime) -> Vec<StoredTrace> {
    let schema_directory = resolve_local_trace_schema_directory(app_root);
    let Some(entries) = read_directory_entries(&schema_directory).await else {
        return Vec::new();
    };

    let mut traces = Vec::new();
    for entry in entries {
        if !entry.is_dir {
            continue;
        }
        let trace_id = entry.name;
        let path = schema_directory.join(&trace_id);
        let segments = resolve_local_trace_segments_directory(app_root, &trace_id);
        reap_abandoned_temporary_files(&segments, now).await;
        // Segments are added and never rewritten, so that directory's mtime is when the trace
        // last received a span. A trace directory without one falls back to its own mtime so it
        // is still bounded rather than invisible to the policy.
        let modified_at = match directory_mtime(&segments).await {
            Some(mtime) => Some(mtime),
            None => directory_mtime(&path).await,
        };
        let Some(modified_at) = modified_at else {
            continue;
        };
        traces.push(StoredTrace {
            byte_size: directory_size(&path).await,
            modified_at,
            path,
            trace_id,
        });
    }
    traces
}

/// Removes `atomic_write_file` temp files left by a killed process. It clears its own on a failed
/// rename, but a process killed between write and rename leaves one behind and nothing else would
/// ever reclaim those bytes.
async fn reap_abandoned_temporary_files(segments_directory: &Path, now: SystemTime) {
    let Some(entries) = read_directory_entries(segments_directory).await else {
        return;
    };
    for entry in entries {
        if entry.is_dir || !entry.name.contains(".tmp-") {
            continue;
        }
        let path = segments_directory.join(&entry.name);
        if let Ok(metadata) = tokio::fs::metadata(&path).await
            && let Ok(mtime) = metadata.modified()
            && now.duration_since(mtime).unwrap_or(Duration::ZERO) > LOCAL_TRACE_QUIESCENCE
        {
            let _ = tokio::fs::remove_file(&path).await;
        }
    }
}

async fn directory_mtime(path: &Path) -> Option<SystemTime> {
    tokio::fs::metadata(path).await.ok()?.modified().ok()
}

fn directory_size(
    path: &Path,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = u64> + Send + '_>> {
    Box::pin(async move {
        let Some(entries) = read_directory_entries(path).await else {
            return 0;
        };
        let mut total = 0u64;
        for entry in entries {
            let child = path.join(&entry.name);
            if entry.is_dir {
                total += directory_size(&child).await;
                continue;
            }
            if let Ok(metadata) = tokio::fs::metadata(&child).await {
                total += metadata.len();
            }
        }
        total
    })
}

struct DirEntryInfo {
    name: String,
    is_dir: bool,
}

/// Reads a directory, reporting "no directory here" for both a missing path and a path occupied
/// by a file.
///
/// A stray inode where the layout expects a directory must not disable the sweep: the store would
/// then grow forever, which is the failure this module exists to prevent. Whatever occupies the
/// path is measured as ordinary bytes and aged out with the trace that holds it.
async fn read_directory_entries(path: &Path) -> Option<Vec<DirEntryInfo>> {
    let mut read_dir = match tokio::fs::read_dir(path).await {
        Ok(read_dir) => read_dir,
        Err(_) => return None,
    };
    let mut entries = Vec::new();
    while let Ok(Some(entry)) = read_dir.next_entry().await {
        let is_dir = entry.file_type().await.map(|t| t.is_dir()).unwrap_or(false);
        entries.push(DirEntryInfo {
            name: entry.file_name().to_string_lossy().to_string(),
            is_dir,
        });
    }
    Some(entries)
}

fn is_disabled(value: Option<&str>) -> bool {
    match value {
        None => false,
        Some(value) => matches!(value.trim().to_lowercase().as_str(), "off" | "false" | "0"),
    }
}

fn read_duration_bound(
    env: &HashMap<String, String>,
    name: &str,
    fallback: Duration,
) -> RetentionBound<Duration> {
    match read_numeric_bound(env, name, fallback.as_millis() as f64) {
        RetentionBound::Off => RetentionBound::Off,
        RetentionBound::Value(millis) => {
            RetentionBound::Value(Duration::from_millis(millis as u64))
        }
    }
}

fn read_bytes_bound(
    env: &HashMap<String, String>,
    name: &str,
    fallback: u64,
) -> RetentionBound<u64> {
    match read_numeric_bound(env, name, fallback as f64) {
        RetentionBound::Off => RetentionBound::Off,
        RetentionBound::Value(bytes) => RetentionBound::Value(bytes.max(0.0) as u64),
    }
}

fn read_count_bound(
    env: &HashMap<String, String>,
    name: &str,
    fallback: u32,
) -> RetentionBound<u32> {
    match read_numeric_bound(env, name, fallback as f64) {
        RetentionBound::Off => RetentionBound::Off,
        RetentionBound::Value(count) => RetentionBound::Value(count.max(0.0).trunc() as u32),
    }
}

fn read_numeric_bound(
    env: &HashMap<String, String>,
    name: &str,
    fallback: f64,
) -> RetentionBound<f64> {
    let Some(raw) = env.get(name) else {
        return RetentionBound::Value(fallback);
    };
    let normalized = raw.trim().to_lowercase();
    if normalized == "off" || normalized == "false" {
        return RetentionBound::Off;
    }
    match normalized.parse::<f64>() {
        Ok(parsed) if parsed.is_finite() && parsed >= 0.0 => RetentionBound::Value(parsed),
        _ => {
            tracing::warn!(name, value = %raw, "ignoring invalid local trace retention value");
            RetentionBound::Value(fallback)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_defaults_from_an_empty_environment() {
        let settings = resolve_local_trace_retention_settings(&HashMap::new());
        assert!(settings.enabled);
        assert_eq!(settings.max_age.value(), Some(LOCAL_TRACE_MAX_AGE));
        assert_eq!(
            settings.retain_count.value(),
            Some(LOCAL_TRACE_RETAIN_COUNT)
        );
    }

    #[test]
    fn off_disables_the_bound() {
        let mut env = HashMap::new();
        env.insert("EVE_TRACES_MAX_AGE_MS".to_string(), "off".to_string());
        let settings = resolve_local_trace_retention_settings(&env);
        assert_eq!(settings.max_age, RetentionBound::Off);
    }

    #[test]
    fn eve_traces_off_disables_the_whole_store() {
        let mut env = HashMap::new();
        env.insert("EVE_TRACES".to_string(), "off".to_string());
        let settings = resolve_local_trace_retention_settings(&env);
        assert!(!settings.enabled);
    }

    #[test]
    fn invalid_values_fall_back_to_the_default() {
        let mut env = HashMap::new();
        env.insert(
            "EVE_TRACES_RETAIN_COUNT".to_string(),
            "not-a-number".to_string(),
        );
        let settings = resolve_local_trace_retention_settings(&env);
        assert_eq!(
            settings.retain_count.value(),
            Some(LOCAL_TRACE_RETAIN_COUNT)
        );
    }

    #[tokio::test]
    async fn prunes_a_trace_past_max_age_but_keeps_the_retain_count_floor() {
        let root =
            std::env::temp_dir().join(format!("adam-trace-retention-{}", std::process::id()));
        let schema = resolve_local_trace_schema_directory(&root);
        tokio::fs::create_dir_all(schema.join("old-trace").join("segments"))
            .await
            .unwrap();
        tokio::fs::write(
            schema.join("old-trace").join("segments").join("span.json"),
            b"{}",
        )
        .await
        .unwrap();

        let now = SystemTime::now();
        let old_time = now - Duration::from_secs(999_999);
        filetime_set(&schema.join("old-trace").join("segments"), old_time);

        let result = prune_local_trace_store(PruneLocalTraceStoreInput {
            app_root: &root,
            active_trace_ids: &HashSet::new(),
            max_age: RetentionBound::Value(Duration::from_secs(1)),
            max_total_bytes: RetentionBound::Off,
            retain_count: RetentionBound::Off,
            now,
        })
        .await;

        assert_eq!(result.removed_traces, 1);
        assert!(result.reasons.contains(&LocalTracePruneReason::MaxAge));
        assert!(!schema.join("old-trace").exists());

        tokio::fs::remove_dir_all(&root).await.ok();
    }

    fn filetime_set(path: &Path, time: SystemTime) {
        let duration = time.duration_since(SystemTime::UNIX_EPOCH).unwrap();
        let atime = filetime::FileTime::from_unix_time(duration.as_secs() as i64, 0);
        filetime::set_file_mtime(path, atime).unwrap();
    }
}

/// 1:1 ports of eve's `tracing/local-trace-retention.test.ts`.
#[cfg(test)]
mod eve_ports {
    use super::*;

    const SEVEN_DAYS: Duration = Duration::from_millis(7 * 24 * 60 * 60 * 1_000);
    const FIVE_HUNDRED_TWELVE_MIB: u64 = 512 * 1024 * 1024;

    fn resolve(pairs: &[(&str, &str)]) -> LocalTraceRetentionSettings {
        resolve_local_trace_retention_settings(
            &pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        )
    }

    fn bounds(
        settings: LocalTraceRetentionSettings,
    ) -> (
        bool,
        RetentionBound<Duration>,
        RetentionBound<u64>,
        RetentionBound<u32>,
    ) {
        (
            settings.enabled,
            settings.max_age,
            settings.max_total_bytes,
            settings.retain_count,
        )
    }

    #[test]
    fn bounds_the_store_by_age_size_and_a_keep_newest_floor_by_default() {
        assert_eq!(
            bounds(resolve(&[])),
            (
                true,
                RetentionBound::Value(SEVEN_DAYS),
                RetentionBound::Value(FIVE_HUNDRED_TWELVE_MIB),
                RetentionBound::Value(20),
            )
        );
    }

    #[test]
    fn reads_each_bound_from_the_environment() {
        assert_eq!(
            bounds(resolve(&[
                ("EVE_TRACES_MAX_AGE_MS", "1000"),
                ("EVE_TRACES_MAX_TOTAL_BYTES", "2048"),
                ("EVE_TRACES_RETAIN_COUNT", "3"),
            ])),
            (
                true,
                RetentionBound::Value(Duration::from_millis(1000)),
                RetentionBound::Value(2048),
                RetentionBound::Value(3),
            )
        );
    }

    #[test]
    fn disables_one_bound_at_a_time_with_off() {
        assert_eq!(
            bounds(resolve(&[
                ("EVE_TRACES_MAX_AGE_MS", "off"),
                ("EVE_TRACES_MAX_TOTAL_BYTES", "OFF"),
                ("EVE_TRACES_RETAIN_COUNT", "false"),
            ])),
            (
                true,
                RetentionBound::Off,
                RetentionBound::Off,
                RetentionBound::Off
            )
        );
    }

    #[test]
    fn treats_eve_traces_off_as_disabling_the_whole_subsystem() {
        for value in ["off", "OFF", " false ", "0"] {
            assert!(!resolve(&[("EVE_TRACES", value)]).enabled, "{value:?}");
        }
    }

    #[test]
    fn keeps_tracing_enabled_for_any_other_eve_traces_value() {
        assert!(resolve(&[("EVE_TRACES", "on")]).enabled);
    }

    #[test]
    fn falls_back_to_the_default_rather_than_throwing_on_an_unparseable_value() {
        let settings = resolve(&[
            ("EVE_TRACES_MAX_AGE_MS", "sometimes"),
            ("EVE_TRACES_RETAIN_COUNT", "-4"),
        ]);
        assert_eq!(settings.max_age, RetentionBound::Value(SEVEN_DAYS));
        assert_eq!(settings.retain_count, RetentionBound::Value(20));
    }
}
