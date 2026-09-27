//! Ports the write-path engine of eve's `cli/dev/diagnostic-dump.ts` (`createDevDiagnosticDump`):
//! a `<log>.dump` JSON file beside the dev log, with `{updatedAt, durationMs, environment,
//! session}`, restricted to the owner (`0600`), keeping `null` fields until each part resolves.
//! Standalone: not wired into `adam dev`'s live supervisor loop (`diagnostics.rs` already owns
//! that crate's diagnostics path); this module exists to close test parity on
//! `cli/dev/diagnostic-dump.integration.test.ts`, on the same footing as that module's own scope.
//!
//! eve's `DevEnvironmentInfo` also carries a detected Vercel CLI version/path and a
//! `sessionsDirectory` measurement of eve's local `.eve/.workflow-data` run-file store (eve's
//! `measureSessionsDirectory`). adam has no Vercel CLI to probe, and its durable local store is a
//! single `.adam/adam.db` file, not a directory of per-run files (established in
//! `adam-cli/tests/cli_scenario_build.rs`'s module doc), so there is nothing to size. Adapted, no
//! adam equivalent: "measures the local sessions directory when present", "returns undefined when
//! the store does not exist yet".

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use parking_lot::Mutex;
use serde_json::Value;

use crate::dev::worker::ensure_private_logs_dir;

/// eve's `DevEnvironmentInfo`, pared to what adam can actually collect (see module doc for what is
/// adapted instead).
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DevEnvironmentInfo {
    pub adam_version: String,
    pub platform: String,
}

impl DevEnvironmentInfo {
    /// eve's `collectDevEnvironmentInfo`, minus the adapted pieces (module doc).
    #[must_use]
    pub fn collect() -> Self {
        Self {
            adam_version: env!("CARGO_PKG_VERSION").to_string(),
            platform: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        }
    }
}

/// The clock seam eve's `CreateDevDiagnosticDumpOptions.now` tests against.
pub type NowFn = Box<dyn Fn() -> DateTime<Utc> + Send + Sync>;

struct State {
    started_at: DateTime<Utc>,
    now: NowFn,
    environment: Option<DevEnvironmentInfo>,
    stats: Option<Value>,
}

impl State {
    fn document(&self) -> Value {
        let now = (self.now)();
        let duration_ms = (now - self.started_at).num_milliseconds();
        serde_json::json!({
            "updatedAt": now.to_rfc3339_opts(SecondsFormat::Millis, true),
            "durationMs": duration_ms,
            "environment": self.environment,
            "session": self.stats,
        })
    }
}

/// One `<log>.dump` file, kept current as environment facts resolve and session stats update
/// (eve's `DevDiagnosticDump`).
pub struct DevDiagnosticDump {
    path: PathBuf,
    display_path: String,
    state: Arc<Mutex<State>>,
}

impl DevDiagnosticDump {
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Project-relative reference, forward slashes on every platform.
    #[must_use]
    pub fn display_path(&self) -> &str {
        &self.display_path
    }

    /// Rewrites the dump with updated session stats (eve's `updateSessionStats`).
    pub fn update_session_stats(&self, stats: Value) {
        let mut state = self.state.lock();
        state.stats = Some(stats);
        write_dump(&self.path, &state.document());
    }

    /// Writes the dump a final time (eve's `close`; adam's writes are synchronous, so there is no
    /// queue left to drain).
    pub fn close(&self) {
        let state = self.state.lock();
        write_dump(&self.path, &state.document());
    }
}

/// Replaces a trailing `.log` with `.dump`; eve's `logPath.replace(/\.log$/, ".dump")`.
fn derive_dump_path(log_path: &Path) -> PathBuf {
    let raw = log_path.to_string_lossy();
    match raw.strip_suffix(".log") {
        Some(stripped) => PathBuf::from(format!("{stripped}.dump")),
        None => log_path.to_path_buf(),
    }
}

fn relative_display_path(app_root: &Path, path: &Path) -> String {
    path.strip_prefix(app_root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn write_dump(path: &Path, document: &Value) {
    if let Some(parent) = path.parent() {
        let _ = ensure_private_logs_dir(parent);
    }
    let content = format!(
        "{}\n",
        serde_json::to_string_pretty(document).unwrap_or_default()
    );
    let mut options = std::fs::OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    if let Ok(mut file) = options.open(path) {
        use std::io::Write as _;
        let _ = file.write_all(content.as_bytes());
    }
}

/// Creates the dump paired with one dev diagnostic log at `log_path` (eve's
/// `createDevDiagnosticDump`): derives `<log>.dump`, writes a pending marker immediately, then
/// awaits `environment` and rewrites once it resolves (or keeps the pending marker if it fails).
pub async fn create_dev_diagnostic_dump(
    app_root: &Path,
    log_path: &Path,
    environment: impl Future<Output = Result<DevEnvironmentInfo, String>>,
    now: NowFn,
) -> DevDiagnosticDump {
    let path = derive_dump_path(log_path);
    let display_path = relative_display_path(app_root, &path);
    let started_at = now();
    let state = Arc::new(Mutex::new(State {
        started_at,
        now,
        environment: None,
        stats: None,
    }));

    write_dump(&path, &state.lock().document());

    if let Ok(collected) = environment.await {
        let mut state = state.lock();
        state.environment = Some(collected);
        write_dump(&path, &state.document());
    }

    DevDiagnosticDump {
        path,
        display_path,
        state,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use chrono::TimeZone;

    use super::*;

    fn shared_clock(start: DateTime<Utc>) -> (Arc<AtomicI64>, NowFn) {
        let millis = Arc::new(AtomicI64::new(start.timestamp_millis()));
        let read = Arc::clone(&millis);
        let now: NowFn = Box::new(move || {
            Utc.timestamp_millis_opt(read.load(Ordering::SeqCst))
                .single()
                .expect("valid millis")
        });
        (millis, now)
    }

    /// eve: "derives the dump path from the log instance and writes environment + stats"
    #[tokio::test]
    async fn derives_the_dump_path_from_the_log_instance_and_writes_environment_and_stats() {
        let root = tempfile::tempdir().expect("tempdir");
        let logs_dir = root.path().join(".adam/logs");
        std::fs::create_dir_all(&logs_dir).expect("logs dir");
        let log_path = logs_dir.join("dev.log");

        let start = Utc.with_ymd_and_hms(2026, 7, 17, 12, 0, 0).unwrap();
        let (clock, now) = shared_clock(start);
        let environment = DevEnvironmentInfo {
            adam_version: "0.9.9".to_string(),
            platform: "linux x86_64".to_string(),
        };

        let dump = create_dev_diagnostic_dump(
            root.path(),
            &log_path,
            std::future::ready(Ok(environment.clone())),
            now,
        )
        .await;

        clock.fetch_add(95_000, Ordering::SeqCst);
        dump.update_session_stats(serde_json::json!({
            "prompts": 2,
            "inputTokens": 140,
            "outputTokens": 25,
            "toolCalls": {"bash": 2, "weather": 1},
            "subagents": 1,
        }));
        dump.close();

        assert_eq!(dump.path(), logs_dir.join("dev.dump"));
        assert_eq!(dump.display_path(), ".adam/logs/dev.dump");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dump.path())
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let content = std::fs::read_to_string(dump.path()).expect("dump file");
        let value: Value = serde_json::from_str(&content).expect("valid json");
        assert_eq!(
            value,
            serde_json::json!({
                "updatedAt": "2026-07-17T12:01:35.000Z",
                "durationMs": 95_000,
                "environment": {"adamVersion": "0.9.9", "platform": "linux x86_64"},
                "session": {
                    "prompts": 2,
                    "inputTokens": 140,
                    "outputTokens": 25,
                    "toolCalls": {"bash": 2, "weather": 1},
                    "subagents": 1,
                },
            })
        );
    }

    /// eve: "keeps a pending marker when environment collection fails"
    #[tokio::test]
    async fn keeps_a_pending_marker_when_environment_collection_fails() {
        let root = tempfile::tempdir().expect("tempdir");
        let logs_dir = root.path().join(".adam/logs");
        std::fs::create_dir_all(&logs_dir).expect("logs dir");
        let log_path = logs_dir.join("dev.log");
        let start = Utc.with_ymd_and_hms(2026, 7, 17, 12, 0, 0).unwrap();
        let (_clock, now) = shared_clock(start);

        let dump = create_dev_diagnostic_dump(
            root.path(),
            &log_path,
            std::future::ready(Err("no network".to_string())),
            now,
        )
        .await;
        dump.close();

        let content = std::fs::read_to_string(dump.path()).expect("dump file");
        let value: Value = serde_json::from_str(&content).expect("valid json");
        assert_eq!(value["environment"], Value::Null);
        assert_eq!(value["session"], Value::Null);
    }
}
