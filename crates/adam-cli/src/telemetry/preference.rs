//! The durable, machine-level telemetry preference and identity (`cli/telemetry/preference.ts`).
//!
//! Stored under the `telemetry` key of the user's adam config file, at eve's per-platform
//! location with an `adam` directory: `~/Library/Preferences/adam/config.json` on macOS,
//! `%APPDATA%\adam\config.json` on Windows, `$XDG_CONFIG_HOME/adam/config.json` (default
//! `~/.config`) elsewhere. Collection is enabled until the user opts out; other keys in the file
//! are preserved on every write.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use super::identity::{TelemetryIdentity, create_telemetry_identity};

const NOTICE_VERSION: u64 = 1;

/// Whether collection is enabled and whether the first-run notice has been shown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TelemetryPreference {
    pub enabled: bool,
    pub notified: bool,
}

impl Default for TelemetryPreference {
    fn default() -> Self {
        Self {
            enabled: true,
            notified: false,
        }
    }
}

fn configured_directory(value: Option<String>, fallback: PathBuf) -> PathBuf {
    value
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .unwrap_or(fallback)
}

/// The config file path for this platform (`eveConfigPath`), or `None` without a home directory.
pub fn config_path(env: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    let home = PathBuf::from(env("HOME").or_else(|| env("USERPROFILE"))?);
    let directory = if cfg!(windows) {
        configured_directory(env("APPDATA"), home.join("AppData").join("Roaming"))
    } else if cfg!(target_os = "macos") {
        home.join("Library").join("Preferences")
    } else {
        configured_directory(env("XDG_CONFIG_HOME"), home.join(".config"))
    };
    Some(directory.join("adam").join("config.json"))
}

/// The validated `telemetry` record, or `None` when absent or malformed (eve's zod
/// `safeParse(...).data?.telemetry`: a wrongly typed field invalidates the whole record).
fn telemetry_record(config: &Value) -> Option<&Map<String, Value>> {
    let telemetry = config.as_object()?.get("telemetry")?.as_object()?;
    let valid = telemetry.get("enabled").is_none_or(Value::is_boolean)
        && telemetry.get("installationId").is_none_or(Value::is_string)
        && telemetry.get("projectSalt").is_none_or(Value::is_string)
        && telemetry.get("notifiedAt").is_none_or(Value::is_string)
        && telemetry
            .get("noticeVersion")
            .is_none_or(|value| value.as_u64().is_some_and(|n| n > 0));
    valid.then_some(telemetry)
}

fn read_config(path: &Path) -> Option<Value> {
    serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()
}

/// Reads the preference at `path`; an absent or malformed file means enabled and not notified.
pub fn read_telemetry_preference(path: Option<&Path>) -> TelemetryPreference {
    let config = path.and_then(read_config);
    let Some(telemetry) = config.as_ref().and_then(telemetry_record) else {
        return TelemetryPreference::default();
    };
    TelemetryPreference {
        enabled: telemetry
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        notified: telemetry.get("noticeVersion").and_then(Value::as_u64) == Some(NOTICE_VERSION),
    }
}

/// The persisted identity at `path`, creating and persisting one when missing.
pub fn read_or_create_telemetry_identity(path: &Path) -> anyhow::Result<TelemetryIdentity> {
    let config = read_config(path);
    let telemetry = config.as_ref().and_then(telemetry_record);
    let stored = |key: &str| {
        telemetry
            .and_then(|t| t.get(key))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    if let (Some(installation_id), Some(project_salt)) =
        (stored("installationId"), stored("projectSalt"))
    {
        return Ok(TelemetryIdentity {
            installation_id,
            project_salt,
        });
    }
    let identity = create_telemetry_identity();
    let mut update = Map::new();
    update.insert(
        "installationId".into(),
        identity.installation_id.clone().into(),
    );
    update.insert("projectSalt".into(), identity.project_salt.clone().into());
    update_telemetry_preference(path, update)?;
    Ok(identity)
}

/// Merges `update` into the `telemetry` record, writing atomically with owner-only permissions.
fn update_telemetry_preference(path: &Path, update: Map<String, Value>) -> anyhow::Result<()> {
    let mut existing = match read_config(path) {
        Some(Value::Object(object)) => object,
        _ => Map::new(),
    };
    let mut telemetry = match existing.remove("telemetry") {
        Some(Value::Object(object)) => object,
        _ => Map::new(),
    };
    telemetry.extend(update);
    existing.insert("telemetry".into(), Value::Object(telemetry));
    let text = format!(
        "{}\n",
        serde_json::to_string_pretty(&Value::Object(existing))?
    );
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension(format!("json.{}.tmp", std::process::id()));
    let written = write_private(&temporary, &text).and_then(|()| {
        std::fs::rename(&temporary, path)?;
        Ok(())
    });
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written
}

fn write_private(path: &Path, text: &str) -> anyhow::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(text.as_bytes())?;
    Ok(())
}

/// `adam telemetry enable|disable`.
pub fn set_telemetry_enabled(path: &Path, enabled: bool) -> anyhow::Result<()> {
    let mut update = Map::new();
    update.insert("enabled".into(), enabled.into());
    update_telemetry_preference(path, update)
}

/// Records that the first-run notice was shown (`notified_at` is an ISO-8601 timestamp).
pub fn mark_telemetry_notified(path: &Path, notified_at: &str) -> anyhow::Result<()> {
    let mut update = Map::new();
    update.insert("noticeVersion".into(), NOTICE_VERSION.into());
    update.insert("notifiedAt".into(), notified_at.into());
    update_telemetry_preference(path, update)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config_file(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join("adam").join("config.json")
    }

    #[test]
    fn defaults_to_enabled_and_not_notified() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            read_telemetry_preference(Some(&config_file(&dir))),
            TelemetryPreference {
                enabled: true,
                notified: false
            }
        );
        assert_eq!(
            read_telemetry_preference(None),
            TelemetryPreference::default()
        );
    }

    #[test]
    fn persists_the_opt_out_and_the_notice_while_preserving_other_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = config_file(&dir);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, r#"{"other":1,"telemetry":{"extra":"kept"}}"#).unwrap();
        set_telemetry_enabled(&path, false).unwrap();
        mark_telemetry_notified(&path, "2026-09-22T00:00:00.000Z").unwrap();
        assert_eq!(
            read_telemetry_preference(Some(&path)),
            TelemetryPreference {
                enabled: false,
                notified: true
            }
        );
        let stored: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(stored["other"], json!(1));
        assert_eq!(stored["telemetry"]["extra"], json!("kept"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn treats_a_malformed_record_as_the_default() {
        let dir = tempfile::tempdir().unwrap();
        let path = config_file(&dir);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, r#"{"telemetry":{"enabled":"no"}}"#).unwrap();
        assert_eq!(
            read_telemetry_preference(Some(&path)),
            TelemetryPreference::default()
        );
    }

    #[test]
    fn creates_the_identity_once_and_reuses_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = config_file(&dir);
        let first = read_or_create_telemetry_identity(&path).unwrap();
        let second = read_or_create_telemetry_identity(&path).unwrap();
        assert_eq!(first, second);
    }
}
