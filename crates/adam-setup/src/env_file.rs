//! Idempotent dotenv merging (eve `setup/append-env.ts`).

use std::path::Path;

use crate::{SetupError, SetupResult};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AppendEnvOptions {
    /// Replace existing keys. Default: false (existing keys are preserved).
    pub force: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppendEnvResult {
    /// Keys that were inserted or replaced.
    pub written: Vec<String>,
    /// Keys that already existed and were preserved (only when `force` is false).
    pub skipped: Vec<String>,
}

/// Idempotently merges `values` into the `.env`-style file at `env_path`.
///
/// - Missing keys are appended.
/// - Existing keys are preserved unless `options.force` is true.
/// - The file is created if it does not exist.
///
/// Returns which keys were written vs. skipped so callers can report
/// accurately ("already had X — kept your value").
pub async fn append_env(
    env_path: &Path,
    values: &[(String, String)],
    options: AppendEnvOptions,
) -> SetupResult<AppendEnvResult> {
    let existing = match tokio::fs::read_to_string(env_path).await {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => {
            return Err(SetupError::io(
                format!("read {}", env_path.display()),
                error,
            ));
        }
    };

    // A missing or empty file starts with no lines at all. (eve splits the
    // empty string, which leaves a leading blank line in the written file;
    // adam drops it so a freshly created dotenv has no stray first line.)
    let mut lines: Vec<String> = if existing.is_empty() {
        Vec::new()
    } else {
        existing.split('\n').map(str::to_string).collect()
    };
    let mut result = AppendEnvResult::default();

    for (key, value) in values {
        let prefix = format!("{key}=");
        match lines.iter().position(|line| line.starts_with(&prefix)) {
            Some(index) => {
                if options.force {
                    lines[index] = format!("{key}={value}");
                    result.written.push(key.clone());
                } else {
                    result.skipped.push(key.clone());
                }
            }
            None => {
                lines.push(format!("{key}={value}"));
                result.written.push(key.clone());
            }
        }
    }

    while lines.last().is_some_and(String::is_empty) {
        lines.pop();
    }
    if let Some(parent) = env_path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| SetupError::io(format!("create {}", parent.display()), error))?;
    }
    tokio::fs::write(env_path, format!("{}\n", lines.join("\n")))
        .await
        .map_err(|error| SetupError::io(format!("write {}", env_path.display()), error))?;

    Ok(result)
}

/// Reads one key out of a dotenv file, ignoring comments and blank lines.
pub async fn read_env_value(env_path: &Path, key: &str) -> Option<String> {
    let text = tokio::fs::read_to_string(env_path).await.ok()?;
    let prefix = format!("{key}=");
    text.lines()
        .find(|line| line.starts_with(&prefix))
        .map(|line| line[prefix.len()..].trim().to_string())
}

/// Whether a dotenv file already carries a non-empty value for `key`.
pub async fn has_env_value(env_path: &Path, key: &str) -> bool {
    read_env_value(env_path, key)
        .await
        .is_some_and(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(values: &[(&str, &str)]) -> Vec<(String, String)> {
        values
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    #[tokio::test]
    async fn creates_the_file_and_appends_missing_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(".env.local");
        let result = append_env(
            &path,
            &pairs(&[("A", "1"), ("B", "2")]),
            AppendEnvOptions::default(),
        )
        .await
        .expect("append");
        assert_eq!(result.written, vec!["A".to_string(), "B".to_string()]);
        assert!(result.skipped.is_empty());
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "A=1\nB=2\n");
    }

    #[tokio::test]
    async fn preserves_existing_keys_by_default() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(".env");
        std::fs::write(&path, "A=kept\n").expect("write");
        let result = append_env(&path, &pairs(&[("A", "new")]), AppendEnvOptions::default())
            .await
            .expect("append");
        assert_eq!(result.skipped, vec!["A".to_string()]);
        assert!(result.written.is_empty());
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "A=kept\n");
    }

    #[tokio::test]
    async fn replaces_existing_keys_with_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(".env");
        std::fs::write(&path, "A=old\nB=keep\n").expect("write");
        let result = append_env(
            &path,
            &pairs(&[("A", "new")]),
            AppendEnvOptions { force: true },
        )
        .await
        .expect("append");
        assert_eq!(result.written, vec!["A".to_string()]);
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            "A=new\nB=keep\n"
        );
    }

    #[tokio::test]
    async fn reads_a_single_value_back() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(".env");
        std::fs::write(&path, "# comment\nA=1\n\nB=\n").expect("write");
        assert_eq!(read_env_value(&path, "A").await, Some("1".to_string()));
        assert!(has_env_value(&path, "A").await);
        assert!(!has_env_value(&path, "B").await);
        assert!(!has_env_value(&path, "MISSING").await);
    }
}
