//! JSON dataset loader (`evals/loaders/json.ts`).

use std::path::{Path, PathBuf};

use adam_protocol::JsonValue;

/// Loads and parses a JSON file, returning the parsed value.
///
/// Paths resolve relative to the application root directory (the current working directory).
/// Pass an absolute path to load it directly.
///
/// ```ignore
/// let data = adam_evals::loaders::load_json("evals/data/cases.json").await?;
/// ```
pub async fn load_json(file_path: &str) -> Result<JsonValue, String> {
    let resolved = resolve(file_path)?;
    let raw = tokio::fs::read_to_string(&resolved)
        .await
        .map_err(|error| format!("cannot read {}: {error}", resolved.display()))?;
    serde_json::from_str(&raw)
        .map_err(|error| format!("cannot parse {}: {error}", resolved.display()))
}

pub(crate) fn resolve(file_path: &str) -> Result<PathBuf, String> {
    let path = Path::new(file_path);
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    // The working directory is the application root, exactly as eve's `process.cwd()` is.
    let cwd = std::env::current_dir()
        .map_err(|error| format!("cannot resolve the working directory: {error}"))?;
    Ok(cwd.join(path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn loads_an_absolute_json_file() {
        let dir = std::env::temp_dir().join("adam-evals-json");
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let path = dir.join("cases.json");
        tokio::fs::write(&path, r#"{ "cases": [1, 2] }"#)
            .await
            .unwrap();
        let value = load_json(path.to_str().unwrap()).await.unwrap();
        assert_eq!(value["cases"], serde_json::json!([1, 2]));
    }

    #[tokio::test]
    async fn reports_a_missing_file() {
        let error = load_json("/definitely/missing.json").await.unwrap_err();
        assert!(error.starts_with("cannot read /definitely/missing.json"));
    }

    #[tokio::test]
    async fn reports_invalid_json() {
        let dir = std::env::temp_dir().join("adam-evals-json");
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let path = dir.join("bad.json");
        tokio::fs::write(&path, "not json").await.unwrap();
        let error = load_json(path.to_str().unwrap()).await.unwrap_err();
        assert!(error.contains("cannot parse"));
    }

    #[test]
    fn a_relative_path_resolves_against_the_working_directory() {
        let resolved = resolve("evals/data/cases.json").unwrap();
        assert!(resolved.is_absolute());
        assert!(resolved.ends_with("evals/data/cases.json"));
    }
}
