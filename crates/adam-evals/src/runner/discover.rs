//! Filesystem discovery of `evals/**/*.eval.rs` and `evals/evals.config.rs`
//! (`evals/runner/discover.ts`).
//!
//! This is the build-time half of discovery: `adam_build::evals()` calls it from an eval
//! package's `build.rs` to emit the `#[path]` module tree and the [`crate::LinkedEvalFile`]
//! table. The runtime half — turning the linked table plus the `#[adam::eval]` submissions into
//! ids — lives in [`crate::registry`].

use std::path::{Path, PathBuf};

/// The suffix every eval file carries (eve: `.eval.ts`).
pub const EVAL_FILE_SUFFIX: &str = ".eval.rs";

/// Required run-wide config file at the root of the `evals/` directory.
pub const EVAL_CONFIG_FILE: &str = "evals.config.rs";

/// One discovered eval file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredEvalFile {
    /// The path-derived eval id (`evals/runtime/multi-turn.eval.rs` → `"runtime/multi-turn"`).
    pub id: String,
    /// Absolute path to the file.
    pub path: PathBuf,
}

/// The result of scanning one eval package.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EvalDiscovery {
    pub files: Vec<DiscoveredEvalFile>,
    /// Absolute path to `evals/evals.config.rs`, when it exists.
    pub config: Option<PathBuf>,
    /// Directories under `agent/` that hold misplaced eval files.
    pub misplaced_dirs: Vec<String>,
}

/// Discovers eval files under `<app_root>/evals/` by recursively scanning for `*.eval.rs`,
/// locates the required `evals/evals.config.rs`, and notes eval files misplaced under
/// `agent/`.
///
/// Files are returned sorted alphabetically by their relative path, as eve's are.
pub fn discover_eval_files(app_root: &Path) -> Result<EvalDiscovery, String> {
    let evals_dir = app_root.join("evals");
    let mut paths: Vec<PathBuf> = Vec::new();
    collect_eval_files(&evals_dir, &mut paths)?;
    paths.sort();

    let files = paths
        .into_iter()
        .map(|path| DiscoveredEvalFile {
            id: derive_eval_id(&evals_dir, &path),
            path,
        })
        .collect();

    let config_path = evals_dir.join(EVAL_CONFIG_FILE);
    let config = config_path.is_file().then_some(config_path);

    let mut misplaced_dirs: Vec<String> = Vec::new();
    collect_misplaced_eval_dirs(&app_root.join("agent"), app_root, &mut misplaced_dirs)?;
    misplaced_dirs.sort();
    misplaced_dirs.dedup();

    Ok(EvalDiscovery {
        files,
        config,
        misplaced_dirs,
    })
}

/// The error text eve prints when `evals/evals.config.ts` is missing.
pub fn missing_config_message() -> String {
    format!(
        "Missing required eval config at evals/{EVAL_CONFIG_FILE}. Create it with \
adam::eval_config! {{}} (optionally `judge = {{ model }}` to set the default judge model for \
`t.judge(..)` assertions)."
    )
}

/// Derives the canonical eval id from one eval file path.
fn derive_eval_id(evals_dir: &Path, file_path: &Path) -> String {
    let relative = file_path
        .strip_prefix(evals_dir)
        .unwrap_or(file_path)
        .components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/");
    match relative.strip_suffix(EVAL_FILE_SUFFIX) {
        Some(id) => id.to_string(),
        None => relative,
    }
}

/// Returns true when `eval_id` matches one of the requested filters.
///
/// A filter matches its exact eval id or any eval nested under it, so `"runtime"` matches both
/// `evals/runtime.eval.rs` and every eval in `evals/runtime/`.
pub fn matches_eval_filter(eval_id: &str, filters: &[String]) -> bool {
    if filters.is_empty() {
        return true;
    }
    filters
        .iter()
        .any(|filter| eval_id == filter || eval_id.starts_with(&format!("{filter}/")))
}

fn collect_eval_files(dir: &Path, files: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("cannot read {}: {error}", dir.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|error| format!("cannot read {}: {error}", dir.display()))?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .map_err(|error| format!("cannot stat {}: {error}", path.display()))?;
        if file_type.is_dir() {
            collect_eval_files(&path, files)?;
        } else if file_type.is_file()
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(EVAL_FILE_SUFFIX))
        {
            files.push(path);
        }
    }
    Ok(())
}

fn collect_misplaced_eval_dirs(
    dir: &Path,
    app_root: &Path,
    dirs: &mut Vec<String>,
) -> Result<(), String> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("cannot read {}: {error}", dir.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|error| format!("cannot read {}: {error}", dir.display()))?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .map_err(|error| format!("cannot stat {}: {error}", path.display()))?;
        if file_type.is_dir() {
            collect_misplaced_eval_dirs(&path, app_root, dirs)?;
        } else if file_type.is_file()
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(EVAL_FILE_SUFFIX))
        {
            dirs.push(
                dir.strip_prefix(app_root)
                    .unwrap_or(dir)
                    .components()
                    .map(|component| component.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/"),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("adam-evals-discover-{name}"));
        let _ = std::fs::remove_dir_all(&root);
        root
    }

    fn write(path: &Path, contents: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    #[test]
    fn a_missing_evals_directory_discovers_nothing() {
        let root = temp_root("missing");
        std::fs::create_dir_all(&root).unwrap();
        let discovery = discover_eval_files(&root).unwrap();
        assert!(discovery.files.is_empty());
        assert!(discovery.config.is_none());
        assert!(discovery.misplaced_dirs.is_empty());
    }

    #[test]
    fn derives_ids_from_paths_and_sorts_them() {
        let root = temp_root("ids");
        write(&root.join("evals/weather.eval.rs"), "");
        write(&root.join("evals/runtime/multi-turn.eval.rs"), "");
        write(&root.join("evals/notes.md"), "");
        write(&root.join("evals/evals.config.rs"), "");

        let discovery = discover_eval_files(&root).unwrap();
        assert_eq!(
            discovery
                .files
                .iter()
                .map(|file| file.id.as_str())
                .collect::<Vec<_>>(),
            ["runtime/multi-turn", "weather"]
        );
        assert!(discovery.config.is_some());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn eval_files_under_agent_are_reported_as_misplaced() {
        let root = temp_root("misplaced");
        write(&root.join("agent/tools/weather.eval.rs"), "");
        write(&root.join("evals/evals.config.rs"), "");
        let discovery = discover_eval_files(&root).unwrap();
        assert_eq!(discovery.misplaced_dirs, ["agent/tools"]);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_missing_config_is_reported_as_absent() {
        let root = temp_root("no-config");
        write(&root.join("evals/weather.eval.rs"), "");
        assert!(discover_eval_files(&root).unwrap().config.is_none());
        assert!(missing_config_message().contains("evals.config.rs"));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn filters_match_exactly_or_by_directory_prefix() {
        let filters = vec!["runtime".to_string()];
        assert!(matches_eval_filter("runtime", &filters));
        assert!(matches_eval_filter("runtime/multi-turn", &filters));
        assert!(!matches_eval_filter("runtimes", &filters));
        assert!(!matches_eval_filter("weather", &filters));
        assert!(matches_eval_filter("weather", &[]));
    }
}
