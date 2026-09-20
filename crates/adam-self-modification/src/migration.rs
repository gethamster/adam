//! Detection and removal of the retired scaffold (`self-modification/migration.ts`).
//!
//! The scaffold is only ever *read*: consumer modules are never compiled or executed here, so a
//! customized scaffold cannot run code during setup. The default sources below are the adam
//! transliteration of eve's `LEGACY_DEFAULTS` table (`.ts` → `.rs`, `eve/self-modification/*` →
//! `adam_self_modification::*`).

use std::path::{Path, PathBuf};

use serde_json::json;

pub const LEGACY_SELF_MODIFICATION_ROOT: &str = "agent/subagents/self-modification";

const LEGACY_FILES: [&str; 4] = [
    "agent.rs",
    "config.rs",
    "sandbox.rs",
    "extensions/selfmod.rs",
];

const LEGACY_AGENT: &str = "use adam_self_modification::agent::define_self_modification_agent;\n\nuse super::config::config;\n\n// To use a specific model instead of adam's default, pass `model: Some(\"provider/model\".into())`.\npub fn agent() -> adam::Export {\n    define_self_modification_agent(config())\n}\n";
const LEGACY_SANDBOX: &str = "use adam_self_modification::sandbox::define_self_modification_sandbox;\n\nuse super::config::config;\n\npub fn sandbox() -> adam::Export {\n    define_self_modification_sandbox(config())\n}\n";
const LEGACY_CONFIG_EMPTY: &str = "use adam_self_modification::config::define_self_modification_config;\n\npub fn config() -> SelfModificationConfig {\n    define_self_modification_config(SelfModificationConfig::default())\n}\n";
const LEGACY_CONFIG_LOCAL: &str = "use adam_self_modification::config::define_self_modification_config;\n\npub fn config() -> SelfModificationConfig {\n    define_self_modification_config(SelfModificationConfig { local: Some(LocalSelfModificationConfig { enabled: Some(true) }), ..Default::default() })\n}\n";
const LEGACY_EXTENSION: &str = "use adam_self_modification::self_modification;\n\nuse super::config::config;\n\npub fn extension() -> adam::MountedExtension {\n    self_modification(config())\n}\n";

/// The marker that identifies an `agent.rs` as the retired scaffold.
const AGENT_MARKER: &str = "define_self_modification_agent";
const AGENT_IMPORT: &str = "adam_self_modification::agent";
const SANDBOX_IMPORT: &str = "adam_self_modification::sandbox";

fn legacy_defaults(path: &str) -> Option<&'static [&'static str]> {
    match path {
        "agent.rs" => Some(&[LEGACY_AGENT]),
        "sandbox.rs" => Some(&[LEGACY_SANDBOX]),
        "config.rs" => Some(&[LEGACY_CONFIG_EMPTY, LEGACY_CONFIG_LOCAL]),
        "extensions/selfmod.rs" => Some(&[LEGACY_EXTENSION]),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegacySelfModificationScaffold {
    pub root: PathBuf,
    /// Application-relative paths, sorted.
    pub paths: Vec<String>,
    pub customized: bool,
    /// Content digest of every file, used to detect a concurrent change.
    pub signature: String,
}

/// Reads only the bounded legacy scaffold; consumer modules are never compiled or executed.
pub async fn detect_legacy_self_modification_scaffold(
    app_root: &Path,
) -> std::io::Result<Option<LegacySelfModificationScaffold>> {
    let root = app_root.join(LEGACY_SELF_MODIFICATION_ROOT);
    let paths = list_files(&root).await?;
    if !paths.iter().any(|path| path == "agent.rs") {
        return Ok(None);
    }
    let Some(agent) = read_text(&root.join("agent.rs")).await? else {
        return Ok(None);
    };
    if !agent.contains(AGENT_MARKER) {
        return Ok(None);
    }

    let mut signature_entries = Vec::new();
    for path in &paths {
        signature_entries.push(json!([path, read_text(&root.join(path)).await?]));
    }
    let signature = serde_json::Value::Array(signature_entries).to_string();

    let mut customized = paths
        .iter()
        .any(|path| !LEGACY_FILES.contains(&path.as_str()));
    if !customized {
        for (path, defaults) in LEGACY_FILES
            .iter()
            .filter_map(|path| legacy_defaults(path).map(|defaults| (*path, defaults)))
        {
            let actual = read_text(&root.join(path)).await?;
            if !actual.is_some_and(|actual| defaults.contains(&actual.as_str())) {
                customized = true;
                break;
            }
        }
    }
    if !agent.contains(AGENT_IMPORT) {
        customized = true;
    }
    if !read_text(&root.join("sandbox.rs"))
        .await?
        .is_some_and(|sandbox| sandbox.contains(SANDBOX_IMPORT))
    {
        customized = true;
    }

    Ok(Some(LegacySelfModificationScaffold {
        root,
        paths: paths
            .iter()
            .map(|path| format!("{LEGACY_SELF_MODIFICATION_ROOT}/{path}"))
            .collect(),
        customized,
        signature,
    }))
}

/// Rechecks and removes the scaffold. A scaffold that changed while setup waited for approval is
/// left alone.
pub async fn remove_legacy_self_modification_scaffold(
    app_root: &Path,
    scaffold: &LegacySelfModificationScaffold,
) -> std::io::Result<()> {
    let current = detect_legacy_self_modification_scaffold(app_root).await?;
    let unchanged = current.is_some_and(|current| {
        current.root == scaffold.root
            && current.customized == scaffold.customized
            && current.signature == scaffold.signature
    });
    if !unchanged {
        return Err(std::io::Error::other(
            "The self-modification scaffold changed while setup was waiting for cleanup approval.",
        ));
    }
    match tokio::fs::remove_dir_all(&scaffold.root).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Every file under `root`, as sorted `/`-separated relative paths.
async fn list_files(root: &Path) -> std::io::Result<Vec<String>> {
    let mut files = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(directory) = stack.pop() {
        let mut entries = match tokio::fs::read_dir(&directory).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if directory == root {
                    return Ok(Vec::new());
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        while let Some(entry) = entries.next_entry().await? {
            let file_type = entry.file_type().await?;
            if file_type.is_dir() {
                stack.push(entry.path());
            } else if file_type.is_file() {
                let relative = entry
                    .path()
                    .strip_prefix(root)
                    .expect("entries live under root")
                    .to_string_lossy()
                    .replace('\\', "/");
                files.push(relative);
            }
        }
    }
    files.sort();
    Ok(files)
}

async fn read_text(path: &Path) -> std::io::Result<Option<String>> {
    match tokio::fs::read_to_string(path).await {
        Ok(contents) => Ok(Some(contents)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn scaffold(custom: bool) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        let legacy = root.path().join(LEGACY_SELF_MODIFICATION_ROOT);
        tokio::fs::create_dir_all(legacy.join("extensions"))
            .await
            .unwrap();
        for (path, source) in [
            ("agent.rs", LEGACY_AGENT),
            ("config.rs", LEGACY_CONFIG_EMPTY),
            ("sandbox.rs", LEGACY_SANDBOX),
            ("extensions/selfmod.rs", LEGACY_EXTENSION),
        ] {
            let source = if custom && path == "config.rs" {
                format!("{source}// custom\n")
            } else {
                source.to_string()
            };
            tokio::fs::write(legacy.join(path), source).await.unwrap();
        }
        root
    }

    #[tokio::test]
    async fn recognizes_the_default_scaffold_without_evaluating_consumer_code() {
        let root = scaffold(false).await;
        let detected = detect_legacy_self_modification_scaffold(root.path())
            .await
            .unwrap()
            .expect("the default scaffold is detected");
        assert!(!detected.customized);
        assert_eq!(
            detected.paths,
            vec![
                "agent/subagents/self-modification/agent.rs",
                "agent/subagents/self-modification/config.rs",
                "agent/subagents/self-modification/extensions/selfmod.rs",
                "agent/subagents/self-modification/sandbox.rs",
            ]
        );
    }

    #[tokio::test]
    async fn marks_changed_configuration_and_extra_files_as_customized() {
        let root = scaffold(true).await;
        tokio::fs::write(
            root.path()
                .join(LEGACY_SELF_MODIFICATION_ROOT)
                .join("notes.md"),
            "custom",
        )
        .await
        .unwrap();
        let detected = detect_legacy_self_modification_scaffold(root.path())
            .await
            .unwrap()
            .unwrap();
        assert!(detected.customized);
    }

    #[tokio::test]
    async fn rechecks_and_removes_the_scaffold_without_writing_the_extension() {
        let root = scaffold(false).await;
        let detected = detect_legacy_self_modification_scaffold(root.path())
            .await
            .unwrap()
            .unwrap();
        remove_legacy_self_modification_scaffold(root.path(), &detected)
            .await
            .unwrap();
        assert!(
            !root
                .path()
                .join("agent/extensions/self-modification/extension.rs")
                .exists()
        );
        assert!(
            detect_legacy_self_modification_scaffold(root.path())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn rejects_concurrent_changes() {
        let root = scaffold(false).await;
        let detected = detect_legacy_self_modification_scaffold(root.path())
            .await
            .unwrap()
            .unwrap();
        tokio::fs::write(
            root.path()
                .join(LEGACY_SELF_MODIFICATION_ROOT)
                .join("config.rs"),
            format!("{LEGACY_CONFIG_EMPTY}// changed\n"),
        )
        .await
        .unwrap();
        let error = remove_legacy_self_modification_scaffold(root.path(), &detected)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("changed while setup was waiting"),
            "{error}"
        );
        assert!(
            root.path()
                .join(LEGACY_SELF_MODIFICATION_ROOT)
                .join("agent.rs")
                .exists()
        );
    }

    #[tokio::test]
    async fn ignores_a_missing_or_foreign_directory() {
        let root = tempfile::tempdir().unwrap();
        assert!(
            detect_legacy_self_modification_scaffold(root.path())
                .await
                .unwrap()
                .is_none()
        );
        let legacy = root.path().join(LEGACY_SELF_MODIFICATION_ROOT);
        tokio::fs::create_dir_all(&legacy).await.unwrap();
        tokio::fs::write(legacy.join("agent.rs"), "fn agent() {}\n")
            .await
            .unwrap();
        assert!(
            detect_legacy_self_modification_scaffold(root.path())
                .await
                .unwrap()
                .is_none()
        );
    }
}
