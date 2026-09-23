//! Resolving the project's package manager (eve `setup/package-manager.ts`).
//!
//! An adam agent directory is a **cargo crate**, so eve's four-way
//! pnpm/npm/yarn/bun detection collapses onto cargo. The *shape* is eve's,
//! unchanged, because callers across the setup tier depend on it: facts are
//! gathered first ([`resolve_package_manager`]), the resolution names how it
//! was identified ([`PackageManagerSource`]), and [`detect_package_manager`]
//! walks ancestors when the project directory itself says nothing.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::env::Env;
use crate::path_exists::path_exists;

/// The package manager an adam project is built with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PackageManagerKind {
    #[default]
    Cargo,
}

impl PackageManagerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cargo => "cargo",
        }
    }

    pub fn parse_str(value: &str) -> Option<Self> {
        (value == "cargo").then_some(Self::Cargo)
    }
}

impl std::fmt::Display for PackageManagerKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How a project's package manager was identified, most authoritative first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PackageManagerSource {
    /// A `[workspace]`/`[package]` table names the crate outright.
    ManifestField,
    /// A lockfile marker was found.
    Lockfile,
    /// Nothing said otherwise.
    Default,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetectedPackageManager {
    pub kind: PackageManagerKind,
    pub source: PackageManagerSource,
    /// The directory the markers were found in, when they were found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<PathBuf>,
}

/// Package-manager marker files in detection precedence order.
const LOCKFILE_MANAGERS: &[(&str, PackageManagerKind)] =
    &[("Cargo.lock", PackageManagerKind::Cargo)];

/// Facts gathered from one directory, before they are resolved.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PackageManagerFacts {
    /// The manifest declared a crate or a workspace here.
    pub manifest_kind: Option<PackageManagerKind>,
    pub lockfiles: Vec<String>,
}

/// Resolves a project's package manager from gathered facts: an explicit
/// manifest declaration wins, then the first known marker, then the default.
pub fn resolve_package_manager(facts: &PackageManagerFacts) -> DetectedPackageManager {
    if let Some(kind) = facts.manifest_kind {
        return DetectedPackageManager {
            kind,
            source: PackageManagerSource::ManifestField,
            root: None,
        };
    }
    for (lockfile, kind) in LOCKFILE_MANAGERS {
        if facts.lockfiles.iter().any(|name| name == lockfile) {
            return DetectedPackageManager {
                kind: *kind,
                source: PackageManagerSource::Lockfile,
                root: None,
            };
        }
    }
    DetectedPackageManager {
        kind: PackageManagerKind::Cargo,
        source: PackageManagerSource::Default,
        root: None,
    }
}

/// Identifies the package manager that launched the current process. cargo
/// exports `CARGO` when it runs a binary, which is the direct analogue of
/// eve's `npm_config_user_agent` probe.
pub fn package_manager_from_launcher(launcher: Option<&str>) -> Option<PackageManagerKind> {
    let launcher = launcher?;
    Path::new(launcher)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .and_then(PackageManagerKind::parse_str)
}

/// Reads [`package_manager_from_launcher`] from the injected environment.
pub fn detect_invoking_package_manager(env: &dyn Env) -> Option<PackageManagerKind> {
    package_manager_from_launcher(env.var("CARGO").as_deref())
}

async fn read_manifest_kind(directory: &Path) -> Option<PackageManagerKind> {
    let manifest = directory.join("Cargo.toml");
    let text = tokio::fs::read_to_string(&manifest).await.ok()?;
    let document: toml::Value = toml::from_str(&text).ok()?;
    (document.get("workspace").is_some() || document.get("package").is_some())
        .then_some(PackageManagerKind::Cargo)
}

async fn detect_in_directory(directory: &Path) -> Option<DetectedPackageManager> {
    let manifest_kind = read_manifest_kind(directory).await;
    let mut lockfiles = Vec::new();
    for (lockfile, _) in LOCKFILE_MANAGERS {
        if path_exists(directory.join(lockfile)).await {
            lockfiles.push((*lockfile).to_string());
        }
    }
    let resolved = resolve_package_manager(&PackageManagerFacts {
        manifest_kind,
        lockfiles,
    });
    (resolved.source != PackageManagerSource::Default).then(|| DetectedPackageManager {
        root: Some(directory.to_path_buf()),
        ..resolved
    })
}

async fn detect_ancestor(project_root: &Path) -> Option<DetectedPackageManager> {
    let mut directory = project_root.parent()?.to_path_buf();
    loop {
        if let Some(detected) = detect_in_directory(&directory).await {
            return Some(detected);
        }
        match directory.parent() {
            Some(parent) if parent != directory => directory = parent.to_path_buf(),
            _ => return None,
        }
    }
}

/// Reads package-manager facts from `project_root`, then walks ancestors.
pub async fn detect_package_manager(project_root: &Path) -> DetectedPackageManager {
    let project_root =
        std::path::absolute(project_root).unwrap_or_else(|_| project_root.to_path_buf());
    if let Some(detected) = detect_in_directory(&project_root).await {
        return detected;
    }
    if let Some(detected) = detect_ancestor(&project_root).await {
        return detected;
    }
    DetectedPackageManager {
        kind: PackageManagerKind::Cargo,
        source: PackageManagerSource::Default,
        root: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    /// eve title: "prefers the packageManager field over lockfiles".
    #[test]
    fn a_manifest_declaration_outranks_a_lockfile() {
        let resolved = resolve_package_manager(&PackageManagerFacts {
            manifest_kind: Some(PackageManagerKind::Cargo),
            lockfiles: vec!["Cargo.lock".to_string()],
        });
        assert_eq!(resolved.source, PackageManagerSource::ManifestField);
    }

    #[test]
    fn a_lockfile_outranks_the_default() {
        let resolved = resolve_package_manager(&PackageManagerFacts {
            manifest_kind: None,
            lockfiles: vec!["Cargo.lock".to_string()],
        });
        assert_eq!(resolved.source, PackageManagerSource::Lockfile);
        assert_eq!(resolved.kind, PackageManagerKind::Cargo);
    }

    /// eve title: "ignores an unknown packageManager field and falls back to
    /// lockfiles". adam's `manifest_kind` is already `Option<PackageManagerKind>`,
    /// so an unrecognized or absent manifest declaration is just `None` —
    /// semantically the same case [`a_lockfile_outranks_the_default`] covers,
    /// named here to match this eve title 1:1.
    #[test]
    fn an_unrecognized_manifest_declaration_falls_back_to_lockfiles() {
        let resolved = resolve_package_manager(&PackageManagerFacts {
            manifest_kind: None,
            lockfiles: vec!["Cargo.lock".to_string()],
        });
        assert_eq!(resolved.source, PackageManagerSource::Lockfile);
        assert_eq!(resolved.kind, PackageManagerKind::Cargo);
    }

    /// eve title: "defaults to pnpm when nothing identifies a manager" — eve's
    /// pnpm default maps to adam's sole [`PackageManagerKind::Cargo`] default.
    #[test]
    fn falls_back_to_the_default_with_no_facts() {
        let resolved = resolve_package_manager(&PackageManagerFacts::default());
        assert_eq!(resolved.source, PackageManagerSource::Default);
        assert_eq!(resolved.kind, PackageManagerKind::Cargo);
    }

    /// eve titles: "reads the launching manager from npm_config_user_agent"
    /// and "yields undefined when the variable is unset".
    #[test]
    fn reads_the_launching_package_manager_from_the_environment() {
        assert_eq!(
            detect_invoking_package_manager(&MapEnv::new().with("CARGO", "/usr/bin/cargo")),
            Some(PackageManagerKind::Cargo)
        );
        assert_eq!(detect_invoking_package_manager(&MapEnv::new()), None);
    }

    /// eve title: "yields undefined for absent or unknown user agent %j"
    /// (three sub-cases: `undefined`, an empty string, and an unrecognized
    /// manager string). eve parses these out of an npm user-agent string;
    /// adam's closest analogue is `package_manager_from_launcher`, the direct
    /// analogue of eve's `npm_config_user_agent` probe (see
    /// [`detect_invoking_package_manager`]'s doc comment).
    #[test]
    fn yields_none_for_an_absent_empty_or_unrecognized_launcher() {
        assert_eq!(package_manager_from_launcher(None), None);
        assert_eq!(package_manager_from_launcher(Some("")), None);
        assert_eq!(package_manager_from_launcher(Some("/usr/bin/vlt")), None);
    }

    #[tokio::test]
    async fn detects_the_project_directory_before_its_ancestors() {
        let root = tempfile::tempdir().expect("tempdir");
        let project = root.path().join("agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        std::fs::write(root.path().join("Cargo.toml"), "[workspace]\n").expect("write");
        std::fs::write(project.join("Cargo.toml"), "[package]\nname = \"agent\"\n").expect("write");
        let detected = detect_package_manager(&project).await;
        assert_eq!(detected.source, PackageManagerSource::ManifestField);
        assert_eq!(detected.root.as_deref(), Some(project.as_path()));
    }

    #[tokio::test]
    async fn walks_up_to_an_ancestor_workspace() {
        let root = tempfile::tempdir().expect("tempdir");
        let project = root.path().join("agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        std::fs::write(root.path().join("Cargo.toml"), "[workspace]\n").expect("write");
        let detected = detect_package_manager(&project).await;
        assert_eq!(detected.source, PackageManagerSource::ManifestField);
        assert_eq!(
            detected.root.as_deref().and_then(Path::file_name),
            root.path().file_name()
        );
    }
}
