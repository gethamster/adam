//! Discovers extension crates the agent mounts through a path dependency, and refreshes their
//! published `dist` from authored `source` around every `adam dev` candidate build.
//!
//! eve's workspace-extension packages rebuild through its own bundler on a source edit (`pnpm`
//! workspace watch), and a build that fails to produce working output leaves the previous `dist`
//! in place (`test/scenarios/dev-server-apps.scenario.test.ts`'s "rebuilds mounted workspace
//! extensions from source and preserves the active dist on failure"). adam's extension `dist` is a
//! plain file copy of `source` plus a compatibility manifest ([`adam_extension::build_extension()`]),
//! made by discovery, not compilation, so copying it is never itself the point where a broken tool
//! is caught — the *consuming agent's* `cargo build` is. [`rebuild_with_extension_dist_refresh`]
//! therefore snapshots each mounted extension's current `dist`, refreshes it from `source`, runs
//! the real candidate build, and restores every snapshot if that build fails, so a source edit that
//! doesn't compile never leaves a stale-but-broken `dist` behind and never disturbs a `dist` that
//! was never touched by a working generation.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::package_manifest::PackageManifest;

/// One extension crate mounted as a path dependency of the agent crate at a given package root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MountedExtension {
    /// The extension crate's own root directory.
    pub crate_root: PathBuf,
    /// Its authored source root (`[package.metadata.adam.extension] source`), watched for edits.
    pub source_dir: PathBuf,
    /// Its published dist root (`... dist`), refreshed from `source_dir` before every rebuild.
    pub dist_dir: PathBuf,
}

fn path_dependency_roots(package_root: &Path) -> Vec<PathBuf> {
    let Ok(text) = std::fs::read_to_string(package_root.join("Cargo.toml")) else {
        return Vec::new();
    };
    let Ok(value) = text.parse::<toml::Value>() else {
        return Vec::new();
    };
    let mut roots = Vec::new();
    for table_name in ["dependencies", "dev-dependencies", "build-dependencies"] {
        let Some(table) = value.get(table_name).and_then(toml::Value::as_table) else {
            continue;
        };
        for dependency in table.values() {
            if let Some(path) = dependency.get("path").and_then(toml::Value::as_str) {
                roots.push(crate::init::lexically_normalize(&package_root.join(path)));
            }
        }
    }
    roots
}

/// Every extension crate the agent crate at `package_root` mounts through a path dependency
/// (`adam::mount!` reads the mounted module tree from its `dist`; this discovers the same crates
/// from the consumer side, generically, the way `adam_build::agent`'s `dependency_packages` does
/// at build time through `DEP_*_ROOT` — but this runs before any build has happened).
pub fn discover_mounted_extensions(package_root: &Path) -> Vec<MountedExtension> {
    let grammar = ModuleGrammar::rust();
    path_dependency_roots(package_root)
        .into_iter()
        .filter_map(|crate_root| {
            let text = std::fs::read_to_string(crate_root.join("Cargo.toml")).ok()?;
            let manifest = PackageManifest::parse(&grammar, &text).ok()?;
            let roots = manifest.extension_roots()?;
            let source = roots.source?;
            Some(MountedExtension {
                source_dir: crate_root.join(&source),
                dist_dir: crate_root.join(&roots.dist),
                crate_root,
            })
        })
        .collect()
}

fn copy_dir_all(source: &Path, destination: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let destination = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_all(&entry.path(), &destination)?;
        } else {
            std::fs::copy(entry.path(), &destination)?;
        }
    }
    Ok(())
}

fn backup_path(dist_dir: &Path) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "adam-dev-extension-dist-backup-{}-{unique}-{}",
        std::process::id(),
        dist_dir
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("dist")
    ))
}

/// Copies `dist_dir` aside before it is refreshed. `None` when it does not exist yet (an
/// extension whose `dist` has never been built).
fn snapshot(dist_dir: &Path) -> std::io::Result<Option<PathBuf>> {
    if !dist_dir.is_dir() {
        return Ok(None);
    }
    let backup = backup_path(dist_dir);
    copy_dir_all(dist_dir, &backup)?;
    Ok(Some(backup))
}

/// Puts `dist_dir` back exactly as [`snapshot`] found it.
fn restore(dist_dir: &Path, backup: Option<PathBuf>) -> std::io::Result<()> {
    if dist_dir.exists() {
        std::fs::remove_dir_all(dist_dir)?;
    }
    if let Some(backup) = backup {
        std::fs::rename(&backup, dist_dir)?;
    }
    Ok(())
}

fn discard(backup: Option<PathBuf>) {
    if let Some(backup) = backup {
        let _ = std::fs::remove_dir_all(backup);
    }
}

/// Refreshes every mounted extension's `dist` from its authored `source`, runs `build`, and
/// restores every `dist` to its pre-refresh state if `build` fails — so a candidate build that
/// never produces a working worker never leaves a broken or half-updated `dist` on disk either.
pub fn rebuild_with_extension_dist_refresh<T>(
    extensions: &[MountedExtension],
    build: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let mut backups = Vec::with_capacity(extensions.len());
    for extension in extensions {
        backups.push(snapshot(&extension.dist_dir)?);
    }

    let refreshed = extensions.iter().try_for_each(|extension| {
        adam_extension::build_extension(&extension.crate_root)
            .map(|_| ())
            .map_err(|error| {
                anyhow::anyhow!(
                    "refreshing extension dist at {}: {error}",
                    extension.crate_root.display()
                )
            })
    });
    let result = match refreshed {
        Ok(()) => build(),
        Err(error) => Err(error),
    };

    if result.is_ok() {
        for backup in backups {
            discard(backup);
        }
    } else {
        for (extension, backup) in extensions.iter().zip(backups) {
            restore(&extension.dist_dir, backup)?;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, contents: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn extension_crate(root: &Path) {
        write(
            &root.join("Cargo.toml"),
            "[package]\nname = \"widget-extension\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam.extension]\nsource = \"extension\"\ndist = \"dist/extension\"\n",
        );
        write(
            &root.join("extension/extension.rs"),
            "//! widget extension\n",
        );
        write(
            &root.join("extension/tools/widget_ping.rs"),
            "// original\n",
        );
    }

    #[test]
    fn discovers_a_mounted_extension_from_a_path_dependency() {
        let dir = tempfile::tempdir().unwrap();
        let package_root = dir.path().join("agent-crate");
        let extension_root = dir.path().join("widget-extension");
        write(
            &package_root.join("Cargo.toml"),
            "[package]\nname = \"widget-agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nwidget-extension = { path = \"../widget-extension\" }\n",
        );
        extension_crate(&extension_root);

        let mounted = discover_mounted_extensions(&package_root);
        assert_eq!(
            mounted,
            vec![MountedExtension {
                crate_root: extension_root.clone(),
                source_dir: extension_root.join("extension"),
                dist_dir: extension_root.join("dist/extension"),
            }]
        );
    }

    #[test]
    fn ignores_path_dependencies_that_are_not_extension_crates() {
        let dir = tempfile::tempdir().unwrap();
        let package_root = dir.path().join("agent-crate");
        let plain_root = dir.path().join("plain-crate");
        write(
            &package_root.join("Cargo.toml"),
            "[package]\nname = \"agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nplain-crate = { path = \"../plain-crate\" }\n",
        );
        write(
            &plain_root.join("Cargo.toml"),
            "[package]\nname = \"plain-crate\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
        );

        assert_eq!(discover_mounted_extensions(&package_root), Vec::new());
    }

    #[test]
    fn restores_the_prior_dist_when_the_build_fails() {
        let dir = tempfile::tempdir().unwrap();
        let extension_root = dir.path().join("widget-extension");
        extension_crate(&extension_root);
        let extension = MountedExtension {
            source_dir: extension_root.join("extension"),
            dist_dir: extension_root.join("dist/extension"),
            crate_root: extension_root.clone(),
        };

        // The first, successful refresh establishes a baseline `dist`.
        rebuild_with_extension_dist_refresh(std::slice::from_ref(&extension), || {
            Ok::<_, anyhow::Error>(())
        })
        .unwrap();
        let baseline = std::fs::read_to_string(extension.dist_dir.join("tools/widget_ping.rs"))
            .expect("baseline dist file");
        assert_eq!(baseline, "// original\n");

        // A source edit followed by a failing build must not disturb that baseline `dist`.
        write(
            &extension.source_dir.join("tools/widget_ping.rs"),
            "// broken\n",
        );
        let outcome: anyhow::Result<()> =
            rebuild_with_extension_dist_refresh(std::slice::from_ref(&extension), || {
                anyhow::bail!("cargo build failed")
            });
        assert!(outcome.is_err());
        let after_failure =
            std::fs::read_to_string(extension.dist_dir.join("tools/widget_ping.rs")).unwrap();
        assert_eq!(after_failure, "// original\n", "dist reverted on failure");

        // A subsequent successful build does publish the edit.
        rebuild_with_extension_dist_refresh(std::slice::from_ref(&extension), || {
            Ok::<_, anyhow::Error>(())
        })
        .unwrap();
        let after_success =
            std::fs::read_to_string(extension.dist_dir.join("tools/widget_ping.rs")).unwrap();
        assert_eq!(after_success, "// broken\n");
    }
}
