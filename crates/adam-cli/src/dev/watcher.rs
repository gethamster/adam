//! The `notify`-backed adapter that feeds real filesystem events into a
//! [`super::debounce::Debouncer`] and periodically polls it for a settled batch.
//!
//! This module is intentionally thin: everything about *when* a batch is considered settled
//! lives in [`super::debounce`], which is what the debounce/write-stability unit tests exercise
//! directly (real `notify` timing is inherently too flaky to assert on in CI).
//!
//! What is watched is [`WatchSet`], the Rust counterpart of eve's `resolveAuthoredWatchPaths`
//! (`internal/nitro/host/dev-authored-source-watcher.ts`): the agent's own tree, the package's
//! build inputs, the development env files at the project root, and `Cargo.lock` from the app
//! root up to the repository root. For a single-agent crate all of that sits under the app root;
//! for an `agents/<name>` workspace member it adds the workspace package's `src/`, `Cargo.toml`,
//! `build.rs` and env files, which the member's binary is built from.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use notify::{Event, RecursiveMode, Watcher};
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::clock::{Clock, SystemClock};
use super::debounce::Debouncer;

/// Directory names never watched at all (mirrors [`super::classify`]'s ignore list; filtering
/// here additionally keeps `notify` from wasting inotify/FSEvents watches on `target/`).
const IGNORED_DIR_NAMES: &[&str] = &[
    ".devtools",
    ".eve",
    ".adam",
    ".next",
    ".output",
    ".vercel",
    ".git",
    "node_modules",
    "target",
];

fn is_ignored(app_root: &Path, path: &Path) -> bool {
    path.strip_prefix(app_root)
        .unwrap_or(path)
        .components()
        .any(|component| match component {
            std::path::Component::Normal(name) => IGNORED_DIR_NAMES
                .iter()
                .any(|ignored| name.to_str() == Some(*ignored)),
            _ => false,
        })
}

/// eve `DEVELOPMENT_ENV_FILE_NAMES` (`cli/dev/environment.ts`), read from the project root.
pub const DEVELOPMENT_ENV_FILE_NAMES: &[&str] = &[
    ".env.development.local",
    ".env.local",
    ".env.development",
    ".env",
];

/// eve `WATCH_ROOT_MARKER_NAMES`: where the upward `Cargo.lock` search stops (eve's
/// `pnpm-workspace.yaml` has no cargo counterpart; a cargo workspace root is covered by
/// [`resolve_watch_set`]'s `cargo_workspace_root`).
const WATCH_ROOT_MARKER_NAMES: &[&str] = &[".git"];

/// The paths `adam dev` watches for one agent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WatchSet {
    /// Directories watched recursively (minus the ignored build and tool directories below each one).
    pub recursive: Vec<PathBuf>,
    /// Single files, watched through their parent directory so editors' atomic rename-saves and
    /// files created later are still seen.
    pub files: Vec<PathBuf>,
}

impl WatchSet {
    /// Whether a changed `path` belongs to this set.
    pub fn covers(&self, path: &Path) -> bool {
        self.files.iter().any(|file| file == path)
            || self
                .recursive
                .iter()
                .any(|root| path.starts_with(root) && !is_ignored(root, path))
    }

    fn under_recursive_root(&self, path: &Path) -> bool {
        self.recursive.iter().any(|root| path.starts_with(root))
    }

    fn add_file(&mut self, path: PathBuf) {
        if !self.under_recursive_root(&path) && !self.files.contains(&path) {
            self.files.push(path);
        }
    }

    fn add_recursive(&mut self, path: PathBuf) {
        if !self.under_recursive_root(&path) {
            self.files.retain(|file| !file.starts_with(&path));
            self.recursive.push(path);
        }
    }
}

/// eve `resolveAuthoredWatchPaths`, for a cargo package. `package_root` is the directory whose
/// `Cargo.toml` builds the agent (the app root itself, or the workspace root for an
/// `agents/<name>` member) and `cargo_workspace_root` the enclosing cargo workspace, if any.
///
/// - the app root, recursively (eve: the agent root plus the app root's config files);
/// - the package's `src/` (recursively), `Cargo.toml` and `build.rs` (eve: `package.json`,
///   `tsconfig*.json` and the source-snapshot paths the agent imports from outside its root);
/// - the development env files at the package root (eve: `getDevelopmentEnvironmentFilePaths`
///   at the project root);
/// - `Cargo.lock` in the app root and each ancestor up to the first `.git` (eve:
///   `resolveLockfileSearchDirectories` over its lockfile names), plus the cargo workspace
///   root's `Cargo.toml` and `Cargo.lock`, which hold the profiles and resolved dependencies.
/// - `extension_sources`: the authored source root of every extension crate the agent mounts
///   through a path dependency ([`super::extension_watch::discover_mounted_extensions`]), so an
///   edit there is seen at all (eve's own workspace-extension watcher covers the same trees; see
///   `test/scenarios/dev-server-apps.scenario.test.ts`'s "rebuilds mounted workspace extensions
///   from source and preserves the active dist on failure").
pub fn resolve_watch_set(
    app_root: &Path,
    package_root: &Path,
    cargo_workspace_root: Option<&Path>,
    extension_sources: &[PathBuf],
) -> WatchSet {
    let mut set = WatchSet::default();
    set.add_recursive(app_root.to_path_buf());
    let src = package_root.join("src");
    if src.is_dir() {
        set.add_recursive(src);
    }
    set.add_file(package_root.join("Cargo.toml"));
    set.add_file(package_root.join("build.rs"));
    for name in DEVELOPMENT_ENV_FILE_NAMES {
        set.add_file(package_root.join(name));
    }
    for directory in lockfile_search_directories(app_root) {
        set.add_file(directory.join("Cargo.lock"));
    }
    if let Some(root) = cargo_workspace_root {
        set.add_file(root.join("Cargo.toml"));
        set.add_file(root.join("Cargo.lock"));
    }
    for source in extension_sources {
        set.add_recursive(source.clone());
    }
    set
}

/// eve `resolveLockfileSearchDirectories`: the app root and its ancestors up to (and including)
/// the first one holding a watch-root marker; just the app root when no ancestor has one.
fn lockfile_search_directories(app_root: &Path) -> Vec<PathBuf> {
    let mut directories = Vec::new();
    for directory in app_root.ancestors() {
        directories.push(directory.to_path_buf());
        if WATCH_ROOT_MARKER_NAMES
            .iter()
            .any(|marker| directory.join(marker).exists())
        {
            return directories;
        }
    }
    vec![app_root.to_path_buf()]
}

/// Watches `set` and sends settled batches of changed paths on the returned channel until the
/// returned handle is dropped.
pub fn watch(
    set: WatchSet,
) -> notify::Result<(mpsc::UnboundedReceiver<Vec<PathBuf>>, WatchHandle)> {
    let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<PathBuf>();
    let filter = set.clone();
    let mut watcher = notify::recommended_watcher(move |event: notify::Result<Event>| {
        let Ok(event) = event else { return };
        for path in event.paths {
            if filter.covers(&path) {
                let _ = raw_tx.send(path);
            }
        }
    })?;
    for root in &set.recursive {
        watcher.watch(root, RecursiveMode::Recursive)?;
    }
    let mut parents: Vec<&Path> = Vec::new();
    for file in &set.files {
        if let Some(parent) = file.parent()
            && parent.is_dir()
            && !parents.contains(&parent)
        {
            parents.push(parent);
        }
    }
    for parent in parents {
        watcher.watch(parent, RecursiveMode::NonRecursive)?;
    }

    let (batch_tx, batch_rx) = mpsc::unbounded_channel::<Vec<PathBuf>>();
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let debouncer = Arc::new(Mutex::new(Debouncer::new()));
    {
        let debouncer = debouncer.clone();
        let clock = clock.clone();
        tokio::spawn(async move {
            while let Some(path) = raw_rx.recv().await {
                debouncer.lock().record_event(path, clock.now_ms());
            }
        });
    }
    {
        let debouncer = debouncer.clone();
        let clock = clock.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let batch = debouncer.lock().poll_ready(clock.now_ms());
                if let Some(batch) = batch
                    && batch_tx.send(batch).is_err()
                {
                    return;
                }
            }
        });
    }

    Ok((batch_rx, WatchHandle { _watcher: watcher }))
}

/// Keeps the underlying `notify` watcher alive; dropping it stops watching.
pub struct WatchHandle {
    _watcher: notify::RecommendedWatcher,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "").unwrap();
    }

    #[test]
    fn a_single_agent_crate_watches_its_root_and_lockfiles_up_to_the_repository() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let app = repo.join("apps/hello");
        touch(&app.join("Cargo.toml"));
        touch(&app.join("src/main.rs"));
        let set = resolve_watch_set(&app, &app, None, &[]);
        assert_eq!(set.recursive, vec![app.clone()]);
        assert_eq!(
            set.files,
            vec![repo.join("apps/Cargo.lock"), repo.join("Cargo.lock")]
        );
        assert!(set.covers(&app.join("agent/tools/x.rs")));
        assert!(set.covers(&app.join(".env.local")));
        assert!(set.covers(&repo.join("Cargo.lock")));
        assert!(!set.covers(&app.join("target/debug/hello")));
        assert!(!set.covers(&repo.join("apps/other/src/lib.rs")));
    }

    #[test]
    fn a_workspace_member_also_watches_the_shared_package_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("ws");
        touch(&workspace.join("Cargo.toml"));
        touch(&workspace.join("src/main.rs"));
        let member = workspace.join("agents/a");
        std::fs::create_dir_all(member.join("agent")).unwrap();
        let set = resolve_watch_set(&member, &workspace, Some(&workspace), &[]);
        assert_eq!(set.recursive, vec![member.clone(), workspace.join("src")]);
        for covered in [
            member.join("agent/instructions.md"),
            workspace.join("src/main.rs"),
            workspace.join("src/shared/mod.rs"),
            workspace.join("Cargo.toml"),
            workspace.join("Cargo.lock"),
            workspace.join("build.rs"),
            workspace.join(".env"),
            workspace.join(".env.development.local"),
        ] {
            assert!(set.covers(&covered), "{} is watched", covered.display());
        }
        for ignored in [
            workspace.join("agents/b/agent/instructions.md"),
            workspace.join("README.md"),
            workspace.join("target/debug/ws"),
            member.join(".adam/logs/dev.log"),
        ] {
            assert!(
                !set.covers(&ignored),
                "{} is not watched",
                ignored.display()
            );
        }
    }
}
