//! Classifies a batch of changed paths into one rebuild outcome (decision 3 / plan Phase 4):
//! `Unchanged` (nothing that affects a served agent), `Runtime` (markdown/skills/workspace/env —
//! swappable in-process, no `cargo build`), or `Structural` (any `.rs`/`Cargo.*` change — needs a
//! full candidate-worker rebuild). Structural always wins when a batch mixes kinds, since a
//! stale binary can't safely serve a runtime-only overlay swap either.

use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RebuildOutcome {
    Unchanged,
    Runtime,
    Structural,
}

/// Directories ignored everywhere under the app root (`discover/filesystem.ts`'s ignore list,
/// plus adam's own build/artifact directories).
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

fn is_ignored(relative: &Path) -> bool {
    relative.components().any(|component| match component {
        std::path::Component::Normal(name) => IGNORED_DIR_NAMES
            .iter()
            .any(|ignored| name.to_str() == Some(*ignored)),
        _ => false,
    })
}

fn classify_one(relative: &Path) -> RebuildOutcome {
    if is_ignored(relative) {
        return RebuildOutcome::Unchanged;
    }
    let Some(name) = relative.file_name().and_then(|n| n.to_str()) else {
        return RebuildOutcome::Unchanged;
    };
    let ext = relative.extension().and_then(|e| e.to_str());

    // Structural: anything that changes what `cargo build` produces.
    if ext == Some("rs") || name == "Cargo.toml" || name == "Cargo.lock" || name == "build.rs" {
        return RebuildOutcome::Structural;
    }

    // Runtime: markdown (instructions/skills/schedules), the sandbox workspace seed, and env
    // files — all read fresh off disk by a rebuilt overlay, no compiled code involved.
    if ext == Some("md")
        || name.starts_with(".env")
        || relative
            .components()
            .any(|c| c.as_os_str() == "skills" || c.as_os_str() == "workspace")
    {
        return RebuildOutcome::Runtime;
    }

    RebuildOutcome::Unchanged
}

/// Classifies a batch of paths (already relative to, or under, `app_root`) into the single
/// outcome the coordinator should act on: the strictest outcome present wins
/// (`Structural > Runtime > Unchanged`). A path outside `app_root` (a workspace member's shared
/// `src/`, `Cargo.toml` or env files, see [`super::watcher::resolve_watch_set`]) is classified
/// relative to the package root that builds the agent.
pub fn classify_batch(app_root: &Path, paths: &[PathBuf]) -> RebuildOutcome {
    let package_root = crate::project::package_root(app_root);
    paths
        .iter()
        .map(|path| {
            let relative = path
                .strip_prefix(app_root)
                .or_else(|_| path.strip_prefix(&package_root))
                .unwrap_or(path);
            classify_one(relative)
        })
        .max_by_key(|outcome| match outcome {
            RebuildOutcome::Unchanged => 0,
            RebuildOutcome::Runtime => 1,
            RebuildOutcome::Structural => 2,
        })
        .unwrap_or(RebuildOutcome::Unchanged)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(s: &str) -> PathBuf {
        PathBuf::from(s)
    }

    #[test]
    fn rust_and_cargo_files_are_structural() {
        let root = Path::new("/app");
        assert_eq!(
            classify_batch(root, &[p("/app/agent/tools/get_weather.rs")]),
            RebuildOutcome::Structural
        );
        assert_eq!(
            classify_batch(root, &[p("/app/Cargo.toml")]),
            RebuildOutcome::Structural
        );
        assert_eq!(
            classify_batch(root, &[p("/app/Cargo.lock")]),
            RebuildOutcome::Structural
        );
    }

    #[test]
    fn markdown_skills_workspace_and_env_are_runtime() {
        let root = Path::new("/app");
        assert_eq!(
            classify_batch(root, &[p("/app/agent/instructions.md")]),
            RebuildOutcome::Runtime
        );
        assert_eq!(
            classify_batch(root, &[p("/app/agent/skills/forecasting/SKILL.md")]),
            RebuildOutcome::Runtime
        );
        assert_eq!(
            classify_batch(root, &[p("/app/agent/sandbox/workspace/notes.txt")]),
            RebuildOutcome::Runtime
        );
        assert_eq!(
            classify_batch(root, &[p("/app/.env.local")]),
            RebuildOutcome::Runtime
        );
    }

    #[test]
    fn ignored_directories_never_trigger_anything() {
        let root = Path::new("/app");
        assert_eq!(
            classify_batch(root, &[p("/app/target/debug/agent")]),
            RebuildOutcome::Unchanged
        );
        assert_eq!(
            classify_batch(root, &[p("/app/.adam/traces/v1/x/segments/a.json")]),
            RebuildOutcome::Unchanged
        );
    }

    #[test]
    fn unmatched_files_are_unchanged() {
        let root = Path::new("/app");
        assert_eq!(
            classify_batch(root, &[p("/app/README.md")]),
            RebuildOutcome::Runtime,
            "README.md still matches the .md rule; markdown is classified by extension alone"
        );
        assert_eq!(
            classify_batch(root, &[p("/app/notes.txt")]),
            RebuildOutcome::Unchanged
        );
    }

    #[test]
    fn a_workspace_members_shared_package_paths_classify_against_the_package_root() {
        let dir = tempfile::tempdir().unwrap();
        // An ancestor named like an ignored directory must not hide the change.
        let workspace = dir.path().join("target/ws");
        std::fs::create_dir_all(workspace.join("agents/a/agent")).unwrap();
        std::fs::write(workspace.join("Cargo.toml"), "").unwrap();
        let member = workspace.join("agents/a");
        assert_eq!(
            classify_batch(&member, &[workspace.join("src/shared.rs")]),
            RebuildOutcome::Structural
        );
        assert_eq!(
            classify_batch(&member, &[workspace.join("Cargo.toml")]),
            RebuildOutcome::Structural
        );
        assert_eq!(
            classify_batch(&member, &[workspace.join(".env")]),
            RebuildOutcome::Runtime
        );
    }

    #[test]
    fn structural_wins_over_a_mixed_batch() {
        let root = Path::new("/app");
        assert_eq!(
            classify_batch(
                root,
                &[
                    p("/app/agent/instructions.md"),
                    p("/app/agent/tools/get_weather.rs")
                ]
            ),
            RebuildOutcome::Structural
        );
    }
}
