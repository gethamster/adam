//! Shared staleness selection for local sandbox template stores
//! (`execution/sandbox/bindings/local-template-prune.ts`): the Docker template-image markers
//! (`adam-sandbox-docker`'s `templates` module) and the shell and process backends' template
//! directories.
//!
//! An entry is stale when it is neither among the `retain_count` most recently used entries nor
//! used within the trailing `recent_window_ms`.
//!
//! The directory helpers ([`prune_template_directories`], [`touch_template_directory`],
//! [`temporary_template_directory`], [`publish_template_directory`]) port the directory-cache
//! half of eve's just-bash backend (`just-bash.ts`): a template is built in a
//! `<name>.<unique>.tmp` sibling and renamed into place, a reused template is touched, and
//! pruning removes stale templates beyond the retain count plus every stale temporary
//! (retain count 0), since a leftover temporary is a build that crashed or lost a race.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use adam_definitions::BoxError;

/// How recently a template must have been used to survive pruning regardless of the retain
/// count (15 minutes).
pub const LOCAL_SANDBOX_TEMPLATE_RECENT_WINDOW_MS: i64 = 15 * 60 * 1000;
/// How many most-recently-used templates always survive pruning.
pub const LOCAL_SANDBOX_TEMPLATE_RETAIN_COUNT: usize = 5;

/// One entry of a local template store, carrying its last-use time in epoch milliseconds.
pub trait TemplateEntry {
    fn mtime_ms(&self) -> i64;
}

/// Pruning thresholds for [`select_stale_template_entries`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StaleTemplateSelection {
    pub now: i64,
    pub recent_window_ms: i64,
    pub retain_count: usize,
}

/// The entries that are neither among the `retain_count` newest nor inside the recency window,
/// newest first.
pub fn select_stale_template_entries<T: TemplateEntry + Clone>(
    entries: &[T],
    input: StaleTemplateSelection,
) -> Vec<T> {
    let mut sorted = entries.to_vec();
    sorted.sort_by_key(|entry| std::cmp::Reverse(entry.mtime_ms()));
    sorted
        .into_iter()
        .enumerate()
        .filter(|(index, entry)| {
            *index >= input.retain_count && input.now - entry.mtime_ms() > input.recent_window_ms
        })
        .map(|(_, entry)| entry)
        .collect()
}

/// Thresholds for [`prune_template_directories`]; `None` fields take eve's defaults.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruneTemplateDirectoriesInput {
    /// Epoch milliseconds; defaults to the wall clock.
    pub now: Option<i64>,
    pub recent_window_ms: Option<i64>,
    pub retain_count: Option<usize>,
}

/// The suffix of an in-progress template build.
pub const TEMPORARY_TEMPLATE_SUFFIX: &str = ".tmp";

#[derive(Clone, Debug)]
struct TemplateDirectory {
    mtime_ms: i64,
    path: PathBuf,
}

impl TemplateEntry for TemplateDirectory {
    fn mtime_ms(&self) -> i64 {
        self.mtime_ms
    }
}

/// The wall clock, for file mtimes and the default prune time. Template directories are host
/// cache state touched outside any workflow body, so the `disallowed-methods` rule (aimed at
/// durable workflow bodies) does not apply; this is the one call site in the module.
#[allow(clippy::disallowed_methods)]
fn wall_clock_now() -> SystemTime {
    SystemTime::now()
}

fn epoch_ms(time: SystemTime) -> i64 {
    i64::try_from(
        time.duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_millis(),
    )
    .unwrap_or(i64::MAX)
}

/// Removes stale template directories under `templates_directory` (eve
/// `pruneJustBashSandboxTemplates`): finished templates beyond the retain count and outside the
/// recency window, and every temporary (`*.tmp`) build directory outside the recency window.
/// A missing directory prunes nothing. Returns the removed paths.
pub async fn prune_template_directories(
    templates_directory: &Path,
    input: PruneTemplateDirectoriesInput,
) -> Result<Vec<PathBuf>, BoxError> {
    let now = input.now.unwrap_or_else(|| epoch_ms(wall_clock_now()));
    let recent_window_ms = input
        .recent_window_ms
        .unwrap_or(LOCAL_SANDBOX_TEMPLATE_RECENT_WINDOW_MS);
    let retain_count = input
        .retain_count
        .unwrap_or(LOCAL_SANDBOX_TEMPLATE_RETAIN_COUNT);
    let mut entries = match tokio::fs::read_dir(templates_directory).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut templates = Vec::new();
    let mut temporaries = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        if !entry.file_type().await?.is_dir() {
            continue;
        }
        let directory = TemplateDirectory {
            mtime_ms: epoch_ms(entry.metadata().await?.modified()?),
            path: entry.path(),
        };
        if entry
            .file_name()
            .to_string_lossy()
            .ends_with(TEMPORARY_TEMPLATE_SUFFIX)
        {
            temporaries.push(directory);
        } else {
            templates.push(directory);
        }
    }
    let stale_templates = select_stale_template_entries(
        &templates,
        StaleTemplateSelection {
            now,
            recent_window_ms,
            retain_count,
        },
    );
    let stale_temporaries = select_stale_template_entries(
        &temporaries,
        StaleTemplateSelection {
            now,
            recent_window_ms,
            retain_count: 0,
        },
    );
    let mut removed = Vec::new();
    for entry in stale_templates.into_iter().chain(stale_temporaries) {
        match tokio::fs::remove_dir_all(&entry.path).await {
            Ok(()) => removed.push(entry.path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(removed)
}

/// The shell backend's template directory (`adam-sandbox-shell`):
/// `<appRoot>/.adam/sandbox/shell/templates`.
pub fn shell_templates_directory(app_root: &str) -> PathBuf {
    Path::new(app_root)
        .join(".adam")
        .join("sandbox")
        .join("shell")
        .join("templates")
}

/// The process backend's template directory (`adam-sandbox-process`):
/// `<appRoot>/.adam/sandbox/templates`.
pub fn process_templates_directory(app_root: &str) -> PathBuf {
    Path::new(app_root)
        .join(".adam")
        .join("sandbox")
        .join("templates")
}

/// Prunes both directory-backed local backends' templates for one application, the directory
/// half of eve's `pruneLocalSandboxTemplates` (the Docker half lives in `adam-sandbox-docker`).
/// Kept here, beside the layout, so `adam dev` can prune without linking either backend.
pub async fn prune_local_template_directories(
    app_root: &str,
    input: PruneTemplateDirectoriesInput,
) -> Result<Vec<PathBuf>, BoxError> {
    let mut removed =
        prune_template_directories(&shell_templates_directory(app_root), input).await?;
    removed
        .extend(prune_template_directories(&process_templates_directory(app_root), input).await?);
    Ok(removed)
}

/// Marks a template directory as used now (eve `touchDirectory`), so pruning keeps it.
pub fn touch_template_directory(path: &Path) -> Result<(), BoxError> {
    std::fs::File::open(path)?.set_modified(wall_clock_now())?;
    Ok(())
}

/// A fresh sibling of `template_dir` to build the template in before
/// [`publish_template_directory`] renames it into place
/// (`${templateRootPath}.${randomUUID()}.tmp`).
pub fn temporary_template_directory(template_dir: &Path) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let unique = format!(
        "{}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed),
        wall_clock_now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_nanos()
    );
    let mut name = template_dir
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(format!(".{unique}{TEMPORARY_TEMPLATE_SUFFIX}"));
    template_dir.with_file_name(name)
}

/// Renames a finished template build into place. Returns `false` when another build published
/// the same template first (the rename failed and the template now exists); the temporary is
/// then removed and the caller reuses the published template. Any other failure removes the
/// temporary and is returned.
pub async fn publish_template_directory(
    temporary: &Path,
    template_dir: &Path,
) -> Result<bool, BoxError> {
    if let Some(parent) = template_dir.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    match tokio::fs::rename(temporary, template_dir).await {
        Ok(()) => Ok(true),
        Err(error) => {
            let _ = tokio::fs::remove_dir_all(temporary).await;
            if tokio::fs::try_exists(template_dir).await.unwrap_or(false) {
                Ok(false)
            } else {
                Err(error.into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[derive(Clone, Debug, PartialEq)]
    struct Entry {
        mtime_ms: i64,
        name: &'static str,
    }

    impl TemplateEntry for Entry {
        fn mtime_ms(&self) -> i64 {
            self.mtime_ms
        }
    }

    const NOW: i64 = 100_000;

    fn names(entries: Vec<Entry>) -> Vec<&'static str> {
        entries.into_iter().map(|entry| entry.name).collect()
    }

    fn entry(mtime_ms: i64, name: &'static str) -> Entry {
        Entry { mtime_ms, name }
    }

    #[test]
    fn keeps_the_retained_most_recent_entries_regardless_of_age() {
        let entries = [
            entry(10, "oldest"),
            entry(50_000, "middle"),
            entry(99_000, "newest"),
        ];
        let stale = select_stale_template_entries(
            &entries,
            StaleTemplateSelection {
                now: NOW,
                recent_window_ms: 1_000,
                retain_count: 2,
            },
        );
        assert_eq!(names(stale), vec!["oldest"]);
    }

    #[test]
    fn keeps_entries_inside_the_recency_window_even_beyond_the_retain_count() {
        let entries = [
            entry(NOW - 500, "recent-a"),
            entry(NOW - 600, "recent-b"),
            entry(NOW - 700, "recent-c"),
        ];
        let stale = select_stale_template_entries(
            &entries,
            StaleTemplateSelection {
                now: NOW,
                recent_window_ms: 1_000,
                retain_count: 1,
            },
        );
        assert_eq!(stale, Vec::<Entry>::new());
    }

    #[test]
    fn returns_everything_outside_both_protections() {
        let entries = [entry(10, "a"), entry(20, "b")];
        let stale = select_stale_template_entries(
            &entries,
            StaleTemplateSelection {
                now: NOW,
                recent_window_ms: 1_000,
                retain_count: 0,
            },
        );
        assert_eq!(names(stale), vec!["b", "a"]);
    }

    // Ported from eve `microsandbox.scenario.test.ts` "pruneMicrosandboxTemplates", the one eve
    // test over a directory template cache (just-bash's `pruneJustBashSandboxTemplates` applies
    // the same rules to its own directory and has no dedicated test).
    #[tokio::test]
    async fn prunes_stale_cached_templates_while_preserving_retained_and_recent_templates() {
        let temp = tempfile::tempdir().unwrap();
        let templates_root = temp.path().join("templates");
        let now: i64 = 1_000_000_000_000;
        let at = |offset_ms: i64| filetime::FileTime::from_unix_time((now - offset_ms) / 1_000, 0);
        let cases = [
            ("recent", 1_000),
            ("retained", 20_000),
            ("stale", 30_000),
            ("stale-publish.tmp", 30_000),
            ("recent-publish.tmp", 1_000),
        ];
        for (name, _) in cases {
            let root = templates_root.join(name);
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join("marker.txt"), name).unwrap();
        }
        for (name, offset) in cases {
            filetime::set_file_mtime(templates_root.join(name), at(offset)).unwrap();
        }

        prune_template_directories(
            &templates_root,
            PruneTemplateDirectoriesInput {
                now: Some(now),
                recent_window_ms: Some(5_000),
                retain_count: Some(2),
            },
        )
        .await
        .unwrap();

        let mut remaining: Vec<String> = std::fs::read_dir(&templates_root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        remaining.sort();
        assert_eq!(remaining, vec!["recent", "recent-publish.tmp", "retained"]);
    }

    #[tokio::test]
    async fn pruning_a_missing_templates_directory_is_a_no_op() {
        let temp = tempfile::tempdir().unwrap();
        let removed = prune_template_directories(
            &temp.path().join("absent"),
            PruneTemplateDirectoriesInput::default(),
        )
        .await
        .unwrap();
        assert!(removed.is_empty());
    }

    #[tokio::test]
    async fn touching_a_template_protects_it_from_pruning() {
        let temp = tempfile::tempdir().unwrap();
        let templates_root = temp.path().join("templates");
        let template = templates_root.join("tpl");
        std::fs::create_dir_all(&template).unwrap();
        filetime::set_file_mtime(&template, filetime::FileTime::from_unix_time(1, 0)).unwrap();
        touch_template_directory(&template).unwrap();
        let removed = prune_template_directories(
            &templates_root,
            PruneTemplateDirectoriesInput {
                retain_count: Some(0),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(removed.is_empty());
        assert!(template.exists());
    }

    #[tokio::test]
    async fn publishing_renames_the_build_and_a_lost_race_reuses_the_winner() {
        let temp = tempfile::tempdir().unwrap();
        let template = temp.path().join("templates").join("tpl");
        let first = temporary_template_directory(&template);
        let second = temporary_template_directory(&template);
        assert_ne!(first, second);
        assert!(
            first
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("tpl.")
        );
        assert!(first.to_string_lossy().ends_with(TEMPORARY_TEMPLATE_SUFFIX));
        for build in [&first, &second] {
            std::fs::create_dir_all(build).unwrap();
            std::fs::write(build.join("marker.txt"), build.to_string_lossy().as_bytes()).unwrap();
        }
        // Both builds are non-empty, so the second rename fails instead of replacing the first.
        assert!(publish_template_directory(&first, &template).await.unwrap());
        assert!(
            !publish_template_directory(&second, &template)
                .await
                .unwrap()
        );
        assert!(!first.exists());
        assert!(!second.exists());
        assert_eq!(
            std::fs::read_to_string(template.join("marker.txt")).unwrap(),
            first.to_string_lossy()
        );
    }
}
