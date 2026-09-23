//! Shared staleness selection for local sandbox template stores
//! (`execution/sandbox/bindings/local-template-prune.ts`): the Docker template-image markers
//! (`adam-sandbox-docker`'s `templates` module) and any other local template cache.
//!
//! An entry is stale when it is neither among the `retain_count` most recently used entries nor
//! used within the trailing `recent_window_ms`.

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
}
