//! Search option matching and virtual search-action identity for setup selectors.

use super::SelectionOption;
use std::sync::Arc;

/// A virtual row appended to local matches for a non-empty type-ahead query (eve's
/// `SearchActionOption`).
#[derive(Clone)]
pub struct SearchActionOption {
    label_fn: Arc<dyn Fn(&str) -> String + Send + Sync>,
}

impl SearchActionOption {
    /// Builds a search action whose row label is computed from the live query.
    #[must_use]
    pub fn new(label_fn: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        Self {
            label_fn: Arc::new(label_fn),
        }
    }

    /// The row's label for `query`.
    #[must_use]
    pub fn label(&self, query: &str) -> String {
        (self.label_fn)(query)
    }
}

impl std::fmt::Debug for SearchActionOption {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SearchActionOption").finish()
    }
}

const SEARCH_ACTION_PREFIX: &str = "\0search-action:";

/// eve's `searchActionValue`: encodes a query behind a virtual search action for picker
/// transport.
#[must_use]
pub fn search_action_value(query: &str) -> String {
    format!("{SEARCH_ACTION_PREFIX}{query}")
}

/// eve's `searchActionQuery`: reads a query from a virtual search action value.
#[must_use]
pub fn search_action_query(value: &str) -> Option<&str> {
    value.strip_prefix(SEARCH_ACTION_PREFIX)
}

/// eve's `filterOptions`: case-insensitive substring match across an option's label, value,
/// hint, focus hint and keywords. An empty query returns every option.
#[must_use]
pub fn filter_selection_options(
    options: &[SelectionOption],
    filter: &str,
    search_action: Option<&SearchActionOption>,
) -> Vec<SelectionOption> {
    let query = filter.trim();
    if query.is_empty() {
        return options.to_vec();
    }
    let needle = query.to_lowercase();
    let matches_needle = |option: &SelectionOption| -> bool {
        option.label.to_lowercase().contains(&needle)
            || option.value.to_lowercase().contains(&needle)
            || option
                .hint
                .as_deref()
                .is_some_and(|hint| hint.to_lowercase().contains(&needle))
            || option
                .focus_hint
                .as_deref()
                .is_some_and(|hint| hint.to_lowercase().contains(&needle))
            || option
                .keywords
                .iter()
                .any(|keyword| keyword.to_lowercase().contains(&needle))
    };
    let mut matches: Vec<SelectionOption> = options
        .iter()
        .filter(|option| !option.trailing_action && matches_needle(option))
        .cloned()
        .collect();
    if let Some(action) = search_action {
        matches.push(SelectionOption {
            value: search_action_value(query),
            label: action.label(query),
            ..SelectionOption::default()
        });
    }
    matches.extend(
        options
            .iter()
            .filter(|option| option.trailing_action)
            .cloned(),
    );
    matches
}
