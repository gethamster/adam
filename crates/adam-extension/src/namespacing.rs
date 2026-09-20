//! Small extension-slug/namespacing helpers used by this crate's own scaffolding and validation
//! (`init.rs`, `capability_requirements.rs`). Not a reimplementation of adam-compiler's
//! runtime composition-time namespacing (`compiler/source-graph.ts`'s `tools/crm__search`), which
//! already exists per the plan's `adam-compiler` row.

/// Extension slug grammar from the plan's "Filesystem grammar" section
/// (`^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`). Re-exported from `adam_discover::grammar`, which already
/// defines this pattern (`EXTENSION_SLUG_PATTERN`) for discovery's own mount-filename validation —
/// reused here rather than duplicated.
pub use adam_discover::grammar::EXTENSION_SLUG_PATTERN as EXTENSION_SLUG;

/// Joins a namespace and a name with adam's extension-contribution separator.
pub fn namespaced(namespace: &str, name: &str) -> String {
    format!("{namespace}__{name}")
}

/// Splits a namespaced name on the first `__`, returning `(namespace, name)`.
pub fn split_namespaced(value: &str) -> Option<(&str, &str)> {
    value.split_once("__")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_slugs() {
        assert!(EXTENSION_SLUG.is_match("crm"));
        assert!(EXTENSION_SLUG.is_match("crm-tools_2"));
        assert!(!EXTENSION_SLUG.is_match("2crm"));
        assert!(!EXTENSION_SLUG.is_match(""));
        assert!(!EXTENSION_SLUG.is_match(&"a".repeat(65)));
    }

    #[test]
    fn joins_and_splits_namespaced_names() {
        assert_eq!(namespaced("crm", "search"), "crm__search");
        assert_eq!(split_namespaced("crm__search"), Some(("crm", "search")));
        assert_eq!(
            split_namespaced("crm__billing__refund"),
            Some(("crm", "billing__refund"))
        );
        assert_eq!(split_namespaced("no-namespace"), None);
    }
}
