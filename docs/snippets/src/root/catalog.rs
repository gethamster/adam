//! Snippets for `docs/install-integrations.md` and `docs/README.md`.
//!
//! `adam-catalog` is the parsed, embedded `crates/adam-catalog/catalog.toml` — 93 entries (28
//! channels, 45 connections, 8 extensions, 8 instrumentation, 4 memory), the same catalog `eve
//! registry list`/`eve add` read from `packages/eve-catalog`. There is no `adam add`/`adam
//! registry` CLI yet (see `docs/install-integrations.md`), so this crate-level lookup is the
//! honest, real way to browse it today.

/// Every channel integration the catalog knows about, by slug.
pub fn channel_slugs() -> Vec<&'static str> {
    adam_catalog::catalog()
        .channels()
        .map(|entry| entry.slug.as_str())
        .collect()
}

/// Looking up one entry by slug, the way a future `adam registry view <slug>` would.
pub fn describe(slug: &str) -> Option<&'static str> {
    adam_catalog::catalog()
        .get(slug)
        .map(|entry| entry.tagline.as_str())
}

#[cfg(test)]
mod tests {
    #[test]
    fn slack_is_a_cataloged_channel() {
        assert!(super::channel_slugs().contains(&"slack"));
    }

    #[test]
    fn describe_finds_a_known_entry() {
        assert!(super::describe("slack").is_some());
    }

    #[test]
    fn describe_returns_none_for_an_unknown_slug() {
        assert!(super::describe("not-a-real-integration").is_none());
    }
}
