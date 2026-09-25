//! Entries a scaffold may coexist with in an otherwise-empty target directory
//! (eve `setup/scaffold/create-in-place.ts`, tests ported from
//! `setup/scaffold/create-in-place.test.ts`).
//!
//! Unlike `crates/adam-extension/src/init.rs`'s trimmed copy of this list (which
//! drops the Node-version-manager markers because `adam extension init` primes
//! no Node tooling), this port keeps eve's full list: `scaffold_base_project`
//! and friends coexist with a checkout that predates `adam init`, same as eve.

/// Entries eve allows a create-in-place scaffold to coexist with.
const ALLOWED_CREATE_IN_PLACE_ENTRIES: &[&str] = &[
    ".DS_Store",
    ".git",
    ".gitkeep",
    ".hg",
    ".node-version",
    ".nvmrc",
    ".protolock",
    ".prototools",
    ".tool-versions",
    "devenv.lock",
    "devenv.nix",
    "devenv.yaml",
    "devbox.json",
    "devbox.lock",
    "flake.lock",
    "flake.nix",
];

/// True when `entry` is a per-variant mise config/lock file
/// (`mise.<variant>.toml` / `mise.<variant>.lock`, `variant` non-empty and not
/// `local`) shared across an existing polyglot repo, which `adam init` should
/// not treat as blocking.
fn is_shared_mise_entry(entry: &str) -> bool {
    let filename = entry.strip_prefix('.').unwrap_or(entry);
    let mut segments = filename.split('.');
    let Some(first) = segments.next() else {
        return false;
    };
    if first != "mise" {
        return false;
    }
    let rest: Vec<&str> = segments.collect();
    let Some((extension, variants)) = rest.split_last() else {
        return false;
    };
    (*extension == "toml" || *extension == "lock")
        && variants
            .iter()
            .all(|variant| !variant.is_empty() && *variant != "local")
}

/// The subset of `entries` that blocks a create-in-place scaffold: everything
/// not on the allow list and not a shared mise config.
pub fn blocking_create_in_place_entries(entries: &[String]) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| {
            !ALLOWED_CREATE_IN_PLACE_ENTRIES.contains(&entry.as_str())
                && !is_shared_mise_entry(entry)
        })
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owned(entries: &[&str]) -> Vec<String> {
        entries.iter().map(|entry| (*entry).to_string()).collect()
    }

    #[test]
    fn allows_harmless_entries() {
        let entries = owned(&[".git", ".gitkeep", ".DS_Store", "flake.nix"]);
        assert!(blocking_create_in_place_entries(&entries).is_empty());
    }

    #[test]
    fn blocks_unknown_entries() {
        let entries = owned(&["README.md", ".git"]);
        assert_eq!(
            blocking_create_in_place_entries(&entries),
            vec!["README.md".to_string()]
        );
    }

    #[test]
    fn recognizes_shared_mise_entries() {
        assert!(is_shared_mise_entry("mise.toml"));
        assert!(is_shared_mise_entry(".mise.lock"));
        assert!(is_shared_mise_entry("mise.dev.toml"));
        assert!(!is_shared_mise_entry("mise.local.toml"));
        assert!(!is_shared_mise_entry("miseconfig.toml"));
        assert!(!is_shared_mise_entry("mise"));
    }

    #[test]
    fn shared_mise_entries_do_not_block() {
        let entries = owned(&["mise.dev.toml", "mise.ci.lock"]);
        assert!(blocking_create_in_place_entries(&entries).is_empty());
    }

    #[test]
    fn local_mise_variant_blocks() {
        let entries = owned(&["mise.local.toml"]);
        assert_eq!(
            blocking_create_in_place_entries(&entries),
            vec!["mise.local.toml".to_string()]
        );
    }

    /// eve: "allows source-controlled development environment manifests
    /// needed before init" (exact eve input array).
    #[test]
    fn allows_source_controlled_development_environment_manifests_needed_before_init() {
        let entries = owned(&[
            "mise.toml",
            ".mise.toml",
            "mise.lock",
            ".mise.lock",
            "mise.test.toml",
            ".mise.ci.lock",
            ".tool-versions",
            ".nvmrc",
            ".node-version",
            ".prototools",
            ".protolock",
            "devbox.json",
            "devbox.lock",
            "flake.nix",
            "flake.lock",
            "devenv.nix",
            "devenv.yaml",
            "devenv.lock",
        ]);
        assert!(blocking_create_in_place_entries(&entries).is_empty());
    }

    /// eve: "blocks private configuration and scaffold conflicts" (exact eve
    /// input array).
    #[test]
    fn blocks_private_configuration_and_scaffold_conflicts() {
        let entries = owned(&[
            "mise.local.toml",
            ".mise.local.lock",
            "mise.test.local.toml",
            "devenv.local.nix",
            "devenv.local.yaml",
            ".envrc",
            ".npmrc",
            ".gitignore",
            "package.json",
            "pnpm-workspace.yaml",
            "mise..toml",
            "mise.test.json",
            "misery.toml",
        ]);
        assert_eq!(blocking_create_in_place_entries(&entries), entries);
    }
}
