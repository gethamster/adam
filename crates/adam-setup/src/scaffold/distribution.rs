//! Where a scaffolded project gets its adam crates from.
//!
//! adam is distributed as git dependencies pinned to a release tag, not through crates.io: every
//! adam crate lives in one (private) repository, and a release tag `vX.Y.Z` is cut whenever the
//! workspace version is `X.Y.Z` (see `.github/workflows/release.yml` and
//! `cargo run -p xtask -- check-release-version`). A scaffolded project therefore depends on
//!
//! ```toml
//! adam = { git = "https://github.com/gethamster/adam", tag = "v0.1.0" }
//! ```
//!
//! where the tag is this binary's own `CARGO_PKG_VERSION`, so the CLI and the crates it scaffolds
//! against always come from the same release. `--adam-path <checkout>` (env
//! [`ADAM_LOCAL_PATH_ENV`]) swaps every adam crate for a path dependency under that checkout
//! instead, for local development and the e2e fixtures.

use std::path::Path;

/// The repository every adam crate is fetched from.
pub const ADAM_GIT_REPOSITORY: &str = "https://github.com/gethamster/adam";

/// Environment variable naming a local adam checkout to scaffold path dependencies against
/// (the `--adam-path` flag's env form).
pub const ADAM_LOCAL_PATH_ENV: &str = "ADAM_LOCAL_PATH";

/// The release tag for an adam version: `v` followed by the version.
pub fn adam_release_tag(adam_version: &str) -> String {
    format!("v{}", adam_version.trim_start_matches('v'))
}

/// The inline TOML value for one adam crate dependency: `{ path = "<checkout>/crates/<name>" }`
/// under a local checkout, otherwise `{ git = "<repo>", tag = "v<version>" }`.
pub fn adam_crate_dependency(
    crate_name: &str,
    adam_version: &str,
    adam_path: Option<&str>,
) -> String {
    match adam_path {
        Some(root) => format!(
            "{{ path = {:?} }}",
            Path::new(root)
                .join("crates")
                .join(crate_name)
                .display()
                .to_string()
        ),
        None => format!(
            "{{ git = {ADAM_GIT_REPOSITORY:?}, tag = {:?} }}",
            adam_release_tag(adam_version)
        ),
    }
}

/// The local adam checkout an existing crate manifest already depends on: `<checkout>` when its
/// `adam` dependency is `{ path = "<checkout>/crates/adam" }`, `None` for a git or registry
/// dependency. Crates a later setup adds next to the project (the Web Chat client) take their
/// adam crates from the same place as the project instead of a release tag.
pub fn manifest_adam_checkout(cargo_toml: &str) -> Option<String> {
    let document: toml_edit::DocumentMut = cargo_toml.parse().ok()?;
    let adam = document.get("dependencies")?.get("adam")?;
    let path = adam
        .as_inline_table()
        .and_then(|table| table.get("path"))
        .or_else(|| {
            adam.as_table()
                .and_then(|table| table.get("path")?.as_value())
        })?
        .as_str()?;
    let crate_dir = Path::new(path);
    if crate_dir.file_name()? != "adam" {
        return None;
    }
    let crates_dir = crate_dir.parent()?;
    if crates_dir.file_name()? != "crates" {
        return None;
    }
    Some(crates_dir.parent()?.to_str()?.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_checkout_behind_a_path_dependency() {
        assert_eq!(
            manifest_adam_checkout("[dependencies]\nadam = { path = \"/checkout/crates/adam\" }\n"),
            Some("/checkout".to_string())
        );
        assert_eq!(
            manifest_adam_checkout("[dependencies.adam]\npath = \"/checkout/crates/adam\"\n"),
            Some("/checkout".to_string())
        );
        assert_eq!(
            manifest_adam_checkout(
                "[dependencies]\nadam = { git = \"https://github.com/gethamster/adam\", tag = \"v0.1.0\" }\n"
            ),
            None
        );
        assert_eq!(
            manifest_adam_checkout("[dependencies]\nadam = { path = \"../vendor/adam\" }\n"),
            None
        );
    }

    #[test]
    fn defaults_to_a_git_dependency_pinned_to_the_release_tag() {
        assert_eq!(
            adam_crate_dependency("adam", "0.4.2", None),
            "{ git = \"https://github.com/gethamster/adam\", tag = \"v0.4.2\" }"
        );
    }

    #[test]
    fn a_local_checkout_yields_a_path_dependency() {
        assert_eq!(
            adam_crate_dependency("adam-build", "0.4.2", Some("/checkout")),
            "{ path = \"/checkout/crates/adam-build\" }"
        );
    }

    #[test]
    fn the_release_tag_is_never_double_prefixed() {
        assert_eq!(adam_release_tag("1.0.0"), "v1.0.0");
        assert_eq!(adam_release_tag("v1.0.0"), "v1.0.0");
    }
}
