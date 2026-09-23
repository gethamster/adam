//! `cargo xtask check-release-version [--tag vX.Y.Z]`: the release gate that keeps a `v*` tag and
//! the workspace crate versions in lockstep.
//!
//! A scaffolded project depends on adam as `{ git = "...", tag = "v<CARGO_PKG_VERSION>" }`, so the
//! CLI built from tag `vX.Y.Z` must report version `X.Y.Z`, and so must every adam crate that tag
//! serves. `.github/workflows/release.yml` runs this before building anything. `--tag` defaults to
//! `GITHUB_REF_NAME` (set by GitHub Actions for tag pushes).

use anyhow::{Context, Result, bail};
use cargo_metadata::MetadataCommand;

fn parse_tag(args: &[String]) -> Result<String> {
    let mut tag = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--tag" => tag = Some(iter.next().context("--tag needs a value")?.clone()),
            other => {
                bail!("unknown argument {other:?}; usage: check-release-version [--tag vX.Y.Z]")
            }
        }
    }
    match tag {
        Some(tag) => Ok(tag),
        None => {
            std::env::var("GITHUB_REF_NAME").context("pass --tag vX.Y.Z (or set GITHUB_REF_NAME)")
        }
    }
}

/// The version a release tag names: `v1.2.3` -> `1.2.3`.
pub fn tag_version(tag: &str) -> Result<&str> {
    let version = tag
        .strip_prefix('v')
        .with_context(|| format!("release tags look like vX.Y.Z, got {tag:?}"))?;
    if version.split('.').count() < 3 || version.starts_with('.') {
        bail!("release tags look like vX.Y.Z, got {tag:?}");
    }
    Ok(version)
}

/// Workspace members whose version differs from `expected`, as `name version` lines. Only the
/// published adam crates (`crates/*`) are checked; fixtures, examples and xtask are unversioned.
pub fn mismatched_crates<'a>(
    crates: impl IntoIterator<Item = (&'a str, String)>,
    expected: &str,
) -> Vec<String> {
    crates
        .into_iter()
        .filter(|(_, version)| version != expected)
        .map(|(name, version)| format!("{name} {version}"))
        .collect()
}

pub fn check_release_version(args: &[String]) -> Result<()> {
    let tag = parse_tag(args)?;
    let expected = tag_version(&tag)?;
    let meta = MetadataCommand::new()
        .no_deps()
        .exec()
        .context("cargo metadata")?;
    let crates_dir = meta.workspace_root.join("crates");
    let members: Vec<(&str, String)> = meta
        .workspace_packages()
        .into_iter()
        .filter(|package| package.manifest_path.starts_with(&crates_dir))
        .map(|package| (package.name.as_str(), package.version.to_string()))
        .collect();
    if members.is_empty() {
        bail!("found no workspace crates under {crates_dir}");
    }
    let mismatched = mismatched_crates(members.iter().cloned(), expected);
    if !mismatched.is_empty() {
        bail!(
            "tag {tag} does not match these crate versions (set [workspace.package] version = \"{expected}\" in Cargo.toml):\n  {}",
            mismatched.join("\n  ")
        );
    }
    println!(
        "check-release-version: {} crates are at {expected}, matching {tag}",
        members.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_the_v_prefix() {
        assert_eq!(tag_version("v1.2.3").unwrap(), "1.2.3");
        assert_eq!(tag_version("v1.2.3-rc.1").unwrap(), "1.2.3-rc.1");
        assert!(tag_version("1.2.3").is_err());
        assert!(tag_version("v1.2").is_err());
    }

    #[test]
    fn reports_every_crate_off_the_tag_version() {
        let crates = [
            ("adam", "0.2.0".to_string()),
            ("adam-cli", "0.1.0".to_string()),
        ];
        assert_eq!(mismatched_crates(crates, "0.2.0"), ["adam-cli 0.1.0"]);
    }
}
