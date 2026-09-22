//! `cargo xtask prepare-extensions`: populate every extension fixture's gitignored `dist/` before
//! any consuming fixture builds.
//!
//! eve's extension fixtures ship no committed `dist/` either; its `e2e-local.yml` runs
//! `pnpm --filter "./e2e/fixtures/*-extension" run --if-present build` (each fixture's
//! `"build": "eve extension build"` script, ordered by pnpm's workspace topology) before any
//! consuming fixture (`extensions`, `dist-extensions`) builds. adam's equivalent: every workspace
//! member under `e2e/fixtures/` that declares `[package.metadata.adam.extension]` is an extension
//! fixture, and `adam extension build` (`adam_extension::build_extension_with`, called in-process
//! here rather than through the CLI binary) writes its `dist/` tree. Extension fixtures that
//! depend on other extension fixtures are built after them (dependency order), mirroring pnpm's
//! `--filter` topological ordering.
//!
//! `e2e` and `conformance` run this automatically before building fixtures; `ci` runs it first,
//! since `cargo clippy/test --workspace` also compile the consuming fixtures.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use cargo_metadata::Metadata;

/// One extension fixture: its package name, crate root, and the names of other extension fixtures
/// it depends on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionFixture {
    pub name: String,
    pub root: PathBuf,
    pub depends_on: BTreeSet<String>,
}

/// Every workspace member under `e2e/fixtures/` carrying `[package.metadata.adam.extension]`.
pub fn discover(meta: &Metadata) -> Vec<ExtensionFixture> {
    let workspace: BTreeSet<_> = meta.workspace_members.iter().cloned().collect();
    let extension_packages: Vec<_> = meta
        .packages
        .iter()
        .filter(|package| workspace.contains(&package.id))
        .filter(|package| package.manifest_path.as_str().contains("/e2e/fixtures/"))
        .filter(|package| has_buildable_source(&package.metadata["adam"]["extension"]))
        .collect();
    let names: BTreeSet<String> = extension_packages
        .iter()
        .map(|package| package.name.to_string())
        .collect();
    extension_packages
        .into_iter()
        .map(|package| ExtensionFixture {
            name: package.name.to_string(),
            root: package
                .manifest_path
                .parent()
                .map(|dir| dir.as_std_path().to_path_buf())
                .unwrap_or_default(),
            depends_on: package
                .dependencies
                .iter()
                .map(|dependency| dependency.name.clone())
                .filter(|dependency| names.contains(dependency) && *dependency != *package.name)
                .collect(),
        })
        .collect()
}

/// Whether an `[package.metadata.adam.extension]` table describes something to build: present, and
/// with a `source` root distinct from `dist`. A distribution-only extension (`source == dist`, e.g.
/// `e2e/fixtures/js-only-extension`, whose committed `dist/` *is* the package) has nothing to build
/// — the analog of eve's `run --if-present build` skipping a fixture with no build script.
fn has_buildable_source(extension: &serde_json::Value) -> bool {
    match (extension["source"].as_str(), extension["dist"].as_str()) {
        (Some(source), Some(dist)) => normalize(source) != normalize(dist),
        _ => false,
    }
}

fn normalize(path: &str) -> &str {
    path.trim_start_matches("./").trim_end_matches('/')
}

/// Orders `fixtures` so every extension comes after the extensions it depends on (Kahn's
/// algorithm, ties broken by name for a stable order). Fails on a dependency cycle.
pub fn dependency_order(fixtures: Vec<ExtensionFixture>) -> Result<Vec<ExtensionFixture>> {
    let mut pending: BTreeMap<String, ExtensionFixture> = fixtures
        .into_iter()
        .map(|fixture| (fixture.name.clone(), fixture))
        .collect();
    let mut ordered = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let ready: Vec<String> = pending
            .values()
            .filter(|fixture| {
                fixture
                    .depends_on
                    .iter()
                    .all(|dependency| !pending.contains_key(dependency))
            })
            .map(|fixture| fixture.name.clone())
            .collect();
        if ready.is_empty() {
            bail!(
                "extension fixtures form a dependency cycle: {:?}",
                pending.keys().collect::<Vec<_>>()
            );
        }
        for name in ready {
            if let Some(fixture) = pending.remove(&name) {
                ordered.push(fixture);
            }
        }
    }
    Ok(ordered)
}

/// Builds every extension fixture's `dist/` in dependency order.
pub fn prepare(meta: &Metadata) -> Result<()> {
    let fixtures = dependency_order(discover(meta))?;
    for fixture in &fixtures {
        println!("xtask: adam extension build ({})", fixture.name);
        let outcome =
            adam_extension::build_extension_with(&fixture.root, env!("CARGO_PKG_VERSION"))
                .map_err(|error| anyhow::anyhow!("{error}"))
                .with_context(|| format!("building extension fixture `{}`", fixture.name))?;
        println!("  built {}", outcome.dist_root.display());
    }
    Ok(())
}

/// Splits `--fixture <dir>` (repeatable) out of the extra args: the requested fixture directory
/// names under `e2e/fixtures/`, plus whatever args were not consumed.
pub fn parse_fixture_filter(extra: &[String]) -> (Vec<String>, Vec<String>) {
    let mut selected = Vec::new();
    let mut rest = Vec::new();
    let mut iter = extra.iter().cloned();
    while let Some(arg) = iter.next() {
        if arg == "--fixture" {
            if let Some(value) = iter.next() {
                selected.push(value);
            }
        } else if let Some(value) = arg.strip_prefix("--fixture=") {
            selected.push(value.to_string());
        } else {
            rest.push(arg);
        }
    }
    (selected, rest)
}

/// Keeps only the fixtures named by `--fixture` (every fixture when none was requested), failing on
/// a name that matches no fixture directory.
pub fn filter_fixtures<T>(
    fixtures: Vec<T>,
    selected: &[String],
    dir: impl Fn(&T) -> &str,
) -> Result<Vec<T>> {
    if selected.is_empty() {
        return Ok(fixtures);
    }
    for name in selected {
        if !fixtures.iter().any(|fixture| dir(fixture) == name) {
            bail!("unknown fixture `{name}` (expected a directory under e2e/fixtures/)");
        }
    }
    Ok(fixtures
        .into_iter()
        .filter(|fixture| selected.iter().any(|name| name == dir(fixture)))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str, depends_on: &[&str]) -> ExtensionFixture {
        ExtensionFixture {
            name: name.to_string(),
            root: PathBuf::from(name),
            depends_on: depends_on.iter().map(|d| d.to_string()).collect(),
        }
    }

    fn names(fixtures: &[ExtensionFixture]) -> Vec<&str> {
        fixtures.iter().map(|f| f.name.as_str()).collect()
    }

    #[test]
    fn orders_dependencies_before_dependents() {
        let ordered = dependency_order(vec![
            fixture("a-ext", &["c-ext"]),
            fixture("b-ext", &[]),
            fixture("c-ext", &["b-ext"]),
        ])
        .unwrap();
        assert_eq!(names(&ordered), ["b-ext", "c-ext", "a-ext"]);
    }

    #[test]
    fn independent_extensions_keep_name_order() {
        let ordered =
            dependency_order(vec![fixture("gizmo", &[]), fixture("gadget", &[])]).unwrap();
        assert_eq!(names(&ordered), ["gadget", "gizmo"]);
    }

    #[test]
    fn rejects_cycles() {
        let error = dependency_order(vec![fixture("a", &["b"]), fixture("b", &["a"])]).unwrap_err();
        assert!(error.to_string().contains("cycle"));
    }

    #[test]
    fn only_extensions_with_a_distinct_source_root_are_buildable() {
        let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
        assert!(has_buildable_source(&json(
            r#"{"source":"extension","dist":"dist/extension"}"#
        )));
        assert!(!has_buildable_source(&json(
            r#"{"source":"./dist/extension","dist":"dist/extension/"}"#
        )));
        assert!(!has_buildable_source(&json(r#"{"dist":"dist"}"#)));
        assert!(!has_buildable_source(&serde_json::Value::Null));
    }

    #[test]
    fn parses_fixture_filter_and_forwards_the_rest() {
        let args: Vec<String> = [
            "--fixture",
            "extensions",
            "--world",
            "sqlite",
            "--fixture=hello",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (selected, rest) = parse_fixture_filter(&args);
        assert_eq!(selected, ["extensions", "hello"]);
        assert_eq!(rest, ["--world", "sqlite"]);
    }

    #[test]
    fn filter_keeps_requested_and_rejects_unknown() {
        let all = vec!["extensions", "dist-extensions", "hello"];
        let kept = filter_fixtures(all.clone(), &["hello".to_string()], |f| f).unwrap();
        assert_eq!(kept, ["hello"]);
        assert_eq!(filter_fixtures(all.clone(), &[], |f| f).unwrap(), all);
        assert!(filter_fixtures(all, &["nope".to_string()], |f| f).is_err());
    }

    #[test]
    fn discovers_the_repo_extension_fixtures() {
        let meta = cargo_metadata::MetadataCommand::new()
            .no_deps()
            .exec()
            .unwrap();
        let ordered = dependency_order(discover(&meta)).unwrap();
        let found = names(&ordered);
        for expected in [
            "gadget-extension",
            "gizmo-extension",
            "js-only-extension-src",
            "toolkit-extension",
        ] {
            assert!(
                found.contains(&expected),
                "{expected} missing from {found:?}"
            );
        }
        assert!(!found.contains(&"extensions-agent"));
        // Distribution-only (`source == dist`): its committed dist is the package itself.
        assert!(!found.contains(&"js-only-extension"));
    }
}
