//! Repo tooling: `cargo xtask <command>`.
//!
//! - `check-deps`: enforce the crate dependency DAG and import-direction rules from the plan.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use cargo_metadata::{MetadataCommand, Package};

/// Crates that must never depend on tokio, the runtime, or the host (usable from build scripts and the CLI).
const PURE_CRATES: &[&str] = &[
    "adam-definitions",
    "adam-discover",
    "adam-compiler",
    "adam-tasks",
    "adam-context",
    "adam-macros",
    "adam-build",
    "adam-source-change",
    "adam-protocol",
    "adam-catalog",
];
const PURE_FORBIDDEN: &[&str] = &[
    "tokio",
    "adam-runtime",
    "adam-host",
    "adam-session",
    "adam-workflow",
];

/// `adam-tasks` may only depend on `adam-protocol` among adam crates.
const TASKS_ALLOWED: &[&str] = &["adam-protocol"];

/// Nothing in the integrations slice may depend on `adam-host`.
const NO_HOST_PREFIXES: &[&str] = &[
    "adam-channel",
    "adam-connections",
    "adam-oauth",
    "adam-sandbox",
    "adam-memory",
    "adam-tracing",
    "adam-instrumentation",
    "adam-setup",
    "adam-self-modification",
];

fn main() -> Result<()> {
    let cmd = std::env::args().nth(1).unwrap_or_default();
    match cmd.as_str() {
        "check-deps" => check_deps(),
        _ => bail!("usage: cargo xtask check-deps"),
    }
}

fn check_deps() -> Result<()> {
    let meta = MetadataCommand::new().exec().context("cargo metadata")?;
    let workspace: BTreeSet<_> = meta.workspace_members.iter().cloned().collect();
    let by_name: BTreeMap<&str, &Package> = meta
        .packages
        .iter()
        .filter(|p| workspace.contains(&p.id))
        .map(|p| (p.name.as_str(), p))
        .collect();

    let mut errors = Vec::new();
    for (name, pkg) in &by_name {
        let deps: Vec<&str> = pkg.dependencies.iter().map(|d| d.name.as_str()).collect();
        if PURE_CRATES.contains(name) {
            for f in PURE_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!("{name} must stay pure but depends on {f}"));
                }
            }
        }
        if *name == "adam-tasks" {
            for d in &deps {
                if d.starts_with("adam-") && !TASKS_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-tasks may only depend on {TASKS_ALLOWED:?}, found {d}"
                    ));
                }
            }
        }
        if NO_HOST_PREFIXES.iter().any(|p| name.starts_with(p)) && deps.contains(&"adam-host") {
            errors.push(format!("{name} must not depend on adam-host"));
        }
    }

    // Cycle detection over adam-* edges.
    let edges: BTreeMap<&str, Vec<&str>> = by_name
        .iter()
        .map(|(n, p)| {
            (
                *n,
                p.dependencies
                    .iter()
                    .filter(|d| {
                        d.name.starts_with("adam-")
                            && d.kind == cargo_metadata::DependencyKind::Normal
                    })
                    .map(|d| d.name.as_str())
                    .collect(),
            )
        })
        .collect();
    let mut state: BTreeMap<&str, u8> = BTreeMap::new();
    fn visit<'a>(
        n: &'a str,
        edges: &BTreeMap<&'a str, Vec<&'a str>>,
        state: &mut BTreeMap<&'a str, u8>,
        path: &mut Vec<&'a str>,
        errors: &mut Vec<String>,
    ) {
        match state.get(n) {
            Some(1) => {
                path.push(n);
                errors.push(format!("dependency cycle: {}", path.join(" -> ")));
                path.pop();
                return;
            }
            Some(2) => return,
            _ => {}
        }
        state.insert(n, 1);
        path.push(n);
        for d in edges.get(n).into_iter().flatten() {
            visit(d, edges, state, path, errors);
        }
        path.pop();
        state.insert(n, 2);
    }
    for n in edges.keys() {
        let mut path = Vec::new();
        visit(n, &edges, &mut state, &mut path, &mut errors);
    }

    if errors.is_empty() {
        println!("check-deps: ok ({} workspace crates)", by_name.len());
        Ok(())
    } else {
        for e in &errors {
            eprintln!("error: {e}");
        }
        bail!("{} dependency rule violation(s)", errors.len())
    }
}
