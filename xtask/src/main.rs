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

/// The harness is below the runtime in the DAG: `adam-runtime` may depend on `adam-harness`
/// (it re-exports the prepared tool-behavior types from there), but never the other way round.
const HARNESS_FORBIDDEN: &[&str] = &["adam-runtime", "adam-host", "adam-session", "adam-workflow"];

/// The session tier sits below the host and above the runtime: it may use the runtime, the
/// harness, the channel tier and the workflow engine, but never the host or the CLI.
const SESSION_FORBIDDEN: &[&str] = &["adam-host", "adam-cli"];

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

/// `adam-sandbox` is the pure contract+orchestration crate for sandbox lifecycle; only these
/// adam crates may sit below it.
const SANDBOX_ALLOWED: &[&str] = &["adam-protocol", "adam-definitions", "adam-context"];

/// The sandbox crate and its concrete backends (`adam-sandbox-docker`, `-process`, `-shell`,
/// `-microvm`, `-egress`) sit below the runtime/session/harness layer and must never depend
/// upward into it.
const SANDBOX_FORBIDDEN: &[&str] = &["adam-harness", "adam-runtime", "adam-session", "adam-host"];

/// `adam-memory` is the pure memory-provider/backend/lifecycle-dispatch crate; only these adam
/// crates may sit below it.
const MEMORY_ALLOWED: &[&str] = &[
    "adam-protocol",
    "adam-definitions",
    "adam-context",
    "adam-tasks",
    "adam-approval",
    "adam-tools",
    "adam-model",
];

/// `adam-memory` sits below the runtime/session/harness/host layer and must never depend upward
/// into it (the memory lifecycle dispatchers only ever see `adam_context::ContextContainer`).
const MEMORY_FORBIDDEN: &[&str] = &["adam-harness", "adam-runtime", "adam-session", "adam-host"];

/// `adam-host` is the axum HTTP host at the top of the runtime slice: it mounts an already-
/// resolved agent graph and dispatches through the `adam_channel::Runtime` trait object, so it
/// must never depend on the concrete session/durable-engine-orchestration crates that implement
/// that trait (that would invert the DAG the plan draws: `adam-session` depends on `adam-host`'s
/// siblings, not the reverse) or on higher-level developer-tooling crates that embed it.
const HOST_FORBIDDEN: &[&str] = &["adam-session", "adam-cli", "adam-tui", "adam-axum"];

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
        if *name == "adam-harness" {
            for f in HARNESS_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-harness sits below the runtime and must not depend on {f}"
                    ));
                }
            }
        }
        if *name == "adam-session" {
            for f in SESSION_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-session sits below the host and must not depend on {f}"
                    ));
                }
            }
        }
        if NO_HOST_PREFIXES.iter().any(|p| name.starts_with(p)) && deps.contains(&"adam-host") {
            errors.push(format!("{name} must not depend on adam-host"));
        }
        if *name == "adam-host" {
            for f in HOST_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-host must program against the Runtime trait object and must not depend on {f}"
                    ));
                }
            }
        }
        if *name == "adam-sandbox" {
            for d in &deps {
                if d.starts_with("adam-") && !SANDBOX_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-sandbox may only depend on {SANDBOX_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
        }
        if name.starts_with("adam-sandbox-") {
            for f in SANDBOX_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "{name} sits below the runtime and must not depend on {f}"
                    ));
                }
            }
        }
        if *name == "adam-memory" {
            for d in &deps {
                if d.starts_with("adam-") && !MEMORY_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-memory may only depend on {MEMORY_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
            for f in MEMORY_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-memory sits below the runtime and must not depend on {f}"
                    ));
                }
            }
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
