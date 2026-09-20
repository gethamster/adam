//! Repo tooling: `cargo xtask <command>`.
//!
//! - `check-deps`: enforce the crate dependency DAG and import-direction rules from the plan.
//! - `e2e`: build the `e2e/fixtures/*` agents and run their HTTP gates.

// Repo tooling: it reads the process environment and spawns cargo. The workspace lint exists for
// workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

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

/// `adam-registry` and `adam-extension` are library entry points for a future `adam-cli` to wrap;
/// they must never reach up into the runtime/session/host tier that consumes them.
const REGISTRY_EXTENSION_FORBIDDEN: &[&str] =
    &["adam-runtime", "adam-session", "adam-host", "adam-harness"];

/// Channel crates (`adam-channel`, `adam-channel-auth`, and every `adam-channel-<name>`
/// integration) sit in the integrations slice: they may depend on `adam-protocol`,
/// `adam-definitions`, `adam-context`, `adam-channel`, `adam-channel-auth`, `adam-catalog`, and
/// `adam-tasks`, but never reach upward into the runtime/session/host/harness tier that consumes
/// them through the `adam_channel::Runtime` trait object.
const CHANNEL_FORBIDDEN: &[&str] = &["adam-runtime", "adam-session", "adam-host", "adam-harness"];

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

/// `adam-oauth` is the standalone OAuth broker (plan decision 11): discovery, the pending table,
/// the token vault and the stable redirect. It programs against the definition contracts only.
const OAUTH_ALLOWED: &[&str] = &[
    "adam-protocol",
    "adam-definitions",
    "adam-context",
    "adam-catalog",
];

/// `adam-connections` owns the connection clients, the registry and scoped authorization. It may
/// use the tool, approval, model, harness and channel tiers, but never the runtime above it.
const CONNECTIONS_ALLOWED: &[&str] = &[
    "adam-protocol",
    "adam-definitions",
    "adam-context",
    "adam-catalog",
    "adam-tools",
    "adam-approval",
    "adam-model",
    "adam-harness",
    "adam-channel",
    "adam-oauth",
];

/// Both connection crates sit below the runtime/session/host layer.
const CONNECTIONS_FORBIDDEN: &[&str] = &["adam-runtime", "adam-session", "adam-host"];

/// `adam-subagents` sits above the session tier: it implements `ChildSessionRuntime` and starts
/// child sessions through `adam-session`'s runtime. Only these adam crates may sit below it, and
/// `adam-session` must never depend back on it (the session installs the child runtime through a
/// context key).
const SUBAGENTS_ALLOWED: &[&str] = &[
    "adam-protocol",
    "adam-definitions",
    "adam-context",
    "adam-tasks",
    "adam-approval",
    "adam-model",
    "adam-tools",
    "adam-compiler",
    "adam-workflow",
    "adam-harness",
    "adam-runtime",
    "adam-channel",
    "adam-session",
];

/// `adam-evals` is the eval driver: it talks to a target over HTTP through `adam-client` and to
/// the mock model through `adam-model`, so it may sit above the pure tiers and the client, but
/// never on the concrete server crates it drives from the outside.
const EVALS_ALLOWED: &[&str] = &[
    "adam-protocol",
    "adam-definitions",
    "adam-context",
    "adam-model",
    "adam-client",
    "adam-runtime",
    "adam-compiler",
    "adam-discover",
    "adam-macros",
    "adam-build",
    "adam-tasks",
];

/// `adam-evals` drives a spawned server over HTTP; embedding the host or the session tier would
/// make the eval runner part of the thing it is meant to test from the outside.
const EVALS_FORBIDDEN: &[&str] = &["adam-host", "adam-session"];

/// `adam-host` is the axum HTTP host at the top of the runtime slice: it mounts an already-
/// resolved agent graph and dispatches through the `adam_channel::Runtime` trait object, so it
/// must never depend on the concrete session/durable-engine-orchestration crates that implement
/// that trait (that would invert the DAG the plan draws: `adam-session` depends on `adam-host`'s
/// siblings, not the reverse) or on higher-level developer-tooling crates that embed it.
const HOST_FORBIDDEN: &[&str] = &["adam-session", "adam-cli", "adam-tui", "adam-axum"];

/// `adam-tui` is the presentation tier: it renders a transcript and reads keys. It may use the
/// client SDK, the wire protocol, the agent definitions, the model catalog and the AST-surgical
/// source editor, but never the host/session/runtime/harness tiers that actually run an agent —
/// the setup wizard and `/deploy` reach it through the `SetupBridge` trait object `adam-cli`
/// supplies, and `/traces` through `TraceStore`.
const TUI_ALLOWED: &[&str] = &[
    "adam-protocol",
    "adam-definitions",
    "adam-client",
    "adam-model",
    "adam-catalog",
    "adam-source-change",
    "adam-context",
];
const TUI_FORBIDDEN: &[&str] = &["adam-host", "adam-session", "adam-runtime", "adam-harness"];

/// `adam-axum` embeds an already-resolved adam router (built on `adam-host`) inside a larger
/// axum/tower application (eve's next/nuxt/sveltekit/vercel adapters). Its production dependency
/// surface stays this narrow; dev-dependencies used only to exercise `adam-host`'s own
/// fake-runtime test pattern are exempt (see the kind filter around this constant's use).
const AXUM_ALLOWED: &[&str] = &["adam-host", "adam-channel", "adam-protocol"];

/// `adam-acp-buzz` is the Buzz ACP compatibility proxy (`packages/eve-buzz-acp-adapter`,
/// ported): it drives `adam-acp`'s `run_acp_on_streams` and `adam-client` directly and must never
/// reach into the host/runtime/session tier those crates already sit below.
const ACP_BUZZ_ALLOWED: &[&str] = &["adam-acp", "adam-client", "adam-protocol"];

/// `adam-self-modification` is the packaged extension the agent edits its own source through: a
/// git workspace in a sandbox, agent-only proposals, `cargo check` validation and a GitHub
/// draft-PR publisher. It programs against the definition/context contracts and the sandbox,
/// registry, extension, catalog and model tiers it composes, and must never reach up into the
/// session/host/harness/runtime tier that mounts it.
const SELF_MODIFICATION_ALLOWED: &[&str] = &[
    "adam-protocol",
    "adam-definitions",
    "adam-context",
    "adam-tools",
    "adam-approval",
    "adam-sandbox",
    "adam-sandbox-egress",
    "adam-registry",
    "adam-extension",
    "adam-catalog",
    "adam-model",
];
const SELF_MODIFICATION_FORBIDDEN: &[&str] = &[
    "adam-session",
    "adam-host",
    "adam-harness",
    "adam-runtime",
];

fn main() -> Result<()> {
    let cmd = std::env::args().nth(1).unwrap_or_default();
    match cmd.as_str() {
        "check-deps" => check_deps(),
        "e2e" => e2e(&std::env::args().skip(2).collect::<Vec<_>>()),
        _ => bail!("usage: cargo xtask <check-deps|e2e>"),
    }
}

/// Builds and exercises the end-to-end fixture agents (`e2e/fixtures/*`): each one is an ordinary
/// workspace member whose integration tests spawn its own `serve` binary over real HTTP.
fn e2e(extra: &[String]) -> Result<()> {
    let meta = MetadataCommand::new().exec().context("cargo metadata")?;
    let workspace: BTreeSet<_> = meta.workspace_members.iter().cloned().collect();
    let mut fixtures: Vec<&str> = meta
        .packages
        .iter()
        .filter(|package| workspace.contains(&package.id))
        .filter(|package| {
            package
                .manifest_path
                .as_str()
                .replace('\\', "/")
                .contains("/e2e/fixtures/")
        })
        .map(|package| package.name.as_str())
        .collect();
    fixtures.sort_unstable();
    if fixtures.is_empty() {
        bail!("no e2e fixture packages found under e2e/fixtures/*");
    }
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    for fixture in fixtures {
        println!("xtask e2e: cargo test -p {fixture}");
        let status = std::process::Command::new(&cargo)
            .arg("test")
            .arg("-p")
            .arg(fixture)
            .args(extra)
            .status()
            .with_context(|| format!("running the {fixture} e2e tests"))?;
        if !status.success() {
            bail!("e2e fixture `{fixture}` failed");
        }
    }
    println!("xtask e2e: ok");
    Ok(())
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
        // Only a package's real (non-dev, non-build) dependencies count toward its
        // import-direction allowlist: a dev-dependency never ships, so a crate's own tests
        // (`adam-axum`'s in particular, which exercises `adam-host`'s fake-runtime pattern with
        // helper crates like `adam-channel-eve`/`adam-compiler`) may reach wider than its
        // production surface without violating the rule the allowlist exists to enforce.
        let normal_deps: Vec<&str> = pkg
            .dependencies
            .iter()
            .filter(|d| d.kind == cargo_metadata::DependencyKind::Normal)
            .map(|d| d.name.as_str())
            .collect();
        if *name == "adam-axum" {
            for d in &normal_deps {
                if d.starts_with("adam-") && !AXUM_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-axum may only depend on {AXUM_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
        }
        if *name == "adam-acp-buzz" {
            for d in &normal_deps {
                if d.starts_with("adam-") && !ACP_BUZZ_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-acp-buzz may only depend on {ACP_BUZZ_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
        }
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
        if *name == "adam-registry" || *name == "adam-extension" {
            for f in REGISTRY_EXTENSION_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "{name} is a library entry point for a future adam-cli and must not depend on {f}"
                    ));
                }
            }
        }
        if NO_HOST_PREFIXES.iter().any(|p| name.starts_with(p)) && deps.contains(&"adam-host") {
            errors.push(format!("{name} must not depend on adam-host"));
        }
        if name.starts_with("adam-channel") {
            for f in CHANNEL_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "{name} is a channel crate and must not depend on {f}"
                    ));
                }
            }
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
        if *name == "adam-evals" {
            for d in &deps {
                if d.starts_with("adam-") && !EVALS_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-evals may only depend on {EVALS_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
            for f in EVALS_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-evals drives a spawned server over HTTP and must not depend on {f}"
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
        if *name == "adam-tui" {
            for d in &deps {
                if d.starts_with("adam-") && !TUI_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-tui may only depend on {TUI_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
            for f in TUI_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-tui is the presentation tier and must not depend on {f}"
                    ));
                }
            }
        }
        if *name == "adam-subagents" {
            for d in &deps {
                if d.starts_with("adam-") && !SUBAGENTS_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-subagents may only depend on {SUBAGENTS_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
        }
        if *name == "adam-self-modification" {
            for d in &deps {
                if d.starts_with("adam-") && !SELF_MODIFICATION_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-self-modification may only depend on {SELF_MODIFICATION_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
            for f in SELF_MODIFICATION_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-self-modification is mounted by the runtime tier and must not depend on {f}"
                    ));
                }
            }
        }
        if *name == "adam-session" && deps.contains(&"adam-subagents") {
            errors.push(
                "adam-session must not depend on adam-subagents; the session installs the child runtime through a context key"
                    .to_string(),
            );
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
        if *name == "adam-oauth" {
            for d in &deps {
                if d.starts_with("adam-") && !OAUTH_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-oauth may only depend on {OAUTH_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
        }
        if *name == "adam-connections" {
            for d in &deps {
                if d.starts_with("adam-") && !CONNECTIONS_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-connections may only depend on {CONNECTIONS_ALLOWED:?} among adam crates, found {d}"
                    ));
                }
            }
        }
        if *name == "adam-oauth" || *name == "adam-connections" {
            for f in CONNECTIONS_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "{name} sits below the runtime and must not depend on {f}"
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
