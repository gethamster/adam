//! Repo tooling: `cargo xtask <command>`.
//! - `upstream collect|check|report`: freeze and audit upstream evidence without confusing
//!   collection with reviewed behavior or qualified release progress.
//!
//! - `check-deps`: enforce the crate dependency DAG and import-direction rules from the plan.
//! - `e2e`: build the `e2e/fixtures/*` agents, run their HTTP gates, and run every fixture's
//!   sibling `evals/` package against `e2e/matrix.toml`'s worlds/models (see `matrix.rs`).
//! - `conformance`: run the whole matrix for every fixture's evals and print a
//!   fixture × eval × world → pass/ignored/fail parity table.
//! - `prepare-extensions`: run `adam extension build` for every extension fixture under
//!   `e2e/fixtures/` (dependency order) so their gitignored `dist/` exists before consuming fixtures
//!   build; `e2e`, `conformance`, and `ci` run it automatically (see `extension_fixtures.rs`).
//!   `e2e`/`conformance` also accept `--fixture <dir>` (repeatable) to run only those fixtures.
//! - `soak`: a long-running chaos soak over `adam-workflow` (see `soak.rs`).
//! - `ci [lint|test|e2e]`: run the same static/test gates as `.github/workflows/ci.yml`'s
//!   `lint`/`test`/`e2e` jobs (all of them when no group is given), locally and in the same order
//!   (decision 14's "Static gates"), so a contributor can reproduce a CI failure without pushing.
//!   `ci e2e --shard K/N` is the CI flavour of `e2e` (see `ci_e2e.rs`). The workflow's Postgres service job and
//!   `.github/workflows/nightly-evals.yml`'s Postgres-world/real-model jobs are not reproduced
//!   here (they need a running Postgres / live model credentials); the Postgres step runs locally
//!   too when `ADAM_TEST_POSTGRES_URL` is already set in the environment, and `cargo run -p xtask
//!   -- e2e --world postgres` reproduces the nightly Postgres-world fixture run directly.

// Repo tooling: it reads the process environment and spawns cargo. The workspace lint exists for
// workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use cargo_metadata::{MetadataCommand, Package};

mod ci_e2e;
mod extension_fixtures;
mod matrix;
mod parity_summary;
mod release;
#[cfg(test)]
mod structural_tests;
mod upstream;

mod soak;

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

/// `adam-setup` is the wizard tier: a library entry point the CLI and the TUI wrap. It may use
/// the contract, catalog, model, oauth, registry and extension crates below it, but must never
/// reach up into the tier that drives it.
const SETUP_FORBIDDEN: &[&str] = &[
    "adam-session",
    "adam-host",
    "adam-harness",
    "adam-runtime",
    "adam-tui",
    "adam-cli",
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

/// `adam-cli` is developer tooling: `adam build`/`start`/`dev` build and supervise the agent
/// binary as an external process (`cargo build`, spawned workers, HTTP through `adam-client`
/// against them -- the `dev` supervisor's reverse proxy talks to `/eve/v1/*` exactly like a
/// remote caller would), never by embedding the runtime/session/host tier in-process.
const CLI_FORBIDDEN: &[&str] = &[
    "adam-host",
    "adam-session",
    "adam-runtime",
    "adam-harness",
    "adam-workflow",
];

/// `adam-axum` embeds an already-resolved adam router (built on `adam-host`) inside a larger
/// axum/tower application (eve's next/nuxt/sveltekit/vercel adapters). Its production dependency
/// surface stays this narrow; dev-dependencies used only to exercise `adam-host`'s own
/// fake-runtime test pattern are exempt (see the kind filter around this constant's use).
const AXUM_ALLOWED: &[&str] = &["adam-host", "adam-channel", "adam-protocol"];

/// `adam-acp-buzz` is the Buzz ACP compatibility proxy (`packages/eve-buzz-acp-adapter`,
/// ported): it drives `adam-acp`'s `run_acp_on_streams` and `adam-client` directly and must never
/// reach into the host/runtime/session tier those crates already sit below.
const ACP_BUZZ_ALLOWED: &[&str] = &["adam-acp", "adam-client", "adam-protocol"];

/// `adam-web` is the Leptos CSR chat UI: it talks to `/eve/v1` purely as an HTTP client over
/// `adam-client` (wire types via `adam-protocol`) and must never reach into the runtime/session/
/// host tier it is ultimately served by — that coupling runs the other way, through `adam-host`'s
/// own `static_bundle` helper depending on `adam-web`'s embedded `assets::Assets`, never back.
const WEB_ALLOWED: &[&str] = &["adam-client", "adam-protocol"];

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
const SELF_MODIFICATION_FORBIDDEN: &[&str] =
    &["adam-session", "adam-host", "adam-harness", "adam-runtime"];

fn main() -> Result<()> {
    let cmd = std::env::args().nth(1).unwrap_or_default();
    match cmd.as_str() {
        "check-deps" => check_deps(),
        "e2e" => e2e(&std::env::args().skip(2).collect::<Vec<_>>()),
        "conformance" => conformance(&std::env::args().skip(2).collect::<Vec<_>>()),
        "soak" => soak::run(soak::parse_args(
            &std::env::args().skip(2).collect::<Vec<_>>(),
        )?),
        "ci" => ci(
            std::env::args().nth(2).as_deref(),
            &std::env::args().skip(3).collect::<Vec<_>>(),
        ),
        "check-release-version" => {
            release::check_release_version(&std::env::args().skip(2).collect::<Vec<_>>())
        }
        "parity-summary" => parity_summary::run(
            MetadataCommand::new()
                .no_deps()
                .exec()
                .context("cargo metadata")?
                .workspace_root
                .as_std_path(),
            &std::env::args().skip(2).collect::<Vec<_>>(),
        ),
        "upstream" => upstream::run(&std::env::args().skip(2).collect::<Vec<_>>()),
        "prepare-extensions" => {
            extension_fixtures::prepare(&MetadataCommand::new().exec().context("cargo metadata")?)
        }
        _ => bail!(
            "usage: cargo xtask <check-deps|e2e|conformance|soak|ci [lint|test|e2e]|parity-summary [--check]|prepare-extensions|check-release-version|upstream>"
        ),
    }
}

/// Runs a subprocess and turns a non-zero exit into an error, printing a banner first so the
/// step boundaries are visible in the log (mirrors each `- name:` step of `ci.yml`'s jobs).
fn run_ci_step(label: &str, cmd: &str, args: &[&str], envs: &[(&str, &str)]) -> Result<()> {
    println!("xtask ci: {label}");
    let mut command = std::process::Command::new(cmd);
    command.args(args);
    for (key, value) in envs {
        command.env(key, value);
    }
    let status = command
        .status()
        .with_context(|| format!("running `{label}`"))?;
    if !status.success() {
        bail!("`{label}` failed");
    }
    Ok(())
}

/// Runs the same static/test gates as `.github/workflows/ci.yml`, in the same order: fmt,
/// clippy, `cargo deny check`, `cargo xtask check-deps`, the `cargo doc` lint gate (the `lint`
/// job), the workspace test suite (the `test` job), and `cargo xtask e2e` (sqlite, the `e2e`
/// job, via `ci_e2e`: sharded with `--shard K/N`, and tolerant only of the evals listed in
/// `.github/e2e-known-failures.txt`). `group` selects one of those jobs (`lint`, `test`, `e2e`);
/// `None` runs all three; `args` are the `e2e` group's arguments. The
/// workflow's separate Postgres service-container job (`cargo test -p adam-workflow` against a
/// live Postgres) only runs here, with every group, when `ADAM_TEST_POSTGRES_URL` is already
/// set, since this command has no service container of its own to start one; the nightly
/// real-model eval job needs live model credentials and is never reproduced locally.
fn ci(group: Option<&str>, args: &[String]) -> Result<()> {
    let (lint, test, e2e_group) = match group {
        None => (true, true, true),
        Some("lint") => (true, false, false),
        Some("test") => (false, true, false),
        Some("e2e") => (false, false, true),
        Some(other) => bail!("unknown ci group `{other}` (expected lint, test or e2e)"),
    };
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());

    println!("xtask ci: cargo xtask prepare-extensions");
    extension_fixtures::prepare(&MetadataCommand::new().exec().context("cargo metadata")?)?;

    if lint {
        run_ci_step(
            "cargo fmt --all -- --check",
            &cargo,
            &["fmt", "--all", "--", "--check"],
            &[],
        )?;
        run_ci_step(
            "cargo clippy --workspace --all-targets -- -D warnings",
            &cargo,
            &[
                "clippy",
                "--workspace",
                "--all-targets",
                "--",
                "-D",
                "warnings",
            ],
            &[],
        )?;
        run_ci_step("cargo deny check", &cargo, &["deny", "check"], &[])?;

        println!("xtask ci: cargo xtask check-deps");
        check_deps()?;

        println!("xtask ci: cargo xtask parity-summary --check");
        parity_summary::run(
            MetadataCommand::new()
                .no_deps()
                .exec()
                .context("cargo metadata")?
                .workspace_root
                .as_std_path(),
            &["--check".to_string()],
        )?;

        println!("xtask ci: cargo xtask upstream check");
        upstream::run(&["check".to_string()])?;

        run_ci_step(
            "cargo doc --workspace --no-deps (RUSTDOCFLAGS=-D warnings)",
            &cargo,
            &["doc", "--workspace", "--no-deps"],
            &[("RUSTDOCFLAGS", "-D warnings")],
        )?;
    }

    if test {
        run_ci_step(
            "cargo test --workspace --no-fail-fast",
            &cargo,
            &["test", "--workspace", "--no-fail-fast"],
            &[],
        )?;
    }

    if e2e_group {
        println!("xtask ci: cargo xtask ci e2e (sqlite)");
        ci_e2e::run(args)?;
    }

    match std::env::var("ADAM_TEST_POSTGRES_URL") {
        Ok(url) => run_ci_step(
            "cargo test -p adam-workflow (postgres)",
            &cargo,
            // `--test-threads=1`: postgres_fixture() truncates its scratch tables per test
            // function (see crates/adam-workflow/tests/engine.rs), which is unsafe across
            // concurrently-running test functions.
            &["test", "-p", "adam-workflow", "--", "--test-threads=1"],
            &[("ADAM_TEST_POSTGRES_URL", &url)],
        )?,
        Err(_) => println!(
            "xtask ci: skipping cargo test -p adam-workflow (postgres) -- ADAM_TEST_POSTGRES_URL is not set"
        ),
    }

    println!("xtask ci: ok");
    Ok(())
}

/// One `e2e/fixtures/<dir>` on disk, with the two packages xtask cares about: the agent crate
/// itself (integration tests over real HTTP) and its optional sibling `evals/` package.
struct FixtureLayout {
    /// The directory name under `e2e/fixtures/` (also the fixture's golden-directory name).
    dir: String,
    /// The agent crate's package name (e.g. `hello-agent`).
    agent_package: String,
    /// The sibling `evals/` package's name, when `e2e/fixtures/<dir>/evals/Cargo.toml` exists.
    evals_package: Option<String>,
}

/// Discovers every `e2e/fixtures/<dir>` workspace member and pairs it with its sibling
/// `evals/` package, when one is linked into the workspace.
fn discover_fixtures(meta: &cargo_metadata::Metadata) -> Result<Vec<FixtureLayout>> {
    let workspace: BTreeSet<_> = meta.workspace_members.iter().cloned().collect();
    let mut by_manifest: BTreeMap<String, &Package> = BTreeMap::new();
    for package in meta.packages.iter().filter(|p| workspace.contains(&p.id)) {
        by_manifest.insert(package.manifest_path.as_str().replace('\\', "/"), package);
    }

    let mut fixtures: BTreeMap<String, FixtureLayout> = BTreeMap::new();
    for (manifest, package) in &by_manifest {
        // `e2e/fixtures/<dir>/Cargo.toml` — the agent crate itself. The sibling evals package's
        // manifest is `e2e/fixtures/<dir>/evals/Cargo.toml`, one path segment deeper, so this
        // match excludes it by requiring nothing between `<dir>` and `Cargo.toml`.
        let Some(after) = manifest.split("/e2e/fixtures/").nth(1) else {
            continue;
        };
        let Some(dir) = after.strip_suffix("/Cargo.toml") else {
            continue;
        };
        if dir.contains('/') {
            continue;
        }
        fixtures.insert(
            dir.to_string(),
            FixtureLayout {
                dir: dir.to_string(),
                agent_package: package.name.to_string(),
                evals_package: None,
            },
        );
    }
    for (manifest, package) in &by_manifest {
        let Some(after) = manifest.split("/e2e/fixtures/").nth(1) else {
            continue;
        };
        let Some(dir) = after.strip_suffix("/evals/Cargo.toml") else {
            continue;
        };
        if let Some(fixture) = fixtures.get_mut(dir) {
            fixture.evals_package = Some(package.name.to_string());
        }
    }
    Ok(fixtures.into_values().collect())
}

/// Parses `--world <name>` / `--model <name>` (repeatable) out of the raw extra args, returning
/// the requested names plus whatever args were not consumed (forwarded verbatim to cargo).
fn parse_matrix_flags(extra: &[String]) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut worlds = Vec::new();
    let mut models = Vec::new();
    let mut rest = Vec::new();
    let mut iter = extra.iter().cloned();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--world" => {
                if let Some(value) = iter.next() {
                    worlds.push(value);
                }
            }
            "--model" => {
                if let Some(value) = iter.next() {
                    models.push(value);
                }
            }
            other => rest.push(other.to_string()),
        }
    }
    (worlds, models, rest)
}

/// Environment set on the *evals* process for one world; it forwards `ADAM_DB` (sqlite scratch
/// path) or `ADAM_POSTGRES_URL` (read from the world's gate variable) onto the spawned agent —
/// see `FORWARDED_ENV` in every fixture's `evals/src/main.rs`.
fn world_process_env(
    world: &matrix::WorldEntry,
    scratch_dir: &std::path::Path,
    fixture: &str,
) -> Vec<(String, String)> {
    match &world.env {
        Some(var) => {
            let url = std::env::var(var).unwrap_or_default();
            vec![("ADAM_POSTGRES_URL".to_string(), url)]
        }
        None => {
            let db = scratch_dir.join(format!("{fixture}-{}.db", world.name));
            // Every run starts from a fresh store: leftovers from an earlier (possibly
            // interrupted) run would otherwise leak sessions/tasks into this one.
            for suffix in ["", "-wal", "-shm", "-journal"] {
                let mut path = db.clone().into_os_string();
                path.push(suffix);
                std::fs::remove_file(path).ok();
            }
            vec![("ADAM_DB".to_string(), db.to_string_lossy().into_owned())]
        }
    }
}

/// Resolves a `--model` value against `e2e/matrix.toml`'s `[[models]]` registry (mirroring eve's
/// `e2e/matrix.json` `models` table): `mock` passes through as-is, a registered short name (e.g.
/// `anthropic`) resolves to its provider-qualified `id`, and anything else is treated as an
/// already-qualified gateway/provider model id (so ad-hoc ids not in the registry still work,
/// exactly like eve's matrix short-name-or-raw-id handling documented in `e2e/README.md`).
fn resolve_model_id(matrix: &matrix::Matrix, requested: &str) -> String {
    if requested == "mock" {
        return requested.to_string();
    }
    match matrix.model(requested) {
        Some(entry) => entry.id.clone().unwrap_or_else(|| requested.to_string()),
        None => requested.to_string(),
    }
}

/// The `ADAM_E2E_MODEL` pair `e2e-config::e2e_model`/`e2e_agent_config`/`e2e_subagent_config`
/// read (see `e2e/e2e-config/src/lib.rs`), set on the spawned evals process for one resolved
/// model. Also forwards `ADAM_E2E_WORKFLOW_WORLD` from xtask's own environment when already set,
/// unchanged (mirroring eve's `e2e-<world>.yml` jobs, which set `EVE_E2E_WORKFLOW_WORLD` on the
/// eval process directly rather than deriving it from `--world`).
fn model_process_env(matrix: &matrix::Matrix, model: &str) -> Vec<(String, String)> {
    let mut env = vec![(
        e2e_config::ADAM_E2E_MODEL.to_string(),
        resolve_model_id(matrix, model),
    )];
    if let Ok(world) = std::env::var(e2e_config::ADAM_E2E_WORKFLOW_WORLD)
        && !world.trim().is_empty()
    {
        env.push((e2e_config::ADAM_E2E_WORKFLOW_WORLD.to_string(), world));
    }
    env
}

/// Runs one fixture's evals package once, for one world, returning its `--json` summary.
/// Runs one fixture's evals package once, for one world. Returns `(status, stdout, stderr)` —
/// callers must print `stderr` on failure themselves; a bare cargo/build error (missing
/// Cargo.toml, a compile error) only ever appears there, never in the `--json` summary on
/// stdout.
#[allow(clippy::too_many_arguments)]
fn run_fixture_evals(
    cargo: &str,
    evals_package: &str,
    world: &matrix::WorldEntry,
    matrix: &matrix::Matrix,
    model: &str,
    scratch_dir: &std::path::Path,
    fixture_dir: &str,
    extra: &[String],
) -> Result<(std::process::ExitStatus, String, String)> {
    let mut command = std::process::Command::new(cargo);
    command
        .arg("run")
        .arg("--quiet")
        .arg("-p")
        .arg(evals_package)
        .arg("--")
        .arg("--json")
        .args(extra);
    for (key, value) in world_process_env(world, scratch_dir, fixture_dir) {
        command.env(key, value);
    }
    for (key, value) in model_process_env(matrix, model) {
        command.env(key, value);
    }
    let output = command
        .output()
        .with_context(|| format!("running {evals_package} evals (world {})", world.name))?;
    Ok((
        output.status,
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    ))
}

/// Builds and exercises the end-to-end fixture agents (`e2e/fixtures/*`): each one is an ordinary
/// workspace member whose integration tests spawn its own `serve` binary over real HTTP (always
/// against the mock model — those tests don't vary with `--model`). Each fixture's sibling
/// `evals/` package (when linked) additionally runs through `adam_evals::run` against every
/// `--world` (default: every world `e2e/matrix.toml` reports available) crossed with every
/// `--model` (default: the matrix's default model, `mock`). A `--model` value resolves through
/// `e2e/matrix.toml`'s `[[models]]` registry (a short name like `anthropic` to its `id`, or an
/// already-qualified gateway id verbatim — see `resolve_model_id`) and is forwarded to each
/// fixture's evals process as `ADAM_E2E_MODEL` (mirroring eve's `e2e-local.yml` setting
/// `EVE_E2E_MODEL` on the eval process per matrix leg). Not every fixture's agent is wired to
/// `e2e-config`'s model helpers yet (some are deliberately mock-only by design — see each
/// fixture's own `agent/agent.rs` doc comment); those still pass under a real `--model` since an
/// unmigrated fixture simply keeps using its named mock model regardless of `ADAM_E2E_MODEL`.
fn e2e(extra: &[String]) -> Result<()> {
    let (selected_fixtures, extra) = extension_fixtures::parse_fixture_filter(extra);
    let extra = extra.as_slice();
    let meta = MetadataCommand::new().exec().context("cargo metadata")?;
    let mut fixtures = discover_fixtures(&meta)?;
    fixtures.sort_by(|a, b| a.dir.cmp(&b.dir));
    let fixtures =
        extension_fixtures::filter_fixtures(fixtures, &selected_fixtures, |f| f.dir.as_str())?;
    extension_fixtures::prepare(&meta)?;
    if fixtures.is_empty() {
        bail!("no e2e fixture packages found under e2e/fixtures/*");
    }

    let matrix = matrix::Matrix::load(&meta.workspace_root.clone().into_std_path_buf())?;
    let (requested_worlds, requested_models, rest) = parse_matrix_flags(extra);
    // `--keep-going` mirrors eve's e2e workflows (`strategy.fail-fast: false` in
    // `.github/workflows/e2e-*.yml`): every fixture still runs after one fails, and the command
    // fails at the end listing each failure.
    let keep_going = rest.iter().any(|arg| arg == "--keep-going");
    let rest: Vec<String> = rest
        .into_iter()
        .filter(|arg| arg != "--keep-going")
        .collect();
    let worlds = resolve_worlds(&matrix, &requested_worlds)?;
    let models = if requested_models.is_empty() {
        vec![matrix.default_model().to_string()]
    } else {
        requested_models
    };

    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let scratch_dir = std::env::temp_dir().join("adam-xtask-e2e");
    std::fs::create_dir_all(&scratch_dir).ok();

    let mut failures: Vec<String> = Vec::new();
    let mut fail = |message: String| -> Result<()> {
        if keep_going {
            eprintln!("xtask e2e: {message}");
            failures.push(message);
            Ok(())
        } else {
            bail!("{message}")
        }
    };

    for fixture in &fixtures {
        println!("xtask e2e: cargo test -p {}", fixture.agent_package);
        let status = std::process::Command::new(&cargo)
            .arg("test")
            .arg("-p")
            .arg(&fixture.agent_package)
            .args(&rest)
            .status()
            .with_context(|| format!("running the {} e2e tests", fixture.agent_package))?;
        if !status.success() {
            fail(format!("e2e fixture `{}` failed", fixture.agent_package))?;
        }

        let Some(evals_package) = &fixture.evals_package else {
            continue;
        };
        for model in &models {
            for world in &worlds {
                println!(
                    "xtask e2e: cargo run -p {evals_package} -- --json  (world={}, model={model})",
                    world.name
                );
                let (status, stdout, stderr) = run_fixture_evals(
                    &cargo,
                    evals_package,
                    world,
                    &matrix,
                    model,
                    &scratch_dir,
                    &fixture.dir,
                    &rest,
                )?;
                print_json_summary(&stdout);
                if !status.success() {
                    if !stderr.trim().is_empty() {
                        eprintln!("{stderr}");
                    }
                    fail(format!(
                        "e2e evals `{evals_package}` failed (world={}, model={model})",
                        world.name
                    ))?;
                }
            }
        }
    }
    if !failures.is_empty() {
        bail!(
            "xtask e2e: {} failure(s):\n  {}",
            failures.len(),
            failures.join("\n  ")
        );
    }
    println!("xtask e2e: ok");
    Ok(())
}

/// Resolves `--world` names against the matrix, defaulting to every world reported available
/// right now (`matrix::Matrix::available_worlds`).
fn resolve_worlds<'a>(
    matrix: &'a matrix::Matrix,
    requested: &[String],
) -> Result<Vec<&'a matrix::WorldEntry>> {
    if requested.is_empty() {
        return Ok(matrix.available_worlds());
    }
    requested
        .iter()
        .map(|name| {
            let world = matrix
                .world(name)
                .with_context(|| format!("unknown world `{name}` (see e2e/matrix.toml)"))?;
            if !matrix::world_is_available(world) {
                bail!(
                    "world `{name}` is not available: its gate variable {:?} is unset",
                    world.env
                );
            }
            Ok(world)
        })
        .collect()
}

/// Extracts the `--json` summary out of one evals process's stdout. The summary is printed
/// pretty (eve's `evals/cli/eval.ts` does `logger.log(JSON.stringify(summary, null, 2))`, which
/// adam's runner mirrors), so it spans many lines: parse one JSON value starting at the first
/// line that opens an object, ignoring anything printed before it. `None` when there is no such
/// line or it does not parse (a crash before the summary was printed).
fn extract_json_summary(stdout: &str) -> Option<serde_json::Value> {
    let mut offset = 0;
    for line in stdout.split_inclusive('\n') {
        if line.trim_start().starts_with('{') {
            let mut stream = serde_json::Deserializer::from_str(&stdout[offset..])
                .into_iter::<serde_json::Value>();
            return match stream.next() {
                Some(Ok(value)) if value.is_object() => Some(value),
                _ => None,
            };
        }
        offset += line.len();
    }
    None
}

/// Prints the `passed/failed/scored/skipped` line out of one evals `--json` summary, tolerating
/// non-JSON output (a crash before the summary was printed).
fn print_json_summary(stdout: &str) {
    match extract_json_summary(stdout) {
        Some(value) => println!(
            "  passed={} failed={} scored={} skipped={}",
            value["passed"], value["failed"], value["scored"], value["skipped"]
        ),
        None => print!("{stdout}"),
    }
}

/// Runs every fixture's evals across the whole available matrix and prints a
/// fixture × eval × world → pass/ignored/fail parity table (the plan's Phase 5 conformance
/// gate). Unlike `e2e`, a failing eval is recorded in the table rather than stopping the run, so
/// one broken fixture doesn't hide the rest of the checklist; the command still exits non-zero
/// if any cell is `fail`. `--model` (repeatable) accepts the matrix's default (`mock`, run when
/// no `--model` is given) or one or more real model ids — a short `e2e/matrix.toml` name or an
/// already-qualified gateway id, resolved the same way `e2e`'s does (see `resolve_model_id`) and
/// forwarded to each fixture's evals process as `ADAM_E2E_MODEL`. When more than one model is
/// requested, the eval id column is prefixed `<model>:` to disambiguate rows.
fn conformance(extra: &[String]) -> Result<()> {
    let (selected_fixtures, extra) = extension_fixtures::parse_fixture_filter(extra);
    let extra = extra.as_slice();
    let meta = MetadataCommand::new().exec().context("cargo metadata")?;
    let mut fixtures = discover_fixtures(&meta)?;
    fixtures.sort_by(|a, b| a.dir.cmp(&b.dir));
    let fixtures =
        extension_fixtures::filter_fixtures(fixtures, &selected_fixtures, |f| f.dir.as_str())?;
    extension_fixtures::prepare(&meta)?;

    let matrix = matrix::Matrix::load(&meta.workspace_root.clone().into_std_path_buf())?;
    let (requested_worlds, requested_models, rest) = parse_matrix_flags(extra);
    let worlds = resolve_worlds(&matrix, &requested_worlds)?;
    let models = if requested_models.is_empty() {
        vec![matrix.default_model().to_string()]
    } else {
        requested_models
    };
    let label_models = models.len() > 1;

    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let scratch_dir = std::env::temp_dir().join("adam-xtask-conformance");
    std::fs::create_dir_all(&scratch_dir).ok();

    // rows: (fixture, eval id, world) -> "pass" | "ignored" | "fail"
    let mut rows: Vec<(String, String, String, String)> = Vec::new();
    let mut any_failed = false;
    let mut any_evals = false;

    for fixture in &fixtures {
        let Some(evals_package) = &fixture.evals_package else {
            continue;
        };
        any_evals = true;
        for model in &models {
            for world in &worlds {
                let (status, stdout, stderr) = run_fixture_evals(
                    &cargo,
                    evals_package,
                    world,
                    &matrix,
                    model,
                    &scratch_dir,
                    &fixture.dir,
                    &rest,
                )?;
                let Some(summary) = extract_json_summary(&stdout) else {
                    if !stderr.trim().is_empty() {
                        eprintln!(
                            "-- {evals_package} ({}, model={model}) stderr:\n{stderr}",
                            world.name
                        );
                    }
                    rows.push((
                        fixture.dir.clone(),
                        "(crashed before reporting)".to_string(),
                        world.name.clone(),
                        "fail".to_string(),
                    ));
                    any_failed = true;
                    continue;
                };
                let results = summary["results"].as_array().cloned().unwrap_or_default();
                for result in results {
                    let id = result["id"].as_str().unwrap_or("?").to_string();
                    let id = if label_models {
                        format!("{model}:{id}")
                    } else {
                        id
                    };
                    let verdict = match result["verdict"].as_str().unwrap_or("") {
                        "passed" | "scored" => "pass",
                        "skipped" => "ignored",
                        _ => "fail",
                    };
                    if verdict == "fail" {
                        any_failed = true;
                    }
                    rows.push((
                        fixture.dir.clone(),
                        id,
                        world.name.clone(),
                        verdict.to_string(),
                    ));
                }
                if !status.success() && results_all_ignored(&summary) {
                    // An eval package whose evals are all `t.skip(..)` still exits 0; a non-zero
                    // status with no failing row means the runner itself errored (e.g. discovery).
                } else if !status.success() {
                    any_failed = true;
                }
            }
        }
    }

    if !any_evals {
        bail!("no fixture under e2e/fixtures/* has a sibling evals/ package yet");
    }

    print_conformance_table(&rows);
    if any_failed {
        bail!("xtask conformance: at least one eval failed (see table above)");
    }
    println!("xtask conformance: ok");
    Ok(())
}

fn results_all_ignored(summary: &serde_json::Value) -> bool {
    summary["results"].as_array().is_some_and(|results| {
        !results.is_empty()
            && results
                .iter()
                .all(|r| r["verdict"].as_str() == Some("skipped"))
    })
}

fn print_conformance_table(rows: &[(String, String, String, String)]) {
    let fixture_w = rows.iter().map(|r| r.0.len()).max().unwrap_or(7).max(7);
    let eval_w = rows.iter().map(|r| r.1.len()).max().unwrap_or(4).max(4);
    let world_w = rows.iter().map(|r| r.2.len()).max().unwrap_or(5).max(5);
    println!(
        "{:<fixture_w$}  {:<eval_w$}  {:<world_w$}  verdict",
        "fixture", "eval", "world"
    );
    for (fixture, eval, world, verdict) in rows {
        println!("{fixture:<fixture_w$}  {eval:<eval_w$}  {world:<world_w$}  {verdict}");
    }
    let pass = rows.iter().filter(|r| r.3 == "pass").count();
    let ignored = rows.iter().filter(|r| r.3 == "ignored").count();
    let fail = rows.iter().filter(|r| r.3 == "fail").count();
    println!(
        "-- {pass} pass, {ignored} ignored, {fail} fail, {} total",
        rows.len()
    );
}

/// Ports eve's `internal/structural-tests/runtime-boundary.test.ts` ("keeps channel and harness
/// code transitively workflow-agnostic"): a crate must not reach a forbidden lower-layer crate
/// through an allowed intermediary, not just directly.
fn find_forbidden_path<'a>(
    file: &'a str,
    forbidden: &[&str],
    edges: &BTreeMap<&'a str, Vec<&'a str>>,
    seen: &mut BTreeSet<&'a str>,
) -> Option<Vec<&'a str>> {
    if !seen.insert(file) {
        return None;
    }
    for &next in edges.get(file).into_iter().flatten() {
        if forbidden.contains(&next) {
            return Some(vec![next]);
        }
        if let Some(mut path) = find_forbidden_path(next, forbidden, edges, seen) {
            path.insert(0, next);
            return Some(path);
        }
    }
    None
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
        if *name == "adam-web" {
            for d in &normal_deps {
                if d.starts_with("adam-") && !WEB_ALLOWED.contains(d) {
                    errors.push(format!(
                        "adam-web may only depend on {WEB_ALLOWED:?} among adam crates, found {d}"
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
        if *name == "adam-setup" {
            for f in SETUP_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-setup is the wizard library the CLI and TUI wrap and must not depend on {f}"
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
        if *name == "adam-cli" {
            for f in CLI_FORBIDDEN {
                if deps.contains(f) {
                    errors.push(format!(
                        "adam-cli supervises the agent binary as an external process and must not depend on {f}"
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
    // Transitive reachability: a crate can satisfy the direct-dependency checks above while
    // still reaching a forbidden crate through an allowed intermediary. Direct hits (path length
    // 1) are already reported by the per-crate checks above, so only report longer paths here.
    let mut forbidden_transitive_targets: Vec<(&str, &[&str])> =
        vec![("adam-harness", HARNESS_FORBIDDEN)];
    for name in by_name.keys().filter(|n| n.starts_with("adam-channel")) {
        forbidden_transitive_targets.push((*name, CHANNEL_FORBIDDEN));
    }
    for (name, forbidden) in forbidden_transitive_targets {
        if let Some(path) = find_forbidden_path(name, forbidden, &edges, &mut BTreeSet::new())
            && path.len() > 1
        {
            errors.push(format!(
                "{name} transitively depends on {} via {name} -> {}",
                path.last().expect("non-empty path"),
                path.join(" -> ")
            ));
        }
    }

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

#[cfg(test)]
mod tests {
    use super::{extract_json_summary, find_forbidden_path};
    use std::collections::{BTreeMap, BTreeSet};

    #[test]
    fn finds_a_forbidden_path_through_an_allowed_intermediary() {
        let mut edges: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        edges.insert("adam-harness", vec!["adam-intermediary"]);
        edges.insert("adam-intermediary", vec!["adam-runtime"]);
        let forbidden = ["adam-runtime"];

        let path = find_forbidden_path("adam-harness", &forbidden, &edges, &mut BTreeSet::new())
            .expect("expected a forbidden path");

        assert_eq!(path, vec!["adam-intermediary", "adam-runtime"]);
    }

    #[test]
    fn reports_no_path_when_the_forbidden_crate_is_unreachable() {
        let mut edges: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        edges.insert("adam-harness", vec!["adam-protocol"]);
        edges.insert("adam-protocol", vec![]);
        let forbidden = ["adam-runtime"];

        assert!(
            find_forbidden_path("adam-harness", &forbidden, &edges, &mut BTreeSet::new()).is_none()
        );
    }

    #[test]
    fn extracts_pretty_printed_summary_after_preamble() {
        let stdout =
            "building...\n{\n  \"passed\": 1,\n  \"results\": [\n    {\"id\": \"a\"}\n  ]\n}\n";
        let summary = extract_json_summary(stdout).expect("summary");
        assert_eq!(summary["passed"], 1);
        assert_eq!(summary["results"][0]["id"], "a");
    }

    #[test]
    fn extracts_single_line_summary() {
        let summary = extract_json_summary("{\"failed\":0}\n").expect("summary");
        assert_eq!(summary["failed"], 0);
    }

    #[test]
    fn missing_or_truncated_summary_is_none() {
        assert!(extract_json_summary("").is_none());
        assert!(extract_json_summary("panicked at foo\n").is_none());
        assert!(extract_json_summary("{\n  \"passed\": 1,\n").is_none());
    }
}
