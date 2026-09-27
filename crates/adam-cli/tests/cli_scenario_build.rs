//! Real-`cargo build` ports of eve's `test/scenarios/cli.scenario.test.ts` cases that
//! `tests/cli_scenario.rs` cannot cover with a scripted `CARGO` (see that file's module doc).
//! `adam info`/`adam build` compile the agent crate before running discovery (`crate::project::
//! cargo_build`/`adam_compile`), so unlike eve's static, pre-bundle discovery pass, a case that
//! observes discovery output needs a real compile of a crate that actually depends on `adam`.
//!
//! Ignored by default because it compiles the full adam crate graph, same as `new_user_smoke.rs`;
//! run with `cargo test -p adam-cli --test cli_scenario_build -- --ignored` (shares this
//! workspace's target directory to reuse compiled dependencies).
//!
//! Not ported (see the corresponding eve source before assuming an adam gap):
//! - "preserves imported tool schema composition in the built server": adapted. The fixture
//!   (`composed-tool-schemas.ts`) imports one tool's live zod `inputSchema`/`outputSchema` object
//!   and recomposes it into another tool's `z.discriminatedUnion`. adam's tool schemas are Rust
//!   types resolved by the `tool!` macro at compile time; there is no runtime schema object to
//!   import from one tool definition into another's.
//! - "starts an existing built app with local Workflow data under .eve": adapted. The case checks
//!   that `@workflow/local`'s data directory has migrated from the legacy `.workflow-data` name to
//!   `.eve`. adam's durable store is a single `.adam/adam.db` file (or an in-memory store), with no
//!   directory-name migration to observe.
//!
//! "surfaces discovery diagnostics in build failures" is ported below as
//! `surfaces_discovery_diagnostics_in_build_failures`. adam's discovery has the same
//! `DISCOVER_REQUIRED_INSTRUCTIONS_MISSING` check eve's message names
//! (`adam-discover/src/grammar.rs`'s `required_instructions_missing_message`, run from the agent
//! crate's build script via `adam_build::agent`). `adam-cli/src/info.rs` tolerates a missing
//! instructions file only for `adam info`'s own report (`required: false`); a real `adam build`
//! runs the strict build-script discovery, which panics with eve's exact report text, which cargo
//! renders on stderr and `adam build` passes through — the same report
//! `adam-build/tests/build_failure_diagnostics.rs` checks at the build-script boundary, checked
//! here at the real CLI boundary instead.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

fn target_dir() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(CHECKOUT).join("target"))
}

fn adam(project: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command
        .arg("--cwd")
        .arg(project)
        .args(args)
        .env("CARGO_TARGET_DIR", target_dir())
        .env("NO_COLOR", "1")
        .env("ADAM_TELEMETRY_DISABLED", "1");
    command
}

fn run(command: &mut Command, what: &str) -> Output {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("{what}: {error}"));
    assert!(
        output.status.success(),
        "{what} failed:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// "prints compiled discovery metadata when run inside an eve app"
///
/// eve's case checks eve-specific artifact naming and its `agent/lib/weather/client.ts` module
/// path; the adam port checks the equivalent invariants against `adam info`'s real output: the
/// resolved app/agent roots, the nested project layout, the compiled artifact paths (module map
/// included), the discovered instructions file, and a clean "ready"/"0 errors, 0 warnings" status.
#[test]
#[ignore = "compiles the full adam crate graph"]
fn prints_compiled_discovery_metadata_when_run_inside_an_adam_app() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("weather-agent");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("init")
            .arg(&project)
            .arg("--non-interactive")
            .env("ADAM_LOCAL_PATH", CHECKOUT)
            .env("NO_COLOR", "1")
            .env("ADAM_TELEMETRY_DISABLED", "1"),
        "adam init",
    );
    let resolved_project = project.canonicalize().expect("canonicalize project root");

    let output = run(&mut adam(&project, &["info"]), "adam info");
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();

    assert!(
        printed.contains(&resolved_project.display().to_string()),
        "{printed}"
    );
    assert!(
        printed.contains(&resolved_project.join("agent").display().to_string()),
        "{printed}"
    );
    assert!(printed.contains("nested"), "{printed}");
    assert!(
        printed.contains(
            &resolved_project
                .join(".adam/compile/module-map.json")
                .display()
                .to_string()
        ),
        "{printed}"
    );
    assert!(printed.contains("instructions.md"), "{printed}");
    assert!(printed.contains("ready"), "{printed}");
    assert!(printed.contains("0 errors, 0 warnings"), "{printed}");
}

/// "surfaces discovery diagnostics in build failures"
///
/// eve's fixture omits every authored-instructions path and expects `runCli(["build"])` to throw
/// with eve's `DISCOVER_REQUIRED_INSTRUCTIONS_MISSING` report. The adam port deletes the scaffolded
/// `agent/instructions.md` from a real `adam init` project and runs the real `adam build`: the
/// build script's discovery panics with adam's equivalent report (same shape, same "Discovery
/// failed", "Discovery diagnostics:" and "source:" lines eve's message has; the candidate file list
/// itself names adam's `.rs` module extension instead of eve's `.ts`/`.js` family), which cargo
/// renders on stderr and `adam build` passes through with a failing exit code, exactly as eve's
/// `runCli` rejects.
#[test]
#[ignore = "compiles the full adam crate graph"]
fn surfaces_discovery_diagnostics_in_build_failures() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("weather-agent");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("init")
            .arg(&project)
            .arg("--non-interactive")
            .env("ADAM_LOCAL_PATH", CHECKOUT)
            .env("NO_COLOR", "1")
            .env("ADAM_TELEMETRY_DISABLED", "1"),
        "adam init",
    );
    let resolved_project = project.canonicalize().expect("canonicalize project root");
    std::fs::remove_file(resolved_project.join("agent/instructions.md"))
        .expect("remove instructions.md");

    let output = adam(&project, &["build"]).output().expect("run adam build");
    assert!(
        !output.status.success(),
        "expected adam build to fail:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Discovery failed with 1 error(s) and 0 warning(s)."),
        "{stderr}"
    );
    assert!(!stderr.contains("Diagnostics artifact:"), "{stderr}");
    assert!(
        !stderr.contains(&format!(
            "{}/",
            resolved_project.join(".adam/builds").display()
        )),
        "{stderr}"
    );
    assert!(stderr.contains("Discovery diagnostics:"), "{stderr}");
    assert!(
        stderr.contains(
            "Expected authored instructions at \"instructions.md\", \"instructions.rs\", or \"instructions/\" directory."
        ),
        "{stderr}"
    );
    assert!(
        stderr.contains(&format!(
            "source: {}",
            resolved_project.join("agent").display()
        )),
        "{stderr}"
    );
}
