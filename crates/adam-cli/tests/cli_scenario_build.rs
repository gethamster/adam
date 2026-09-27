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
//! - "surfaces discovery diagnostics in build failures": missing, no adam equivalent. The eve
//!   fixture omits every authored-instructions path and expects discovery to fail with
//!   `DISCOVER_REQUIRED_INSTRUCTIONS_MISSING`. adam does not require an authored instructions file
//!   at all (`adam-cli/src/info.rs` prints "No instructions prompt discovered." for an agent with
//!   none, not an error), so this specific failure trigger has no adam counterpart.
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
