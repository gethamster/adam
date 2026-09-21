//! `agent-workflow-tools-evals`: the eval package sibling to `agent-workflow-tools-agent`'s
//! `agent/`.
//!
//! Builds and starts `agent-workflow-tools-agent`, forwarding the world/model selection
//! `xtask e2e` / `xtask conformance` make as environment variables (`ADAM_STORE`, `ADAM_DB`,
//! `ADAM_POSTGRES_URL`, `ADAM_MOCK_SCRIPT`, `ADAM_MOCK_CAPTURE`) onto the spawned server, then
//! runs every linked `evals/evals/*.eval.rs` against it.
//!
//! This fixture's tools and connection make self-referential HTTP calls back to the same server
//! (the requester-auth callback, the bundled workflow webhook, the fixture MCP catalog), so
//! unlike the generic `hello` template this pins a fixed port and exports it as
//! `WORKFLOW_LOCAL_BASE_URL` (see `src/support/fake_service.rs`) instead of letting the spawner
//! pick a free one; adam's `serve` takes its port as a CLI flag and never stamps the bound
//! address back into the environment, so the agent process has no other way to learn its own
//! origin (see the gap note in `src/support/fake_service.rs`).
//!
//! `cargo run -p agent-workflow-tools-evals -- [--list] [--json] [eval-id ...]`

// `shared.rs` ports eve's `evals/agent-probe.shared.ts` (the sign-in probe drivers). `golden.rs`
// (the common brief's conformance-golden helper) is not wired in: the evals still `t.skip`-ed here
// never drive a turn far enough to record a golden.

// The eval driver reads its world/model selection from the environment once at process start;
// the workspace-wide `disallowed_methods` list targets durable workflow bodies, not this binary.
#![allow(clippy::disallowed_methods)]

include!(concat!(env!("OUT_DIR"), "/adam_evals_modules.rs"));

mod shared;

/// Environment variables `xtask e2e`/`xtask conformance` set on *this* process (to select a
/// world/model or capture mock requests) that must be forwarded onto the spawned agent process
/// as well, since `adam::serve`/`adam::models::mock` read them there, not here.
const FORWARDED_ENV: &[&str] = &[
    "ADAM_STORE",
    "ADAM_DB",
    "ADAM_POSTGRES_URL",
    "ADAM_MOCK_CAPTURE",
];

/// Fixed local port this fixture's server binds to, so its own tools/connections can reach it
/// back over HTTP (see the module doc above).
const FIXTURE_PORT: u16 = 38173;

#[tokio::main]
async fn main() {
    let fixture_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the evals/ package has a fixture-root parent")
        .to_path_buf();

    let args: Vec<String> = std::env::args().skip(1).collect();
    let list = args.iter().any(|arg| arg == "--list");
    let json = args.iter().any(|arg| arg == "--json");
    let eval_ids: Vec<String> = args
        .into_iter()
        .filter(|arg| arg != "--list" && arg != "--json")
        .collect();

    let mut options = adam_evals::RunOptions::new(fixture_root.clone(), ADAM_EVAL_FILES);
    options.config = Some(adam_eval_config());
    options.list = list;
    options.json = json;
    options.eval_ids = eval_ids;

    // `SpawnTargetOptions` is not re-exported at `adam_evals`'s crate root (only `pub mod spawn;`
    // is), unlike the hello template's `adam_evals::spawn::SpawnTargetOptions`; fully qualifying it here
    // is the same type, just reached through the path that actually resolves today.
    let mut spawn = adam_evals::spawn::SpawnTargetOptions::new(fixture_root.clone())
        .cargo_package("agent-workflow-tools-agent");
    spawn.port = FIXTURE_PORT;
    spawn.env.push((
        "ADAM_MOCK_SCRIPT".to_string(),
        std::env::var("ADAM_MOCK_SCRIPT").unwrap_or_else(|_| {
            fixture_root
                .join("mock.json")
                .to_string_lossy()
                .into_owned()
        }),
    ));
    spawn.env.push((
        "WORKFLOW_LOCAL_BASE_URL".to_string(),
        format!("http://127.0.0.1:{FIXTURE_PORT}"),
    ));
    for key in FORWARDED_ENV {
        if let Ok(value) = std::env::var(key) {
            spawn.env.push(((*key).to_string(), value));
        }
    }
    options.spawn = Some(spawn);

    let outcome = adam_evals::run(options).await;
    std::process::exit(outcome.exit_code);
}
