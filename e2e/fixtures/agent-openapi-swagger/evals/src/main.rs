//! `agent-openapi-swagger-evals`: the eval package sibling to `agent-openapi-swagger-agent`'s
//! `agent/`.
//!
//! Builds and starts `agent-openapi-swagger-agent`, forwarding the world/model selection
//! `xtask e2e` / `xtask conformance` make as environment variables (`ADAM_STORE`, `ADAM_DB`,
//! `ADAM_POSTGRES_URL`, `ADAM_MOCK_CAPTURE`) onto the spawned server, then runs every linked
//! `evals/evals/*.eval.rs` against it. `ADAM_E2E_MODEL` is not in `FORWARDED_ENV` because
//! `std::process::Command` inherits the parent's environment by default, and
//! `agent/agent.rs`'s `e2e_config::e2e_model(...)` reads it inside the spawned process itself.
//!
//! `cargo run -p agent-openapi-swagger-evals -- [--list] [--json] [eval-id ...]`
//!
//! Copied from the canonical template at `e2e/fixtures/agent-session-timeout/evals/src/main.rs`,
//! substituting only the two `agent-openapi-swagger`/`agent-openapi-swagger-agent` names.

// The workspace's `clippy::disallowed_methods` lint exists for durable workflow bodies
// (non-deterministic on replay). This is an eval runner: it reads its process environment to
// decide which world/model to spawn and to forward those settings to the child — ordinary
// configuration code, the same justification `xtask/src/main.rs` and `crates/adam-evals/src/
// spawn.rs` give for their own crate-level allow. The linked `evals/**/*.eval.rs` modules share
// this crate and the same reasoning (their `ADAM_E2E_MODEL` guard mirrors eve's
// `process.env.EVE_E2E_MODEL !== "mock"` check).
#![allow(clippy::disallowed_methods)]

include!(concat!(env!("OUT_DIR"), "/adam_evals_modules.rs"));

/// Environment variables `xtask e2e`/`xtask conformance` set on *this* process (to select a
/// world/model or capture mock requests) that must be forwarded onto the spawned agent process
/// as well, since `adam::serve`/`adam::models::mock` read them there, not here.
const FORWARDED_ENV: &[&str] = &[
    "ADAM_STORE",
    "ADAM_DB",
    "ADAM_POSTGRES_URL",
    "ADAM_MOCK_CAPTURE",
];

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

    let mut spawn = adam_evals::spawn::SpawnTargetOptions::new(fixture_root.clone())
        .cargo_package("agent-openapi-swagger-agent");
    spawn.env.push((
        "ADAM_MOCK_SCRIPT".to_string(),
        std::env::var("ADAM_MOCK_SCRIPT").unwrap_or_else(|_| {
            fixture_root
                .join("mock.json")
                .to_string_lossy()
                .into_owned()
        }),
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
