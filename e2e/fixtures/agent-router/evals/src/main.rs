//! `agent-router-evals`: the eval package sibling to `agent-router-agent`'s `agent/`.
//!
//! Builds and starts `agent-router-agent`, forwarding the world/model selection `xtask e2e` /
//! `xtask conformance` make as environment variables (`ADAM_STORE`, `ADAM_DB`,
//! `ADAM_POSTGRES_URL`, `ADAM_MOCK_SCRIPT`, `ADAM_MOCK_CAPTURE`) onto the spawned server, then
//! runs every linked `evals/evals/*.eval.rs` against it.
//!
//! `cargo run -p agent-router-evals -- [--list] [--json] [eval-id ...]`
//!
//! Copied verbatim from `hello-evals/src/main.rs` (the canonical template every
//! `e2e/fixtures/<name>/evals/src/main.rs` copies), substituting only the two
//! `hello`/`hello-agent` names.

// The eval runner is a process entry point: reading ADAM_* env vars here is the injected seam.
#![allow(clippy::disallowed_methods)]
mod golden;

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
        .cargo_package("agent-router-agent");
    // A locally spawned target is eve's `createDevelopmentServer` (`spawn.rs`'s own stated
    // counterpart): `serve --dev`, the same mode `hello/tests/http_session.rs` drives. Plain
    // `serve` is production mode, whose session routes answer the eval client's unauthenticated
    // requests with "Authorization is required for this route." and abort the run before any
    // eval executes (`eval_client.rs`: "local needs no auth").
    spawn.serve_args = vec!["serve".to_string(), "--dev".to_string()];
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
