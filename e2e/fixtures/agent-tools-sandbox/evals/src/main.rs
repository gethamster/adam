//! `hello-evals`: the eval package sibling to `hello-agent`'s `agent/`.
//!
//! Builds and starts `hello-agent`, forwarding the world/model selection `xtask e2e` /
//! `xtask conformance` make as environment variables (`ADAM_STORE`, `ADAM_DB`,
//! `ADAM_POSTGRES_URL`, `ADAM_MOCK_SCRIPT`, `ADAM_MOCK_CAPTURE`) onto the spawned server, then
//! runs every linked `evals/evals/*.eval.rs` against it.
//!
//! `cargo run -p hello-evals -- [--list] [--json] [eval-id ...]`
//!
//! This file is the canonical template every other `e2e/fixtures/<name>/evals/src/main.rs`
//! copies verbatim, substituting only the two `hello`/`hello-agent` names.

// `clippy.toml`'s `disallowed-methods` ban on raw `std::env::var` targets workflow bodies; this
// is the eval runner's own process, which reads its configuration from the environment `xtask`
// sets (the same exemption `adam-evals::spawn` and the other fixtures' runners carry).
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
        .cargo_package("agent-tools-sandbox-agent");
    spawn.env.push((
        "ADAM_MOCK_SCRIPT".to_string(),
        std::env::var("ADAM_MOCK_SCRIPT").unwrap_or_else(|_| {
            fixture_root
                .join("mock.json")
                .to_string_lossy()
                .into_owned()
        }),
    ));
    // eve runs this fixture on its docker/Vercel base image and its bootstrap "is not meant to
    // run against the dependency-free fallback": every eval addresses `/workspace/...` inside
    // bash commands and `cli-install` relies on the image's PATH, neither of which the
    // host-process backend `serve --dev` would otherwise pick can provide. Default the spawned
    // server to the docker backend unless the run names one explicitly.
    spawn.env.push((
        "ADAM_SANDBOX".to_string(),
        std::env::var("ADAM_SANDBOX").unwrap_or_else(|_| "docker".to_string()),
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
