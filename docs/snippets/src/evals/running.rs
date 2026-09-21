//! Snippets for `docs/evals/running.md`.
//!
//! There is no `adam eval` subcommand in `adam-cli` yet (see `docs/reference/cli.md`); the
//! runner lives entirely in `adam_evals`. This module shows the real `RunOptions`/`run` API a
//! hand-written `evals/` package binary calls today. The linked eval files a real package's
//! `build.rs` generates (`adam_build::evals()`) are represented here by an empty, `'static`
//! slice, since generating that table needs a real `OUT_DIR` this crate does not have — the
//! options and outcome shapes are otherwise exactly what a real binary uses.

use std::path::PathBuf;

use adam_evals::{LinkedEvalFile, RunOptions, RunOutcome};

/// No eval files linked in this doc-only example; a generated `evals/` package passes
/// `ADAM_EVAL_FILES` from its `include!(concat!(env!("OUT_DIR"), "/adam_evals_modules.rs"))`.
static NO_LINKED_EVAL_FILES: &[LinkedEvalFile] = &[];

/// Builds the options `adam eval weather smoke --strict --junit .adam/junit.xml` would produce,
/// once that CLI flag surface exists.
pub fn cli_shaped_options(app_root: PathBuf) -> RunOptions {
    let mut options = RunOptions::new(app_root, NO_LINKED_EVAL_FILES);
    options.eval_ids = vec!["weather".to_string(), "smoke".to_string()];
    options.strict = true;
    options.junit = Some(PathBuf::from(".adam/junit.xml"));
    options.max_concurrency = Some(4);
    options.timeout_ms = Some(60_000);
    options.tags = vec!["fast".to_string()];
    options.exclude_tags = vec!["slow".to_string()];
    options.verbose = true;
    options
}

/// Targets a deployed instance instead of spawning a local server (`--url`).
pub fn remote_target_options(app_root: PathBuf, url: &str) -> RunOptions {
    let mut options = RunOptions::new(app_root, NO_LINKED_EVAL_FILES);
    options.url = Some(url.to_string());
    options
}

/// Calling the runner directly: with nothing linked, this is exactly the "no evals found" path
/// a real binary hits when `evals/` is empty, and it is a real, running assertion — not just a
/// signature — since `RunOptions` needs no live agent server to reach that outcome.
#[tokio::test]
async fn no_linked_evals_is_a_configuration_error() {
    let options = RunOptions::new(std::env::temp_dir(), NO_LINKED_EVAL_FILES);
    let RunOutcome { exit_code, summary } = adam_evals::run(options).await;
    assert_eq!(exit_code, 2);
    assert!(summary.is_none());
}
