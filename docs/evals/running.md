---
title: "Running Evals"
description: "How evals run today without an adam eval subcommand: RunOptions, exit codes, artifacts, and CI guidance."
---

eve's `eve eval` discovers every `.eval.ts` file under `evals/`, boots a local dev server (or targets a remote one), runs the evals concurrently, and prints a per-eval summary. adam's runner does the same work — it is a complete, real library, `adam_evals` — but **`adam-cli` does not have an `eval` subcommand yet**. `adam-cli` today implements exactly `init`, `build`, `start`, `dev`, `info`, `set` (see the [CLI reference](../reference/cli)); there is no `adam eval` you can type. This page documents how evals actually run in this workspace right now, and what's still missing.

## How an eval package runs today

An `evals/` directory is compiled into its own small binary, the same way an agent's `agent/` directory is compiled by `adam build`:

1. A sibling package (for example `evals/` next to `agent/`, with its own `Cargo.toml` and `build.rs`) calls `adam_build::evals()` from its `build.rs`. That scans `evals/**/*.eval.rs` plus the required `evals/evals.config.rs` and writes `adam_evals_modules.rs` into `OUT_DIR`, containing a `#[path]` module per eval file, a `pub static ADAM_EVAL_FILES: &[adam_evals::LinkedEvalFile]` table, and `pub fn adam_eval_config() -> adam_evals::EvalConfig`.
2. The package's `src/main.rs` includes that generated file (`include!(concat!(env!("OUT_DIR"), "/adam_evals_modules.rs"));`) and parses its own CLI arguments into `adam_evals::RunOptions`, then calls `adam_evals::run(options).await`.

This is the same `OUT_DIR`-generated-`include!` pattern `adam::main!()` and `adam::extension!()` use, so — like those two macros — it can't be exercised from a plain library crate like `docs-snippets`; it needs a real `build.rs` that ran `adam_build::evals()`. No example `evals/` package ships in this workspace yet (`e2e/fixtures/hello` and `examples/weather-agent` are agent packages only, with no `evals/` sibling), so there is nothing to point at for the full generated-binary shape beyond the `adam_build::evals()` doc comment in `crates/adam-build/src/evals.rs`.

What *is* real and directly usable without any of that scaffolding is the `RunOptions`/`run` API itself:

```rust
let mut options = RunOptions::new(app_root, ADAM_EVAL_FILES);
options.eval_ids = vec!["weather".to_string(), "smoke".to_string()];
options.strict = true;
options.junit = Some(PathBuf::from(".adam/junit.xml"));
options.max_concurrency = Some(4);
options.timeout_ms = Some(60_000);
options.tags = vec!["fast".to_string()];
options.exclude_tags = vec!["slow".to_string()];
options.verbose = true;
let outcome = adam_evals::run(options).await;
```

`ADAM_EVAL_FILES` is the generated table from step 1; everything else on `RunOptions` is a plain field you set yourself, matching the flags eve's `eve eval` takes on the command line:

```bash
eve eval                       # eve, for comparison — not an adam command
eve eval weather               # run one eval, or every eval under evals/weather/
eve eval --url https://<app>   # target an existing server or deployment
```

Positional ids in `options.eval_ids` match exactly or by directory prefix: `"weather"` selects `evals/weather.eval.rs` and every eval under `evals/weather/`. `options.url` targets a remote deployment instead of spawning a local server (`options.spawn`, an `adam_evals::spawn::SpawnTargetOptions`, controls how the local binary is built and started when `url` is absent — see [Targets](./targets)). Tag filters compose the same way eve's do: `tags` keeps evals carrying at least one listed tag, then `exclude_tags` drops any eval carrying an excluded tag. A `tags` filter that matches nothing is a configuration error (exit `2`), but a run where `exclude_tags` removes every match succeeds with nothing executed.

## Exit codes

`RunOutcome { exit_code: i32, summary: Option<EvalRunSummary> }` is what `adam_evals::run` returns; a future `adam eval` subcommand would use `exit_code` as its process exit status.

| Code | Means                                                                           |
| ---- | -------------------------------------------------------------------------------- |
| `0`  | Every non-skipped eval passed its gates (and soft thresholds, under `strict`)    |
| `1`  | Any eval failed (a failed gate, an execution error, or a strict threshold miss)  |
| `2`  | Configuration error (no evals discovered, no evals matching a tag filter, missing `evals.config.rs`, target health/info failure) |

An eval that calls `t.skip(reason)` is reported as skipped, does not count as passed or failed, and never changes the exit code. `summary` is `None` for `--list`-equivalent listing and for configuration errors, `Some(EvalRunSummary)` otherwise.

With `options.verbose = true`, each `t.log()` line is prefixed with its eval id as it streams. Use captured session ids (`EvalRunSummary.results[].result.session_id`) to find the corresponding runs in your workflow provider.

## Artifacts

The runner's console reporter prints failed assertions and their messages inline; `adam_evals::runner::reporters::JUnit` writes machine-readable per-eval results to the path you give it (`RunOptions.junit`). `EvalTaskResult` (available on every `EvalResult.result`) retains the complete captured event stream, `t.log` lines, and derived facts for each eval, so a caller that wants eve's per-run `.eve/evals/<timestamp>/` artifact directory can serialize `EvalRunSummary` itself — the runner does not write that directory today; only the reporters you attach (console, JUnit, Braintrust, Datadog) or your own code deciding what to do with the returned `EvalRunSummary` produce output.

## CI

A solid CI invocation is strict and machine-reportable:

```rust
options.strict = true;
options.junit = Some(PathBuf::from(".adam/junit.xml"));
```

- `strict` turns soft threshold misses into failures, so score regressions block the merge.
- `junit` gives the CI provider per-eval annotations; upload the captured `EvalTaskResult` event streams yourself as a failure artifact if you want the equivalent of eve's `.eve/evals/` directory.

Evals run against a live model, so the CI environment must provide the model-provider credentials. Against a deployed app, set `options.url` instead of `options.spawn`.

## What to read next

- [Targets](./targets): what `options.url` and `options.spawn` interact with
- [Reporters](./reporters): Braintrust, Datadog, and JUnit output
- [CLI reference](../reference/cli): the rest of the `adam` CLI, and the gap this page documents
