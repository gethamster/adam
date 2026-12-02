---
title: "Running Evals"
description: "The adam eval CLI: flags, filters, exit codes, artifacts, and how to wire evals into CI."
---

`adam eval` discovers every `.eval.rs` file under `evals/`, builds and starts a local copy of the agent (or targets a remote one), runs the evals concurrently, and prints a per-eval summary.

```bash
adam eval                        # run all discovered evals locally
adam eval weather smoke          # run selected evals (an id, or a directory prefix)
adam eval --url https://<app>    # target a remote app instead of a local host
adam eval --tag fast             # only evals carrying a tag
adam eval --exclude-tag slow     # skip evals carrying a tag
adam eval --strict               # soft below-threshold assertions also fail the exit code
adam eval --timeout 60000        # per-eval timeout in milliseconds
adam eval --max-concurrency 4    # cap concurrent eval executions (default 8)
adam eval --junit .adam/junit.xml  # write JUnit XML
adam eval --list                 # print discovered evals without running
adam eval --verbose              # stream per-eval logs and workflow run IDs
adam eval --json                 # machine-readable output
adam eval --skip-report          # skip config and eval-defined reporters (e.g. Braintrust)
```

Positional ids match exactly or by directory prefix: `adam eval weather` runs `evals/weather.eval.rs` and every eval under `evals/weather/`.

Tag filters compose: `--tag` keeps evals carrying at least one listed tag, then `--exclude-tag` drops any eval carrying an excluded tag. A `--tag` filter that matches nothing is a configuration error (exit `2`), but a run where `--exclude-tag` removes every match succeeds with nothing executed.

## How `adam eval` runs

An `evals/` directory is compiled into its own small binary, the same way an agent's `agent/` directory is compiled by `adam build`. The evals package (`evals/Cargo.toml`) has a `build.rs` that calls `adam_build::evals()`, which scans `evals/**/*.eval.rs` plus the required `evals/evals.config.rs` and generates the table of linked eval files. `adam eval` builds that package and runs it with your flags. The first time it runs without an `evals/src/main.rs`, it writes one: it parses the same flags into `adam_evals::cli::RunOptions` and, when `--url` is absent, builds and spawns the agent binary itself as the eval target. That file is never overwritten afterwards, so you can edit it.

The e2e fixtures under `e2e/fixtures/*/evals/` are complete examples of this shape. To run one fixture's evals by hand from this repository, run its evals binary from the fixture directory with a fresh store: `cd e2e/fixtures/<fixture> && ADAM_DB=/tmp/<fixture>.db cargo run -q -p <fixture>-evals`.

The same run is available as a library call when you drive evals from your own binary:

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

`options.url` targets a remote deployment; otherwise `options.spawn` (an `adam_evals::spawn::SpawnTargetOptions`) controls how the local binary is built and started — see [Targets](./targets.md).

## Exit codes

`adam eval` exits with the run's `exit_code` (`RunOutcome { exit_code, summary }` from the library):

| Code | Means                                                                           |
| ---- | -------------------------------------------------------------------------------- |
| `0`  | Every non-skipped eval passed its gates (and soft thresholds, under `strict`)    |
| `1`  | Any eval failed (a failed gate, an execution error, or a strict threshold miss)  |
| `2`  | Configuration error (no evals discovered, no evals matching a tag filter, missing `evals.config.rs`, target health/info failure) |

An eval that calls `t.skip(reason)` is reported as skipped, does not count as passed or failed, and never changes the exit code. `summary` is `None` for `--list` and for configuration errors, `Some(EvalRunSummary)` otherwise.

With `--verbose`, each `t.log()` line is prefixed with its eval id as it streams. Use captured session ids (`EvalRunSummary.results[].result.session_id`) to find the corresponding runs in your workflow provider.

## Artifacts

The runner's console reporter prints failed assertions and their messages inline; `adam_evals::runner::reporters::JUnit` writes machine-readable per-eval results to the path you give it (`RunOptions.junit`). `EvalTaskResult` (available on every `EvalResult.result`) retains the complete captured event stream, `t.log` lines, and derived facts for each eval, so a caller that wants eve's per-run `.eve/evals/<timestamp>/` artifact directory can serialize `EvalRunSummary` itself — the runner does not write that directory today; only the reporters you attach (console, JUnit, Braintrust, Datadog) or your own code deciding what to do with the returned `EvalRunSummary` produce output.

## CI

A solid CI invocation is strict and machine-reportable:

```bash
adam eval --strict --junit .adam/junit.xml
```

- `--strict` turns soft threshold misses into failures, so score regressions block the merge.
- `--junit` gives the CI provider per-eval annotations. adam does not write eve's `.eve/evals/` artifact directory; to keep the full event streams as a failure artifact, serialize `EvalRunSummary` from your own evals binary.

Evals run against a live model unless the fixture agent uses a [deterministic fixture model](./overview.md#deterministic-fixture-models), so the CI environment must provide the model-provider credentials. Against a deployed app, add `--url`:

```bash
adam eval --strict --url "$DEPLOY_URL" --junit .adam/junit.xml
```

## What to read next

- [Targets](./targets.md): what `--url` and the spawned local target interact with
- [Reporters](./reporters.md): Braintrust, Datadog, and JUnit output
- [CLI reference](../reference/cli.md#adam-eval): every `adam eval` flag
