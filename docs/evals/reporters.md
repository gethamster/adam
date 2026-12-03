---
title: "Reporters"
description: "Ship eval results to Braintrust, Datadog, or JUnit XML. adam runs and scores everything itself."
---

adam runs and grades everything itself; destinations for the results are a separate concern. The runner prints a console summary by default (one line per eval, with failed assertions and their messages, via `Console`), and `adam_evals::runner::reporters` adds destinations on top: `Braintrust`, `Datadog`, and `JUnit` are all real, implemented types — confirmed against `crates/adam-evals/src/runner/reporters/`, not aspirational.

You are responsible for ensuring any observability or eval provider is approved for the data exported to it.

These destinations attach in two places. Declare them in `evals/evals.config.rs`'s `reporters` field to observe **every** eval in the run, the usual choice for a shared destination like one Braintrust experiment, so you don't repeat it in each file. Or list them on an individual eval's `#[adam::eval(reporters: [...])]` to scope a destination to that eval (or to a group of evals that share one instance).

## Braintrust

`Braintrust(config)` uploads eval results to Braintrust experiments. Put one instance in the config so it covers the whole run:

```rust title="evals/evals.config.rs"
adam::eval_config! {
    reporters: [Braintrust(BraintrustReporterConfig {
        project_name: Some("weather-agent".to_string()),
        ..Default::default()
    })],
}
```

Need a destination for only some evals? Attach it per eval instead:

```rust title="evals/brooklyn_forecast.eval.rs"
#[adam::eval(reporters: [Braintrust(BraintrustReporterConfig {
    project_name: Some("weather-agent".to_string()),
    ..Default::default()
})])]
async fn brooklyn_forecast(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("What is the weather in Brooklyn?").await?;
    t.succeeded();
    Ok(())
}
```

`BraintrustReporterConfig` takes an optional `project_id`/`project_name` and `experiment_name`, plus `base_experiment_name`/`base_experiment_id` to diff against, `update` to overwrite a matching existing experiment, and `api_url`/`api_key` overrides (default to `BRAINTRUST_API_URL`/`BRAINTRUST_API_KEY`). Gate assertions log as binary scores under a `gate:` prefix so experiments diff gate regressions the same way they diff soft-score regressions. Repeated names use `#2`, `#3`, and later suffixes; use `.label(name)` to give them meaningful names. Failed assertion details are stored in the Braintrust metadata; observed traces are stored alongside them.

One instance observes the evals that reference it. Share one instance across several evals (the config, a shared non-`.eval.rs` module, or several `#[adam::eval]` functions in one file) and their results land in a single experiment. Listing the same config instance on an eval too does not double-report it.

Braintrust needs `BRAINTRUST_API_KEY` in the environment. Unlike eve, there's no npm SDK to install — adam speaks the Braintrust REST API directly through the `BraintrustApi` trait, which tests and bespoke wiring can replace. Pass `--skip-report` to run the eval without shipping results, which also suppresses config-level destinations and is useful locally when iterating.

## Datadog

`Datadog(config)` uploads eval assertion scores to a Datadog LLM Observability Experiment. Put one instance in the config so it covers the whole run:

```rust title="evals/evals.config.rs"
adam::eval_config! {
    reporters: [Datadog(DatadogReporterConfig {
        project_name: Some("weather-agent".to_string()),
        ..Default::default()
    })],
}
```

This uploads one Datadog Experiment, submits one synthetic experiment span per completed eval, associates that eval's assertion scores as experiment metrics, and prints the Datadog Experiment URL after the run completes. Without input recording, the external Experiment uses a placeholder dataset and spans are submitted as evals finish. With `record_inputs: true`, it instead creates and pushes a versioned Datadog dataset after the evals finish, adds one record per eval, starts the Experiment against that dataset version, passes each dataset record id to its corresponding experiment span, and prints both Dataset and Experiment URLs. Buffering is necessary because an imperative eval's first `t.send(...)` input is only known after that eval executes.

Assertion metrics use descriptive assertion names by default: characters outside letters, numbers, underscores, and hyphens are normalized to underscores, gate labels receive a `gate_` prefix, and repeated or reserved labels receive numeric suffixes. For example, `succeeded` becomes `gate_succeeded` and `calledTool(get_stock_quote)`-shaped names become `gate_calledTool_get_stock_quote`. Use `.label("stable name")` on an assertion handle to choose a stable metric name. Because assertion names can contain authored expectations, review them before exporting sensitive evals. Pass `record_assertion_details: true` only when the destination is also approved for raw assertion-name tags and failed assertion messages in row metadata.

Datadog upload needs `DD_API_KEY`, `DD_APP_KEY`, and `DD_SITE` set as appropriate — adam speaks the Datadog Experiments HTTP API directly through the `DatadogExperimentsClient` trait rather than loading a `dd-trace`-equivalent package. By default, only assertion scores, eval metadata, and the target URL origin are recorded. Pass `record_inputs: true`, `record_outputs: true`, `record_expected_outputs: true`, or `record_errors: true` if your destination is approved for eval prompts, outputs, authored expectations, or execution error messages. `record_inputs` stores the eval input in both the linked dataset record and experiment span; input is read from the eval's first `t.send(...)` message, falling back to the eval description when no message event is available. When `record_expected_outputs` is enabled, expected output is read from eval `metadata["expectedOutput"]`, `metadata["expected"]`, or `metadata["expected_output"]` and stored in both the dataset record and experiment span; when no expected output is authored, the input-only dataset record is still valid. Target URL credentials, paths, query parameters, and fragments are never uploaded.

## JUnit

`JUnit(JUnitReporterConfig::new(file_path))` writes JUnit XML for CI annotations. Since there is no `adam eval` CLI flag surface yet (see [Running evals](./running.md)), a real binary passes this the same way it passes any other destination — through `RunOptions.junit: Option<PathBuf>`, which the runner's own `adam_evals::cli::eval::run` wires into a `JUnit` instance automatically when set, so you don't have to add it to `evals.config.rs` yourself:

```rust
options.junit = Some(PathBuf::from(".adam/junit.xml"));
```

Each eval becomes one `<testcase>` named by its path-derived id; failed gates and execution errors become failures, while `t.skip(reason)` produces a JUnit `<skipped>` result.

## Custom destinations

A custom destination implements the `EvalReporter` trait from `adam_evals::runner::reporters` and receives the same structured results the built-ins do. It is `async_trait`, so every callback may `await` real work like a remote upload:

```rust
struct LoggingReporter;

#[async_trait::async_trait]
impl EvalReporter for LoggingReporter {
    async fn on_run_start(&self, evaluations: &[Eval], _target: &Target) -> Result<(), String> {
        println!("starting {} evals", evaluations.len());
        Ok(())
    }

    async fn on_eval_complete(
        &self,
        result: &EvalResult,
        _context: Option<&EvalCompleteContext>,
    ) -> Result<(), String> {
        println!("{}: {}", result.id, result.verdict);
        Ok(())
    }

    async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String> {
        println!("{} passed, {} failed", summary.passed, summary.failed);
        Ok(())
    }
}
```

`on_run_start` and `on_eval_complete` are required; `on_eval_start` and `on_session_start` have empty default bodies, so implement them only when you need them. `on_run_start` fires once before any eval runs, and `on_run_complete` fires once with the aggregated summary. Within that run:

- `on_eval_start` fires when an eval is scheduled. It includes the eval definition, target, and start time (`EvalStartEvent`).
- `on_session_start` fires once for each session after adam receives its first trace context (`EvalSessionStartEvent`). It includes `session_id`, `primary`, and `trace_context` with `trace_id`, `span_id`, and `trace_flags`.
- `on_eval_complete` fires with the checks, scores, and verdict (`EvalResult`). The runner also supplies `context: Option<&EvalCompleteContext>`, including every distinct trace context collected across the eval's sessions.

An eval can create several sessions, and a long session can produce several traces, so completion exposes a list instead of a single trace id. `on_eval_start` does not include a trace because the agent session has not started yet. If the target has no tracing configured, `on_session_start` does not fire and the completed trace list is empty.

Callbacks for one eval stay ordered — eval start, traced session starts, then completion — even when several evals run concurrently. Reach for a custom destination only when a built-in one isn't covered.

## What to read next

- [Running evals](./running.md): console output, `--json`, and artifacts
- [Judge](./judge.md): what the reported numbers mean
