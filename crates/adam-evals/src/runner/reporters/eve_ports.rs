//! 1:1 ports of eve's `evals/runner/reporters/{console,assertion-diagnostics,braintrust}.test.ts`.
//!
//! eve mocks the `braintrust` SDK; adam's reporter takes a [`BraintrustApi`], so the fake below
//! records the rows the reporter inserts. eve logs each row as it completes and flushes at run
//! end; adam buffers the rows and inserts them at run end, so the Braintrust cases read the row
//! after `on_run_complete`. eve's "creates a reporter" type checks are the trait's signatures.

use std::sync::{Arc, Mutex};

use adam_protocol::JsonValue;
use async_trait::async_trait;
use serde_json::json;

use crate::runner::derive_run_facts::create_empty_derived_facts;
use crate::runner::reporters::*;
use crate::types::{
    AssertionResult, Eval, EvalDefinition, EvalInput, EvalOutcome, EvalResult, EvalRunSummary,
    EvalTaskResult, EvalTraceContext, EvalVerdict, Target, TargetCapabilities, TargetKind,
};

fn assertion(value: JsonValue) -> AssertionResult {
    serde_json::from_value(value).expect("eve assertion result")
}

fn eval_result(
    id: &str,
    assertions: Vec<AssertionResult>,
    output: JsonValue,
    verdict: EvalVerdict,
) -> EvalResult {
    EvalResult {
        id: id.into(),
        result: EvalTaskResult {
            final_message: output.as_str().map(str::to_string),
            output,
            status: EvalOutcome::Completed,
            derived: create_empty_derived_facts(),
            ..EvalTaskResult::default()
        },
        assertions,
        verdict,
        error: None,
        skip_reason: None,
        started_at: "2026-01-01T00:00:00.000Z".into(),
        completed_at: "2026-01-01T00:00:01.000Z".into(),
    }
}

fn target(kind: TargetKind) -> Target {
    Target {
        kind,
        url: match kind {
            TargetKind::Local => "http://127.0.0.1:3000".into(),
            _ => "https://eve.test".into(),
        },
        capabilities: TargetCapabilities {
            dev_routes: kind == TargetKind::Local,
        },
    }
}

fn summary(results: Vec<EvalResult>, skipped: usize, target: Target) -> EvalRunSummary {
    EvalRunSummary {
        target,
        results,
        started_at: "2026-01-01T00:00:00.000Z".into(),
        completed_at: "2026-01-01T00:00:01.000Z".into(),
        passed: 0,
        failed: 0,
        scored: 0,
        skipped,
        errored: 0,
    }
}

fn console() -> (Arc<std::sync::Mutex<Vec<String>>>, Arc<dyn EvalReporter>) {
    let lines: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
    (lines.clone(), console_to_buffer(lines))
}

// console.test.ts

#[tokio::test]
async fn reports_skipped_evals_and_their_reason() {
    let (lines, reporter) = console();
    let mut result = eval_result(
        "schedule",
        Vec::new(),
        JsonValue::Null,
        EvalVerdict::Skipped,
    );
    result.skip_reason = Some("dev routes unavailable".into());

    reporter.on_eval_complete(&result, None).await.unwrap();
    reporter
        .on_run_complete(&summary(vec![result], 1, target(TargetKind::Remote)))
        .await
        .unwrap();

    let output = lines.lock().unwrap().join("\n");
    assert!(output.contains("dev routes unavailable"));
    assert!(output.contains("1 skipped"));
}

#[tokio::test]
async fn indents_multiline_assertion_failure_details() {
    let (lines, reporter) = console();
    let result = eval_result(
        "sourcing",
        vec![assertion(json!({
            "message": ([
                "state: {\"input\":\"Name the source.\"}",
                "question: {\"type\":\"boolean\",\"instructions\":\"cites a source\"}",
                "answer: {\"type\":\"boolean\",\"probability\":0}",
            ].join("\n")),
            "name": "judge.boolean",
            "passed": false,
            "score": 0,
            "severity": "soft",
            "threshold": 0.8,
        }))],
        json!("No source."),
        EvalVerdict::Scored,
    );

    reporter.on_eval_complete(&result, None).await.unwrap();

    let lines = lines.lock().unwrap();
    assert!(lines.contains(
        &"  ✗ judge.boolean (0% < 80%): state: {\"input\":\"Name the source.\"}".to_string()
    ));
    assert!(lines.contains(
        &"    question: {\"type\":\"boolean\",\"instructions\":\"cites a source\"}".to_string()
    ));
    assert!(lines.contains(&"    answer: {\"type\":\"boolean\",\"probability\":0}".to_string()));
}

#[tokio::test]
async fn does_not_print_diagnostics_for_passing_assertions() {
    let (lines, reporter) = console();
    let result = eval_result(
        "sourcing",
        vec![assertion(json!({
            "message": "prompt: \"Successful prompt details\"",
            "metadata": { "rationale": "Successful rationale details" },
            "name": "judge.boolean",
            "passed": true,
            "score": 1,
            "severity": "gate",
        }))],
        json!("A sourced answer."),
        EvalVerdict::Passed,
    );

    reporter.on_eval_complete(&result, None).await.unwrap();

    assert_eq!(*lines.lock().unwrap(), vec!["✓  sourcing  gates 1/1"]);
}

// assertion-diagnostics.test.ts

#[test]
fn shows_the_score_against_its_threshold_and_bounds_verbose_details() {
    let assertion = assertion(json!({
        "message": ([format!("prompt: {}", "x".repeat(300)), "one".into(), "two".into(), "three".into(), "four".into(), "five".into()].join("\n")),
        "name": "judge.boolean [citation]",
        "passed": false,
        "score": 0.42,
        "severity": "soft",
        "threshold": 0.8,
    }));

    let headline = format_assertion_failure_headline(&assertion);
    assert!(
        headline.starts_with("judge.boolean [citation] (42% < 80%): prompt: "),
        "{headline}"
    );
    assert!(headline.ends_with('…'), "{headline}");
    assert_eq!(
        format_assertion_failure_detail_lines(&assertion),
        vec!["one", "two", "three", "four", "…"]
    );
}

// braintrust.test.ts

#[derive(Default)]
struct RecordingApi {
    inserted: Mutex<Vec<JsonValue>>,
}

#[async_trait]
impl BraintrustApi for RecordingApi {
    async fn register_experiment(
        &self,
        _options: BraintrustInitOptions,
    ) -> Result<BraintrustExperiment, String> {
        Ok(BraintrustExperiment {
            id: "exp-1".into(),
            name: Some("run".into()),
            url: None,
        })
    }

    async fn insert_events(
        &self,
        _experiment: &BraintrustExperiment,
        events: Vec<JsonValue>,
    ) -> Result<(), String> {
        self.inserted.lock().unwrap().extend(events);
        Ok(())
    }

    async fn summarize(
        &self,
        _experiment: &BraintrustExperiment,
    ) -> Result<Option<String>, String> {
        Ok(None)
    }
}

fn braintrust() -> (Arc<RecordingApi>, Arc<dyn EvalReporter>) {
    let api = Arc::new(RecordingApi::default());
    let reporter = Braintrust(BraintrustReporterConfig {
        project_name: Some("test-project".into()),
        client: Some(api.clone() as Arc<dyn BraintrustApi>),
        log: Some(Arc::new(|_| {})),
        ..BraintrustReporterConfig::default()
    });
    (api, reporter)
}

fn make_eval() -> Eval {
    Eval {
        id: "eval-1".into(),
        definition: EvalDefinition {
            input: EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) }))),
        },
    }
}

fn make_eval_result(assertions: Vec<AssertionResult>, verdict: EvalVerdict) -> EvalResult {
    let mut result = eval_result("eval-1", assertions, json!("actual output"), verdict);
    result.result.session_id = Some("session-123".into());
    result
}

/// Runs one eval result through a started reporter and returns the row it inserted.
async fn logged_row(result: EvalResult) -> JsonValue {
    let (api, reporter) = braintrust();
    reporter
        .on_run_start(&[make_eval()], &target(TargetKind::Local))
        .await
        .unwrap();
    reporter.on_eval_complete(&result, None).await.unwrap();
    reporter
        .on_run_complete(&summary(vec![result], 0, target(TargetKind::Local)))
        .await
        .unwrap();
    let inserted = api.inserted.lock().unwrap();
    assert_eq!(inserted.len(), 1);
    inserted[0].clone()
}

#[tokio::test]
async fn creates_a_reporter() {
    let (_api, reporter) = braintrust();
    // eve checks the three lifecycle methods are functions; here they are the trait's methods.
    let _ = &reporter;
}

#[tokio::test]
async fn on_eval_complete_is_a_no_op_when_experiment_is_not_initialized() {
    let (api, reporter) = braintrust();
    reporter
        .on_eval_complete(&make_eval_result(Vec::new(), EvalVerdict::Passed), None)
        .await
        .unwrap();
    assert!(api.inserted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn on_run_complete_is_a_no_op_when_experiment_is_not_initialized() {
    let (api, reporter) = braintrust();
    reporter
        .on_run_complete(&summary(Vec::new(), 0, target(TargetKind::Local)))
        .await
        .unwrap();
    assert!(api.inserted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn uploads_complete_failed_assertion_diagnostics() {
    let failed = json!({
        "message": "prompt: \"Name the source.\"",
        "metadata": {
            "criteria": "cites a source",
            "input": "Name the source.",
            "rationale": "No source was cited.",
        },
        "name": "judge.boolean",
        "passed": false,
        "score": 0.0,
        "severity": "soft",
        "threshold": 0.8,
    });
    let row = logged_row(make_eval_result(
        vec![assertion(failed.clone())],
        EvalVerdict::Scored,
    ))
    .await;
    assert_eq!(row["metadata"]["eveFailedAssertions"], json!([failed]));
}

#[tokio::test]
async fn uploads_eve_trace_ids_and_contexts() {
    let trace_context = json!({
        "primary": true,
        "sessionId": "session-123",
        "spanId": "0123456789abcdef",
        "traceFlags": 1,
        "traceId": "0123456789abcdef0123456789abcdef",
    });
    let mut result = make_eval_result(Vec::new(), EvalVerdict::Passed);
    result.result.trace_contexts =
        vec![serde_json::from_value::<EvalTraceContext>(trace_context.clone()).unwrap()];
    let row = logged_row(result).await;
    assert_eq!(row["metadata"]["eveTraceContexts"], json!([trace_context]));
    assert_eq!(
        row["metadata"]["eveTraceIds"],
        json!(["0123456789abcdef0123456789abcdef"])
    );
}

#[tokio::test]
async fn keeps_duplicate_assertion_scores_under_stable_keys() {
    let row = logged_row(make_eval_result(
        vec![
            assertion(
                json!({ "name": "similarity", "passed": true, "score": 0.8, "severity": "soft" }),
            ),
            assertion(
                json!({ "name": "similarity", "passed": true, "score": 0.6, "severity": "soft" }),
            ),
        ],
        EvalVerdict::Passed,
    ))
    .await;
    assert_eq!(
        row["scores"],
        json!({ "similarity": 0.8, "similarity#2": 0.6 })
    );
}
