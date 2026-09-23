//! 1:1 ports of eve's `evals/runner/reporters/datadog.test.ts`.
//!
//! eve mocks the dd-trace LLM Observability client; adam's reporter takes a
//! [`DatadogExperimentsClient`], so [`Recording`] captures every call it receives. Not ported:
//! "uses the dd-trace project environment variable by default" stubs `DD_LLMOBS_PROJECT_NAME`,
//! a process-env write a parallel test cannot make safely.

use std::sync::{Arc, Mutex};

use adam_protocol::JsonValue;
use adam_protocol::message::{StreamEvent, StreamEventBody};
use async_trait::async_trait;
use serde_json::json;

use crate::runner::derive_run_facts::create_empty_derived_facts;
use crate::runner::reporters::datadog::*;
use crate::runner::reporters::types::EvalReporter;
use crate::types::{
    AssertionResult, Eval, EvalDefinition, EvalInput, EvalOutcome, EvalResult, EvalRunSummary,
    EvalTaskResult, EvalVerdict, Target, TargetCapabilities, TargetKind,
};

#[derive(Default)]
struct Recording {
    datasets: Mutex<Vec<(String, Option<String>, Vec<DatadogDatasetRecordInput>)>>,
    experiments: Mutex<Vec<DatadogStartExperimentOptions>>,
    spans: Mutex<Vec<DatadogSpanInput>>,
    metrics: Mutex<Vec<Vec<DatadogEvaluationMetric>>>,
    closed: Mutex<Vec<(String, Option<String>)>>,
    order: Mutex<Vec<&'static str>>,
}

#[async_trait]
impl DatadogExperimentsClient for Recording {
    async fn create_dataset(
        &self,
        name: &str,
        project_name: Option<&str>,
        _description: Option<&str>,
        records: Vec<DatadogDatasetRecordInput>,
    ) -> Option<Result<DatadogDataset, String>> {
        self.order.lock().unwrap().push("create_dataset");
        let record_ids = (1..=records.len()).map(|i| format!("record-{i}")).collect();
        self.datasets.lock().unwrap().push((
            name.to_string(),
            project_name.map(str::to_string),
            records,
        ));
        Some(Ok(DatadogDataset {
            id: "dataset-1".into(),
            name: name.into(),
            version: Some(3),
            record_ids,
            url: Some("https://dd.test/dataset".into()),
        }))
    }

    async fn start_experiment(
        &self,
        options: DatadogStartExperimentOptions,
    ) -> Result<DatadogExperiment, String> {
        self.order.lock().unwrap().push("start_experiment");
        self.experiments.lock().unwrap().push(options);
        Ok(DatadogExperiment {
            experiment_id: "exp-1".into(),
            url: Some("https://dd.test/experiment".into()),
        })
    }

    async fn submit_span(
        &self,
        _experiment: &DatadogExperiment,
        span: DatadogSpanInput,
    ) -> Result<DatadogSpan, String> {
        self.spans.lock().unwrap().push(span);
        Ok(DatadogSpan {
            experiment_id: "exp-1".into(),
            span_id: "span-1".into(),
            trace_id: "trace-1".into(),
        })
    }

    async fn submit_evaluation_metrics(
        &self,
        _span: &DatadogSpan,
        metrics: Vec<DatadogEvaluationMetric>,
    ) -> Result<(), String> {
        self.metrics.lock().unwrap().push(metrics);
        Ok(())
    }

    async fn close_experiment(
        &self,
        _experiment: &DatadogExperiment,
        status: &str,
        error: Option<&str>,
    ) -> Result<(), String> {
        self.closed
            .lock()
            .unwrap()
            .push((status.to_string(), error.map(str::to_string)));
        Ok(())
    }
}

struct Setup {
    client: Arc<Recording>,
    lines: Arc<Mutex<Vec<String>>>,
    reporter: Arc<dyn EvalReporter>,
}

fn make_config(overrides: impl FnOnce(&mut DatadogReporterConfig)) -> Setup {
    let client = Arc::new(Recording::default());
    let lines: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = lines.clone();
    let mut config = DatadogReporterConfig {
        project_name: Some("test-project".into()),
        client: Some(client.clone() as Arc<dyn DatadogExperimentsClient>),
        log: Some(Arc::new(move |line| sink.lock().unwrap().push(line))),
        ..DatadogReporterConfig::default()
    };
    overrides(&mut config);
    Setup {
        client,
        lines,
        reporter: Datadog(config),
    }
}

fn make_target(kind: TargetKind) -> Target {
    Target {
        kind,
        url: match kind {
            TargetKind::Local => "http://127.0.0.1:3000".into(),
            _ => "https://test.vercel.app".into(),
        },
        capabilities: TargetCapabilities {
            dev_routes: kind == TargetKind::Local,
        },
    }
}

fn make_eval(metadata: JsonValue) -> Eval {
    let mut input = EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) })));
    input.description = Some("Say hello".into());
    input.tags = vec!["smoke".into()];
    input.metadata = metadata.as_object().cloned().unwrap_or_default();
    Eval {
        id: "eval-1".into(),
        definition: EvalDefinition { input },
    }
}

fn default_eval() -> Eval {
    make_eval(json!({
        "suite": "unit",
        "expectedOutput": "helpful onboarding answer",
        "expected": "legacy expected answer",
        "expected_output": "legacy snake-case expected answer",
    }))
}

fn assertion(value: JsonValue) -> AssertionResult {
    serde_json::from_value(value).expect("assertion")
}

fn make_eval_result(assertions: Option<Vec<AssertionResult>>, verdict: EvalVerdict) -> EvalResult {
    let mut derived = create_empty_derived_facts();
    derived.tool_calls = serde_json::from_value(json!([{
        "name": "search",
        "input": { "query": "test" },
        "output": null,
        "status": "completed",
        "turnIndex": 0,
        "sessionId": "session-123",
    }]))
    .expect("tool calls");
    derived.tool_call_count = 1;
    derived.message_count = 1;
    let received: StreamEventBody = serde_json::from_value(json!({
        "type": "message.received",
        "data": { "message": "What should I send you?", "sequence": 1, "turnId": "turn-1" },
    }))
    .expect("event");
    EvalResult {
        id: "eval-1".into(),
        result: EvalTaskResult {
            output: json!("actual output"),
            final_message: Some("actual output".into()),
            status: EvalOutcome::Completed,
            events: vec![StreamEvent {
                body: received,
                meta: None,
            }],
            derived,
            session_id: Some("session-123".into()),
            ..EvalTaskResult::default()
        },
        assertions: assertions.unwrap_or_else(|| {
            vec![
                assertion(
                    json!({ "name": "succeeded", "score": 1, "severity": "gate", "passed": true }),
                ),
                assertion(
                    json!({ "name": "similarity", "score": 0.9, "severity": "soft", "threshold": 0.6, "passed": true }),
                ),
                assertion(
                    json!({ "name": "judge.boolean", "score": 1, "severity": "soft", "passed": true }),
                ),
            ]
        }),
        verdict,
        error: None,
        skip_reason: None,
        started_at: "2026-01-01T00:00:00.000Z".into(),
        completed_at: "2026-01-01T00:00:01.000Z".into(),
    }
}

fn make_summary(result: EvalResult) -> EvalRunSummary {
    EvalRunSummary {
        target: make_target(TargetKind::Local),
        passed: usize::from(result.verdict == EvalVerdict::Passed),
        failed: usize::from(result.verdict == EvalVerdict::Failed),
        scored: usize::from(result.verdict == EvalVerdict::Scored),
        skipped: 0,
        errored: usize::from(result.error.is_some()),
        results: vec![result],
        started_at: "2026-01-01T00:00:00.000Z".into(),
        completed_at: "2026-01-01T00:00:02.000Z".into(),
    }
}

fn failing_assertion() -> Vec<AssertionResult> {
    vec![assertion(json!({
        "name": "messageIncludes(private expectation)",
        "message": "got private assistant output",
        "score": 0,
        "severity": "gate",
        "passed": false,
    }))]
}

fn labels(metrics: &[DatadogEvaluationMetric]) -> Vec<String> {
    metrics.iter().map(|metric| metric.label.clone()).collect()
}

#[tokio::test]
async fn creates_an_experiment_submits_one_span_and_attaches_assertion_metrics() {
    let setup = make_config(|config| config.experiment_name = Some("run-1".into()));
    setup
        .reporter
        .on_run_start(&[default_eval()], &make_target(TargetKind::Local))
        .await
        .unwrap();
    setup
        .reporter
        .on_eval_complete(&make_eval_result(None, EvalVerdict::Passed), None)
        .await
        .unwrap();

    assert!(setup.client.datasets.lock().unwrap().is_empty());
    let experiments = setup.client.experiments.lock().unwrap();
    let experiment = &experiments[0];
    assert_eq!(experiment.name, "run-1");
    assert_eq!(experiment.project_name.as_deref(), Some("test-project"));
    assert_eq!(
        experiment.dataset.as_ref().and_then(|d| d.name.clone()),
        Some("run-1 dataset".into())
    );
    assert_eq!(
        experiment.tags.get("source").map(String::as_str),
        Some("eve")
    );
    assert_eq!(
        experiment.tags.get("target_kind").map(String::as_str),
        Some("local")
    );
    assert_eq!(experiment.metadata["eveEvalIds"], json!(["eval-1"]));
    assert_eq!(experiment.metadata["eveTargetKind"], json!("local"));
    assert_eq!(
        experiment.metadata["eveTargetOrigin"],
        json!("http://127.0.0.1:3000")
    );

    let spans = setup.client.spans.lock().unwrap();
    let span = &spans[0];
    assert_eq!(span.name, "eval-1");
    assert_eq!(span.duration_ms, Some(1000));
    assert_eq!(span.metadata["suite"], json!("unit"));
    assert_eq!(span.metadata["eveSessionId"], json!("session-123"));
    assert_eq!(span.metadata["eveVerdict"], json!("passed"));
    assert_eq!(span.metadata["eveToolCalls"], json!(["search"]));
    assert_eq!(span.tags.get("eval_id").map(String::as_str), Some("eval-1"));
    assert_eq!(
        span.tags.get("eval_verdict").map(String::as_str),
        Some("passed")
    );
    assert!(span.input.is_none());
    assert!(span.output.is_none());
    assert!(span.expected_output.is_none());
    for key in ["expectedOutput", "expected", "expected_output"] {
        assert!(!span.metadata.contains_key(key), "{key}");
    }

    let metrics = setup.client.metrics.lock().unwrap();
    assert_eq!(
        labels(&metrics[0]),
        [
            "gate_succeeded",
            "similarity",
            "judge_boolean",
            "eve_tool_call_count",
            "eve_subagent_call_count",
            "eve_message_count",
            "eve_reasoning_block_count",
        ]
    );
    let values: Vec<Option<f64>> = metrics[0]
        .iter()
        .map(|metric| metric.value.as_ref().and_then(JsonValue::as_f64))
        .collect();
    assert_eq!(
        values,
        [
            Some(1.0),
            Some(0.9),
            Some(1.0),
            Some(1.0),
            Some(0.0),
            Some(1.0),
            Some(0.0)
        ]
    );
    assert!(
        metrics[0]
            .iter()
            .all(|metric| !metric.tags.contains_key("assertion_name"))
    );
}

#[tokio::test]
async fn redacts_target_url_secrets_and_execution_errors_by_default() {
    let setup = make_config(|_| {});
    let target = Target {
        url: "https://user:password@test.vercel.app/agent?token=private#fragment".into(),
        ..make_target(TargetKind::Remote)
    };
    setup
        .reporter
        .on_run_start(&[default_eval()], &target)
        .await
        .unwrap();
    let mut result = make_eval_result(None, EvalVerdict::Passed);
    result.error = Some("private application error".into());
    setup
        .reporter
        .on_eval_complete(&result, None)
        .await
        .unwrap();

    let experiments = setup.client.experiments.lock().unwrap();
    assert_eq!(
        experiments[0].metadata["eveTargetOrigin"],
        json!("https://test.vercel.app")
    );
    assert!(!experiments[0].metadata.contains_key("eveTargetUrl"));
    assert!(setup.client.spans.lock().unwrap()[0].error.is_none());
}

#[tokio::test]
async fn records_execution_errors_only_when_enabled() {
    let setup = make_config(|config| config.record_errors = true);
    setup
        .reporter
        .on_run_start(&[default_eval()], &make_target(TargetKind::Local))
        .await
        .unwrap();
    let mut result = make_eval_result(None, EvalVerdict::Passed);
    result.error = Some("application error".into());
    setup
        .reporter
        .on_eval_complete(&result, None)
        .await
        .unwrap();

    assert_eq!(
        setup.client.spans.lock().unwrap()[0].error.as_deref(),
        Some("application error")
    );
}

#[tokio::test]
async fn redacts_failing_assertion_details_by_default() {
    let setup = make_config(|_| {});
    setup
        .reporter
        .on_run_start(&[default_eval()], &make_target(TargetKind::Local))
        .await
        .unwrap();
    setup
        .reporter
        .on_eval_complete(
            &make_eval_result(Some(failing_assertion()), EvalVerdict::Failed),
            None,
        )
        .await
        .unwrap();

    assert!(
        !setup.client.spans.lock().unwrap()[0]
            .metadata
            .contains_key("eveFailedAssertions")
    );
    let metrics = setup.client.metrics.lock().unwrap();
    let metric = metrics[0]
        .iter()
        .find(|metric| metric.label == "gate_messageIncludes_private_expectation")
        .expect("assertion metric");
    let tags: Vec<(&str, &str)> = metric
        .tags
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let mut expected = vec![
        ("assertion_index", "1"),
        ("assertion_passed", "false"),
        ("assertion_severity", "gate"),
    ];
    expected.sort();
    let mut tags = tags;
    tags.sort();
    assert_eq!(tags, expected);
}

#[tokio::test]
async fn records_assertion_name_tags_and_failure_messages_only_when_enabled() {
    let setup = make_config(|config| config.record_assertion_details = true);
    setup
        .reporter
        .on_run_start(&[default_eval()], &make_target(TargetKind::Local))
        .await
        .unwrap();
    setup
        .reporter
        .on_eval_complete(
            &make_eval_result(Some(failing_assertion()), EvalVerdict::Failed),
            None,
        )
        .await
        .unwrap();

    assert_eq!(
        setup.client.spans.lock().unwrap()[0].metadata["eveFailedAssertions"],
        json!([{
            "name": "messageIncludes(private expectation)",
            "message": "got private assistant output",
        }])
    );
    let metrics = setup.client.metrics.lock().unwrap();
    let metric = metrics[0]
        .iter()
        .find(|metric| metric.label == "gate_messageIncludes_private_expectation")
        .expect("assertion metric");
    assert_eq!(
        metric.tags.get("assertion_name").map(String::as_str),
        Some("messageIncludes(private expectation)")
    );
}

#[tokio::test]
async fn deduplicates_assertion_metric_labels_and_reserves_built_in_labels() {
    let setup = make_config(|config| config.record_assertion_details = true);
    setup
        .reporter
        .on_run_start(&[default_eval()], &make_target(TargetKind::Local))
        .await
        .unwrap();
    let soft = |name: &str| {
        assertion(json!({ "name": name, "score": 1, "severity": "soft", "passed": true }))
    };
    setup
        .reporter
        .on_eval_complete(
            &make_eval_result(
                Some(vec![
                    soft("same label"),
                    soft("same@label"),
                    soft("same label"),
                    soft("eve_tool_call_count"),
                ]),
                EvalVerdict::Passed,
            ),
            None,
        )
        .await
        .unwrap();

    assert_eq!(
        labels(&setup.client.metrics.lock().unwrap()[0]),
        [
            "same_label",
            "same_label_2",
            "same_label_3",
            "eve_tool_call_count_2",
            "eve_tool_call_count",
            "eve_subagent_call_count",
            "eve_message_count",
            "eve_reasoning_block_count",
        ]
    );
}

#[tokio::test]
async fn creates_dataset_records_from_opted_in_eval_inputs_and_links_experiment_rows() {
    let setup = make_config(|config| {
        config.dataset_name = Some("greeting inputs".into());
        config.experiment_name = Some("run-1".into());
        config.record_inputs = true;
        config.record_outputs = true;
        config.record_expected_outputs = true;
    });
    let result = make_eval_result(None, EvalVerdict::Passed);
    setup
        .reporter
        .on_run_start(&[default_eval()], &make_target(TargetKind::Local))
        .await
        .unwrap();
    setup
        .reporter
        .on_eval_complete(&result, None)
        .await
        .unwrap();

    assert!(setup.client.experiments.lock().unwrap().is_empty());
    assert!(setup.client.spans.lock().unwrap().is_empty());

    setup
        .reporter
        .on_run_complete(&make_summary(result))
        .await
        .unwrap();

    let datasets = setup.client.datasets.lock().unwrap();
    assert_eq!(datasets.len(), 1);
    let (name, project, records) = &datasets[0];
    assert_eq!(name, "greeting inputs");
    assert_eq!(project.as_deref(), Some("test-project"));
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].input_data, json!("What should I send you?"));
    assert_eq!(
        records[0].expected_output,
        Some(json!("helpful onboarding answer"))
    );
    assert_eq!(
        JsonValue::Object(records[0].metadata.clone()),
        json!({ "eveEvalId": "eval-1" })
    );
    assert_eq!(
        *setup.client.order.lock().unwrap(),
        ["create_dataset", "start_experiment"]
    );
    let experiments = setup.client.experiments.lock().unwrap();
    assert_eq!(experiments[0].name, "run-1");
    assert_eq!(
        experiments[0].dataset,
        Some(DatadogDatasetRef {
            id: Some("dataset-1".into()),
            version: Some(3),
            name: Some("greeting inputs".into()),
        })
    );
    let spans = setup.client.spans.lock().unwrap();
    assert_eq!(spans[0].input, Some(json!("What should I send you?")));
    assert_eq!(spans[0].output, Some(json!("actual output")));
    assert_eq!(
        spans[0].expected_output,
        Some(json!("helpful onboarding answer"))
    );
    assert_eq!(spans[0].dataset_record_id.as_deref(), Some("record-1"));
    assert!(
        setup
            .lines
            .lock()
            .unwrap()
            .join("\n")
            .contains("Datadog dataset URL: https://dd.test/dataset")
    );
}

#[tokio::test]
async fn creates_an_input_only_dataset_record_when_no_expected_output_is_authored() {
    let setup = make_config(|config| {
        config.dataset_name = Some("input-only dataset".into());
        config.record_inputs = true;
        config.record_expected_outputs = true;
    });
    let result = make_eval_result(None, EvalVerdict::Passed);
    setup
        .reporter
        .on_run_start(
            &[make_eval(json!({ "suite": "unit" }))],
            &make_target(TargetKind::Local),
        )
        .await
        .unwrap();
    setup
        .reporter
        .on_eval_complete(&result, None)
        .await
        .unwrap();
    setup
        .reporter
        .on_run_complete(&make_summary(result))
        .await
        .unwrap();

    let datasets = setup.client.datasets.lock().unwrap();
    let record = &datasets[0].2[0];
    assert_eq!(record.input_data, json!("What should I send you?"));
    assert_eq!(record.expected_output, None);
    assert_eq!(
        JsonValue::Object(record.metadata.clone()),
        json!({ "eveEvalId": "eval-1" })
    );
}

#[tokio::test]
async fn closes_the_experiment_and_logs_its_url() {
    let setup = make_config(|_| {});
    setup
        .reporter
        .on_run_start(&[default_eval()], &make_target(TargetKind::Local))
        .await
        .unwrap();
    setup
        .reporter
        .on_run_complete(&make_summary(make_eval_result(None, EvalVerdict::Passed)))
        .await
        .unwrap();

    assert_eq!(
        *setup.client.closed.lock().unwrap(),
        [("completed".to_string(), None)]
    );
    assert!(
        setup
            .lines
            .lock()
            .unwrap()
            .join("\n")
            .contains("Datadog experiment URL: https://dd.test/experiment")
    );
}

#[tokio::test]
async fn is_a_no_op_before_the_experiment_is_initialized() {
    let setup = make_config(|_| {});
    setup
        .reporter
        .on_eval_complete(&make_eval_result(None, EvalVerdict::Passed), None)
        .await
        .unwrap();
    setup
        .reporter
        .on_run_complete(&make_summary(make_eval_result(None, EvalVerdict::Passed)))
        .await
        .unwrap();
    assert!(setup.client.spans.lock().unwrap().is_empty());
    assert!(setup.client.closed.lock().unwrap().is_empty());
}
