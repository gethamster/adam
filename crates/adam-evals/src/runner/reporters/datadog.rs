//! Uploads eval assertion scores to a Datadog LLM Observability Experiment
//! (`evals/runner/reporters/datadog.ts`).
//!
//! eve loads the `dd-trace` npm package and drives `tracer.llmobs.experiments`. adam carries no
//! JavaScript, so the same operations go through [`DatadogExperimentsClient`] — eve already has
//! a `config.client` seam for exactly this, and adam's default implementation speaks Datadog's
//! Experiments HTTP API directly.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use adam_protocol::{JsonObject, JsonValue};
use async_trait::async_trait;

use crate::runner::reporters::types::{EvalCompleteContext, EvalReporter};
use crate::runner::resolve_git_metadata::resolve_local_git_metadata;
use crate::types::{AssertionSeverity, Eval, EvalResult, EvalRunSummary, TagMap, Target, json_map};

/// Configuration for the Datadog reporter.
#[derive(Clone, Default)]
pub struct DatadogReporterConfig {
    /// Project name. Defaults to `DD_LLMOBS_PROJECT_NAME`, the configured ml_app, `DD_SERVICE`,
    /// or the first eval id.
    pub project_name: Option<String>,
    /// Name for the dataset used by the experiment. Defaults to `<experiment_name> dataset`.
    pub dataset_name: Option<String>,
    /// Name for the created experiment. Defaults to a timestamped adam eval run name.
    pub experiment_name: Option<String>,
    pub description: Option<String>,
    pub service: Option<String>,
    pub env: Option<String>,
    pub site: Option<String>,
    /// LLM Observability ml_app. Defaults to `project_name`.
    pub ml_app: Option<String>,
    /// Tags attached to the Datadog Experiment.
    pub tags: TagMap,
    /// JSON-serializable metadata attached to the Datadog Experiment.
    pub metadata: JsonObject,
    /// JSON-serializable Datadog Experiment config.
    pub config: Option<JsonObject>,
    /// Include the first sent message, falling back to the eval description, in the experiment
    /// row and a linked dataset record. Defaults to false.
    pub record_inputs: bool,
    /// Include eval outputs in the experiment row output. Defaults to false.
    pub record_outputs: bool,
    /// Include `metadata.expectedOutput`/`expected`/`expected_output` on experiment rows.
    pub record_expected_outputs: bool,
    /// Include raw assertion names as metric tags and failure messages in row metadata.
    pub record_assertion_details: bool,
    /// Include execution error messages, which may contain application data.
    pub record_errors: bool,
    /// Console hook used for tests.
    pub log: Option<Arc<dyn Fn(String) + Send + Sync>>,
    /// adam-owned client seam for tests and custom Datadog wiring.
    pub client: Option<Arc<dyn DatadogExperimentsClient>>,
}

impl std::fmt::Debug for DatadogReporterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatadogReporterConfig")
            .field("project_name", &self.project_name)
            .field("experiment_name", &self.experiment_name)
            .field("record_inputs", &self.record_inputs)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Default)]
pub struct DatadogDatasetRecordInput {
    pub input_data: JsonValue,
    pub expected_output: Option<JsonValue>,
    pub metadata: JsonObject,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatadogDataset {
    pub id: String,
    pub name: String,
    pub version: Option<u64>,
    pub record_ids: Vec<String>,
    pub url: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct DatadogStartExperimentOptions {
    pub name: String,
    pub project_name: Option<String>,
    pub description: Option<String>,
    pub tags: TagMap,
    pub metadata: JsonObject,
    pub config: Option<JsonObject>,
    pub dataset: Option<DatadogDatasetRef>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatadogDatasetRef {
    pub id: Option<String>,
    pub version: Option<u64>,
    pub name: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatadogExperiment {
    pub experiment_id: String,
    pub url: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct DatadogSpanInput {
    pub name: String,
    pub input: Option<JsonValue>,
    pub output: Option<JsonValue>,
    pub expected_output: Option<JsonValue>,
    pub metadata: JsonObject,
    pub tags: TagMap,
    pub started_at: String,
    pub completed_at: String,
    pub duration_ms: Option<i64>,
    pub error: Option<String>,
    pub dataset_record_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatadogSpan {
    pub experiment_id: String,
    pub span_id: String,
    pub trace_id: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DatadogEvaluationMetric {
    pub label: String,
    pub value: Option<JsonValue>,
    pub tags: TagMap,
}

/// The Datadog Experiments operations the reporter uses.
#[async_trait]
pub trait DatadogExperimentsClient: Send + Sync {
    /// `tracer.llmobs.experiments.createDataset(..).push()`. `None` when the client cannot
    /// create datasets, which turns `record_inputs` into a descriptive error as it does in eve.
    async fn create_dataset(
        &self,
        _name: &str,
        _project_name: Option<&str>,
        _description: Option<&str>,
        _records: Vec<DatadogDatasetRecordInput>,
    ) -> Option<Result<DatadogDataset, String>> {
        None
    }
    async fn start_experiment(
        &self,
        options: DatadogStartExperimentOptions,
    ) -> Result<DatadogExperiment, String>;
    async fn submit_span(
        &self,
        experiment: &DatadogExperiment,
        span: DatadogSpanInput,
    ) -> Result<DatadogSpan, String>;
    async fn submit_evaluation_metrics(
        &self,
        span: &DatadogSpan,
        metrics: Vec<DatadogEvaluationMetric>,
    ) -> Result<(), String>;
    async fn close_experiment(
        &self,
        experiment: &DatadogExperiment,
        status: &str,
        error: Option<&str>,
    ) -> Result<(), String>;
}

/// Creates a reporter that uploads eval assertion scores to a Datadog LLM Observability
/// Experiment.
pub fn Datadog(config: DatadogReporterConfig) -> Arc<dyn EvalReporter> {
    Arc::new(DatadogReporter {
        client: config
            .client
            .clone()
            .unwrap_or_else(|| Arc::new(HttpDatadogClient::from_config(&config))),
        log: config
            .log
            .clone()
            .unwrap_or_else(|| Arc::new(|line: String| println!("{line}"))),
        config,
        state: Mutex::new(DatadogState::default()),
    })
}

#[derive(Default)]
struct DatadogState {
    evaluations: BTreeMap<String, Eval>,
    experiment: Option<DatadogExperiment>,
    experiment_options: Option<DatadogStartExperimentOptions>,
    dataset_url: Option<String>,
}

struct DatadogReporter {
    config: DatadogReporterConfig,
    client: Arc<dyn DatadogExperimentsClient>,
    log: Arc<dyn Fn(String) + Send + Sync>,
    state: Mutex<DatadogState>,
}

impl DatadogReporter {
    fn state(&self) -> std::sync::MutexGuard<'_, DatadogState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn submit_result(
        &self,
        result: &EvalResult,
        dataset_record_id: Option<String>,
    ) -> Result<(), String> {
        let (experiment, evaluation) = {
            let state = self.state();
            (
                state.experiment.clone(),
                state.evaluations.get(&result.id).cloned(),
            )
        };
        let Some(experiment) = experiment else {
            return Ok(());
        };

        let mut span = DatadogSpanInput {
            name: result.id.clone(),
            metadata: resolve_result_metadata(
                result,
                evaluation.as_ref(),
                self.config.record_assertion_details,
            ),
            tags: resolve_result_tags(result, evaluation.as_ref()),
            started_at: result.started_at.clone(),
            completed_at: result.completed_at.clone(),
            duration_ms: Some(crate::runner::reporters::console::compute_duration_ms(
                &result.started_at,
                &result.completed_at,
            )),
            dataset_record_id,
            ..DatadogSpanInput::default()
        };
        if self.config.record_inputs {
            span.input = Some(resolve_input(result, evaluation.as_ref()));
        }
        if self.config.record_outputs {
            span.output = Some(result.result.output.clone());
        }
        if self.config.record_expected_outputs {
            span.expected_output = resolve_expected_output(evaluation.as_ref());
        }
        if self.config.record_errors {
            span.error = result.error.clone();
        }

        let submitted = self.client.submit_span(&experiment, span).await?;
        self.client
            .submit_evaluation_metrics(
                &submitted,
                resolve_evaluation_metrics(result, self.config.record_assertion_details),
            )
            .await
    }

    async fn start_dataset_backed_experiment(&self, results: &[EvalResult]) -> Result<(), String> {
        let (options, evaluations) = {
            let state = self.state();
            (state.experiment_options.clone(), state.evaluations.clone())
        };
        let Some(options) = options else {
            return Ok(());
        };
        let dataset_name = options
            .dataset
            .as_ref()
            .and_then(|dataset| dataset.name.clone())
            .unwrap_or_else(|| format!("{} dataset", options.name));

        let records: Vec<DatadogDatasetRecordInput> = results
            .iter()
            .map(|result| {
                let evaluation = evaluations.get(&result.id);
                DatadogDatasetRecordInput {
                    input_data: resolve_input(result, evaluation),
                    expected_output: if self.config.record_expected_outputs {
                        resolve_expected_output(evaluation)
                    } else {
                        None
                    },
                    metadata: json_map([(
                        "adamEvalId".into(),
                        JsonValue::String(result.id.clone()),
                    )]),
                }
            })
            .collect();

        let dataset = match self
            .client
            .create_dataset(
                &dataset_name,
                options.project_name.as_deref(),
                Some(self.config.description.clone().unwrap_or_else(|| {
                    format!("Adam eval inputs for experiment '{}'.", options.name)
                }))
                .as_deref(),
                records,
            )
            .await
        {
            None => {
                return Err(
                    "The configured Datadog client cannot create datasets, which `record_inputs` requires."
                        .to_string(),
                );
            }
            Some(dataset) => dataset?,
        };

        if dataset.id.is_empty() {
            return Err(format!(
                "Datadog dataset '{dataset_name}' has no id after push()."
            ));
        }
        if dataset.record_ids.len() != results.len() {
            return Err(format!(
                "Datadog dataset '{dataset_name}' has {} records for {} eval results.",
                dataset.record_ids.len(),
                results.len()
            ));
        }

        let experiment = self
            .client
            .start_experiment(DatadogStartExperimentOptions {
                dataset: Some(DatadogDatasetRef {
                    id: Some(dataset.id.clone()),
                    name: Some(dataset.name.clone()),
                    version: dataset.version,
                }),
                ..options
            })
            .await?;
        {
            let mut state = self.state();
            state.dataset_url = dataset.url.clone();
            state.experiment = Some(experiment);
        }

        for (index, result) in results.iter().enumerate() {
            let record_id = dataset.record_ids.get(index).cloned().ok_or_else(|| {
                format!(
                    "Datadog dataset record {} has no id after push().",
                    index + 1
                )
            })?;
            self.submit_result(result, Some(record_id)).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl EvalReporter for DatadogReporter {
    async fn on_run_start(&self, evaluations: &[Eval], target: &Target) -> Result<(), String> {
        {
            let mut state = self.state();
            *state = DatadogState::default();
            for evaluation in evaluations {
                state
                    .evaluations
                    .insert(evaluation.id.clone(), evaluation.clone());
            }
        }

        let git = resolve_local_git_metadata(
            &std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from(".")),
        );
        let experiment_name = self
            .config
            .experiment_name
            .clone()
            .unwrap_or_else(default_experiment_name);
        let mut metadata = resolve_experiment_metadata(evaluations, target);
        if let Some(sha) = &git.sha {
            metadata.insert("adamGitCommit".into(), JsonValue::String(sha.clone()));
            metadata.insert(
                "adamGitBranch".into(),
                match &git.branch {
                    None => JsonValue::Null,
                    Some(branch) => JsonValue::String(branch.clone()),
                },
            );
        }
        for (key, value) in &self.config.metadata {
            metadata.insert(key.clone(), value.clone());
        }

        let options = DatadogStartExperimentOptions {
            name: experiment_name.clone(),
            project_name: Some(resolve_project_name(&self.config, evaluations)),
            description: self.config.description.clone(),
            dataset: Some(DatadogDatasetRef {
                name: Some(
                    self.config
                        .dataset_name
                        .clone()
                        .unwrap_or_else(|| format!("{experiment_name} dataset")),
                ),
                ..DatadogDatasetRef::default()
            }),
            tags: resolve_experiment_tags(&self.config, target),
            metadata,
            config: self.config.config.clone(),
        };

        if self.config.record_inputs {
            // The dataset is only known once every eval has run, so the experiment starts at
            // the end of the run.
            self.state().experiment_options = Some(options);
            return Ok(());
        }
        let experiment = self.client.start_experiment(options).await?;
        self.state().experiment = Some(experiment);
        Ok(())
    }

    async fn on_eval_complete(
        &self,
        result: &EvalResult,
        _context: Option<&EvalCompleteContext>,
    ) -> Result<(), String> {
        if self.config.record_inputs || self.state().experiment.is_none() {
            return Ok(());
        }
        self.submit_result(result, None).await
    }

    async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String> {
        let outcome = async {
            if self.config.record_inputs {
                self.start_dataset_backed_experiment(&summary.results)
                    .await?;
            }
            let (experiment, dataset_url) = {
                let state = self.state();
                (state.experiment.clone(), state.dataset_url.clone())
            };
            let Some(experiment) = experiment else {
                return Ok(());
            };

            let failed = summary.failed > 0 || summary.errored > 0;
            self.client
                .close_experiment(
                    &experiment,
                    if failed { "failed" } else { "completed" },
                    failed
                        .then(|| format!("{} failed, {} errored", summary.failed, summary.errored))
                        .as_deref(),
                )
                .await?;

            if let Some(url) = dataset_url {
                (self.log)(format!("Datadog dataset URL: {url}\n"));
            }
            if let Some(url) = &experiment.url {
                (self.log)(format!("Datadog experiment URL: {url}\n"));
            }
            Ok(())
        }
        .await;
        *self.state() = DatadogState::default();
        outcome
    }
}

const EXPECTED_OUTPUT_METADATA_KEYS: [&str; 3] = ["expectedOutput", "expected", "expected_output"];
const BUILT_IN_METRIC_LABELS: [&str; 4] = [
    "adam_tool_call_count",
    "adam_subagent_call_count",
    "adam_message_count",
    "adam_reasoning_block_count",
];

fn resolve_project_name(config: &DatadogReporterConfig, evaluations: &[Eval]) -> String {
    config
        .project_name
        .clone()
        .or_else(|| std::env::var("DD_LLMOBS_PROJECT_NAME").ok())
        .or_else(|| config.ml_app.clone())
        .or_else(|| std::env::var("DD_LLMOBS_ML_APP").ok())
        .or_else(|| std::env::var("DD_SERVICE").ok())
        .or_else(|| evaluations.first().map(|evaluation| evaluation.id.clone()))
        .unwrap_or_else(|| "adam evals".to_string())
}

fn default_experiment_name() -> String {
    format!("adam evals {}", crate::runner::now_iso8601())
}

fn resolve_experiment_tags(config: &DatadogReporterConfig, target: &Target) -> TagMap {
    let mut tags = TagMap::new();
    tags.insert("source".into(), "adam".into());
    tags.insert("target_kind".into(), target.kind.to_string());
    for (key, value) in &config.tags {
        tags.insert(key.clone(), value.clone());
    }
    tags
}

fn resolve_experiment_metadata(evaluations: &[Eval], target: &Target) -> JsonObject {
    let mut metadata = json_map([
        (
            "adamEvalIds".into(),
            JsonValue::Array(
                evaluations
                    .iter()
                    .map(|evaluation| JsonValue::String(evaluation.id.clone()))
                    .collect(),
            ),
        ),
        (
            "adamTargetKind".into(),
            JsonValue::String(target.kind.to_string()),
        ),
        (
            "adamTimestamp".into(),
            JsonValue::String(crate::runner::now_iso8601()),
        ),
    ]);
    if let Some(origin) = resolve_target_origin(&target.url) {
        metadata.insert("adamTargetOrigin".into(), JsonValue::String(origin));
    }
    metadata
}

fn resolve_target_origin(value: &str) -> Option<String> {
    let url = url::Url::parse(value).ok()?;
    let host = url.host_str()?;
    let scheme = url.scheme();
    Some(match url.port() {
        None => format!("{scheme}://{host}"),
        Some(port) => format!("{scheme}://{host}:{port}"),
    })
}

fn resolve_result_tags(result: &EvalResult, evaluation: Option<&Eval>) -> TagMap {
    let mut tags = TagMap::new();
    tags.insert("eval_id".into(), result.id.clone());
    tags.insert("eval_verdict".into(), result.verdict.to_string());
    tags.insert("eval_status".into(), result.result.status.to_string());
    if let Some(evaluation) = evaluation
        && !evaluation.tags.is_empty()
    {
        tags.insert("eval_tags".into(), evaluation.tags.join(","));
    }
    tags
}

fn resolve_input(result: &EvalResult, evaluation: Option<&Eval>) -> JsonValue {
    for event in &result.result.events {
        if let adam_protocol::message::StreamEventBody::MessageReceived(data) = &event.body {
            return JsonValue::String(data.message.clone());
        }
    }
    JsonValue::String(
        evaluation
            .and_then(|evaluation| evaluation.description.clone())
            .unwrap_or_default(),
    )
}

fn resolve_expected_output(evaluation: Option<&Eval>) -> Option<JsonValue> {
    let evaluation = evaluation?;
    EXPECTED_OUTPUT_METADATA_KEYS
        .iter()
        .find_map(|key| evaluation.metadata.get(*key).cloned())
}

fn resolve_result_metadata(
    result: &EvalResult,
    evaluation: Option<&Eval>,
    record_assertion_details: bool,
) -> JsonObject {
    let mut metadata = JsonObject::new();
    if let Some(evaluation) = evaluation {
        for (key, value) in &evaluation.metadata {
            if !EXPECTED_OUTPUT_METADATA_KEYS.contains(&key.as_str()) {
                metadata.insert(key.clone(), value.clone());
            }
        }
    }
    metadata.insert(
        "adamSessionId".into(),
        match &result.result.session_id {
            None => JsonValue::Null,
            Some(id) => JsonValue::String(id.clone()),
        },
    );
    metadata.insert(
        "adamStatus".into(),
        JsonValue::String(result.result.status.to_string()),
    );
    metadata.insert(
        "adamVerdict".into(),
        JsonValue::String(result.verdict.to_string()),
    );
    metadata.insert(
        "adamSkipReason".into(),
        match &result.skip_reason {
            None => JsonValue::Null,
            Some(reason) => JsonValue::String(reason.clone()),
        },
    );
    metadata.insert(
        "adamToolCalls".into(),
        JsonValue::Array(
            result
                .result
                .derived
                .tool_calls
                .iter()
                .map(|call| JsonValue::String(call.name.clone()))
                .collect(),
        ),
    );
    metadata.insert(
        "adamSubagentCalls".into(),
        JsonValue::Array(
            result
                .result
                .derived
                .subagent_calls
                .iter()
                .map(|call| JsonValue::String(call.name.clone()))
                .collect(),
        ),
    );
    metadata.insert(
        "adamParked".into(),
        JsonValue::Bool(result.result.derived.parked),
    );
    if record_assertion_details {
        let failed: Vec<JsonValue> = result
            .assertions
            .iter()
            .filter(|assertion| !assertion.passed)
            .map(|assertion| {
                JsonValue::Object(json_map([
                    ("name".into(), JsonValue::String(assertion.name.clone())),
                    (
                        "message".into(),
                        match &assertion.message {
                            None => JsonValue::Null,
                            Some(message) => JsonValue::String(message.clone()),
                        },
                    ),
                ]))
            })
            .collect();
        if !failed.is_empty() {
            metadata.insert("adamFailedAssertions".into(), JsonValue::Array(failed));
        }
    }
    if let Some(code) = &result.result.derived.failure_code {
        metadata.insert("adamFailureCode".into(), JsonValue::String(code.clone()));
    }
    metadata
}

fn resolve_evaluation_metrics(
    result: &EvalResult,
    record_assertion_details: bool,
) -> Vec<DatadogEvaluationMetric> {
    let mut metrics = Vec::new();
    let mut used_labels: Vec<String> = BUILT_IN_METRIC_LABELS
        .iter()
        .map(|label| label.to_string())
        .collect();

    for (index, assertion) in result.assertions.iter().enumerate() {
        let raw_label = match assertion.severity {
            AssertionSeverity::Gate => format!("gate_{}", assertion.name),
            AssertionSeverity::Soft => assertion.name.clone(),
        };
        let mut tags = TagMap::new();
        tags.insert("assertion_index".into(), (index + 1).to_string());
        tags.insert("assertion_severity".into(), assertion.severity.to_string());
        tags.insert("assertion_passed".into(), assertion.passed.to_string());
        if record_assertion_details {
            tags.insert("assertion_name".into(), assertion.name.clone());
            tags.insert("assertion_label".into(), raw_label.clone());
        }
        metrics.push(DatadogEvaluationMetric {
            label: reserve_metric_label(&to_metric_label(&raw_label), &mut used_labels),
            value: serde_json::Number::from_f64(assertion.score).map(JsonValue::Number),
            tags,
        });
    }

    for (label, value) in [
        (
            "adam_tool_call_count",
            result.result.derived.tool_call_count,
        ),
        (
            "adam_subagent_call_count",
            result.result.derived.subagent_call_count,
        ),
        ("adam_message_count", result.result.derived.message_count),
        (
            "adam_reasoning_block_count",
            result.result.derived.reasoning_block_count,
        ),
    ] {
        metrics.push(DatadogEvaluationMetric {
            label: label.to_string(),
            value: Some(JsonValue::from(value)),
            tags: TagMap::new(),
        });
    }
    metrics
}

fn to_metric_label(label: &str) -> String {
    let normalized: String = label
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    // Collapse runs and trim leading/trailing underscores, as eve's regexes do.
    let mut collapsed = String::new();
    let mut previous_underscore = false;
    for c in normalized.chars() {
        if c == '_' {
            if !previous_underscore {
                collapsed.push(c);
            }
            previous_underscore = true;
        } else {
            collapsed.push(c);
            previous_underscore = false;
        }
    }
    let trimmed = collapsed.trim_matches('_').to_string();
    if trimmed.is_empty() {
        "metric".to_string()
    } else {
        trimmed
    }
}

fn reserve_metric_label(base_label: &str, used_labels: &mut Vec<String>) -> String {
    let mut label = base_label.to_string();
    let mut suffix = 2;
    while used_labels.contains(&label) {
        label = format!("{base_label}_{suffix}");
        suffix += 1;
    }
    used_labels.push(label.clone());
    label
}

/// The default [`DatadogExperimentsClient`], talking to Datadog's Experiments API.
pub struct HttpDatadogClient {
    site: String,
    api_key: Option<String>,
    app_key: Option<String>,
    http: reqwest::Client,
}

impl HttpDatadogClient {
    pub fn from_config(config: &DatadogReporterConfig) -> Self {
        Self {
            site: config
                .site
                .clone()
                .or_else(|| std::env::var("DD_SITE").ok())
                .unwrap_or_else(|| "datadoghq.com".to_string()),
            api_key: std::env::var("DD_API_KEY").ok(),
            app_key: std::env::var("DD_APP_KEY").ok(),
            http: reqwest::Client::new(),
        }
    }

    fn credentials(&self) -> Result<(&str, &str), String> {
        match (self.api_key.as_deref(), self.app_key.as_deref()) {
            (Some(api), Some(app)) => Ok((api, app)),
            _ => Err([
                "Datadog reporting needs DD_API_KEY and DD_APP_KEY but they were not found.",
                "",
                "Set both, or pass `client` in DatadogReporterConfig.",
            ]
            .join("\n")),
        }
    }

    async fn post(&self, path: &str, body: JsonValue) -> Result<JsonValue, String> {
        let (api_key, app_key) = self.credentials()?;
        let response = self
            .http
            .post(format!("https://api.{}{path}", self.site))
            .header("DD-API-KEY", api_key)
            .header("DD-APPLICATION-KEY", app_key)
            .json(&body)
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status();
        let text = response.text().await.map_err(|error| error.to_string())?;
        if !status.is_success() {
            return Err(format!("Datadog request to {path} failed: {status} {text}"));
        }
        serde_json::from_str(&text).map_err(|error| error.to_string())
    }
}

#[async_trait]
impl DatadogExperimentsClient for HttpDatadogClient {
    async fn start_experiment(
        &self,
        options: DatadogStartExperimentOptions,
    ) -> Result<DatadogExperiment, String> {
        let body = JsonValue::Object(json_map([(
            "data".into(),
            JsonValue::Object(json_map([
                ("type".into(), JsonValue::String("experiments".into())),
                (
                    "attributes".into(),
                    JsonValue::Object(json_map([
                        ("name".into(), JsonValue::String(options.name.clone())),
                        (
                            "project_name".into(),
                            match &options.project_name {
                                None => JsonValue::Null,
                                Some(name) => JsonValue::String(name.clone()),
                            },
                        ),
                        (
                            "description".into(),
                            match &options.description {
                                None => JsonValue::Null,
                                Some(text) => JsonValue::String(text.clone()),
                            },
                        ),
                        ("metadata".into(), JsonValue::Object(options.metadata)),
                        (
                            "tags".into(),
                            JsonValue::Array(
                                options
                                    .tags
                                    .iter()
                                    .map(|(key, value)| JsonValue::String(format!("{key}:{value}")))
                                    .collect(),
                            ),
                        ),
                    ])),
                ),
            ])),
        )]));
        let value = self
            .post("/api/unstable/llm-obs/v1/experiments", body)
            .await?;
        Ok(DatadogExperiment {
            experiment_id: value["data"]["id"].as_str().unwrap_or_default().to_string(),
            url: value["data"]["attributes"]["url"]
                .as_str()
                .map(str::to_string),
        })
    }

    async fn submit_span(
        &self,
        experiment: &DatadogExperiment,
        span: DatadogSpanInput,
    ) -> Result<DatadogSpan, String> {
        let body = JsonValue::Object(json_map([
            (
                "experiment_id".into(),
                JsonValue::String(experiment.experiment_id.clone()),
            ),
            ("name".into(), JsonValue::String(span.name.clone())),
            ("input".into(), span.input.unwrap_or(JsonValue::Null)),
            ("output".into(), span.output.unwrap_or(JsonValue::Null)),
            (
                "expected_output".into(),
                span.expected_output.unwrap_or(JsonValue::Null),
            ),
            ("metadata".into(), JsonValue::Object(span.metadata)),
            (
                "tags".into(),
                JsonValue::Array(
                    span.tags
                        .iter()
                        .map(|(key, value)| JsonValue::String(format!("{key}:{value}")))
                        .collect(),
                ),
            ),
            (
                "start_ns".into(),
                JsonValue::String(span.started_at.clone()),
            ),
            (
                "duration_ms".into(),
                match span.duration_ms {
                    None => JsonValue::Null,
                    Some(ms) => JsonValue::from(ms),
                },
            ),
        ]));
        let value = self
            .post("/api/unstable/llm-obs/v1/experiments/spans", body)
            .await?;
        Ok(DatadogSpan {
            experiment_id: experiment.experiment_id.clone(),
            span_id: value["data"]["id"].as_str().unwrap_or_default().to_string(),
            trace_id: value["data"]["attributes"]["trace_id"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
        })
    }

    async fn submit_evaluation_metrics(
        &self,
        span: &DatadogSpan,
        metrics: Vec<DatadogEvaluationMetric>,
    ) -> Result<(), String> {
        if metrics.is_empty() {
            return Ok(());
        }
        let body = JsonValue::Object(json_map([(
            "data".into(),
            JsonValue::Array(
                metrics
                    .into_iter()
                    .map(|metric| {
                        JsonValue::Object(json_map([
                            ("label".into(), JsonValue::String(metric.label)),
                            ("value".into(), metric.value.unwrap_or(JsonValue::Null)),
                            ("span_id".into(), JsonValue::String(span.span_id.clone())),
                            ("trace_id".into(), JsonValue::String(span.trace_id.clone())),
                            (
                                "tags".into(),
                                JsonValue::Array(
                                    metric
                                        .tags
                                        .iter()
                                        .map(|(key, value)| {
                                            JsonValue::String(format!("{key}:{value}"))
                                        })
                                        .collect(),
                                ),
                            ),
                        ]))
                    })
                    .collect(),
            ),
        )]));
        self.post("/api/unstable/llm-obs/v1/eval-metric", body)
            .await
            .map(|_| ())
    }

    async fn close_experiment(
        &self,
        experiment: &DatadogExperiment,
        status: &str,
        error: Option<&str>,
    ) -> Result<(), String> {
        let body = JsonValue::Object(json_map([
            (
                "experiment_id".into(),
                JsonValue::String(experiment.experiment_id.clone()),
            ),
            ("status".into(), JsonValue::String(status.to_string())),
            (
                "error".into(),
                match error {
                    None => JsonValue::Null,
                    Some(error) => JsonValue::String(error.to_string()),
                },
            ),
        ]));
        self.post("/api/unstable/llm-obs/v1/experiments/close", body)
            .await
            .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        AssertionResult, EvalDefinition, EvalInput, EvalTaskResult, EvalVerdict,
        TargetCapabilities, TargetKind,
    };

    #[derive(Default)]
    struct FakeClient {
        started: Mutex<Vec<DatadogStartExperimentOptions>>,
        spans: Mutex<Vec<DatadogSpanInput>>,
        metrics: Mutex<Vec<Vec<DatadogEvaluationMetric>>>,
        closed: Mutex<Vec<(String, Option<String>)>>,
    }

    #[async_trait]
    impl DatadogExperimentsClient for FakeClient {
        async fn start_experiment(
            &self,
            options: DatadogStartExperimentOptions,
        ) -> Result<DatadogExperiment, String> {
            self.started.lock().unwrap().push(options);
            Ok(DatadogExperiment {
                experiment_id: "exp-1".into(),
                url: Some("https://app.datadoghq.com/exp-1".into()),
            })
        }
        async fn submit_span(
            &self,
            experiment: &DatadogExperiment,
            span: DatadogSpanInput,
        ) -> Result<DatadogSpan, String> {
            self.spans.lock().unwrap().push(span);
            Ok(DatadogSpan {
                experiment_id: experiment.experiment_id.clone(),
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

    fn target() -> Target {
        Target {
            kind: TargetKind::Local,
            url: "http://localhost:3000/x".into(),
            capabilities: TargetCapabilities::default(),
        }
    }

    fn evaluation(id: &str) -> Eval {
        Eval {
            id: id.into(),
            definition: EvalDefinition {
                input: EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) }))),
            },
        }
    }

    fn result(id: &str, assertions: Vec<AssertionResult>) -> EvalResult {
        EvalResult {
            id: id.into(),
            result: EvalTaskResult::default(),
            assertions,
            verdict: EvalVerdict::Passed,
            error: None,
            skip_reason: None,
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:01.500Z".into(),
        }
    }

    fn assertion(name: &str, severity: AssertionSeverity, score: f64) -> AssertionResult {
        AssertionResult {
            name: name.into(),
            score,
            severity,
            threshold: None,
            passed: score >= 1.0,
            message: None,
            metadata: None,
        }
    }

    fn summary(results: Vec<EvalResult>, failed: usize) -> EvalRunSummary {
        EvalRunSummary {
            target: target(),
            passed: results.len() - failed,
            results,
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:03.000Z".into(),
            failed,
            scored: 0,
            skipped: 0,
            errored: 0,
        }
    }

    fn reporter(client: Arc<FakeClient>, config: DatadogReporterConfig) -> Arc<dyn EvalReporter> {
        Datadog(DatadogReporterConfig {
            client: Some(client as Arc<dyn DatadogExperimentsClient>),
            log: Some(Arc::new(|_| {})),
            ..config
        })
    }

    #[tokio::test]
    async fn starts_the_experiment_and_submits_one_span_per_eval() {
        let client = Arc::new(FakeClient::default());
        let reporter = reporter(Arc::clone(&client), DatadogReporterConfig::default());
        reporter
            .on_run_start(&[evaluation("weather")], &target())
            .await
            .unwrap();
        reporter
            .on_eval_complete(&result("weather", Vec::new()), None)
            .await
            .unwrap();
        reporter
            .on_run_complete(&summary(vec![result("weather", Vec::new())], 0))
            .await
            .unwrap();

        assert_eq!(client.started.lock().unwrap().len(), 1);
        assert_eq!(client.spans.lock().unwrap().len(), 1);
        assert_eq!(client.spans.lock().unwrap()[0].name, "weather");
        assert_eq!(client.spans.lock().unwrap()[0].duration_ms, Some(1500));
        assert_eq!(
            client.closed.lock().unwrap()[0],
            ("completed".to_string(), None)
        );
    }

    #[tokio::test]
    async fn a_failing_run_closes_the_experiment_as_failed() {
        let client = Arc::new(FakeClient::default());
        let reporter = reporter(Arc::clone(&client), DatadogReporterConfig::default());
        reporter.on_run_start(&[], &target()).await.unwrap();
        reporter
            .on_run_complete(&summary(vec![result("a", Vec::new())], 1))
            .await
            .unwrap();
        assert_eq!(
            client.closed.lock().unwrap()[0],
            (
                "failed".to_string(),
                Some("1 failed, 0 errored".to_string())
            )
        );
    }

    #[tokio::test]
    async fn record_inputs_without_dataset_support_is_a_descriptive_error() {
        let client = Arc::new(FakeClient::default());
        let reporter = reporter(
            Arc::clone(&client),
            DatadogReporterConfig {
                record_inputs: true,
                ..DatadogReporterConfig::default()
            },
        );
        reporter
            .on_run_start(&[evaluation("weather")], &target())
            .await
            .unwrap();
        // The experiment is deferred until the dataset exists.
        assert!(client.started.lock().unwrap().is_empty());
        let error = reporter
            .on_run_complete(&summary(vec![result("weather", Vec::new())], 0))
            .await
            .unwrap_err();
        assert!(error.contains("cannot create datasets"));
    }

    #[test]
    fn metric_labels_are_sanitized_and_de_duplicated() {
        assert_eq!(
            to_metric_label("calledTool(get weather)"),
            "calledTool_get_weather"
        );
        assert_eq!(to_metric_label("!!!"), "metric");

        let mut used = vec!["a".to_string()];
        assert_eq!(reserve_metric_label("a", &mut used), "a_2");
        assert_eq!(reserve_metric_label("a", &mut used), "a_3");
    }

    #[test]
    fn built_in_metrics_are_always_appended() {
        let metrics = resolve_evaluation_metrics(
            &result(
                "weather",
                vec![assertion("succeeded", AssertionSeverity::Gate, 1.0)],
            ),
            false,
        );
        let labels: Vec<&str> = metrics.iter().map(|m| m.label.as_str()).collect();
        assert_eq!(labels[0], "gate_succeeded");
        assert!(labels.contains(&"adam_tool_call_count"));
        assert_eq!(labels.len(), 5);
        assert_eq!(metrics[0].tags["assertion_severity"], "gate");
        assert!(!metrics[0].tags.contains_key("assertion_name"));
    }

    #[test]
    fn assertion_details_are_opt_in() {
        let metrics = resolve_evaluation_metrics(
            &result(
                "weather",
                vec![assertion("succeeded", AssertionSeverity::Gate, 1.0)],
            ),
            true,
        );
        assert_eq!(metrics[0].tags["assertion_name"], "succeeded");
    }

    #[test]
    fn the_target_origin_drops_the_path() {
        assert_eq!(
            resolve_target_origin("http://localhost:3000/x").as_deref(),
            Some("http://localhost:3000")
        );
        assert_eq!(resolve_target_origin("not a url"), None);
    }

    #[test]
    fn expected_outputs_are_read_from_the_eval_metadata() {
        let mut evaluation = evaluation("weather");
        evaluation
            .definition
            .input
            .metadata
            .insert("expected".into(), JsonValue::String("21C".into()));
        assert_eq!(
            resolve_expected_output(Some(&evaluation)),
            Some(JsonValue::String("21C".into()))
        );
        // ... and excluded from the row metadata.
        let metadata =
            resolve_result_metadata(&result("weather", Vec::new()), Some(&evaluation), false);
        assert!(!metadata.contains_key("expected"));
    }
}
