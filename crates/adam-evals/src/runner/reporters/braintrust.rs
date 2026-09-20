//! Uploads eval results to Braintrust as an experiment (`evals/runner/reporters/braintrust.ts`).
//!
//! eve dynamically imports the `braintrust` npm SDK. adam carries no JavaScript, so the same
//! three SDK calls eve uses (`init`, `log`, `summarize`/`close`) are made directly against
//! Braintrust's REST API through [`BraintrustApi`], which tests and bespoke wiring can replace.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use adam_protocol::JsonValue;
use async_trait::async_trait;

use crate::runner::reporters::types::{EvalCompleteContext, EvalReporter};
use crate::runner::resolve_git_metadata::resolve_local_git_metadata;
use crate::types::{AssertionSeverity, Eval, EvalResult, EvalRunSummary, Target, json_map};

/// Configuration for the Braintrust reporter. Every field is optional.
#[derive(Clone, Default)]
pub struct BraintrustReporterConfig {
    /// Braintrust project id.
    pub project_id: Option<String>,
    /// Braintrust project name. Defaults to the first eval id.
    pub project_name: Option<String>,
    /// Name for the created experiment. When omitted, Braintrust names it.
    pub experiment_name: Option<String>,
    /// Name of an existing experiment to compare results against (the diff base).
    pub base_experiment_name: Option<String>,
    /// Id of an existing experiment to compare results against (the diff base).
    pub base_experiment_id: Option<String>,
    /// When true, update a matching existing experiment instead of creating one.
    pub update: Option<bool>,
    /// API base URL. Defaults to `BRAINTRUST_API_URL` or `https://api.braintrust.dev`.
    pub api_url: Option<String>,
    /// API key. Defaults to `BRAINTRUST_API_KEY`.
    pub api_key: Option<String>,
    /// adam-owned client seam for tests and custom wiring.
    pub client: Option<Arc<dyn BraintrustApi>>,
    /// Console hook used for tests.
    pub log: Option<Arc<dyn Fn(String) + Send + Sync>>,
}

impl std::fmt::Debug for BraintrustReporterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BraintrustReporterConfig")
            .field("project_id", &self.project_id)
            .field("project_name", &self.project_name)
            .field("experiment_name", &self.experiment_name)
            .finish_non_exhaustive()
    }
}

/// The experiment Braintrust registered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BraintrustExperiment {
    pub id: String,
    pub name: Option<String>,
    pub url: Option<String>,
}

/// Options passed to [`BraintrustApi::register_experiment`], mirroring the SDK's `init`.
#[derive(Clone, Debug, Default)]
pub struct BraintrustInitOptions {
    pub project: Option<String>,
    pub project_id: Option<String>,
    pub experiment: Option<String>,
    pub base_experiment: Option<String>,
    pub base_experiment_id: Option<String>,
    pub update: Option<bool>,
    pub tags: Vec<String>,
    pub metadata: adam_protocol::JsonObject,
    pub repo_info: Option<BraintrustRepoInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BraintrustRepoInfo {
    pub commit: Option<String>,
    pub branch: Option<String>,
}

/// The three SDK calls the reporter makes.
#[async_trait]
pub trait BraintrustApi: Send + Sync {
    async fn register_experiment(
        &self,
        options: BraintrustInitOptions,
    ) -> Result<BraintrustExperiment, String>;
    async fn insert_events(
        &self,
        experiment: &BraintrustExperiment,
        events: Vec<JsonValue>,
    ) -> Result<(), String>;
    async fn summarize(&self, experiment: &BraintrustExperiment) -> Result<Option<String>, String>;
}

/// Creates a reporter that uploads eval results to Braintrust as an experiment.
///
/// Add it to an eval's `reporters`; share one instance across several evals to group them into
/// a single experiment.
pub fn Braintrust(config: BraintrustReporterConfig) -> Arc<dyn EvalReporter> {
    Arc::new(BraintrustReporter {
        client: config
            .client
            .clone()
            .unwrap_or_else(|| Arc::new(HttpBraintrustApi::from_config(&config))),
        log: config
            .log
            .clone()
            .unwrap_or_else(|| Arc::new(|line: String| println!("{line}"))),
        config,
        state: Mutex::new(BraintrustState::default()),
    })
}

#[derive(Default)]
struct BraintrustState {
    experiment: Option<BraintrustExperiment>,
    evaluations: BTreeMap<String, Eval>,
    pending: Vec<JsonValue>,
}

struct BraintrustReporter {
    config: BraintrustReporterConfig,
    client: Arc<dyn BraintrustApi>,
    log: Arc<dyn Fn(String) + Send + Sync>,
    state: Mutex<BraintrustState>,
}

impl BraintrustReporter {
    fn state(&self) -> std::sync::MutexGuard<'_, BraintrustState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[async_trait]
impl EvalReporter for BraintrustReporter {
    async fn on_run_start(&self, evaluations: &[Eval], target: &Target) -> Result<(), String> {
        let git = resolve_local_git_metadata(
            &std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from(".")),
        );
        {
            let mut state = self.state();
            state.evaluations.clear();
            state.pending.clear();
            for evaluation in evaluations {
                state
                    .evaluations
                    .insert(evaluation.id.clone(), evaluation.clone());
            }
        }

        let experiment = self
            .client
            .register_experiment(BraintrustInitOptions {
                project: Some(
                    self.config
                        .project_name
                        .clone()
                        .or_else(|| evaluations.first().map(|e| e.id.clone()))
                        .unwrap_or_else(|| "adam evals".to_string()),
                ),
                project_id: self.config.project_id.clone(),
                experiment: self.config.experiment_name.clone(),
                base_experiment: self.config.base_experiment_name.clone(),
                base_experiment_id: self.config.base_experiment_id.clone(),
                update: self.config.update,
                tags: resolve_tags(evaluations, target),
                metadata: resolve_experiment_metadata(evaluations, target),
                repo_info: git.sha.clone().map(|commit| BraintrustRepoInfo {
                    commit: Some(commit),
                    branch: git.branch.clone(),
                }),
            })
            .await?;
        self.state().experiment = Some(experiment);
        Ok(())
    }

    async fn on_eval_complete(
        &self,
        result: &EvalResult,
        _context: Option<&EvalCompleteContext>,
    ) -> Result<(), String> {
        let mut state = self.state();
        if state.experiment.is_none() {
            return Ok(());
        }
        let evaluation = state.evaluations.get(&result.id).cloned();
        state.pending.push(build_event(result, evaluation.as_ref()));
        Ok(())
    }

    async fn on_run_complete(&self, _summary: &EvalRunSummary) -> Result<(), String> {
        let (experiment, pending) = {
            let mut state = self.state();
            (state.experiment.take(), std::mem::take(&mut state.pending))
        };
        let Some(experiment) = experiment else {
            return Ok(());
        };
        // eve flushes, summarizes, then closes; the REST equivalent is one insert of every
        // buffered row followed by the summary read.
        self.client.insert_events(&experiment, pending).await?;
        if let Some(url) = self.client.summarize(&experiment).await? {
            (self.log)(format!("Braintrust experiment: {url}\n\n"));
        }
        Ok(())
    }
}

/// The row one eval contributes, matching eve's `experiment.log({..})` payload.
pub fn build_event(result: &EvalResult, evaluation: Option<&Eval>) -> JsonValue {
    // Soft assertions log under their own name; gate assertions log as binary scores under a
    // `gate:` prefix so experiments diff gate regressions the same way.
    let mut scores = adam_protocol::JsonObject::new();
    let mut score_name_counts: BTreeMap<String, usize> = BTreeMap::new();
    for assertion in &result.assertions {
        let base_name = match assertion.severity {
            AssertionSeverity::Gate => format!("gate:{}", assertion.name),
            AssertionSeverity::Soft => assertion.name.clone(),
        };
        let count = score_name_counts.entry(base_name.clone()).or_insert(0);
        *count += 1;
        let key = if *count == 1 {
            base_name
        } else {
            format!("{base_name}#{count}")
        };
        scores.insert(
            key,
            serde_json::Number::from_f64(assertion.score)
                .map(JsonValue::Number)
                .unwrap_or(JsonValue::Null),
        );
    }

    let failed_assertions: Vec<_> = result
        .assertions
        .iter()
        .filter(|assertion| !assertion.passed)
        .collect();

    let mut metadata = evaluation
        .map(|evaluation| evaluation.metadata.clone())
        .unwrap_or_default();
    metadata.insert(
        "adamSessionId".into(),
        optional_string(&result.result.session_id),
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
        optional_string(&result.skip_reason),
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
    if !result.result.trace_contexts.is_empty() {
        let mut trace_ids: Vec<String> = result
            .result
            .trace_contexts
            .iter()
            .map(|trace| trace.trace_id.clone())
            .collect();
        trace_ids.dedup();
        metadata.insert(
            "adamTraceIds".into(),
            JsonValue::Array(trace_ids.into_iter().map(JsonValue::String).collect()),
        );
        metadata.insert(
            "adamTraceContexts".into(),
            serde_json::to_value(&result.result.trace_contexts).unwrap_or(JsonValue::Null),
        );
    }
    if !failed_assertions.is_empty() {
        metadata.insert(
            "adamFailedAssertions".into(),
            serde_json::to_value(&failed_assertions).unwrap_or(JsonValue::Null),
        );
    }
    if let Some(code) = &result.result.derived.failure_code {
        metadata.insert("adamFailureCode".into(), JsonValue::String(code.clone()));
    }

    let metrics = json_map([
        (
            "toolCallCount".into(),
            JsonValue::from(result.result.derived.tool_call_count),
        ),
        (
            "subagentCallCount".into(),
            JsonValue::from(result.result.derived.subagent_call_count),
        ),
        (
            "messageCount".into(),
            JsonValue::from(result.result.derived.message_count),
        ),
        (
            "reasoningBlockCount".into(),
            JsonValue::from(result.result.derived.reasoning_block_count),
        ),
    ]);

    JsonValue::Object(json_map([
        ("id".into(), JsonValue::String(result.id.clone())),
        (
            "input".into(),
            JsonValue::String(
                evaluation
                    .and_then(|evaluation| evaluation.description.clone())
                    .unwrap_or_default(),
            ),
        ),
        ("output".into(), result.result.output.clone()),
        ("error".into(), optional_string(&result.error)),
        ("scores".into(), JsonValue::Object(scores)),
        ("metadata".into(), JsonValue::Object(metadata)),
        ("metrics".into(), JsonValue::Object(metrics)),
        (
            "tags".into(),
            match evaluation {
                Some(evaluation) if !evaluation.tags.is_empty() => JsonValue::Array(
                    evaluation
                        .tags
                        .iter()
                        .map(|tag| JsonValue::String(tag.clone()))
                        .collect(),
                ),
                _ => JsonValue::Null,
            },
        ),
    ]))
}

fn optional_string(value: &Option<String>) -> JsonValue {
    match value {
        None => JsonValue::Null,
        Some(text) => JsonValue::String(text.clone()),
    }
}

fn resolve_tags(evaluations: &[Eval], target: &Target) -> Vec<String> {
    let mut tags: Vec<String> = vec!["adam".to_string(), format!("target:{}", target.kind)];
    for evaluation in evaluations {
        let scoped = format!("eval:{}", evaluation.id);
        if !tags.contains(&scoped) {
            tags.push(scoped);
        }
        for tag in &evaluation.tags {
            if !tags.contains(tag) {
                tags.push(tag.clone());
            }
        }
    }
    tags
}

fn resolve_experiment_metadata(evaluations: &[Eval], target: &Target) -> adam_protocol::JsonObject {
    json_map([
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
            "adamTargetUrl".into(),
            JsonValue::String(target.url.clone()),
        ),
        (
            "adamTimestamp".into(),
            JsonValue::String(crate::runner::now_iso8601()),
        ),
    ])
}

/// The default [`BraintrustApi`], talking to Braintrust's REST API with `reqwest`.
pub struct HttpBraintrustApi {
    api_url: String,
    api_key: Option<String>,
    http: reqwest::Client,
}

impl HttpBraintrustApi {
    pub fn from_config(config: &BraintrustReporterConfig) -> Self {
        Self {
            api_url: config
                .api_url
                .clone()
                .or_else(|| std::env::var("BRAINTRUST_API_URL").ok())
                .unwrap_or_else(|| "https://api.braintrust.dev".to_string()),
            api_key: config
                .api_key
                .clone()
                .or_else(|| std::env::var("BRAINTRUST_API_KEY").ok()),
            http: reqwest::Client::new(),
        }
    }

    fn key(&self) -> Result<&str, String> {
        self.api_key.as_deref().ok_or_else(|| {
            [
                "Braintrust reporting needs an API key but none was found.",
                "",
                "Set BRAINTRUST_API_KEY, or pass `api_key` in BraintrustReporterConfig.",
            ]
            .join("\n")
        })
    }
}

#[async_trait]
impl BraintrustApi for HttpBraintrustApi {
    async fn register_experiment(
        &self,
        options: BraintrustInitOptions,
    ) -> Result<BraintrustExperiment, String> {
        let key = self.key()?;
        let mut body = json_map([
            ("project_name".into(), optional_string(&options.project)),
            ("project_id".into(), optional_string(&options.project_id)),
            ("name".into(), optional_string(&options.experiment)),
            (
                "base_exp_name".into(),
                optional_string(&options.base_experiment),
            ),
            (
                "base_exp_id".into(),
                optional_string(&options.base_experiment_id),
            ),
            (
                "ensure_new".into(),
                JsonValue::Bool(options.update != Some(true)),
            ),
            (
                "metadata".into(),
                JsonValue::Object(options.metadata.clone()),
            ),
        ]);
        if !options.tags.is_empty() {
            body.insert(
                "tags".into(),
                JsonValue::Array(
                    options
                        .tags
                        .iter()
                        .cloned()
                        .map(JsonValue::String)
                        .collect(),
                ),
            );
        }
        if let Some(repo) = &options.repo_info {
            body.insert(
                "repo_info".into(),
                JsonValue::Object(json_map([
                    ("commit".into(), optional_string(&repo.commit)),
                    ("branch".into(), optional_string(&repo.branch)),
                ])),
            );
        }

        let response = self
            .http
            .post(format!("{}/v1/experiment", self.api_url))
            .bearer_auth(key)
            .json(&JsonValue::Object(body))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status();
        let text = response.text().await.map_err(|error| error.to_string())?;
        if !status.is_success() {
            return Err(format!(
                "Braintrust experiment registration failed: {status} {text}"
            ));
        }
        let value: JsonValue = serde_json::from_str(&text).map_err(|error| error.to_string())?;
        Ok(BraintrustExperiment {
            id: value
                .get("id")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            name: value
                .get("name")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            url: value
                .get("url")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        })
    }

    async fn insert_events(
        &self,
        experiment: &BraintrustExperiment,
        events: Vec<JsonValue>,
    ) -> Result<(), String> {
        if events.is_empty() {
            return Ok(());
        }
        let key = self.key()?;
        let response = self
            .http
            .post(format!(
                "{}/v1/experiment/{}/insert",
                self.api_url, experiment.id
            ))
            .bearer_auth(key)
            .json(&JsonValue::Object(json_map([(
                "events".into(),
                JsonValue::Array(events),
            )])))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        if !response.status().is_success() {
            return Err(format!("Braintrust insert failed: {}", response.status()));
        }
        Ok(())
    }

    async fn summarize(&self, experiment: &BraintrustExperiment) -> Result<Option<String>, String> {
        Ok(experiment.url.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        AssertionResult, EvalDefinition, EvalInput, EvalResult, EvalTaskResult, EvalVerdict,
        TargetCapabilities, TargetKind,
    };
    use std::sync::Arc;

    #[derive(Default)]
    struct FakeApi {
        registered: Mutex<Vec<BraintrustInitOptions>>,
        inserted: Mutex<Vec<JsonValue>>,
    }

    #[async_trait]
    impl BraintrustApi for FakeApi {
        async fn register_experiment(
            &self,
            options: BraintrustInitOptions,
        ) -> Result<BraintrustExperiment, String> {
            self.registered.lock().unwrap().push(options);
            Ok(BraintrustExperiment {
                id: "exp-1".into(),
                name: Some("run".into()),
                url: Some("https://braintrust.dev/exp-1".into()),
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
            experiment: &BraintrustExperiment,
        ) -> Result<Option<String>, String> {
            Ok(experiment.url.clone())
        }
    }

    fn evaluation(id: &str) -> Eval {
        let mut input = EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) })));
        input.description = Some("a description".into());
        input.tags = vec!["smoke".into()];
        Eval {
            id: id.into(),
            definition: EvalDefinition { input },
        }
    }

    fn target() -> Target {
        Target {
            kind: TargetKind::Local,
            url: "http://eval.test".into(),
            capabilities: TargetCapabilities::default(),
        }
    }

    fn result(id: &str, assertions: Vec<AssertionResult>) -> EvalResult {
        EvalResult {
            id: id.into(),
            result: EvalTaskResult {
                output: JsonValue::String("hello".into()),
                ..EvalTaskResult::default()
            },
            assertions,
            verdict: EvalVerdict::Passed,
            error: None,
            skip_reason: None,
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:01.000Z".into(),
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

    #[test]
    fn gate_scores_are_namespaced_and_repeats_are_suffixed() {
        let event = build_event(
            &result(
                "weather",
                vec![
                    assertion("succeeded", AssertionSeverity::Gate, 1.0),
                    assertion("succeeded", AssertionSeverity::Gate, 0.0),
                    assertion("similarity", AssertionSeverity::Soft, 0.5),
                ],
            ),
            None,
        );
        let scores = &event["scores"];
        assert_eq!(scores["gate:succeeded"], serde_json::json!(1.0));
        assert_eq!(scores["gate:succeeded#2"], serde_json::json!(0.0));
        assert_eq!(scores["similarity"], serde_json::json!(0.5));
    }

    #[test]
    fn the_event_carries_the_eval_description_and_tags() {
        let event = build_event(&result("weather", Vec::new()), Some(&evaluation("weather")));
        assert_eq!(event["input"], serde_json::json!("a description"));
        assert_eq!(event["tags"], serde_json::json!(["smoke"]));
        assert_eq!(event["output"], serde_json::json!("hello"));
        assert_eq!(
            event["metadata"]["adamVerdict"],
            serde_json::json!("passed")
        );
        assert_eq!(event["metrics"]["toolCallCount"], serde_json::json!(0));
    }

    #[test]
    fn failed_assertions_land_in_the_metadata() {
        let event = build_event(
            &result(
                "weather",
                vec![assertion("succeeded", AssertionSeverity::Gate, 0.0)],
            ),
            None,
        );
        assert!(event["metadata"]["adamFailedAssertions"].is_array());
    }

    #[test]
    fn tags_cover_the_run_and_every_eval() {
        let tags = resolve_tags(&[evaluation("a"), evaluation("b")], &target());
        assert_eq!(tags, ["adam", "target:local", "eval:a", "smoke", "eval:b"]);
    }

    #[tokio::test]
    async fn the_reporter_registers_buffers_and_inserts() {
        let api = Arc::new(FakeApi::default());
        let reporter = Braintrust(BraintrustReporterConfig {
            client: Some(Arc::clone(&api) as Arc<dyn BraintrustApi>),
            log: Some(Arc::new(|_| {})),
            ..BraintrustReporterConfig::default()
        });
        let evaluations = vec![evaluation("weather")];
        reporter
            .on_run_start(&evaluations, &target())
            .await
            .unwrap();
        reporter
            .on_eval_complete(&result("weather", Vec::new()), None)
            .await
            .unwrap();
        reporter
            .on_run_complete(&EvalRunSummary {
                target: target(),
                results: vec![result("weather", Vec::new())],
                started_at: "2026-01-01T00:00:00.000Z".into(),
                completed_at: "2026-01-01T00:00:01.000Z".into(),
                passed: 1,
                failed: 0,
                scored: 0,
                skipped: 0,
                errored: 0,
            })
            .await
            .unwrap();

        assert_eq!(api.registered.lock().unwrap().len(), 1);
        assert_eq!(
            api.registered.lock().unwrap()[0].project.as_deref(),
            Some("weather")
        );
        assert_eq!(api.inserted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_eval_completing_before_the_run_starts_is_ignored() {
        let api = Arc::new(FakeApi::default());
        let reporter = Braintrust(BraintrustReporterConfig {
            client: Some(Arc::clone(&api) as Arc<dyn BraintrustApi>),
            log: Some(Arc::new(|_| {})),
            ..BraintrustReporterConfig::default()
        });
        reporter
            .on_eval_complete(&result("weather", Vec::new()), None)
            .await
            .unwrap();
        assert!(api.inserted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_missing_api_key_is_a_descriptive_error() {
        let api = HttpBraintrustApi {
            api_url: "http://unused".into(),
            api_key: None,
            http: reqwest::Client::new(),
        };
        let error = api
            .register_experiment(BraintrustInitOptions::default())
            .await
            .unwrap_err();
        assert!(error.starts_with("Braintrust reporting needs an API key"));
    }
}
