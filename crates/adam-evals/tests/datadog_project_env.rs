//! 1:1 port of the one `evals/runner/reporters/datadog.test.ts` case that stubs the process
//! environment ("uses the dd-trace project environment variable by default").
//!
//! eve stubs `DD_LLMOBS_PROJECT_NAME` with `vi.stubEnv`. A process-env write is only safe when
//! nothing else in the process reads the environment concurrently, so the case lives in its own
//! test binary as its only test. The other ten cases are in
//! `src/runner/reporters/datadog_eve_ports.rs`.

use std::sync::{Arc, Mutex};

use adam_evals::runner::reporters::datadog::{
    Datadog, DatadogEvaluationMetric, DatadogExperiment, DatadogExperimentsClient,
    DatadogReporterConfig, DatadogSpan, DatadogSpanInput, DatadogStartExperimentOptions,
};
use adam_evals::types::{Eval, EvalDefinition, EvalInput, Target, TargetCapabilities, TargetKind};
use async_trait::async_trait;

#[derive(Default)]
struct Recording {
    experiments: Mutex<Vec<DatadogStartExperimentOptions>>,
}

#[async_trait]
impl DatadogExperimentsClient for Recording {
    async fn start_experiment(
        &self,
        options: DatadogStartExperimentOptions,
    ) -> Result<DatadogExperiment, String> {
        self.experiments.lock().unwrap().push(options);
        Ok(DatadogExperiment {
            experiment_id: "exp-1".into(),
            url: Some("https://dd.test/experiment".into()),
        })
    }

    async fn submit_span(
        &self,
        _experiment: &DatadogExperiment,
        _span: DatadogSpanInput,
    ) -> Result<DatadogSpan, String> {
        Ok(DatadogSpan::default())
    }

    async fn submit_evaluation_metrics(
        &self,
        _span: &DatadogSpan,
        _metrics: Vec<DatadogEvaluationMetric>,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn close_experiment(
        &self,
        _experiment: &DatadogExperiment,
        _status: &str,
        _error: Option<&str>,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn uses_the_dd_trace_project_environment_variable_by_default() {
    // SAFETY: this binary holds exactly one test, so no other thread reads the environment.
    unsafe { std::env::set_var("DD_LLMOBS_PROJECT_NAME", "environment-project") };
    let client = Arc::new(Recording::default());
    let reporter = Datadog(DatadogReporterConfig {
        project_name: None,
        client: Some(client.clone() as Arc<dyn DatadogExperimentsClient>),
        log: Some(Arc::new(|_| {})),
        ..DatadogReporterConfig::default()
    });
    let evaluation = Eval {
        id: "eval-1".into(),
        definition: EvalDefinition {
            input: EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) }))),
        },
    };
    let target = Target {
        kind: TargetKind::Local,
        url: "http://127.0.0.1:3000".into(),
        capabilities: TargetCapabilities { dev_routes: true },
    };

    let started = reporter.on_run_start(&[evaluation], &target).await;
    // SAFETY: as above.
    unsafe { std::env::remove_var("DD_LLMOBS_PROJECT_NAME") };

    started.expect("run start");
    let experiments = client.experiments.lock().unwrap();
    assert_eq!(experiments.len(), 1);
    assert_eq!(
        experiments[0].project_name.as_deref(),
        Some("environment-project")
    );
}
