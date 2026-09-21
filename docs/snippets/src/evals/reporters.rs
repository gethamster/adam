//! Snippets for `docs/evals/reporters.md`.

use adam_evals::runner::reporters::{
    Braintrust, BraintrustReporterConfig, Datadog, DatadogReporterConfig, EvalCompleteContext,
    EvalReporter,
};
use adam_evals::{
    Eval, EvalAbort, EvalAssertions, EvalContext, EvalResult, EvalRunSummary, Target,
};
use std::sync::Arc;

// `evals/evals.config.rs`: one `Braintrust()` instance covers the whole run.
adam::eval_config! {
    reporters: [Braintrust(BraintrustReporterConfig {
        project_name: Some("weather-agent".to_string()),
        ..Default::default()
    })],
}

/// Attach a reporter to a single eval instead, to scope a destination.
#[adam::eval(reporters: [Braintrust(BraintrustReporterConfig {
    project_name: Some("weather-agent".to_string()),
    ..Default::default()
})])]
async fn brooklyn_forecast(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("What is the weather in Brooklyn?").await?;
    t.succeeded();
    Ok(())
}

/// The Datadog reporter, with input recording enabled.
pub fn datadog_reporter() -> Arc<dyn EvalReporter> {
    Datadog(DatadogReporterConfig {
        project_name: Some("weather-agent".to_string()),
        record_inputs: true,
        ..Default::default()
    })
}

/// A minimal custom reporter implementing `EvalReporter` directly.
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

pub fn logging_reporter() -> Arc<dyn EvalReporter> {
    Arc::new(LoggingReporter)
}
