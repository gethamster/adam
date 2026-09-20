//! Writes one JUnit XML testsuite for an eval run (`evals/runner/reporters/junit.ts`).

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use quick_xml::escape::escape;

use crate::diagnostics::truncate_diagnostic;
use crate::runner::reporters::assertion_diagnostics::format_assertion_failure_headline;
use crate::runner::reporters::types::{EvalCompleteContext, EvalReporter};
use crate::types::{Eval, EvalResult, EvalRunSummary, EvalVerdict, Target, json_map};
use adam_protocol::JsonValue;

#[derive(Clone, Debug)]
pub struct JUnitReporterConfig {
    pub file_path: PathBuf,
    pub suite_name: Option<String>,
}

impl JUnitReporterConfig {
    pub fn new(file_path: impl Into<PathBuf>) -> Self {
        Self {
            file_path: file_path.into(),
            suite_name: None,
        }
    }
}

/// Creates a reporter that writes one JUnit XML testsuite for an eval run. Each eval becomes one
/// `<testcase>` named by its path-derived id.
pub fn JUnit(config: JUnitReporterConfig) -> Arc<dyn EvalReporter> {
    Arc::new(JUnitReporter { config })
}

struct JUnitReporter {
    config: JUnitReporterConfig,
}

#[async_trait]
impl EvalReporter for JUnitReporter {
    async fn on_run_start(&self, _evaluations: &[Eval], _target: &Target) -> Result<(), String> {
        // Nothing to initialize.
        Ok(())
    }

    async fn on_eval_complete(
        &self,
        _result: &EvalResult,
        _context: Option<&EvalCompleteContext>,
    ) -> Result<(), String> {
        // The file is written once on completion so the suite has final counters.
        Ok(())
    }

    async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String> {
        let xml = render_junit(summary, self.config.suite_name.as_deref());
        if let Some(parent) = self.config.file_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|error| error.to_string())?;
        }
        tokio::fs::write(&self.config.file_path, xml)
            .await
            .map_err(|error| error.to_string())
    }
}

/// Renders the whole suite. Exposed for snapshot tests.
pub fn render_junit(summary: &EvalRunSummary, suite_name: Option<&str>) -> String {
    let failures = summary.failed + summary.scored;
    let mut lines = vec![
        r#"<?xml version="1.0" encoding="UTF-8"?>"#.to_string(),
        format!(
            r#"<testsuite name="{}" tests="{}" failures="{failures}" skipped="{}" time="{}">"#,
            escape_xml(suite_name.unwrap_or("adam evals")),
            summary.results.len(),
            summary.skipped,
            format_seconds(duration_seconds(&summary.started_at, &summary.completed_at)),
        ),
    ];
    lines.extend(summary.results.iter().map(render_test_case));
    lines.push("</testsuite>".to_string());
    lines.push(String::new());
    lines.join("\n")
}

fn render_test_case(result: &EvalResult) -> String {
    let attrs = format!(
        r#"classname="adam.eval" name="{}" time="{}""#,
        escape_xml(&result.id),
        format_seconds(duration_seconds(&result.started_at, &result.completed_at))
    );

    match result.verdict {
        EvalVerdict::Passed => format!("  <testcase {attrs}/>"),
        EvalVerdict::Skipped => [
            format!("  <testcase {attrs}>"),
            format!(
                r#"    <skipped message="{}"/>"#,
                escape_xml(result.skip_reason.as_deref().unwrap_or("skipped"))
            ),
            "  </testcase>".to_string(),
        ]
        .join("\n"),
        _ => {
            let message = failure_message(result);
            let detail = serde_json::to_string_pretty(&build_failure_detail(result))
                .unwrap_or_else(|_| "{}".to_string());
            [
                format!("  <testcase {attrs}>"),
                format!(
                    r#"    <failure message="{}">{}</failure>"#,
                    escape_xml(&message),
                    escape_xml(&detail)
                ),
                "  </testcase>".to_string(),
            ]
            .join("\n")
        }
    }
}

/// Compact failure payload for the XML body. Full event streams stay in the `.adam/evals/`
/// artifacts; CI annotations only need the verdict and why.
fn build_failure_detail(result: &EvalResult) -> JsonValue {
    JsonValue::Object(json_map([
        (
            "verdict".into(),
            JsonValue::String(result.verdict.to_string()),
        ),
        (
            "error".into(),
            match &result.error {
                None => JsonValue::Null,
                Some(error) => JsonValue::String(error.clone()),
            },
        ),
        (
            "assertions".into(),
            serde_json::to_value(&result.assertions).unwrap_or(JsonValue::Null),
        ),
        (
            "logs".into(),
            JsonValue::Array(
                result
                    .result
                    .logs
                    .iter()
                    .map(|line| JsonValue::String(line.clone()))
                    .collect(),
            ),
        ),
    ]))
}

fn failure_message(result: &EvalResult) -> String {
    if let Some(error) = &result.error {
        return error.clone();
    }
    let failed: Vec<String> = result
        .assertions
        .iter()
        .filter(|assertion| !assertion.passed)
        .map(format_assertion_failure_headline)
        .collect();
    if !failed.is_empty() {
        return truncate_diagnostic(&failed.join("; "), 1_000);
    }
    if result.verdict == EvalVerdict::Scored {
        return "score below threshold".to_string();
    }
    result.verdict.to_string()
}

fn duration_seconds(started_at: &str, completed_at: &str) -> f64 {
    let ms = crate::runner::reporters::console::compute_duration_ms(started_at, completed_at);
    (ms as f64 / 1_000.0).max(0.0)
}

fn format_seconds(seconds: f64) -> String {
    format!("{seconds:.3}")
}

/// eve escapes `& " ' < >`; `quick_xml` escapes the same set plus the characters XML forbids.
fn escape_xml(value: &str) -> String {
    escape(value).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        AssertionResult, AssertionSeverity, EvalTaskResult, TargetCapabilities, TargetKind,
    };

    fn result(id: &str, verdict: EvalVerdict) -> EvalResult {
        EvalResult {
            id: id.into(),
            result: EvalTaskResult::default(),
            assertions: Vec::new(),
            verdict,
            error: None,
            skip_reason: None,
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:01.250Z".into(),
        }
    }

    fn summary(results: Vec<EvalResult>) -> EvalRunSummary {
        let failed = results
            .iter()
            .filter(|r| r.verdict == EvalVerdict::Failed)
            .count();
        let skipped = results
            .iter()
            .filter(|r| r.verdict == EvalVerdict::Skipped)
            .count();
        EvalRunSummary {
            target: Target {
                kind: TargetKind::Local,
                url: "http://eval.test".into(),
                capabilities: TargetCapabilities::default(),
            },
            results,
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:03.000Z".into(),
            passed: 0,
            failed,
            scored: 0,
            skipped,
            errored: 0,
        }
    }

    #[test]
    fn a_passing_eval_is_a_self_closing_testcase() {
        let xml = render_junit(&summary(vec![result("weather", EvalVerdict::Passed)]), None);
        assert!(xml.contains(r#"  <testcase classname="adam.eval" name="weather" time="1.250"/>"#));
        assert!(xml.contains(
            r#"<testsuite name="adam evals" tests="1" failures="0" skipped="0" time="3.000">"#
        ));
        assert!(xml.ends_with("</testsuite>\n"));
    }

    #[test]
    fn a_skipped_eval_carries_its_reason() {
        let mut skipped = result("weather", EvalVerdict::Skipped);
        skipped.skip_reason = Some("no credentials".into());
        let xml = render_junit(&summary(vec![skipped]), None);
        assert!(xml.contains(r#"<skipped message="no credentials"/>"#));
        assert!(xml.contains(r#"skipped="1""#));
    }

    #[test]
    fn a_failed_eval_carries_its_assertion_headlines() {
        let mut failed = result("weather", EvalVerdict::Failed);
        failed.assertions = vec![AssertionResult {
            name: "succeeded".into(),
            score: 0.0,
            severity: AssertionSeverity::Gate,
            threshold: None,
            passed: false,
            message: Some("run failed".into()),
            metadata: None,
        }];
        let xml = render_junit(&summary(vec![failed]), None);
        assert!(xml.contains(r#"<failure message="succeeded (0% &lt; 100%): run failed">"#));
        assert!(xml.contains("&quot;verdict&quot;: &quot;failed&quot;"));
    }

    #[test]
    fn an_execution_error_is_the_failure_message() {
        let mut failed = result("weather", EvalVerdict::Failed);
        failed.error = Some("boom & <crash>".into());
        let xml = render_junit(&summary(vec![failed]), None);
        assert!(xml.contains(r#"message="boom &amp; &lt;crash&gt;""#));
    }

    #[test]
    fn a_scored_eval_without_a_failing_assertion_says_so() {
        let scored = result("weather", EvalVerdict::Scored);
        assert_eq!(failure_message(&scored), "score below threshold");
    }

    #[test]
    fn the_suite_name_is_configurable_and_escaped() {
        let xml = render_junit(&summary(Vec::new()), Some("my \"suite\""));
        assert!(xml.contains(r#"<testsuite name="my &quot;suite&quot;""#));
    }

    #[tokio::test]
    async fn writes_the_file_creating_its_directory() {
        let dir = std::env::temp_dir().join(format!("adam-evals-junit-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        let path = dir.join("nested/report.xml");
        let reporter = JUnit(JUnitReporterConfig::new(&path));
        reporter
            .on_run_complete(&summary(vec![result("weather", EvalVerdict::Passed)]))
            .await
            .unwrap();
        let xml = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(xml.starts_with(r#"<?xml version="1.0" encoding="UTF-8"?>"#));
        tokio::fs::remove_dir_all(&dir).await.unwrap();
    }
}
