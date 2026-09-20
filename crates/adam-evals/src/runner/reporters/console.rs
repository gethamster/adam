//! Prints eval progress and results (`evals/runner/reporters/console.ts`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::runner::reporters::assertion_diagnostics::{
    format_assertion_failure_detail_lines, format_assertion_failure_headline,
};
use crate::runner::reporters::types::{EvalCompleteContext, EvalReporter};
use crate::types::{
    AssertionResult, AssertionSeverity, Eval, EvalResult, EvalRunSummary, EvalVerdict, Target,
    TargetKind,
};

type LogSink = Arc<dyn Fn(String) + Send + Sync>;

/// Configuration for the console reporter. Every field is optional.
#[derive(Clone, Default)]
pub struct ConsoleReporterConfig {
    /// Sink for console log messages. Defaults to stdout.
    pub log: Option<LogSink>,
    /// Whether to log with colored output. Defaults to "when stdout is a terminal".
    pub color: Option<bool>,
}

impl std::fmt::Debug for ConsoleReporterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsoleReporterConfig")
            .field("color", &self.color)
            .finish_non_exhaustive()
    }
}

/// Creates a console reporter.
pub fn Console(config: ConsoleReporterConfig) -> Arc<dyn EvalReporter> {
    Arc::new(ConsoleReporter::new(config))
}

/// A console reporter that collects its output instead of printing, for tests and snapshots.
pub fn console_to_buffer(buffer: Arc<Mutex<Vec<String>>>) -> Arc<dyn EvalReporter> {
    Console(ConsoleReporterConfig {
        log: Some(Arc::new(move |line| {
            buffer.lock().unwrap_or_else(|e| e.into_inner()).push(line);
        })),
        color: Some(false),
    })
}

struct ConsoleReporter {
    log: LogSink,
    colors: Colors,
}

impl ConsoleReporter {
    fn new(config: ConsoleReporterConfig) -> Self {
        let color = config.color.unwrap_or_else(stdout_is_terminal);
        Self {
            log: config
                .log
                .unwrap_or_else(|| Arc::new(|line: String| println!("{line}"))),
            colors: Colors { enabled: color },
        }
    }

    fn verdict_icon(&self, verdict: EvalVerdict) -> String {
        match verdict {
            EvalVerdict::Passed => self.colors.green("✓"),
            EvalVerdict::Failed => self.colors.red("✗"),
            EvalVerdict::Scored => self.colors.yellow("○"),
            EvalVerdict::Skipped => self.colors.dim("–"),
        }
    }

    fn format_gate_count(&self, passed: usize, total: usize) -> String {
        let label = format!("gates {passed}/{total}");
        if passed == total {
            self.colors.green(&label)
        } else {
            self.colors.red(&label)
        }
    }

    fn format_score(&self, name: &str, score: f64) -> String {
        let rounded = (score * 100.0).round() as i64;
        let label = format!("{name}: {rounded}%");
        if score == 1.0 {
            self.colors.green(&label)
        } else if score == 0.0 {
            self.colors.red(&label)
        } else {
            self.colors.yellow(&label)
        }
    }

    fn aggregate_gates(&self, results: &[EvalResult]) -> (usize, usize, usize) {
        let mut passed = 0;
        let mut failed = 0;
        for result in results {
            for assertion in gates_of(result) {
                if assertion.passed {
                    passed += 1;
                } else {
                    failed += 1;
                }
            }
        }
        (passed, failed, passed + failed)
    }

    fn aggregate_scores(&self, results: &[EvalResult]) -> Vec<(String, f64, usize)> {
        // eve iterates insertion order; a BTreeMap keeps the output stable across runs, which
        // matters for the snapshot tests.
        let mut totals: BTreeMap<String, (f64, usize)> = BTreeMap::new();
        for result in results {
            for assertion in &result.assertions {
                if assertion.severity != AssertionSeverity::Soft {
                    continue;
                }
                let entry = totals.entry(assertion.name.clone()).or_insert((0.0, 0));
                entry.0 += assertion.score;
                entry.1 += 1;
            }
        }
        totals
            .into_iter()
            .map(|(name, (sum, count))| (name, sum / count as f64, count))
            .collect()
    }
}

#[async_trait]
impl EvalReporter for ConsoleReporter {
    async fn on_run_start(&self, evaluations: &[Eval], target: &Target) -> Result<(), String> {
        (self.log)(String::new());
        (self.log)(format!(
            "{} {}",
            self.colors.bold(&self.colors.cyan("EVALS")),
            self.colors.bold(&evaluations.len().to_string())
        ));
        let url = match target.kind {
            TargetKind::Local => self.colors.green(&target.url),
            TargetKind::Remote => self.colors.blue(&target.url),
        };
        (self.log)(format!("{} {url}", self.colors.dim("target")));
        (self.log)(String::new());
        Ok(())
    }

    async fn on_eval_complete(
        &self,
        result: &EvalResult,
        _context: Option<&EvalCompleteContext>,
    ) -> Result<(), String> {
        let gates: Vec<&AssertionResult> = result
            .assertions
            .iter()
            .filter(|assertion| assertion.severity == AssertionSeverity::Gate)
            .collect();
        let softs: Vec<&AssertionResult> = result
            .assertions
            .iter()
            .filter(|assertion| assertion.severity == AssertionSeverity::Soft)
            .collect();

        let icon = self.verdict_icon(result.verdict);
        let gate_text = if gates.is_empty() {
            String::new()
        } else {
            self.format_gate_count(gates.iter().filter(|gate| gate.passed).count(), gates.len())
        };
        let score_text = softs
            .iter()
            .map(|assertion| self.format_score(&assertion.name, assertion.score))
            .collect::<Vec<_>>()
            .join("  ");

        let line = [icon, self.colors.dim(&result.id), gate_text, score_text]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("  ");
        (self.log)(line);

        for assertion in &result.assertions {
            if assertion.passed {
                continue;
            }
            (self.log)(format!(
                "  {}",
                self.colors.red(&format!(
                    "✗ {}",
                    format_assertion_failure_headline(assertion)
                ))
            ));
            for detail in format_assertion_failure_detail_lines(assertion) {
                (self.log)(format!("    {}", self.colors.red(&detail)));
            }
        }

        if let Some(error) = &result.error {
            (self.log)(format!("  {}", self.colors.red(error)));
        }
        if let Some(reason) = &result.skip_reason {
            (self.log)(format!("  {}", self.colors.dim(reason)));
        }
        Ok(())
    }

    async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String> {
        (self.log)(String::new());

        let total = summary.results.len();
        let mut parts: Vec<String> = Vec::new();
        if summary.passed > 0 {
            parts.push(self.colors.green(&format!("{} passed", summary.passed)));
        }
        if summary.failed > 0 {
            parts.push(self.colors.red(&format!("{} failed", summary.failed)));
        }
        if summary.scored > 0 {
            parts.push(self.colors.yellow(&format!("{} scored", summary.scored)));
        }
        if summary.skipped > 0 {
            parts.push(self.colors.dim(&format!("{} skipped", summary.skipped)));
        }
        if parts.is_empty() {
            parts.push(self.colors.dim("0 evals"));
        }

        (self.log)(format!(
            "{} {} {}",
            self.colors.bold("Results:"),
            parts.join(", "),
            self.colors.dim(&format!("({total} total)"))
        ));

        let (gates_passed, gates_failed, gates_total) = self.aggregate_gates(&summary.results);
        if gates_total > 0 {
            let passed_text = self.colors.green(&format!("{gates_passed} passed"));
            let failed_text = if gates_failed > 0 {
                format!(", {}", self.colors.red(&format!("{gates_failed} failed")))
            } else {
                String::new()
            };
            (self.log)(format!(
                "{} {passed_text}{failed_text}",
                self.colors.bold("Gates:")
            ));
        }

        let score_aggregates = self.aggregate_scores(&summary.results);
        if !score_aggregates.is_empty() {
            (self.log)(String::new());
            for (name, avg, count) in score_aggregates {
                (self.log)(format!(
                    "  {} {}",
                    self.format_score(&name, avg),
                    self.colors.dim(&format!("({count} evals)"))
                ));
            }
        }

        let duration = compute_duration_ms(&summary.started_at, &summary.completed_at);
        (self.log)(String::new());
        (self.log)(
            self.colors
                .dim(&format!("Completed in {}", format_duration(duration))),
        );
        (self.log)(String::new());
        Ok(())
    }
}

fn gates_of(result: &EvalResult) -> impl Iterator<Item = &AssertionResult> {
    result
        .assertions
        .iter()
        .filter(|assertion| assertion.severity == AssertionSeverity::Gate)
}

fn stdout_is_terminal() -> bool {
    std::io::IsTerminal::is_terminal(&std::io::stdout())
}

/// eve's `computeDurationMs`; a malformed timestamp yields 0 rather than `NaN`.
pub fn compute_duration_ms(started_at: &str, completed_at: &str) -> i64 {
    let parse = |value: &str| {
        chrono::DateTime::parse_from_rfc3339(value)
            .ok()
            .map(|value| value.timestamp_millis())
    };
    match (parse(started_at), parse(completed_at)) {
        (Some(start), Some(end)) => end - start,
        _ => 0,
    }
}

/// eve's `formatDuration`.
pub fn format_duration(ms: i64) -> String {
    if ms < 1_000 {
        return format!("{ms}ms");
    }
    if ms < 60_000 {
        return format!("{:.1}s", ms as f64 / 1_000.0);
    }
    let minutes = ms / 60_000;
    let seconds = ((ms % 60_000) as f64 / 1_000.0).round() as i64;
    format!("{minutes}m {seconds}s")
}

/// The subset of `picocolors` the console reporter uses.
struct Colors {
    enabled: bool,
}

impl Colors {
    fn wrap(&self, code: &str, text: &str) -> String {
        if !self.enabled || text.is_empty() {
            return text.to_string();
        }
        format!("\u{1b}[{code}m{text}\u{1b}[0m")
    }
    fn bold(&self, text: &str) -> String {
        self.wrap("1", text)
    }
    fn dim(&self, text: &str) -> String {
        self.wrap("2", text)
    }
    fn red(&self, text: &str) -> String {
        self.wrap("31", text)
    }
    fn green(&self, text: &str) -> String {
        self.wrap("32", text)
    }
    fn yellow(&self, text: &str) -> String {
        self.wrap("33", text)
    }
    fn blue(&self, text: &str) -> String {
        self.wrap("34", text)
    }
    fn cyan(&self, text: &str) -> String {
        self.wrap("36", text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{EvalTaskResult, TargetCapabilities};

    fn target() -> Target {
        Target {
            kind: TargetKind::Local,
            url: "http://localhost:3000".into(),
            capabilities: TargetCapabilities::default(),
        }
    }

    fn result(id: &str, verdict: EvalVerdict, assertions: Vec<AssertionResult>) -> EvalResult {
        EvalResult {
            id: id.into(),
            result: EvalTaskResult::default(),
            assertions,
            verdict,
            error: None,
            skip_reason: None,
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:01.000Z".into(),
        }
    }

    fn assertion(
        name: &str,
        severity: AssertionSeverity,
        score: f64,
        passed: bool,
    ) -> AssertionResult {
        AssertionResult {
            name: name.into(),
            score,
            severity,
            threshold: None,
            passed,
            message: if passed { None } else { Some("because".into()) },
            metadata: None,
        }
    }

    fn buffer_reporter() -> (Arc<dyn EvalReporter>, Arc<Mutex<Vec<String>>>) {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        (console_to_buffer(Arc::clone(&buffer)), buffer)
    }

    fn lines(buffer: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
        buffer.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn the_run_header_names_the_target() {
        let (reporter, buffer) = buffer_reporter();
        reporter.on_run_start(&[], &target()).await.unwrap();
        assert_eq!(
            lines(&buffer),
            ["", "EVALS 0", "target http://localhost:3000", ""]
        );
    }

    #[tokio::test]
    async fn a_passing_eval_prints_its_gate_count() {
        let (reporter, buffer) = buffer_reporter();
        reporter
            .on_eval_complete(
                &result(
                    "weather",
                    EvalVerdict::Passed,
                    vec![assertion("succeeded", AssertionSeverity::Gate, 1.0, true)],
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(lines(&buffer), ["✓  weather  gates 1/1"]);
    }

    #[tokio::test]
    async fn a_failing_assertion_prints_its_headline() {
        let (reporter, buffer) = buffer_reporter();
        reporter
            .on_eval_complete(
                &result(
                    "weather",
                    EvalVerdict::Failed,
                    vec![assertion("succeeded", AssertionSeverity::Gate, 0.0, false)],
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            lines(&buffer),
            [
                "✗  weather  gates 0/1",
                "  ✗ succeeded (0% < 100%): because"
            ]
        );
    }

    #[tokio::test]
    async fn a_skipped_eval_prints_its_reason() {
        let (reporter, buffer) = buffer_reporter();
        let mut skipped = result("weather", EvalVerdict::Skipped, Vec::new());
        skipped.skip_reason = Some("no credentials".into());
        reporter.on_eval_complete(&skipped, None).await.unwrap();
        assert_eq!(lines(&buffer), ["–  weather", "  no credentials"]);
    }

    #[tokio::test]
    async fn the_run_footer_totals_verdicts_gates_and_scores() {
        let (reporter, buffer) = buffer_reporter();
        let summary = EvalRunSummary {
            target: target(),
            results: vec![
                result(
                    "a",
                    EvalVerdict::Passed,
                    vec![
                        assertion("succeeded", AssertionSeverity::Gate, 1.0, true),
                        assertion("similarity", AssertionSeverity::Soft, 0.5, true),
                    ],
                ),
                result(
                    "b",
                    EvalVerdict::Failed,
                    vec![
                        assertion("succeeded", AssertionSeverity::Gate, 0.0, false),
                        assertion("similarity", AssertionSeverity::Soft, 1.0, true),
                    ],
                ),
            ],
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:02.500Z".into(),
            passed: 1,
            failed: 1,
            scored: 0,
            skipped: 0,
            errored: 0,
        };
        reporter.on_run_complete(&summary).await.unwrap();
        assert_eq!(
            lines(&buffer),
            [
                "",
                "Results: 1 passed, 1 failed (2 total)",
                "Gates: 1 passed, 1 failed",
                "",
                "  similarity: 75% (2 evals)",
                "",
                "Completed in 2.5s",
                "",
            ]
        );
    }

    #[tokio::test]
    async fn an_empty_run_reports_zero_evals() {
        let (reporter, buffer) = buffer_reporter();
        reporter
            .on_run_complete(&EvalRunSummary {
                target: target(),
                results: Vec::new(),
                started_at: "2026-01-01T00:00:00.000Z".into(),
                completed_at: "2026-01-01T00:00:00.120Z".into(),
                passed: 0,
                failed: 0,
                scored: 0,
                skipped: 0,
                errored: 0,
            })
            .await
            .unwrap();
        assert!(lines(&buffer).contains(&"Results: 0 evals (0 total)".to_string()));
        assert!(lines(&buffer).contains(&"Completed in 120ms".to_string()));
    }

    #[test]
    fn durations_render_in_the_right_unit() {
        assert_eq!(format_duration(0), "0ms");
        assert_eq!(format_duration(999), "999ms");
        assert_eq!(format_duration(1_500), "1.5s");
        assert_eq!(format_duration(125_000), "2m 5s");
    }

    #[test]
    fn a_malformed_timestamp_measures_zero() {
        assert_eq!(compute_duration_ms("nope", "also nope"), 0);
    }

    #[test]
    fn colors_wrap_only_when_enabled() {
        let off = Colors { enabled: false };
        assert_eq!(off.red("x"), "x");
        let on = Colors { enabled: true };
        assert_eq!(on.red("x"), "\u{1b}[31mx\u{1b}[0m");
        assert_eq!(on.red(""), "");
    }
}
