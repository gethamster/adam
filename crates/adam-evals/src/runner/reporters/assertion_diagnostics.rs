//! Formats an assertion failure for the console and JUnit reporters
//! (`evals/runner/reporters/assertion-diagnostics.ts`).

use crate::diagnostics::truncate_diagnostic;
use crate::types::{AssertionResult, AssertionSeverity};

const MAX_DETAIL_LINE_LENGTH: usize = 240;
const MAX_DETAIL_LINES: usize = 4;

/// The one-line headline for a failing assertion.
pub fn format_assertion_failure_headline(assertion: &AssertionResult) -> String {
    let threshold = assertion.threshold.or(match assertion.severity {
        AssertionSeverity::Gate => Some(1.0),
        AssertionSeverity::Soft => None,
    });
    let comparison = match threshold {
        None => String::new(),
        Some(threshold) => format!(
            " ({} < {})",
            format_percent(assertion.score),
            format_percent(threshold)
        ),
    };
    let detail = match assertion
        .message
        .as_deref()
        .and_then(|message| message.split('\n').next())
    {
        None => String::new(),
        Some(headline) => format!(
            ": {}",
            truncate_diagnostic(headline, MAX_DETAIL_LINE_LENGTH)
        ),
    };
    format!("{}{comparison}{detail}", assertion.name)
}

/// The indented detail lines that follow the headline, bounded in count and width.
pub fn format_assertion_failure_detail_lines(assertion: &AssertionResult) -> Vec<String> {
    let lines: Vec<&str> = match assertion.message.as_deref() {
        None => Vec::new(),
        Some(message) => message.split('\n').skip(1).collect(),
    };
    let mut visible: Vec<String> = lines
        .iter()
        .take(MAX_DETAIL_LINES)
        .map(|line| truncate_diagnostic(line, MAX_DETAIL_LINE_LENGTH))
        .collect();
    if lines.len() > MAX_DETAIL_LINES {
        visible.push("…".to_string());
    }
    visible
}

fn format_percent(score: f64) -> String {
    format!("{}%", (score * 100.0).round() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assertion(severity: AssertionSeverity, message: Option<&str>) -> AssertionResult {
        AssertionResult {
            name: "calledTool(x)".into(),
            score: 0.0,
            severity,
            threshold: None,
            passed: false,
            message: message.map(str::to_string),
            metadata: None,
        }
    }

    #[test]
    fn a_gate_headline_compares_against_one_hundred_percent() {
        assert_eq!(
            format_assertion_failure_headline(&assertion(AssertionSeverity::Gate, Some("nope"))),
            "calledTool(x) (0% < 100%): nope"
        );
    }

    #[test]
    fn a_tracked_soft_assertion_has_no_comparison() {
        assert_eq!(
            format_assertion_failure_headline(&assertion(AssertionSeverity::Soft, None)),
            "calledTool(x)"
        );
    }

    #[test]
    fn a_soft_threshold_shows_its_bar() {
        let mut result = assertion(AssertionSeverity::Soft, None);
        result.score = 0.4;
        result.threshold = Some(0.8);
        assert_eq!(
            format_assertion_failure_headline(&result),
            "calledTool(x) (40% < 80%)"
        );
    }

    #[test]
    fn only_the_first_line_goes_in_the_headline() {
        assert_eq!(
            format_assertion_failure_headline(&assertion(
                AssertionSeverity::Gate,
                Some("first\nsecond")
            )),
            "calledTool(x) (0% < 100%): first"
        );
    }

    #[test]
    fn detail_lines_are_bounded_and_elided() {
        let message = format!("head\n{}", ["a", "b", "c", "d", "e"].join("\n"));
        let lines = format_assertion_failure_detail_lines(&assertion(
            AssertionSeverity::Gate,
            Some(&message),
        ));
        assert_eq!(lines, ["a", "b", "c", "d", "…"]);
    }

    #[test]
    fn no_message_means_no_detail_lines() {
        assert!(
            format_assertion_failure_detail_lines(&assertion(AssertionSeverity::Gate, None))
                .is_empty()
        );
    }
}
