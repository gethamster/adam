//! Computes the per-eval verdict (`evals/runner/verdict.ts`).

use crate::types::{AssertionResult, AssertionSeverity, EvalVerdict};

/// Computes the per-eval verdict from the execution outcome and recorded assertions.
///
/// An execution error or a failed gate assertion is a hard failure; a below-threshold soft
/// assertion at worst demotes the eval to `Scored` (which `--strict` later promotes to a failing
/// exit code). Soft assertions without a threshold are tracked-only and never demote the
/// verdict.
pub fn compute_eval_verdict(
    error: Option<&str>,
    assertions: &[AssertionResult],
    skip_reason: Option<&str>,
) -> EvalVerdict {
    if error.is_some() {
        return EvalVerdict::Failed;
    }

    let mut demoted = false;
    for assertion in assertions {
        if assertion.passed {
            continue;
        }
        if assertion.severity == AssertionSeverity::Gate {
            return EvalVerdict::Failed;
        }
        demoted = true;
    }

    if skip_reason.is_some() {
        return EvalVerdict::Skipped;
    }
    if demoted {
        EvalVerdict::Scored
    } else {
        EvalVerdict::Passed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assertion(severity: AssertionSeverity, passed: bool) -> AssertionResult {
        AssertionResult {
            name: "a".into(),
            score: if passed { 1.0 } else { 0.0 },
            severity,
            threshold: None,
            passed,
            message: None,
            metadata: None,
        }
    }

    #[test]
    fn no_assertions_and_no_error_passes() {
        assert_eq!(compute_eval_verdict(None, &[], None), EvalVerdict::Passed);
    }

    #[test]
    fn an_execution_error_fails_even_with_passing_assertions() {
        assert_eq!(
            compute_eval_verdict(
                Some("boom"),
                &[assertion(AssertionSeverity::Gate, true)],
                None
            ),
            EvalVerdict::Failed
        );
    }

    #[test]
    fn a_failed_gate_fails() {
        assert_eq!(
            compute_eval_verdict(None, &[assertion(AssertionSeverity::Gate, false)], None),
            EvalVerdict::Failed
        );
    }

    #[test]
    fn a_failed_soft_threshold_scores() {
        assert_eq!(
            compute_eval_verdict(None, &[assertion(AssertionSeverity::Soft, false)], None),
            EvalVerdict::Scored
        );
    }

    #[test]
    fn a_skip_reason_wins_over_a_demotion_but_not_over_a_gate() {
        assert_eq!(
            compute_eval_verdict(None, &[], Some("no credentials")),
            EvalVerdict::Skipped
        );
        assert_eq!(
            compute_eval_verdict(
                None,
                &[assertion(AssertionSeverity::Soft, false)],
                Some("no credentials")
            ),
            EvalVerdict::Skipped
        );
        assert_eq!(
            compute_eval_verdict(
                None,
                &[assertion(AssertionSeverity::Gate, false)],
                Some("no credentials")
            ),
            EvalVerdict::Failed
        );
    }
}
