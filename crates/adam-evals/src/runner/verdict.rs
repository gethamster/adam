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

/// Ports of eve `evals/runner/verdict.test.ts` ("computeEvalVerdict") cases not already covered
/// above under adam names.
#[cfg(test)]
mod eve_ports {
    use super::*;

    fn failed_gate() -> AssertionResult {
        AssertionResult {
            name: "a".into(),
            score: 0.0,
            severity: AssertionSeverity::Gate,
            threshold: None,
            passed: false,
            message: None,
            metadata: None,
        }
    }

    #[test]
    fn fails_on_any_execution_error() {
        assert_eq!(
            compute_eval_verdict(Some("boom"), &[], None),
            EvalVerdict::Failed
        );
    }

    #[test]
    fn returns_skipped_when_an_eval_intentionally_skips_without_another_failure() {
        assert_eq!(
            compute_eval_verdict(None, &[], Some("unsupported target")),
            EvalVerdict::Skipped
        );
    }

    #[test]
    fn never_lets_an_explicit_skip_mask_errors_or_failed_gates() {
        assert_eq!(
            compute_eval_verdict(
                Some("ignored"),
                &[failed_gate()],
                Some("unsupported target")
            ),
            EvalVerdict::Failed
        );
        assert_eq!(
            compute_eval_verdict(None, &[failed_gate()], Some("unsupported target")),
            EvalVerdict::Failed
        );
    }
}
