//! Internal control-flow signals raised by the eval context (`evals/control-flow.ts`).
//!
//! eve throws `EvalRequirementFailed` / `EvalSkipped`; Rust has no exceptions, so both are
//! variants of [`crate::types::EvalAbort`] returned through `?`. The constructors here keep
//! eve's names and messages so the diagnostics read the same.

use crate::types::EvalAbort;

/// Internal signal used to stop an eval after a recorded required assertion fails.
pub fn eval_requirement_failed() -> EvalAbort {
    EvalAbort::RequirementFailed
}

/// The message eve's `EvalRequirementFailed` carries.
pub const EVAL_REQUIREMENT_FAILED_MESSAGE: &str = "A required eval assertion failed.";

/// Internal signal used by `t.skip()` to produce a skipped verdict.
pub fn eval_skipped(reason: impl Into<String>) -> EvalAbort {
    EvalAbort::Skipped(reason.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requirement_failure_carries_eves_message() {
        let abort = eval_requirement_failed();
        assert!(matches!(abort, EvalAbort::RequirementFailed));
        assert_eq!(abort.to_string(), EVAL_REQUIREMENT_FAILED_MESSAGE);
    }

    #[test]
    fn skip_carries_its_reason() {
        let abort = eval_skipped("no credentials");
        assert!(matches!(&abort, EvalAbort::Skipped(reason) if reason == "no credentials"));
        assert_eq!(abort.to_string(), "no credentials");
    }
}
