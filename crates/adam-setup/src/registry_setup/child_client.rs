//! Hands a driven setup's terminal result to its parent process instead of
//! printing it (eve `setup/registry-setup-client.ts`'s
//! `createRegistrySetupClient`).
//!
//! eve's client also swaps in a prompter that forwards every render call
//! (`intro`/`log`/`note`/`select`/...) to the parent over Node's
//! `child_process` IPC channel. adam has no such channel — `client.rs`'s
//! module doc explains why this crate does not speak the interactive half of
//! the protocol at all: a registry item's own setup program (which may not
//! even be linked against `adam-setup`) speaks the wire directly. What *is*
//! worth porting here is the one thing every non-interactive run already
//! produces on its own regardless of language: a terminal
//! completed/cancelled/blocked outcome. This module lets that outcome travel
//! as the wire's `result` message instead of the plain headless NDJSON event
//! [`crate::setup_answers::blocked_event_for`] would otherwise print.
//!
//! adapted: "disconnects the IPC channel after reporting a terminal outcome"
//! (adam has no `child_process` IPC channel to disconnect, per above);
//! "reports only the first terminal outcome" is structurally guaranteed
//! rather than explicitly guarded — `adam-cli`'s `bridge.rs`
//! (`integration_setup`) produces `outcome` as a single `Result` from one
//! `await`, matched into exactly one of completed/cancelled/failed and
//! reported once, so there is no stateful client object that could receive a
//! second terminal call the way eve's can.

use crate::env::Env;
use crate::error::SetupError;
use crate::registry_setup::protocol::{
    RegistrySetupCompletion, RegistrySetupError, RegistrySetupOutcome,
};
use crate::setup_answers::registry_blocker_for;

/// The env var eve's own process checks (`process.env.EVE_SETUP_PROTOCOL`) to
/// learn a parent wants this run's result instead of its own printed output.
pub const EVE_SETUP_PROTOCOL_ENV: &str = "EVE_SETUP_PROTOCOL";

/// Whether the current run should hand its terminal result to a parent
/// process instead of printing it (eve's `process.env.EVE_SETUP_PROTOCOL`
/// check inside `createRegistrySetupClient`).
#[must_use]
pub fn is_driven_by_parent_setup_process(env: &dyn Env) -> bool {
    env.var(EVE_SETUP_PROTOCOL_ENV).is_some()
}

/// The wire line a driven child sends its parent for `outcome` (the
/// registry-setup protocol's `{ type: "result", outcome }`; see
/// `client.rs`'s `parse_child_message` for the matching decode).
#[must_use]
pub fn registry_setup_result_line(outcome: &RegistrySetupOutcome) -> String {
    serde_json::json!({ "type": "result", "outcome": outcome }).to_string()
}

/// The outcome a completed integration setup reports to its parent (eve
/// `client.complete(result.completion)`).
#[must_use]
pub fn completed_outcome(completion: RegistrySetupCompletion) -> RegistrySetupOutcome {
    RegistrySetupOutcome::Completed { completion }
}

/// The outcome a cancelled integration setup reports to its parent (eve
/// `client.cancel()`).
#[must_use]
pub fn cancelled_outcome() -> RegistrySetupOutcome {
    RegistrySetupOutcome::Cancelled
}

/// The outcome a failed integration setup reports to its parent (eve
/// `client.fail(error)`): the three blockers a driver can act on become
/// `blocked`, everything else `failed`. Rust's `SetupError` carries no stack
/// trace the way eve's `Error.stack` does, so `details` stays empty.
#[must_use]
pub fn failed_outcome(error: &SetupError) -> RegistrySetupOutcome {
    match registry_blocker_for(error) {
        Some(blocker) => RegistrySetupOutcome::Blocked { blocker },
        None => RegistrySetupOutcome::Failed {
            error: RegistrySetupError {
                message: error.to_string(),
                details: Vec::new(),
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::{AnyQuestion, Question, SelectOption};
    use crate::env::MapEnv;

    #[test]
    fn is_driven_only_when_the_protocol_env_var_is_set() {
        assert!(!is_driven_by_parent_setup_process(&MapEnv::new()));
        assert!(is_driven_by_parent_setup_process(
            &MapEnv::new().with("EVE_SETUP_PROTOCOL", "2")
        ));
    }

    fn mode_question() -> AnyQuestion {
        AnyQuestion::Single(Question::select(
            "mode",
            "Mode?",
            vec![SelectOption::id_valued("portable", "Portable")],
        ))
    }

    /// Ports eve `integration-setup.test.ts` "leaves blocked event ownership
    /// to the parent setup process"'s outcome-shape half; the CLI wiring half
    /// is `adam-cli`'s `bridge.rs` tests. Also the outcome-shape half of
    /// `registry-setup-client.test.ts`'s "reports expected setup blockers
    /// separately from failures".
    #[test]
    fn a_required_question_with_no_answer_reports_as_blocked() {
        let error = SetupError::InteractionRequired(Box::new(mode_question()));
        let outcome = failed_outcome(&error);
        let line = registry_setup_result_line(&outcome);
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["type"], "result");
        assert_eq!(value["outcome"]["kind"], "blocked");
        assert_eq!(value["outcome"]["blocker"]["status"], "input_required");
        assert_eq!(value["outcome"]["blocker"]["question"]["key"], "mode");
    }

    #[test]
    fn an_unrecognized_error_reports_as_failed() {
        let outcome = failed_outcome(&SetupError::message("boom"));
        assert_eq!(
            outcome,
            RegistrySetupOutcome::Failed {
                error: RegistrySetupError {
                    message: "boom".to_string(),
                    details: Vec::new(),
                },
            }
        );
    }

    #[test]
    fn completion_and_cancellation_map_directly() {
        assert_eq!(cancelled_outcome(), RegistrySetupOutcome::Cancelled);
        let completion = RegistrySetupCompletion::default();
        assert_eq!(
            completed_outcome(completion.clone()),
            RegistrySetupOutcome::Completed { completion }
        );
    }
}
