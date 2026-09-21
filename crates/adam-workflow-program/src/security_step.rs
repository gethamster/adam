//! Replay-stable signing material for one program run
//! (`execution/dynamic-workflow/security-step.ts`).

use crate::schema::WorkflowProgramContinuationSecurity;

/// One year, eve's `WORKFLOW_PROGRAM_CONTINUATION_MAX_AGE_MS`.
pub const WORKFLOW_PROGRAM_CONTINUATION_MAX_AGE_MS: u64 = 365 * 24 * 60 * 60 * 1000;

/// Creates signing material without exposing it to generated code.
///
/// eve runs this inside a `"use step"` so a replayed run reuses the recorded key. adam's
/// continuations never leave the process that made them — they live for one `run_js_program`
/// call — so the key is minted per run and a replayed durable body simply mints a new one.
pub fn create_workflow_program_continuation_security() -> WorkflowProgramContinuationSecurity {
    use base64::Engine as _;
    use rand::RngCore as _;

    let mut key = [0u8; 32];
    rand::rng().fill_bytes(&mut key);
    WorkflowProgramContinuationSecurity {
        max_age_ms: Some(WORKFLOW_PROGRAM_CONTINUATION_MAX_AGE_MS),
        signing_key: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mints_a_fresh_key_per_run() {
        let first = create_workflow_program_continuation_security();
        let second = create_workflow_program_continuation_security();
        assert_ne!(first.signing_key, second.signing_key);
        assert_eq!(
            first.max_age_ms,
            Some(WORKFLOW_PROGRAM_CONTINUATION_MAX_AGE_MS)
        );
        assert!(first.signing_key.len() >= 42);
    }
}
