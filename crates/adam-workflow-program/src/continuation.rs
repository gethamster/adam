//! The authenticated continuation a parked program hands back.
//!
//! eve gets this from `@ai-sdk/code-mode`: an interrupt carries a `continuation` holding every
//! pending interruption and every resolution recorded so far, signed with the run's
//! `continuationSecurity.signingKey` so generated code can neither forge nor edit it. adam
//! reproduces the same shape and the same signature check; the JavaScript itself never sees a
//! continuation, only the host does.

use adam_protocol::JsonValue;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::error::ProgramError;
use crate::schema::{WorkflowProgramCallInterrupt, WorkflowProgramContinuationSecurity};

/// The `type` discriminator every sandbox interrupt carries.
pub const WORKFLOW_SANDBOX_INTERRUPT_TYPE: &str = "code-mode-interrupt";

/// How one parked bridge request was settled by the host.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", tag = "status")]
pub enum WorkflowSandboxResolution {
    /// The host produced a value the program should receive.
    Completed { output: JsonValue },
    /// The host failed; the program sees a thrown `Error` with this message.
    Failed { error: String },
}

/// One bridge request the program is still waiting on.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowSandboxPendingInterruption {
    pub input: JsonValue,
    pub interrupt_id: String,
    pub payload: WorkflowProgramCallInterrupt,
    pub run_interruption_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
}

/// One recorded resolution inside a continuation.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowSandboxResolutionRecord {
    pub resolution: WorkflowSandboxResolution,
    pub run_interruption_id: String,
}

/// Signature material proving the host, not the program, produced this continuation.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowSandboxContinuationAuth {
    pub issued_at_ms: u64,
    pub signature: String,
}

/// Everything needed to replay a parked program.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowSandboxContinuation {
    pub auth: WorkflowSandboxContinuationAuth,
    pub js: String,
    pub outer_tool_call_id: String,
    pub pending_interruptions: Vec<WorkflowSandboxPendingInterruption>,
    pub resolutions: Vec<WorkflowSandboxResolutionRecord>,
}

/// One parked bridge call, as the host sees it.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowSandboxInterrupt {
    pub continuation: WorkflowSandboxContinuation,
    pub input: JsonValue,
    pub interrupt_id: String,
    pub outer_tool_call_id: String,
    pub payload: WorkflowProgramCallInterrupt,
    pub tool_call_id: String,
    pub tool_name: String,
    #[serde(rename = "type")]
    pub interrupt_type: String,
}

impl WorkflowSandboxContinuation {
    /// Signs `self` in place with the run's key.
    pub fn sign(&mut self, security: &WorkflowProgramContinuationSecurity, issued_at_ms: u64) {
        self.auth = WorkflowSandboxContinuationAuth {
            issued_at_ms,
            signature: String::new(),
        };
        self.auth.signature = continuation_signature(self, &security.signing_key);
    }

    /// Rejects a continuation whose contents no longer match its signature.
    pub fn verify(
        &self,
        security: &WorkflowProgramContinuationSecurity,
        now_ms: Option<u64>,
    ) -> Result<(), ProgramError> {
        let mut probe = self.clone();
        let presented = std::mem::take(&mut probe.auth.signature);
        let expected = continuation_signature(&probe, &security.signing_key);
        if !constant_time_eq(presented.as_bytes(), expected.as_bytes()) {
            return Err(ProgramError::message(
                "Workflow program continuation failed its authenticity check.",
            ));
        }
        if let (Some(max_age_ms), Some(now_ms)) = (security.max_age_ms, now_ms)
            && now_ms.saturating_sub(self.auth.issued_at_ms) > max_age_ms
        {
            return Err(ProgramError::message(
                "Workflow program continuation has expired.",
            ));
        }
        Ok(())
    }

    /// Resolutions keyed by the request they settle.
    pub fn resolution_for(&self, run_interruption_id: &str) -> Option<&WorkflowSandboxResolution> {
        self.resolutions
            .iter()
            .find(|record| record.run_interruption_id == run_interruption_id)
            .map(|record| &record.resolution)
    }
}

fn continuation_signature(continuation: &WorkflowSandboxContinuation, signing_key: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(signing_key.as_bytes())
        .expect("HMAC accepts a key of any length");
    mac.update(
        serde_json::to_string(continuation)
            .unwrap_or_default()
            .as_bytes(),
    );
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

/// Reconstructs every unresolved interruption from the authenticated continuation
/// (`getWorkflowSandboxPendingInterrupts`).
pub fn get_workflow_sandbox_pending_interrupts(
    interrupt: &WorkflowSandboxInterrupt,
) -> Vec<WorkflowSandboxInterrupt> {
    let continuation = &interrupt.continuation;
    let resolved: Vec<&str> = continuation
        .resolutions
        .iter()
        .map(|resolution| resolution.run_interruption_id.as_str())
        .collect();
    continuation
        .pending_interruptions
        .iter()
        .filter(|pending| !resolved.contains(&pending.run_interruption_id.as_str()))
        .map(|pending| WorkflowSandboxInterrupt {
            continuation: continuation.clone(),
            input: pending.input.clone(),
            interrupt_id: pending.interrupt_id.clone(),
            outer_tool_call_id: continuation.outer_tool_call_id.clone(),
            payload: pending.payload.clone(),
            tool_call_id: pending.tool_call_id.clone(),
            tool_name: pending.tool_name.clone(),
            interrupt_type: WORKFLOW_SANDBOX_INTERRUPT_TYPE.to_string(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND;

    fn security() -> WorkflowProgramContinuationSecurity {
        WorkflowProgramContinuationSecurity {
            max_age_ms: Some(60_000),
            signing_key: "workflow-program-test-signing-key".to_string(),
        }
    }

    fn pending(id: &str) -> WorkflowSandboxPendingInterruption {
        WorkflowSandboxPendingInterruption {
            input: serde_json::json!({ "input": { "message": "x" }, "target": "researcher" }),
            interrupt_id: format!("interrupt-{id}"),
            payload: WorkflowProgramCallInterrupt {
                kind: WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND.to_string(),
                task: None,
                tool_input: serde_json::json!({ "input": { "message": "x" }, "target": "researcher" }),
                tool_name: "agent".to_string(),
            },
            run_interruption_id: id.to_string(),
            tool_call_id: format!("call-{id}"),
            tool_name: "agent".to_string(),
        }
    }

    fn continuation() -> WorkflowSandboxContinuation {
        let mut continuation = WorkflowSandboxContinuation {
            auth: WorkflowSandboxContinuationAuth {
                issued_at_ms: 0,
                signature: String::new(),
            },
            js: "return 1".to_string(),
            outer_tool_call_id: "outer".to_string(),
            pending_interruptions: vec![pending("a"), pending("b")],
            resolutions: vec![WorkflowSandboxResolutionRecord {
                resolution: WorkflowSandboxResolution::Completed {
                    output: JsonValue::from("A"),
                },
                run_interruption_id: "a".to_string(),
            }],
        };
        continuation.sign(&security(), 0);
        continuation
    }

    #[test]
    fn signed_continuations_round_trip_and_reject_tampering() {
        let continuation = continuation();
        continuation.verify(&security(), Some(1_000)).unwrap();

        let mut tampered = continuation.clone();
        tampered.auth.signature.push('x');
        assert!(tampered.verify(&security(), None).is_err());

        let mut edited = continuation.clone();
        edited.pending_interruptions.push(pending("c"));
        assert!(edited.verify(&security(), None).is_err());

        assert!(continuation.verify(&security(), Some(120_000)).is_err());
    }

    #[test]
    fn pending_interrupts_exclude_resolved_requests() {
        let continuation = continuation();
        let interrupt = WorkflowSandboxInterrupt {
            input: continuation.pending_interruptions[0].input.clone(),
            interrupt_id: continuation.pending_interruptions[0].interrupt_id.clone(),
            outer_tool_call_id: continuation.outer_tool_call_id.clone(),
            payload: continuation.pending_interruptions[0].payload.clone(),
            tool_call_id: continuation.pending_interruptions[0].tool_call_id.clone(),
            tool_name: "agent".to_string(),
            interrupt_type: WORKFLOW_SANDBOX_INTERRUPT_TYPE.to_string(),
            continuation,
        };
        let pending = get_workflow_sandbox_pending_interrupts(&interrupt);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].interrupt_id, "interrupt-b");
    }
}
