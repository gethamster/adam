//! Stable agent-handle errors shared by HTTP producers and consumers (`protocol/agent-handle-error.ts`).

use serde::{Deserialize, Serialize};

/// JSON error returned when an agent-handle operation cannot be completed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentHandleErrorJson {
    pub code: String,
    pub error: String,
    pub ok: crate::False,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgentHandleError {
    pub code: &'static str,
    pub message: &'static str,
}

impl AgentHandleError {
    pub const SESSION_NOT_RESUMABLE: AgentHandleError = AgentHandleError {
        code: "SESSION_NOT_RESUMABLE",
        message: "Session is not active and cannot be resumed.",
    };

    pub fn to_json(&self) -> AgentHandleErrorJson {
        AgentHandleErrorJson {
            code: self.code.to_string(),
            error: self.message.to_string(),
            ok: crate::False,
        }
    }
}
