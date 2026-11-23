//! The public invocation shape (`internal/invocation/agent-invocation.ts`).

use std::collections::BTreeMap;

use adam_protocol::ConnectionAuthorizationChallenge;
use adam_protocol::input::InputRequest;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// One pending connection authorization (`AgentInvocationAuthorizationRequest`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInvocationAuthorizationRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization: Option<ConnectionAuthorizationChallenge>,
    pub description: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
}

/// The public, JSON-RPC-shaped failure of a failed invocation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentInvocationError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<JsonValue>,
}

/// One durable invocation's current state (`AgentInvocation`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInvocation {
    pub invocation_id: String,
    /// ISO-8601 creation time of the invocation's workflow run.
    pub created_at: String,
    /// ISO-8601 time the run's retention ended, when it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(flatten)]
    pub state: AgentInvocationState,
}

/// The `status`-discriminated half of an [`AgentInvocation`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AgentInvocationState {
    Working {
        poll_after_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    InputRequired {
        input_requests: BTreeMap<String, InputRequest>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    AuthorizationRequired {
        /// Never empty.
        authorizations: Vec<AgentInvocationAuthorizationRequest>,
        poll_after_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    Completed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    Failed {
        error: AgentInvocationError,
    },
    Cancelled,
}

/// `AgentInvocationStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AgentInvocationStatus {
    Working,
    InputRequired,
    AuthorizationRequired,
    Completed,
    Failed,
    Cancelled,
}

impl AgentInvocationStatus {
    /// The wire name of this status.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::InputRequired => "input_required",
            Self::AuthorizationRequired => "authorization_required",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether this observation has settled. A later turn can change the invocation's state.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

impl AgentInvocation {
    pub fn status(&self) -> AgentInvocationStatus {
        match &self.state {
            AgentInvocationState::Working { .. } => AgentInvocationStatus::Working,
            AgentInvocationState::InputRequired { .. } => AgentInvocationStatus::InputRequired,
            AgentInvocationState::AuthorizationRequired { .. } => {
                AgentInvocationStatus::AuthorizationRequired
            }
            AgentInvocationState::Completed { .. } => AgentInvocationStatus::Completed,
            AgentInvocationState::Failed { .. } => AgentInvocationStatus::Failed,
            AgentInvocationState::Cancelled => AgentInvocationStatus::Cancelled,
        }
    }

    /// The (possibly partial) result carried by this state, if any.
    pub fn result(&self) -> Option<&JsonValue> {
        match &self.state {
            AgentInvocationState::Working { result, .. }
            | AgentInvocationState::InputRequired { result, .. }
            | AgentInvocationState::AuthorizationRequired { result, .. }
            | AgentInvocationState::Completed { result } => result.as_ref(),
            AgentInvocationState::Failed { .. } | AgentInvocationState::Cancelled => None,
        }
    }
}

/// Outcome of a state-changing invocation call (`AgentInvocationMutationResult`).
#[derive(Clone, Debug, PartialEq)]
pub enum AgentInvocationMutationResult {
    Success { invocation: AgentInvocation },
    Conflict { message: String },
    NotFound,
}
