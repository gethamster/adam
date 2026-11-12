//! Parent-issued local invocation allowances. Public channel constructors never mint these.

use serde::{Deserialize, Serialize};

use crate::RunSessionLimits;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalInvocationIdentity {
    pub parent_session_id: String,
    pub child_session_id: String,
    pub operation_id: String,
    pub owner_id: String,
    pub node_id: String,
    pub request_fingerprint: String,
    pub call_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalInvocationAllowance {
    #[serde(flatten)]
    pub identity: LocalInvocationIdentity,
    pub generation: u64,
    pub limits: RunSessionLimits,
}

/// A reference to an actual committed child checkpoint, never a claim of usage or authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalAllowanceCheckpoint {
    pub parent_session_id: String,
    pub child_session_id: String,
    pub operation_id: String,
    pub sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum LocalAllowanceDelivery {
    Grant {
        allowance: LocalInvocationAllowance,
    },
    Checkpoint {
        checkpoint: LocalAllowanceCheckpoint,
    },
}
