//! Delegated child turn outcomes (`shared/agent-turn-outcome.ts`).

use serde::{Deserialize, Serialize};

use crate::json::JsonValue;
use crate::token_usage::TokenUsage;

/// What one delegated child turn produced, independent of whether the child session survived it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum AgentTurnResult {
    Succeeded { output: JsonValue },
    Failed { error: JsonValue },
    Cancelled,
}

/// How one delegated child turn settled.
///
/// `parked` means the child session survived the turn and can accept another delivery;
/// `terminal` means the child session ended with this turn. `usage_delta` is the usage this turn
/// added to the child's session subtree.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum AgentTurnOutcome {
    Parked {
        result: AgentTurnResult,
        #[serde(rename = "usageDelta")]
        usage_delta: TokenUsage,
    },
    Terminal {
        result: AgentTurnResult,
        #[serde(rename = "usageDelta")]
        usage_delta: TokenUsage,
    },
}

impl AgentTurnOutcome {
    pub fn result(&self) -> &AgentTurnResult {
        match self {
            AgentTurnOutcome::Parked { result, .. } | AgentTurnOutcome::Terminal { result, .. } => {
                result
            }
        }
    }
    pub fn usage_delta(&self) -> &TokenUsage {
        match self {
            AgentTurnOutcome::Parked { usage_delta, .. }
            | AgentTurnOutcome::Terminal { usage_delta, .. } => usage_delta,
        }
    }
    pub fn is_terminal(&self) -> bool {
        matches!(self, AgentTurnOutcome::Terminal { .. })
    }
}
