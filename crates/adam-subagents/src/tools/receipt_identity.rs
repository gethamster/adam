//! The one deterministic identity shared by subagent receipts and dispatch
//! (`execution/tools/subagent/receipt-identity.ts`, `execution/dispatch-start-operation.ts`).

use adam_harness::handles::operation_id::derive_agent_operation_id;
use adam_harness::handles::store::{AgentIdentity, AgentOperation, derive_agent_id};

/// Identity plus start operation minted before the child exists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartOperationMint {
    pub identity: AgentIdentity,
    pub operation: AgentOperation,
}

impl StartOperationMint {
    pub fn operation_id(&self) -> &str {
        self.operation.id()
    }
}

/// Mints deterministic parent-controlled ownership data before the child exists, so durable step
/// replays derive the same handle record.
pub fn mint_start_operation(
    call_id: &str,
    name: &str,
    node_id: &str,
    parent_session_id: &str,
    parent_turn_id: &str,
) -> StartOperationMint {
    let operation_id = derive_agent_operation_id(call_id, parent_session_id, parent_turn_id);
    StartOperationMint {
        identity: AgentIdentity {
            id: derive_agent_id(name, &operation_id),
            name: name.to_string(),
            node_id: node_id.to_string(),
        },
        operation: AgentOperation::Start {
            id: operation_id,
            call_id: call_id.to_string(),
            parent_turn_id: parent_turn_id.to_string(),
        },
    }
}

/// Derives the one deterministic identity shared by subagent receipts and dispatch.
pub fn create_subagent_receipt_identity(
    call_id: &str,
    parent_session_id: &str,
    parent_turn_id: &str,
    subagent_name: &str,
    node_id: &str,
) -> StartOperationMint {
    mint_start_operation(
        call_id,
        subagent_name,
        node_id,
        parent_session_id,
        parent_turn_id,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_receipt_identity_is_replay_stable_and_matches_dispatch() {
        let receipt =
            create_subagent_receipt_identity("call-1", "parent", "turn-1", "writer", "n1");
        let dispatch = mint_start_operation("call-1", "writer", "n1", "parent", "turn-1");
        assert_eq!(receipt, dispatch);
        assert!(receipt.identity.id.starts_with("ag_writer:"));
        assert_eq!(receipt.operation.call_id(), "call-1");
        assert_eq!(receipt.operation.parent_turn_id(), "turn-1");
    }

    #[test]
    fn a_different_call_mints_a_different_agent() {
        assert_ne!(
            mint_start_operation("call-1", "writer", "n1", "parent", "turn-1")
                .identity
                .id,
            mint_start_operation("call-2", "writer", "n1", "parent", "turn-1")
                .identity
                .id
        );
    }
}
