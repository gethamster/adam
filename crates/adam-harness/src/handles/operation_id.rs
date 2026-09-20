//! `subagents/handles/operation-id.ts`.

use sha2::{Digest, Sha256};

/// The stable operation id for one dispatch: all three inputs are parent-controlled, so the id
/// exists before any child does and replaying the same call produces the same operation.
pub fn derive_agent_operation_id(
    call_id: &str,
    parent_session_id: &str,
    parent_turn_id: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(parent_session_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(parent_turn_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(call_id.as_bytes());
    hex::encode(hasher.finalize())
}
