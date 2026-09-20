//! `tasks/task-id.ts`.

use sha2::{Digest, Sha256};

/// Input to [`derive_task_id`].
#[derive(Clone, Copy, Debug)]
pub struct DeriveTaskIdInput<'a> {
    pub call_id: &'a str,
    pub parent_session_id: &'a str,
    pub parent_turn_id: &'a str,
}

/// Derives the stable task id for one originating background call.
///
/// Uses `hash(parentSessionId, parentTurnId, callId)` so replayed creation for the same call
/// yields the same task, and a task can never be confused with a child session id or continuation
/// token.
pub fn derive_task_id(input: DeriveTaskIdInput<'_>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.parent_session_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(input.parent_turn_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(input.call_id.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("task_{}", &digest[..24])
}

/// Input to [`derive_task_inbox_token`].
#[derive(Clone, Copy, Debug)]
pub struct DeriveTaskInboxTokenInput<'a> {
    pub parent_continuation_token: &'a str,
    pub task_id: &'a str,
}

/// Derives the task run's private inbox token.
///
/// Deterministic on purpose: a durable replay of the dispatch step must re-derive the same token
/// so the duplicate task run loses the hook claim and exits instead of splitting the lifecycle
/// across two runs. Unguessable in practice: the parent session's continuation token is itself a
/// private capability, and the derived token never renders to the model.
pub fn derive_task_inbox_token(input: DeriveTaskInboxTokenInput<'_>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.task_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(input.parent_continuation_token.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("task:{}:{}", input.task_id, &digest[..32])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_ids_are_stable_and_prefixed() {
        let input = DeriveTaskIdInput {
            call_id: "call_1",
            parent_session_id: "session_1",
            parent_turn_id: "turn_1",
        };
        let id = derive_task_id(input);
        assert_eq!(id, derive_task_id(input));
        assert!(id.starts_with("task_"));
        assert_eq!(id.len(), "task_".len() + 24);
        assert_ne!(
            id,
            derive_task_id(DeriveTaskIdInput {
                call_id: "call_2",
                ..input
            })
        );
    }

    #[test]
    fn inbox_tokens_embed_the_task_id_and_a_32_hex_digest() {
        let token = derive_task_inbox_token(DeriveTaskInboxTokenInput {
            parent_continuation_token: "secret",
            task_id: "task_abc",
        });
        assert!(token.starts_with("task:task_abc:"));
        assert_eq!(
            crate::read_task_id_from_inbox_token(&token),
            Some("task_abc")
        );
    }
}
