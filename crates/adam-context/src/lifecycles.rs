//! Preamble side channels shared by the harness and the lifecycle dispatchers
//! (`context/dynamic-instruction-lifecycle.ts`, `context/memory-lifecycle.ts`,
//! `context/dynamic-skill-lifecycle.ts`): the pure container plumbing lives here; the
//! resolver-driven dispatchers live with the runtime that owns the resolvers.

use adam_protocol::{JsonObject, ModelMessage};

use crate::container::ContextContainer;
use crate::key::{ContextReader, ContextReaderExt};
use crate::keys::{
    DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY, MemoryCompactionIdentity,
    PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY, PENDING_MEMORY_COMMIT_KEY,
    PREPARED_MEMORY_COMPACTION_KEY, PREPARED_MEMORY_PREAMBLE_KEY, PendingMemoryCommit,
    PreparedMemoryCompaction, PreparedMemoryPreamble, SESSION_DYNAMIC_INSTRUCTIONS_KEY,
    TURN_DYNAMIC_INSTRUCTIONS_KEY,
};

crate::context_key!(
    /// Durable pending skill announcement text. Set by the dynamic skill dispatcher whenever
    /// the manifest changes; read by the tool loop to inject the announcement into model context.
    pub static PENDING_SKILL_ANNOUNCEMENT_KEY: String = "eve.pendingSkillAnnouncement"
);

/// Builds the flattened system messages from the session + turn durable keys. Session-scoped
/// entries appear first.
pub fn build_dynamic_instruction_messages(
    ctx: &(impl ContextReader + ?Sized),
) -> Vec<ModelMessage> {
    let mut messages = Vec::new();
    if let Some(session) = ctx.get(&SESSION_DYNAMIC_INSTRUCTIONS_KEY) {
        messages.extend(session.values().flatten().cloned());
    }
    if let Some(turn) = ctx.get(&TURN_DYNAMIC_INSTRUCTIONS_KEY) {
        messages.extend(turn.values().flatten().cloned());
    }
    messages
}

/// Starts the instructions-only virtual context for one lifecycle preamble.
pub fn prepare_dynamic_instruction_preamble(
    ctx: &mut ContextContainer,
    messages: Vec<ModelMessage>,
) {
    ctx.set_virtual_context(&DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY, messages);
    ctx.set_virtual_context(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY, Vec::new());
}

/// Drains user-role results and clears the instructions-only virtual context.
pub fn drain_dynamic_instruction_user_messages(ctx: &mut ContextContainer) -> Vec<ModelMessage> {
    let messages = ctx
        .get(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY)
        .cloned()
        .unwrap_or_default();
    ctx.delete(&DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY);
    ctx.delete(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY);
    messages
}

/// Stages the inputs the memory `turn.started` dispatcher recalls against.
pub fn prepare_memory_preamble(ctx: &mut ContextContainer, input: PreparedMemoryPreamble) {
    ctx.set_virtual_context(&PREPARED_MEMORY_PREAMBLE_KEY, input);
}

/// Takes the committed memory history produced by the preamble, clearing both slots.
pub fn drain_memory_commit(ctx: &mut ContextContainer) -> Option<PendingMemoryCommit> {
    let commit = ctx.get(&PENDING_MEMORY_COMMIT_KEY).cloned();
    ctx.delete(&PENDING_MEMORY_COMMIT_KEY);
    ctx.delete(&PREPARED_MEMORY_PREAMBLE_KEY);
    commit
}

/// Stages the history the memory compaction dispatchers capture from.
pub fn prepare_memory_compaction(
    ctx: &mut ContextContainer,
    history: Vec<ModelMessage>,
    state: Option<JsonObject>,
) {
    prepare_memory_compaction_with_opening(ctx, history, state, None);
}

/// Stages compaction history with its live native opening for both memory phases.
pub fn prepare_memory_compaction_with_opening(
    ctx: &mut ContextContainer,
    history: Vec<ModelMessage>,
    state: Option<JsonObject>,
    opening: Option<MemoryCompactionIdentity>,
) {
    ctx.set_virtual_context(
        &PREPARED_MEMORY_COMPACTION_KEY,
        PreparedMemoryCompaction {
            opening,
            history,
            state,
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use indexmap::IndexMap;

    #[test]
    fn dynamic_instruction_preamble_round_trips() {
        let mut ctx = ContextContainer::default();
        let mut session = IndexMap::new();
        session.insert("a".to_string(), vec![ModelMessage::system("s1")]);
        ctx.set(&SESSION_DYNAMIC_INSTRUCTIONS_KEY, session);
        let mut turn = IndexMap::new();
        turn.insert("b".to_string(), vec![ModelMessage::system("t1")]);
        ctx.set(&TURN_DYNAMIC_INSTRUCTIONS_KEY, turn);
        assert_eq!(
            build_dynamic_instruction_messages(&ctx),
            vec![ModelMessage::system("s1"), ModelMessage::system("t1")]
        );
        prepare_dynamic_instruction_preamble(&mut ctx, vec![ModelMessage::user_text("hi")]);
        assert!(ctx.has(&DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY));
        let drained = drain_dynamic_instruction_user_messages(&mut ctx);
        assert!(drained.is_empty());
        assert!(!ctx.has(&DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY));
        assert!(!ctx.has(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY));
    }

    #[test]
    fn memory_commit_drains_both_slots() {
        let mut ctx = ContextContainer::default();
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: vec![],
                input: vec![],
                state: None,
            },
        );
        assert!(drain_memory_commit(&mut ctx).is_none());
        assert!(!ctx.has(&PREPARED_MEMORY_PREAMBLE_KEY));
    }
}
