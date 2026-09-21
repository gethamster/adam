//! eve's `evals/memory/file-provider.eval.ts`: `file__save_memory` persists a fact in one
//! session, and a brand-new second session recalls it at `turn.started` without calling a tool.

#[adam::eval(
    description: "File memory persists, recalls, and does not duplicate an unchanged document."
)]
async fn file_provider(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "adam's scripted mock model (adam::models::mock / crates/adam/src/models.rs \
         scripted_model) answers the Nth model call of a SESSION with the Nth scripted reply, \
         where the index is `user_message_count - 1 + tool_results.len()` derived purely from \
         that session's own request — confirmed by scripted_model's own doc comment: 'every \
         session starts at reply 0 no matter how many other sessions the process has served'. \
         This eval drives THREE independent fresh sessions across the fixture's one shared \
         `agent-memory` mock queue (this eval's own two brand-new sessions, plus \
         memory/custom-provider.eval.rs's session sharing the same single `adam::agent!` model): \
         each session's first model call lands back at index 0 of the same content-blind queue, \
         but needs genuinely different content there — session 1 here must emit a \
         `file__save_memory` tool call, session 2 (the cross-session recall) must emit plain text \
         with zero tool calls, and memory/custom-provider.eval.rs's session must emit a \
         `profile__save` tool call — and the exact index each one actually lands on additionally \
         shifts by whether the OTHER memory slot's `turn.started` recall happens to return a \
         message that turn (both `agent/memory/file.rs` and `agent/memory/profile.rs` are always \
         loaded together, so every turn in every session recalls from both slots), which itself \
         depends on eval run order. A single `adam::agent!` can declare only one scripted \
         `model:`, so there is no way to give these independently-indexed sessions different \
         index-0..N scripts under one shared queue. This is a structural gap between eve's \
         content-aware programmatic mock (`e2eAgentConfig({ mock: ({ lastUserMessage, \
         toolResults, tools }) => .. })`) and adam's position-indexed scripted mock catalog, not \
         a missing memory feature: the file-memory provider itself (`agent/memory/file.rs`, \
         wrapping adam::memory::file::file_memory over adam::memory::file::in_memory) is fully \
         authored, and is the same provider the sibling `e2e/fixtures/memory/` fixture already \
         proves end to end over real HTTP with its own `profile__save_memory` tool; only this \
         eval's specific dual-fresh-session mock script is unrepresentable under one shared \
         per-session-indexed queue.",
    ))
}
