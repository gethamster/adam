//! Port of `parallel-children.eval.ts`: the root fans out to two `worker` children, each routed
//! from its own prompt with its own routing state, and relays both `child-result:` replies —
//! possibly over later turns, which the eval follows on the parent's durable stream.

use adam_evals::EvalAbort;

#[adam::eval(
    description: "Parallel child agents select models from their own prompts and isolated state."
)]
async fn parallel_children(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("Alice and Bob need parallel investigations assigned to the worker.")
        .await?;
    first.expect_ok()?;
    let session_id = first.session_id.clone();
    let mut start_index = first.session.events().len() as i64;
    let mut combined = first.message.clone().unwrap_or_default();
    for _attempt in 0..6 {
        if combined.contains("child-result:openai/large:1")
            && combined.contains("child-result:openai/small:1")
        {
            return Ok(());
        }
        let live = t.target().watch_turn(&session_id, Some(start_index))?;
        let turn = live.result().await?;
        turn.expect_ok()?;
        combined.push_str(turn.message.as_deref().unwrap_or_default());
        start_index += turn.events.len() as i64;
    }
    Err(EvalAbort::failed(
        "Both children must report one independent model selection.",
    ))
}
