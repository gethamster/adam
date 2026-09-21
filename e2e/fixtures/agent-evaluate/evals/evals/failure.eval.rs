//! Port of `failure.eval.ts`. The routing evaluator (`src/routing.rs`) sees "service
//! unavailable" in the routing state and fails before any chat model or tool ever runs, so this
//! eval needs no `mock.json` entries at all.

use adam_evals::assertions::EvalAssertions;
use adam_evals::r#match::{EventMatch, ValueMatcher};

#[adam::eval(
    description: "An unavailable evaluation model fails routing before any LLM or tool call."
)]
async fn failure(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Alice records the service unavailable incident for review.")
        .await?;
    turn.event(
        EventMatch::new("turn.failed")
            .data(ValueMatcher::predicate(|value| {
                value
                    .and_then(|v| v.get("message"))
                    .and_then(|v| v.as_str())
                    .is_some_and(|message| message.contains("Evaluation service unavailable"))
            }))
            .count(1),
    );
    turn.used_no_tools();
    Ok(())
}
