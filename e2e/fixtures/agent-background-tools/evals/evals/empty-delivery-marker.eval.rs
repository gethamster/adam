//! Port of `empty-delivery-marker.eval.ts`: eve's `<eve-empty-delivery/>` conditional-delivery
//! sentinel (`adam_tasks::empty_delivery`, a framework feature, not anything authored by this
//! fixture) stays visible and in context when quoted inside other text, but finishes the turn
//! with a null message when it is the model's entire (trimmed) reply.

use adam_evals::assertions::EvalAssertions;

#[adam::eval(
    description: "Quoted delivery markers remain visible and in the next turn's context; standalone markers finish silently."
)]
async fn empty_delivery_marker(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    let example_prefix =
        "Alice is documenting conditional delivery. Return exactly this example:\n";

    for marker in ["<eve-empty-delivery/>", "&lt;eve-empty-delivery/&gt;"] {
        let message = format!("The pending-task instruction requires `{marker}` and no other text.");

        let explanation = session
            .send_text(&format!("{example_prefix}{message}"))
            .await?;
        explanation.expect_ok()?;
        t.require(
            explanation.message.clone().map_or(adam::JsonValue::Null, adam::JsonValue::String),
            adam_evals::expect::equals(adam::JsonValue::String(message.clone())),
        )
        .await?;

        let recalled = session
            .send_text("Repeat your previous assistant response verbatim.")
            .await?;
        recalled.expect_ok()?;
        t.require(
            recalled.message.clone().map_or(adam::JsonValue::Null, adam::JsonValue::String),
            adam_evals::expect::equals(adam::JsonValue::String(message.clone())),
        )
        .await?;

        let silent = session
            .send_text(&format!("{example_prefix} \n{marker}\t "))
            .await?;
        silent.expect_ok()?;
        if silent.message.is_some() {
            return Err(adam_evals::EvalAbort::failed(format!(
                "expected a standalone empty-delivery marker to settle with a null message, got {:?}",
                silent.message
            )));
        }
    }

    let follow_up = session
        .send_text(&format!("{example_prefix}The documentation is ready."))
        .await?;
    follow_up.expect_ok()?;
    t.require(
        follow_up
            .message
            .clone()
            .map_or(adam::JsonValue::Null, adam::JsonValue::String),
        adam_evals::expect::equals(adam::JsonValue::String(
            "The documentation is ready.".to_string(),
        )),
    )
    .await?;

    t.no_failed_actions();
    t.succeeded();
    Ok(())
}
