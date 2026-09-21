use adam_evals::EvalAssertions;
// eve's version imports its own workspace source
// (`packages/eve/src/execution/deliver-payloads.js`) directly to unit-test
// `coalesceDeliverPayloads`. adam's direct equivalent is
// `adam_session::deliver_payloads::coalesce_deliver_payloads`
// (crates/adam-session/src/deliver_payloads.rs) — ported one-for-one below. This eval drives no
// session/turn, so it consumes no mock.json entries.
use adam_evals::expect::equals;
use adam_protocol::{DeliverPayload, UserContent};
use adam_session::deliver_payloads::coalesce_deliver_payloads;

#[adam::eval(
    description: "Payloads within one delivery combine their messages and context in order."
)]
async fn batched_delivery(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first_message = "Remember synthetic marker BATCH-FIRST.";
    let second_message = "Remember synthetic marker BATCH-SECOND.";
    let first_context = "Synthetic context: first delivery.";
    let second_context = "Synthetic context: second delivery.";

    let combined = coalesce_deliver_payloads(&[
        DeliverPayload {
            context: Some(vec![first_context.to_string()]),
            message: Some(UserContent::Text(first_message.to_string())),
            ..Default::default()
        },
        DeliverPayload {
            context: Some(vec![second_context.to_string()]),
            message: Some(UserContent::Text(second_message.to_string())),
            ..Default::default()
        },
    ]);

    let observed = serde_json::json!({
        "context": combined.context,
        "message": combined.message,
    });

    t.require(
        observed,
        equals(serde_json::json!({
            "context": [first_context, second_context],
            "message": format!("{first_message}\n\n{second_message}"),
        })),
    )
    .await?;

    t.succeeded();
    Ok(())
}
