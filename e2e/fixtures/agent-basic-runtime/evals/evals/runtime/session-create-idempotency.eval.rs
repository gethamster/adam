#[adam::eval(
    description: "Concurrent create candidates converge on one owner, serial retries resolve it, and issuers remain isolated.",
)]
async fn session_create_idempotency(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "adam's session-create route has no `operationId` idempotency-key field yet (grepped \
         crates/adam-session*/src, crates/adam-host*/src, crates/adam-protocol/src for \
         `operationId`/`operation_id` — zero hits), so the \"concurrent creates under the same \
         operationId converge on one owner\" semantics this eval exercises do not exist to test.",
    ));
}
