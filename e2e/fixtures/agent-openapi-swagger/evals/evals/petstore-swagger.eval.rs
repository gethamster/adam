//! `evals/petstore-swagger.eval.ts`: a fixture-owned Swagger 2.0 document exposes and calls
//! `getInventory` over HTTP.

#[adam::eval(
    description: "A fixture-owned Swagger 2.0 document exposes and calls getInventory over HTTP."
)]
async fn petstore_swagger(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model`: it asks the model, in natural language, to first call \
         `connection_search` to find the `getInventory` operation and only then call \
         `petstore__getInventory`, and then judges the model's own free-text reply for the exact \
         phrase \"inventory received\". That is a live judgment of model tool-use behavior, not a \
         fixed request/response the deterministic `adam::models::mock` script (`mock.json`) can \
         stand in for without just hard-coding the very tool sequence the eval exists to check. \
         The underlying wiring this eval exercises (the OpenAPI connection's HTTP round trip \
         against `agent/channels/petstore.rs`'s fixture-owned Swagger document, and the plain, \
         non-approval-gated `getInventory` operation) is still exercised deterministically by \
         `dynamic-connection.eval.rs`'s real `connection_search` tool call against a different \
         (inline-spec) OpenAPI connection in this same fixture.",
    ))
}
