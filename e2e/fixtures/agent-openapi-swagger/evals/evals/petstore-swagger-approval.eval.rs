//! `evals/petstore-swagger-approval.eval.ts`: an approval-gated operation from a fixture-owned
//! Swagger 2.0 document parks before execution.

#[adam::eval(
    description: "An approval-gated operation from a fixture-owned Swagger 2.0 document parks before execution."
)]
async fn petstore_swagger_approval(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model` for the same reason as `petstore-swagger.eval.rs`: it \
         asks the model, in natural language, to find and call `petstore-approval__getInventory`, \
         wait for approval, then judges the model's own free-text reply for \"inventory received\" \
         after the approved call completes. A fixed `adam::models::mock` script cannot stand in \
         for that live tool-use judgment without hard-coding the exact sequence under test. The \
         underlying wiring (an OpenAPI connection's `approval: always()` gate parking the call, \
         then completing it after `respondAll(\"approve\")`) is exercised deterministically \
         elsewhere in the port: `e2e/fixtures/agent-tools-hitl`'s HITL evals cover the general \
         approval-park/approve/complete path, and this fixture's `agent/connections/\
         petstore-approval.rs` reuses the same `Approval::always()` policy and the same \
         fixture-owned Swagger document (`agent/channels/petstore.rs`) that \
         `dynamic-connection.eval.rs` proves is served correctly, so the approval-gated \
         connection's own OpenAPI wiring is not otherwise unverified.",
    ))
}
