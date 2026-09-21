#[adam::eval(
    description: "A real parent retains a completed child's result across compaction while its siblings are gated, then reports the whole cohort including a nested lookup."
)]
async fn consolidated_report(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags both evals `real-model` and its own e2eModel() throws \"Warehouse reporting requires a real CI model\" when EVE_E2E_MODEL selects a mock model, so eve itself excludes this fixture from every mock-world suite; a byte-deterministic adam::models::mock script cannot faithfully substitute for the real, non-deterministic model behavior these evals depend on (background-task cohort completion timing across up to 20 trials, an unrelated user question answered mid-cohort, and /compact requested while sibling tasks are still pending). Independently, grepping crates/adam-tasks/src and crates/adam-evals/src/types.rs shows adam exposes task lifecycle only as adam_protocol::task::TaskStatus (re-exported as adam_evals::types::SubagentStatus) through EvalAssertions::called_subagent's status/count options and raw StreamEvent inspection (t.event/session.events) — there is no eval-facing equivalent yet of eve's completedAt/modelStepCount timestamp-ordering helpers or its task-receipt-acknowledgement text matching (event-matching.ts, reporting.ts), so even a deterministic re-authoring of the timing assertions has no adam eval API to express them against.",
    ))
}
