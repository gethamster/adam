use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

/// Return a deterministic marker after human approval
/// (`agent/subagents/workflow-hitl/tools/approval-gate.ts`); `once()` mirrors eve's
/// `approval: once()`.
#[adam::tool(approval = "once")]
pub async fn approval_gate(input: Input) -> String {
    format!("WORKFLOW-HITL:{}", input.marker)
}
