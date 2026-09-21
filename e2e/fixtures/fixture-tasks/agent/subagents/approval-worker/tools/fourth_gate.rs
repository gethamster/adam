use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "FOURTH" (eve's `z.literal("FOURTH")`).
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
    pub passed: bool,
}

/// Fourth deterministic approval gate for continued-task HITL routing
/// (`agent/subagents/approval-worker/tools/fourth_gate.ts`).
#[adam::tool(approval = "once")]
pub async fn fourth_gate(input: Input) -> Output {
    Output {
        marker: input.marker,
        passed: true,
    }
}
