use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "THIRD" (eve's `z.literal("THIRD")`).
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
    pub passed: bool,
}

/// Third deterministic approval gate for repeated HITL routing
/// (`agent/subagents/approval-worker/tools/third_gate.ts`).
#[adam::tool(approval = "once")]
pub async fn third_gate(input: Input) -> Output {
    Output {
        marker: input.marker,
        passed: true,
    }
}
