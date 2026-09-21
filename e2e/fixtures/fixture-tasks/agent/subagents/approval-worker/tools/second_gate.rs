use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "SECOND" (eve's `z.literal("SECOND")`).
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
    pub passed: bool,
}

/// Second deterministic approval gate (`agent/subagents/approval-worker/tools/second_gate.ts`).
#[adam::tool(approval = "once")]
pub async fn second_gate(input: Input) -> Output {
    Output {
        marker: input.marker,
        passed: true,
    }
}
