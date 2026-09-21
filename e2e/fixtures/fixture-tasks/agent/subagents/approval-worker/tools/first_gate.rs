use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "FIRST" (eve's `z.literal("FIRST")`).
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
    pub passed: bool,
}

/// First deterministic approval gate (`agent/subagents/approval-worker/tools/first_gate.ts`).
#[adam::tool(approval = "once")]
pub async fn first_gate(input: Input) -> Output {
    Output {
        marker: input.marker,
        passed: true,
    }
}
