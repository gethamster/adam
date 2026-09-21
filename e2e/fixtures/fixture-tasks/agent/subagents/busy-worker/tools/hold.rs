use adam::approval::{Approval, ApprovalContext, ApprovalStatus};
use adam::prelude::*;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum Marker {
    #[serde(rename = "HOLD")]
    Hold,
    #[serde(rename = "EXCLUSIVITY")]
    Exclusivity,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: Marker,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: Marker,
    pub released: bool,
}

/// `approval: ({ toolInput }) => toolInput?.marker === "EXCLUSIVITY" ? "user-approval" :
/// "not-applicable"` (`agent/subagents/busy-worker/tools/hold.ts`).
fn hold_approval() -> Approval {
    Approval::Policy(std::sync::Arc::new(|ctx: ApprovalContext| {
        Box::pin(async move {
            let exclusivity = ctx
                .tool_input
                .as_ref()
                .and_then(|input| input.get("marker"))
                .and_then(|marker| marker.as_str())
                == Some("EXCLUSIVITY");
            Ok(if exclusivity {
                ApprovalStatus::UserApproval
            } else {
                ApprovalStatus::NotApplicable
            })
        })
    }))
}

/// Hold a continuation until approval, or briefly delay other fixture work
/// (`agent/subagents/busy-worker/tools/hold.ts`). A plain (non-workflow) tool, so a real
/// wall-clock sleep is the faithful port of eve's `setTimeout`, not a durable `ctx.sleep`.
#[adam::tool(approval = hold_approval())]
#[allow(clippy::disallowed_methods)]
pub async fn hold(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    if input.marker == Marker::Hold {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
    Ok(Output {
        marker: input.marker,
        released: true,
    })
}
