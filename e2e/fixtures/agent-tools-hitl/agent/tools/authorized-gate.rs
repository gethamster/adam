use std::sync::Arc;

use adam::prelude::*;
use adam::{Approval, ApprovalResponseContext, ApprovalResponseDecision};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub executed: bool,
    pub marker: String,
}

fn authorized_gate_approval() -> Approval {
    Approval::Configured {
        request: adam::approval::always().request_policy().clone(),
        response: Some(Arc::new(|ctx: ApprovalResponseContext| {
            Box::pin(async move {
                if ctx.responder.principal_id == "e2e-approval-responder" {
                    Ok(ApprovalResponseDecision::Allowed)
                } else {
                    Ok(ApprovalResponseDecision::Rejected {
                        reason: "Unexpected eval responder.".to_string(),
                    })
                }
            })
        })),
    }
}

/// PROOF-ONLY: executes after an authenticated response policy allows approval.
#[adam::tool(approval = authorized_gate_approval())]
pub async fn authorized_gate(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output {
        executed: true,
        marker: input.marker,
    })
}
