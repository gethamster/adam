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

fn responder_gate_approval() -> Approval {
    Approval::Configured {
        request: adam::approval::always().request_policy().clone(),
        response: Some(Arc::new(|ctx: ApprovalResponseContext| {
            Box::pin(async move {
                if ctx.responder.principal_id == "e2e-approval-responder" {
                    Ok(ApprovalResponseDecision::Allowed)
                } else {
                    Ok(ApprovalResponseDecision::Rejected {
                        reason: "This responder is not authorized.".to_string(),
                    })
                }
            })
        })),
    }
}

/// PROOF-ONLY: only the authorized fixture responder may approve.
#[adam::tool(approval = responder_gate_approval())]
pub async fn responder_gate(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output {
        executed: true,
        marker: input.marker,
    })
}
