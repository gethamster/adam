//! Approval policies for `#[adam::tool(approval = "...")]` (`eve/tools/approval`).

pub use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalRequest, ApprovalResponse, ApprovalResponseAuth,
    ApprovalResponseContext, ApprovalResponseDecision, ApprovalResponseKind,
    ApprovalResponsePolicy, ApprovalResponseSession, ApprovalStatus,
};
pub use adam_model::{AutoApprovalOptions, always, never, once};

/// Asks an evaluation model whether the exact tool call presents concrete danger.
pub fn auto(options: AutoApprovalOptions) -> Approval {
    adam_model::auto_approval(options)
}
