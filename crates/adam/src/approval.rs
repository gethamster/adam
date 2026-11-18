//! Approval policies for `#[adam::tool(approval = "...")]` (`eve/tools/approval`).
//!
//! Custom policies use [`approval_evaluation`] to read scoped decisions and return the
//! opaque request from [`ApprovalEvaluation::ask`]. Remembered consent belongs to the
//! authenticated requester, resolved tool and approval key; a later denial revokes it.

pub use adam_definitions::approval::{
    Approval, ApprovalAsk, ApprovalContext, ApprovalEvaluation, ApprovalMemoryEntry,
    ApprovalRequest, ApprovalResponse, ApprovalResponseAuth, ApprovalResponseContext,
    ApprovalResponseDecision, ApprovalResponseKind, ApprovalResponsePolicy,
    ApprovalResponseSession, ApprovalStatus, RememberRequest, RememberedApproval,
    RememberedApprovalOutcome, approval_evaluation,
};
pub use adam_model::{AutoApprovalOptions, always, never, once};

/// Asks an evaluation model whether the exact tool call presents concrete danger.
pub fn auto(options: AutoApprovalOptions) -> Approval {
    adam_model::auto_approval(options)
}
