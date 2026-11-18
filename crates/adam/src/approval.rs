//! Approval policies for `#[adam::tool(approval = "...")]` (`eve/tools/approval`).
//!
//! Custom policies use [`approval_evaluation`] to read scoped decisions and return the
//! opaque request from [`ApprovalEvaluation::ask`]. Remembered consent belongs to the
//! authenticated requester, resolved tool and approval key; a later denial revokes it.
//!
//! Set `AgentDefinition::approval` or author
//! `agent! { model: "openai/gpt-5.4", approval: adam::approval::always().request_policy().clone() }`
//! for an agent-wide request policy. Root policies also govern local subagents, and each
//! entry keeps its own responder authorization and any stricter request decision.
//! Provider-managed actions are omitted when guarded: they execute before the harness can
//! inspect their arguments. Use an authored local executor or connection tool for guarded search.

pub use adam_definitions::approval::{
    Approval, ApprovalAsk, ApprovalContext, ApprovalEvaluation, ApprovalMemoryEntry,
    ApprovalPolicy, ApprovalRequest, ApprovalResponse, ApprovalResponseAuth,
    ApprovalResponseContext, ApprovalResponseDecision, ApprovalResponseKind,
    ApprovalResponsePolicy, ApprovalResponseSession, ApprovalStatus, RememberRequest,
    RememberedApproval, RememberedApprovalOutcome, approval_evaluation,
};
pub use adam_model::{AutoApprovalOptions, always, never, once};

/// Asks an evaluation model whether the exact tool call presents concrete danger.
pub fn auto(options: AutoApprovalOptions) -> Approval {
    adam_model::auto_approval(options)
}
