//! Approval policies shared by authored tools and connections (`approval/definition.ts`).

use std::collections::HashSet;
use std::sync::Arc;

use adam_protocol::{JsonValue, SessionAuthContext, SessionParent, SessionTurn};
use serde::{Deserialize, Serialize};

pub use crate::agent_approval::{strictest_approval, with_agent_approval};
pub use crate::approval_evaluation::{
    ApprovalAsk, ApprovalEvaluation, ApprovalMemory, ApprovalMemoryEntry, EvaluatedApproval,
    RememberRequest, RememberedApproval, RememberedApprovalOutcome, approval_evaluation,
    evaluate_approval, evaluate_approval_scoped,
};

use crate::connection::{ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider};
use crate::context::{CancelToken, SessionContext};
use crate::{BoxError, BoxFuture};

/// Request-time approval decision, normalized from eve's loose `ApprovalStatus` union.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ApprovalStatus {
    NotApplicable,
    Approved {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Denied {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    UserApproval,
    /// Transient evaluator-issued capability; it cannot be decoded from ordinary JSON.
    #[serde(skip)]
    UserApprovalWithMemory(ApprovalAsk),
}

impl ApprovalStatus {
    /// Normalizes the loose JS shapes: `undefined`/`false` → not applicable, `true` → user approval,
    /// bare strings, or the typed object form.
    pub fn from_loose(value: &JsonValue) -> Option<ApprovalStatus> {
        match value {
            JsonValue::Null => Some(ApprovalStatus::NotApplicable),
            JsonValue::Bool(false) => Some(ApprovalStatus::NotApplicable),
            JsonValue::Bool(true) => Some(ApprovalStatus::UserApproval),
            JsonValue::String(s) => match s.as_str() {
                "not-applicable" => Some(ApprovalStatus::NotApplicable),
                "approved" => Some(ApprovalStatus::Approved { reason: None }),
                "denied" => Some(ApprovalStatus::Denied { reason: None }),
                "user-approval" => Some(ApprovalStatus::UserApproval),
                _ => None,
            },
            JsonValue::Object(_) => serde_json::from_value(value.clone()).ok(),
            _ => None,
        }
    }
}

/// Context passed to an approval policy.
#[derive(Clone)]
pub struct ApprovalContext {
    pub session: Arc<dyn SessionContext>,
    /// Cancels policy work when the active model generation is cancelled.
    pub abort: CancelToken,
    /// Retained for source compatibility. The runtime supplies no legacy name-based grants;
    /// use [`approval_evaluation`] for policy-issued scoped consent.
    pub approved_tools: HashSet<String>,
    /// Runtime evaluation capability. Use [`approval_evaluation`] for final-tool scoping.
    pub evaluation: Option<ApprovalEvaluation>,
    pub call_id: String,
    pub tool_input: Option<JsonValue>,
    pub tool_name: String,
}

/// Framework-owned projection of an approval request onto the actual resource being called.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalTarget {
    /// The fixed connection executor's `{ connection, tool, input }` envelope.
    ConnectionTool,
}

/// Request-time approval policy.
pub type ApprovalPolicy = Arc<
    dyn Fn(ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>> + Send + Sync,
>;

/// Stable tool request passed to a response authorizer.
#[derive(Clone, Debug, PartialEq)]
pub struct ApprovalRequest {
    pub call_id: String,
    pub request_id: String,
    /// Verified caller whose turn requested this call, captured when approval parked.
    /// Anonymous callers and requests persisted before requester capture have no principal.
    /// This remains distinct from the response authorizer's verified `responder`.
    pub principal: Option<SessionAuthContext>,
    pub tool_input: Option<JsonValue>,
    pub tool_name: String,
}

/// Read-only session identity and lineage available to a response authorizer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApprovalResponseSession {
    pub id: String,
    pub initiator: Option<SessionAuthContext>,
    pub parent: Option<SessionParent>,
    pub turn: SessionTurn,
}

/// Narrow authorization capability available while validating a responder.
pub trait ApprovalResponseAuth: Send + Sync {
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>>;
    /// Returns the error that signals the caller must authorize before proceeding.
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError;
}

/// Submitted decision passed to an approval response policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalResponseKind {
    #[default]
    Approve,
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalResponse {
    pub decision: ApprovalResponseKind,
}

/// Context passed to an approval response policy.
pub struct ApprovalResponseContext {
    pub auth: Arc<dyn ApprovalResponseAuth>,
    pub request: ApprovalRequest,
    pub response: ApprovalResponse,
    pub responder: SessionAuthContext,
    pub session: ApprovalResponseSession,
}

/// Response policy decision. Rejection keeps the shared request pending.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum ApprovalResponseDecision {
    Allowed,
    Rejected { reason: String },
}

/// Decides whether an authenticated responder may approve one request.
pub type ApprovalResponsePolicy = Arc<
    dyn Fn(
            ApprovalResponseContext,
        ) -> BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
        + Send
        + Sync,
>;

/// Shared approval definition used by authored tools and connections.
#[derive(Clone)]
pub enum Approval {
    Policy(ApprovalPolicy),
    Configured {
        request: ApprovalPolicy,
        response: Option<ApprovalResponsePolicy>,
    },
}

impl Approval {
    /// Returns the request-time policy from either authoring shape (`resolveApprovalPolicy`).
    pub fn request_policy(&self) -> &ApprovalPolicy {
        match self {
            Approval::Policy(p) => p,
            Approval::Configured { request, .. } => request,
        }
    }
    pub fn response_policy(&self) -> Option<&ApprovalResponsePolicy> {
        match self {
            Approval::Policy(_) => None,
            Approval::Configured { response, .. } => response.as_ref(),
        }
    }

    fn constant(status: ApprovalStatus) -> Approval {
        Approval::Policy(Arc::new(move |_ctx| {
            let status = status.clone();
            Box::pin(async move { Ok(status) })
        }))
    }

    /// Always require approval.
    pub fn always() -> Approval {
        Self::constant(ApprovalStatus::UserApproval)
    }
    /// Never require approval.
    pub fn never() -> Approval {
        Self::constant(ApprovalStatus::NotApplicable)
    }
    /// Remember this caller's accepted approval for the resolved tool in the current session.
    /// An outstanding prompt still requires its own decision; a later denial revokes consent.
    pub fn once() -> Approval {
        Approval::Policy(Arc::new(|ctx| {
            Box::pin(async move {
                let Some(evaluation) = approval_evaluation(&ctx) else {
                    return Ok(ApprovalStatus::UserApproval);
                };
                let remembered = evaluation.read("once");
                Ok(
                    if !remembered.pending
                        && remembered.entry.is_some_and(|entry| {
                            entry.outcome == RememberedApprovalOutcome::Accepted
                        })
                    {
                        ApprovalStatus::Approved { reason: None }
                    } else {
                        evaluation.ask(RememberRequest {
                            key: "once".into(),
                            state: None,
                        })
                    },
                )
            })
        }))
    }
}

impl std::fmt::Debug for Approval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Approval::Policy(_) => f.write_str("Approval::Policy(<fn>)"),
            Approval::Configured { response, .. } => f
                .debug_struct("Approval::Configured")
                .field("has_response", &response.is_some())
                .finish(),
        }
    }
}

#[cfg(test)]
mod eve_port_tests {
    //! Port of `approval/definition.test.ts`. eve invokes the resolved policy with a stub
    //! context; adam's `ApprovalContext` needs a live `SessionContext`, so the ports assert the
    //! resolved policy *is* the authored one. "keeps response authorization context capability
    //! narrow" is a type-level check that [`ApprovalResponseContext`]'s fields and the
    //! two-method [`ApprovalResponseAuth`] trait enforce at compile time.

    use super::*;

    fn policy(status: ApprovalStatus) -> ApprovalPolicy {
        Arc::new(move |_ctx| {
            let status = status.clone();
            Box::pin(async move { Ok(status) })
        })
    }

    #[test]
    fn preserves_request_time_function_shorthand() {
        let authored = policy(ApprovalStatus::UserApproval);
        let approval = Approval::Policy(Arc::clone(&authored));

        assert!(Arc::ptr_eq(approval.request_policy(), &authored));
        assert!(approval.response_policy().is_none());
    }

    #[test]
    fn resolves_request_policy_from_the_object_form() {
        let request = policy(ApprovalStatus::NotApplicable);
        let response: ApprovalResponsePolicy =
            Arc::new(|_ctx| Box::pin(async { Ok(ApprovalResponseDecision::Allowed) }));
        let approval = Approval::Configured {
            request: Arc::clone(&request),
            response: Some(Arc::clone(&response)),
        };

        assert!(Arc::ptr_eq(approval.request_policy(), &request));
        assert!(Arc::ptr_eq(approval.response_policy().unwrap(), &response));
    }
}
