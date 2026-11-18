//! Verified approver identity and its noninteractive credential capability.
use std::sync::Arc;

use crate::BoxFuture;
use crate::connection::{ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider};
use adam_protocol::SessionAuthContext;

/// Transient noninteractive credential lookup bound to one verified approving principal.
pub type ApproverTokenFn = Arc<
    dyn Fn(
            ToolAuthProvider,
            Option<ToolAuthOptions>,
        ) -> BoxFuture<'static, Result<TokenResult, ConnectionAuthError>>
        + Send
        + Sync,
>;

/// The authenticated person who approved this call, separate from its executing requester.
#[derive(Clone)]
pub struct ApprovalResponder {
    pub identity: SessionAuthContext,
    get_token: ApproverTokenFn,
}
impl ApprovalResponder {
    /// Constructs a runtime capability; credentials and callback functions are never serialized.
    pub fn new(identity: SessionAuthContext, get_token: ApproverTokenFn) -> Self {
        Self {
            identity,
            get_token,
        }
    }
    /// Looks up this approver's credentials without starting an interactive sign-in.
    pub fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'static, Result<TokenResult, ConnectionAuthError>> {
        (self.get_token)(provider, options)
    }
}
/// Explicit per-call approval context. Session auth and the primary bearer remain requester-owned.
#[derive(Clone)]
pub struct ApprovedCall {
    pub responder: ApprovalResponder,
}
