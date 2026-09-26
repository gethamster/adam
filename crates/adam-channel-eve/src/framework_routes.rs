//! Framework-owned routes served by the eve channel on behalf of other subsystems.
//!
//! eve imports these handlers statically (`#execution/connections/callback-route`,
//! `#execution/activity-route`, `#subagents/callback-route`, `#execution/task-input-response-route`,
//! `#execution/workflow-webhook-route`). adam keeps the channel crate below those subsystems, so
//! the host attaches the live handlers to the route args and the eve channel dispatches to them.

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs};
use http::StatusCode;

use crate::BoxError;

/// Route pattern of the workflow engine's webhook route (`WORKFLOW_WEBHOOK_ROUTE_PATTERN`).
pub const WORKFLOW_WEBHOOK_ROUTE_PATTERN: &str = "/.well-known/workflow/v1/webhook/:token";

/// Live handlers for the framework routes the eve channel serves.
#[derive(Clone, Default)]
pub struct FrameworkRouteHandlers {
    /// `GET|POST /eve/v1/connections/:name/callback/:attemptId/:token`.
    pub connection_callback: Option<RouteHandler>,
    /// `POST /eve/v1/activity/:token`.
    pub activity: Option<RouteHandler>,
    /// `POST /eve/v1/callback/:token`.
    pub session_callback: Option<RouteHandler>,
    /// `POST /eve/v1/task-input/:token`.
    pub task_input: Option<RouteHandler>,
    /// `* /.well-known/workflow/v1/webhook/:token`.
    pub workflow_webhook: Option<RouteHandler>,
    /// `GET /eve/v1/oauth/callback`: the OAuth broker's stable redirect (decision 11).
    pub oauth_callback: Option<RouteHandler>,
}

impl std::fmt::Debug for FrameworkRouteHandlers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrameworkRouteHandlers")
            .field("connection_callback", &self.connection_callback.is_some())
            .field("activity", &self.activity.is_some())
            .field("session_callback", &self.session_callback.is_some())
            .field("task_input", &self.task_input.is_some())
            .field("workflow_webhook", &self.workflow_webhook.is_some())
            .field("oauth_callback", &self.oauth_callback.is_some())
            .finish()
    }
}

/// Which framework route to dispatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameworkRoute {
    ConnectionCallback,
    Activity,
    SessionCallback,
    TaskInput,
    WorkflowWebhook,
    OAuthCallback,
}

impl FrameworkRoute {
    fn label(self) -> &'static str {
        match self {
            FrameworkRoute::ConnectionCallback => "Connection callback",
            FrameworkRoute::Activity => "Activity",
            FrameworkRoute::SessionCallback => "Session callback",
            FrameworkRoute::TaskInput => "Task input",
            FrameworkRoute::WorkflowWebhook => "Workflow webhook",
            FrameworkRoute::OAuthCallback => "OAuth callback",
        }
    }
    fn select(self, handlers: &FrameworkRouteHandlers) -> Option<RouteHandler> {
        match self {
            FrameworkRoute::ConnectionCallback => handlers.connection_callback.clone(),
            FrameworkRoute::Activity => handlers.activity.clone(),
            FrameworkRoute::SessionCallback => handlers.session_callback.clone(),
            FrameworkRoute::TaskInput => handlers.task_input.clone(),
            FrameworkRoute::WorkflowWebhook => handlers.workflow_webhook.clone(),
            FrameworkRoute::OAuthCallback => handlers.oauth_callback.clone(),
        }
    }
}

/// Dispatches to the host-attached handler, or answers 500 when the dispatch context is missing.
pub async fn dispatch_framework_route(
    route: FrameworkRoute,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let handler = args
        .extensions
        .get::<FrameworkRouteHandlers>()
        .and_then(|handlers| route.select(handlers));
    match handler {
        Some(handler) => handler(request, args).await,
        None => Ok(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "{} route requires internal channel dispatch context.",
                route.label()
            ),
        )),
    }
}

/// Authorization links minted before the session upgrade are gone
/// (`handleExpiredLegacyAuthorization`, `execution/legacy-session/authorization.ts`). Port of
/// `execution/legacy-session/authorization.test.ts`'s "expires historical URLs that do not
/// identify an authorization attempt": unlike that file's `resumeAuthorizationCallback` (eve-only;
/// it migrates wire envelopes minted by *eve's own* pre-cutover driver, a predecessor adam never
/// had), this handler is unconditional and has a direct adam port.
pub async fn handle_expired_legacy_authorization() -> Result<ChannelResponse, BoxError> {
    Ok(ChannelResponse::json(
        StatusCode::GONE,
        &serde_json::json!({
            "ok": false,
            "error": "This authorization link predates the session upgrade. Request authorization again."
        }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `execution/legacy-session/authorization.test.ts`: "expires historical URLs that do not
    /// identify an authorization attempt".
    #[tokio::test]
    async fn expires_historical_urls_that_do_not_identify_an_authorization_attempt() {
        let response = handle_expired_legacy_authorization()
            .await
            .expect("infallible");
        assert_eq!(response.status, StatusCode::GONE);
    }
}
