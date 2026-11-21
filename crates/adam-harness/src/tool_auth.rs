//! The shared auth capability supplied to tool executions and approval responders
//! (`execution/tool-auth.ts`). The scoped-authorization implementation is installed by the
//! connections layer through [`TOOL_AUTHORIZATION_FACTORY_KEY`]; without it, tools receive a
//! capability that reports authorization as unavailable.

use std::sync::Arc;

use adam_context::tool_context::{
    BaseToolContext, BuildBaseToolContextInput, build_base_tool_context,
};
use adam_context::{ContextReaderExt, current_context};
use adam_definitions::approval::ApprovalResponseAuth;
use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{ToolContext, ToolError, ToolExecuteFn, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonValue, SessionAuthContext};

use crate::authorization::AuthorizationSignal;
use crate::execute_tool::{HarnessExecuteFn, ToolExecuteOptions};

/// The authorization capability bound to one tool execution or approval response.
pub trait ToolAuthorization: Send + Sync {
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>>;
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError;
    /// Runs `future` inside the scoped authorization context (`auth.run`).
    fn run(
        &self,
        future: BoxFuture<'static, Result<ToolOutcome, ToolError>>,
    ) -> BoxFuture<'static, Result<ToolOutcome, ToolError>> {
        future
    }
    /// Maps an error raised by code holding this capability (an approval response policy's
    /// `ctx.auth.get_token`) into an authorization challenge, recovering the scope this
    /// capability recorded (eve throws a `ScopedAuthorizationRequiredError` carrying it; Rust
    /// returns the plain `Required` error, so the scope stays with the capability). `None` when
    /// the error is not an authorization request of this capability.
    fn handle_error<'a>(&'a self, _error: &BoxError) -> BoxFuture<'a, Option<AuthorizationSignal>> {
        Box::pin(async { None })
    }
}

/// Creates authorization capabilities and starts interactive authorization for policy errors.
pub trait ToolAuthorizationFactory: Send + Sync {
    fn create(
        &self,
        scope: &str,
        bound_responder: Option<SessionAuthContext>,
    ) -> Arc<dyn ToolAuthorization>;
    /// Starts authorization requested by an approval response authorizer
    /// (`handleAuthorizationError`); `None` when the error is not an authorization request.
    fn handle_authorization_error(
        &self,
        error: &BoxError,
    ) -> BoxFuture<'_, Option<AuthorizationSignal>>;
}

adam_context::context_key!(
    transient
    pub static TOOL_AUTHORIZATION_FACTORY_KEY: Arc<dyn ToolAuthorizationFactory> = "eve.internal.toolAuthorizationFactory"
);

/// The capability used when no connections runtime is installed.
struct UnavailableAuthorization;

impl ToolAuthorization for UnavailableAuthorization {
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        let name = provider.display_name().unwrap_or("connection").to_string();
        Box::pin(async move {
            Err(ConnectionAuthError::failed(
                name,
                Some("Connection authorization is unavailable in this runtime.".into()),
                Some(false),
            ))
        })
    }
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError {
        ConnectionAuthError::required(provider.display_name().unwrap_or("connection").to_string())
    }
}

fn factory() -> Option<Arc<dyn ToolAuthorizationFactory>> {
    let ctx = current_context()?;
    let guard = ctx.lock();
    guard.get(&TOOL_AUTHORIZATION_FACTORY_KEY).cloned()
}

/// Creates the authorization capability for `scope`.
pub fn create_authorization_context(
    scope: &str,
    bound_responder: Option<SessionAuthContext>,
) -> Arc<dyn ToolAuthorization> {
    match factory() {
        Some(factory) => factory.create(scope, bound_responder),
        None => Arc::new(UnavailableAuthorization),
    }
}

/// The tool context handed to authored executors.
pub struct HarnessToolContext {
    base: BaseToolContext,
    auth: Arc<dyn ToolAuthorization>,
    completion_lease: Option<Arc<dyn adam_definitions::tool::ToolCompletionLease>>,
}

impl SessionContext for HarnessToolContext {
    fn session(&self) -> &SessionInfo {
        self.base.session()
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        self.base.get_sandbox()
    }
    fn get_skill(&self, identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        self.base.get_skill(identifier)
    }
}

impl ToolContext for HarnessToolContext {
    fn channel(&self) -> adam_definitions::channel::ToolChannelInfo {
        self.base.channel()
    }
    fn to(
        &self,
        channel: &dyn adam_definitions::channel::ChannelExport,
        target: JsonValue,
    ) -> Result<Box<dyn adam_definitions::channel::ToolChannelTarget>, BoxError> {
        self.base.to(channel, target)
    }

    fn completion_lease(&self) -> Option<Arc<dyn adam_definitions::tool::ToolCompletionLease>> {
        self.completion_lease.clone()
    }
    fn abort(&self) -> &CancelToken {
        &self.base.abort
    }
    fn call_id(&self) -> &str {
        &self.base.call_id
    }
    fn tool_name(&self) -> &str {
        &self.base.tool_name
    }
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        self.auth.get_token(provider, options)
    }
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ToolError {
        ToolError::Authorization(self.auth.require_auth(provider, options))
    }
}

/// Supplies the shared auth capability to one authored tool execution
/// (`createToolExecuteWithAuth`).
pub fn create_tool_execute_with_auth(scope: &str, execute: ToolExecuteFn) -> HarnessExecuteFn {
    let scope = scope.to_string();
    Arc::new(move |input: JsonValue, options: ToolExecuteOptions| {
        let scope = scope.clone();
        let execute = execute.clone();
        Box::pin(async move {
            let auth = create_authorization_context(&scope, None);
            let base = build_base_tool_context(BuildBaseToolContextInput {
                abort: Some(options.abort.clone()),
                tool_call_id: options.tool_call_id.clone(),
                tool_name: scope.clone(),
            })
            .map_err(|error| ToolError::message(error.to_string()))?;
            let ctx: Arc<dyn ToolContext> = Arc::new(HarnessToolContext {
                base,
                auth: auth.clone(),
                completion_lease: options.completion_lease,
            });
            auth.run(execute(input, ctx)).await
        })
    })
}

struct ApprovalResponseAuthImpl {
    auth: Arc<dyn ToolAuthorization>,
    scope: String,
}

fn namespace_approval_auth_options(
    scope: &str,
    options: Option<ToolAuthOptions>,
) -> Option<ToolAuthOptions> {
    let mut options = options?;
    if let Some(auth_key) = options.auth_key.take() {
        options.auth_key = Some(format!("{scope}:{auth_key}"));
    }
    Some(options)
}

impl ApprovalResponseAuth for ApprovalResponseAuthImpl {
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        let options = namespace_approval_auth_options(&self.scope, options);
        self.auth.get_token(provider, options)
    }
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError {
        self.auth.require_auth(
            provider,
            namespace_approval_auth_options(&self.scope, options),
        )
    }
}

/// Binds the same capability to the person responding to an approval.
pub fn build_approval_response_auth(
    responder: &SessionAuthContext,
    scope: &str,
) -> Arc<dyn ApprovalResponseAuth> {
    build_approval_response_authorization(responder, scope).0
}

/// [`build_approval_response_auth`], also returning the underlying capability so the caller can
/// map the responder's authorization errors with [`handle_approval_response_policy_error`].
pub fn build_approval_response_authorization(
    responder: &SessionAuthContext,
    scope: &str,
) -> (Arc<dyn ApprovalResponseAuth>, Arc<dyn ToolAuthorization>) {
    let auth = create_authorization_context(scope, Some(responder.clone()));
    (
        Arc::new(ApprovalResponseAuthImpl {
            auth: Arc::clone(&auth),
            scope: scope.to_string(),
        }),
        auth,
    )
}

/// Starts authorization requested by an approval response authorizer.
pub async fn handle_approval_response_policy_error(
    error: &BoxError,
    authorization: Option<&Arc<dyn ToolAuthorization>>,
) -> Option<AuthorizationSignal> {
    if let Some(authorization) = authorization
        && let Some(signal) = authorization.handle_error(error).await
    {
        return Some(signal);
    }
    factory()?.handle_authorization_error(error).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A capability that recorded one `Required` scope and maps it to a challenge.
    struct RecordingAuthorization;

    impl ToolAuthorization for RecordingAuthorization {
        fn get_token(
            &self,
            _provider: ToolAuthProvider,
            _options: Option<ToolAuthOptions>,
        ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
            Box::pin(async { Err(ConnectionAuthError::required("candidate:fixture-oauth")) })
        }
        fn require_auth(
            &self,
            _provider: ToolAuthProvider,
            _options: Option<ToolAuthOptions>,
        ) -> ConnectionAuthError {
            ConnectionAuthError::required("candidate:fixture-oauth")
        }
        fn handle_error<'a>(
            &'a self,
            error: &BoxError,
        ) -> BoxFuture<'a, Option<AuthorizationSignal>> {
            let recorded = matches!(
                error.downcast_ref::<ConnectionAuthError>(),
                Some(ConnectionAuthError::Required(_))
            );
            Box::pin(async move { recorded.then(|| AuthorizationSignal::new(Vec::new())) })
        }
    }

    /// eve's approval responder throws the scoped error itself; adam's `get_token` returns a
    /// plain `ConnectionAuthError`, so the coordinator hands it back to the capability the
    /// authorizer ran with (agent-evaluate `automatic-approval`, agent-tools-hitl
    /// `authorized-response-oauth*`). Without a capability, and with no factory installed, the
    /// error maps to nothing.
    #[tokio::test]
    async fn maps_an_approval_authorizers_required_error_through_its_capability() {
        let auth: Arc<dyn ToolAuthorization> = Arc::new(RecordingAuthorization);
        let error: BoxError = Box::new(ConnectionAuthError::required("candidate:fixture-oauth"));
        assert!(
            handle_approval_response_policy_error(&error, Some(&auth))
                .await
                .is_some()
        );
        let other: BoxError = "boom".into();
        assert!(
            handle_approval_response_policy_error(&other, Some(&auth))
                .await
                .is_none()
        );
        assert!(
            handle_approval_response_policy_error(&error, None)
                .await
                .is_none()
        );
    }
}
