//! The connections-tier implementation of the harness's tool authorization capability
//! (`tools/auth.ts`, `execution/tool-auth.ts`).
//!
//! `adam-harness` owns the [`ToolAuthorizationFactory`] contract and falls back to an
//! "unavailable" capability when nothing installs one. This module installs the real thing:
//! every `ctx.get_token` / `ctx.require_auth` call routes through [`AuthorizationContext`], and
//! a tool that parks for sign-in has its `Required` error converted into an
//! [`AuthorizationSignal`] by the same scoped-authorization flow connections use.

use std::sync::Arc;

use adam_definitions::connection::{ConnectionAuthError, TokenResult, ToolAuthOptions};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::authorization::AuthorizationSignal;
use adam_harness::tool_auth::{
    TOOL_AUTHORIZATION_FACTORY_KEY, ToolAuthorization, ToolAuthorizationFactory,
};
use adam_protocol::SessionAuthContext;

pub use adam_definitions::connection::ToolAuthProvider;

use crate::authorization_context::AuthorizationContext;
use crate::scoped_authorization::ScopedAuthorizationRequiredError;

/// One tool execution's authorization capability.
pub struct ConnectionsToolAuthorization {
    context: AuthorizationContext,
}

impl ToolAuthorization for ConnectionsToolAuthorization {
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(self.context.get_token(provider, options))
    }

    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError {
        self.context.require_auth(provider, options)
    }

    fn run(
        &self,
        future: BoxFuture<'static, Result<ToolOutcome, ToolError>>,
    ) -> BoxFuture<'static, Result<ToolOutcome, ToolError>> {
        // The returned future outlives the borrow, so the boundary travels as a shared handle
        // and keeps the scope recorded by this capability's `get_token` / `require_auth`.
        let execution = self.context.execution_arc();
        Box::pin(async move { execution.run(future).await })
    }

    fn handle_error<'a>(&'a self, error: &BoxError) -> BoxFuture<'a, Option<AuthorizationSignal>> {
        let error = error.downcast_ref::<ConnectionAuthError>().cloned();
        Box::pin(async move {
            let error = error?;
            self.context
                .execution()
                .handle_error(error, None)
                .await
                .ok()
        })
    }
}

/// Creates authorization capabilities and starts interactive authorization for approval-response
/// policy errors.
pub struct ToolAuthorizationFactoryImpl;

impl ToolAuthorizationFactory for ToolAuthorizationFactoryImpl {
    fn create(
        &self,
        scope: &str,
        bound_responder: Option<SessionAuthContext>,
    ) -> Arc<dyn ToolAuthorization> {
        Arc::new(ConnectionsToolAuthorization {
            context: match bound_responder {
                Some(responder) => AuthorizationContext::for_approval_response(scope, responder),
                None => AuthorizationContext::new(scope, None),
            },
        })
    }

    fn handle_authorization_error(
        &self,
        error: &BoxError,
    ) -> BoxFuture<'_, Option<AuthorizationSignal>> {
        let scoped = error
            .downcast_ref::<ScopedAuthorizationRequiredError>()
            .map(|error| ScopedAuthorizationRequiredError {
                scoped: error.scoped.clone(),
                just_authorized: error.just_authorized,
                cause: error.cause.clone(),
            });
        Box::pin(async move {
            let scoped = scoped?;
            crate::scoped_authorization::handle_authorization_error(scoped, true)
                .await
                .ok()
        })
    }
}

/// Installs the connections-backed authorization factory for the current step.
pub fn install_tool_authorization_factory(ctx: &mut adam_context::ContextContainer) {
    ctx.set_virtual_context(
        &TOOL_AUTHORIZATION_FACTORY_KEY,
        Arc::new(ToolAuthorizationFactoryImpl) as Arc<dyn ToolAuthorizationFactory>,
    );
}

/// Namespaces an approval responder's auth key under the tool scope
/// (`namespaceApprovalAuthOptions`); the harness applies the same rule before delegating here.
pub fn namespace_approval_auth_options(
    scope: &str,
    options: Option<ToolAuthOptions>,
) -> Option<ToolAuthOptions> {
    let mut options = options?;
    if let Some(auth_key) = options.auth_key.take() {
        options.auth_key = Some(format!("{scope}:{auth_key}"));
    }
    Some(options)
}

#[cfg(test)]
mod tests {
    use adam_context::{ContextContainer, ContextReaderExt};
    use adam_definitions::connection::{CredentialOwner, GetTokenFn, StaticAuthorization};

    use super::*;

    fn provider(token: &'static str) -> ToolAuthProvider {
        let get_token: GetTokenFn = Arc::new(move |_request| {
            Box::pin(async move {
                Ok(TokenResult {
                    token: token.into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        });
        Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: None,
            get_token,
            evict: None,
        })
    }

    #[test]
    fn installs_itself_under_the_harness_factory_key() {
        let mut ctx = ContextContainer::new();
        install_tool_authorization_factory(&mut ctx);
        assert!(ctx.get(&TOOL_AUTHORIZATION_FACTORY_KEY).is_some());
    }

    #[tokio::test]
    async fn resolves_a_token_for_an_inline_provider() {
        let capability = ToolAuthorizationFactoryImpl.create("my_tool", None);
        let token = capability
            .get_token(provider("t"), None)
            .await
            .expect("a token");
        assert_eq!(token.token, "t");
    }

    #[test]
    fn require_auth_reports_the_derived_scope() {
        let capability = ToolAuthorizationFactoryImpl.create("my_tool", None);
        let error = capability.require_auth(provider("t"), None);
        assert!(
            error.to_string().contains("my_tool__inline_auth"),
            "{error}"
        );
    }

    #[test]
    fn namespaces_an_approval_auth_key() {
        let options = namespace_approval_auth_options(
            "my_tool",
            Some(ToolAuthOptions {
                auth_key: Some("github".into()),
                ..Default::default()
            }),
        )
        .expect("options");
        assert_eq!(options.auth_key.as_deref(), Some("my_tool:github"));
        assert!(namespace_approval_auth_options("my_tool", None).is_none());
    }

    #[tokio::test]
    async fn a_capability_maps_only_authorization_errors_it_recorded() {
        let capability = ToolAuthorizationFactoryImpl.create("my_tool", None);
        let unrelated: BoxError = "boom".into();
        assert!(capability.handle_error(&unrelated).await.is_none());
        // A `Required` error for a scope this capability never resolved has no recorded scope
        // to start authorization for.
        let foreign: BoxError = Box::new(
            adam_definitions::connection::ConnectionAuthError::required("other_scope"),
        );
        assert!(capability.handle_error(&foreign).await.is_none());
    }

    #[tokio::test]
    async fn returns_none_for_an_error_that_is_not_an_authorization_request() {
        let error: BoxError = "boom".into();
        assert!(
            ToolAuthorizationFactoryImpl
                .handle_authorization_error(&error)
                .await
                .is_none()
        );
    }
}
