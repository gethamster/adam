//! Request-scoped current-project resolver for Vercel OIDC in local development
//! (`channel/auth/vercel-oidc-project.ts`).
//!
//! eve binds the resolver to one `Request` through a global `WeakMap`; adam attaches it to the
//! request's typed extensions.

use std::sync::Arc;

use adam_channel::http::ChannelRequest;
use futures::future::BoxFuture;

use crate::BoxError;
use crate::types::CurrentVercelProject;

/// Resolves the current local project for one request.
#[derive(Clone)]
pub struct VercelOidcProjectResolver(
    pub  Arc<
        dyn Fn() -> BoxFuture<'static, Result<Option<CurrentVercelProject>, BoxError>>
            + Send
            + Sync,
    >,
);

impl VercelOidcProjectResolver {
    pub fn new<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Option<CurrentVercelProject>, BoxError>>
            + Send
            + 'static,
    {
        Self(Arc::new(move || Box::pin(f())))
    }
}

/// Binds the current local project resolver to one request (`withVercelOidcProjectResolver`).
pub fn attach_vercel_oidc_project_resolver(
    request: &mut ChannelRequest,
    resolver: VercelOidcProjectResolver,
) {
    request.extensions.insert(resolver);
}

/// Resolves the current project bound to the request, if any.
pub async fn resolve_vercel_oidc_current_project(
    request: &ChannelRequest,
) -> Result<Option<CurrentVercelProject>, BoxError> {
    match request.extensions.get::<VercelOidcProjectResolver>() {
        None => Ok(None),
        Some(resolver) => (resolver.0)().await,
    }
}
