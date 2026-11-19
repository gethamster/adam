//! Resolves and caches the auth provider for the active connection call
//! (`runtime/connections/resolve-authorization.ts`).
//!
//! Dynamic providers are cached for the execution step so token resolution, interactive OAuth
//! and eviction all use the same provider instance.

use std::sync::Arc;

use adam_context::{ContextReaderExt, current_context};
use adam_definitions::connection::{Authorization, ConnectionAuthDefinition, ConnectionAuthError};
use adam_definitions::context::SessionContext;
use indexmap::IndexMap;

use crate::resolved::ResolvedConnection;
use crate::session_context::connection_callback_context;

/// Cache of resolved dynamic auth providers, keyed by authorization scope.
pub type AuthorizationResolverCache = IndexMap<String, Arc<dyn Authorization>>;

adam_context::context_key!(
    transient
    pub static CONNECTION_AUTHORIZATION_RESOLVERS_KEY: AuthorizationResolverCache = "eve.connectionAuthorizationResolvers"
);

/// Resolves the auth provider for `connection`, invoking and caching a resolver form.
pub async fn resolve_connection_authorization(
    connection: &ResolvedConnection,
    ctx: Option<Arc<dyn SessionContext>>,
) -> Result<Option<Arc<dyn Authorization>>, ConnectionAuthError> {
    let Some(authorization) = connection.authorization() else {
        return Ok(None);
    };
    let resolver = match authorization {
        ConnectionAuthDefinition::Provider(provider) => return Ok(Some(Arc::clone(provider))),
        ConnectionAuthDefinition::Resolver(resolver) => Arc::clone(resolver),
    };

    let scope = connection.authorization_scope().to_string();
    let active = current_context();
    if let Some(active) = &active {
        let cached = {
            let guard = active.lock();
            guard
                .get(&CONNECTION_AUTHORIZATION_RESOLVERS_KEY)
                .and_then(|cache| cache.get(&scope).cloned())
        };
        if let Some(cached) = cached {
            return Ok(Some(cached));
        }
    }

    let session_context = ctx.unwrap_or_else(connection_callback_context);

    let provider = resolver(session_context).await.map_err(|error| {
        ConnectionAuthError::Other(format!(
            "Connection \"{}\" auth resolver: {error}",
            connection.connection_name
        ))
    })?;

    if let Some(active) = &active {
        let mut guard = active.lock();
        let mut cache = guard
            .get(&CONNECTION_AUTHORIZATION_RESOLVERS_KEY)
            .cloned()
            .unwrap_or_default();
        cache.insert(scope, Arc::clone(&provider));
        guard.set_virtual_context(&CONNECTION_AUTHORIZATION_RESOLVERS_KEY, cache);
    }

    Ok(Some(provider))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_context::{ContextContainer, share};
    use adam_definitions::connection::{
        ConnectionDefinition, CredentialOwner, GetTokenFn, McpClientConnectionDefinition,
        StaticAuthorization, TokenResult,
    };

    use super::*;

    fn get_token_fn() -> GetTokenFn {
        Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "t".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        })
    }

    fn provider() -> Arc<dyn Authorization> {
        Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: None,
            get_token: get_token_fn(),
            evict: None,
        })
    }

    fn connection(auth: Option<ConnectionAuthDefinition>) -> ResolvedConnection {
        ResolvedConnection::new(
            "linear",
            "Linear",
            Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                url: "https://mcp.linear.app/mcp".into(),
                protocol_version_discovery: None,
                forward_principal: None,
                description: "Linear".into(),
                auth,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: None,
                tools: None,
            })),
        )
        .with_instance_id(Some("connection:linear".into()))
    }

    #[tokio::test]
    async fn returns_none_when_the_connection_declares_no_authorization() {
        let resolved = resolve_connection_authorization(&connection(None), None)
            .await
            .expect("resolved");
        assert!(resolved.is_none());
    }

    #[tokio::test]
    async fn returns_a_static_provider_unchanged() {
        let resolved = resolve_connection_authorization(
            &connection(Some(ConnectionAuthDefinition::Provider(provider()))),
            None,
        )
        .await
        .expect("resolved");
        assert!(resolved.is_some());
    }

    #[tokio::test]
    async fn caches_a_dynamic_provider_for_the_step() {
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        CALLS.store(0, Ordering::SeqCst);
        let resolver = ConnectionAuthDefinition::Resolver(Arc::new(|_ctx| {
            CALLS.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(provider()) })
        }));
        let connection = connection(Some(resolver));
        let ctx = share(ContextContainer::new());

        let first = adam_context::scoped(
            ctx.clone(),
            resolve_connection_authorization(&connection, None),
        )
        .await
        .expect("resolved");
        let second = adam_context::scoped(
            ctx.clone(),
            resolve_connection_authorization(&connection, None),
        )
        .await
        .expect("resolved");

        assert!(first.is_some() && second.is_some());
        assert_eq!(CALLS.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn surfaces_a_resolver_failure_with_the_connection_name() {
        let resolver = ConnectionAuthDefinition::Resolver(Arc::new(|_ctx| {
            Box::pin(async { Err("boom".into()) })
        }));
        let ctx = share(ContextContainer::new());
        let Err(error) = adam_context::scoped(
            ctx.clone(),
            resolve_connection_authorization(&connection(Some(resolver)), None),
        )
        .await
        else {
            panic!("rejected");
        };
        assert!(
            error
                .to_string()
                .contains("Connection \"linear\" auth resolver"),
            "{error}"
        );
    }
}
