//! The shared `get_token` / `require_auth` capability, independent of the executing tool or
//! workflow (`runtime/authorization-context.ts`).

use std::sync::Arc;

use adam_context::keys::AUTH_KEY;
use adam_context::{ContextReaderExt, current_context};
use adam_definitions::BoxFuture;
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionAuthorizationContext, TokenResult,
    ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_protocol::SessionAuthContext;
use parking_lot::Mutex;

use crate::scoped_authorization::{
    AuthorizationExecution, CompleteAuthorizationFn, PrincipalBinding, ScopedAuthorization,
};

/// Remembers which anonymous inline provider a scope already used, so a second unnamed provider
/// is rejected instead of silently sharing the first one's callback URL.
#[derive(Default)]
struct InlineAuthState {
    anonymous_provider: Mutex<Option<ToolAuthProvider>>,
}

/// The capability handed to one tool execution or approval response.
pub struct AuthorizationContext {
    execution: Arc<AuthorizationExecution>,
    inline_auth_state: InlineAuthState,
    scope: String,
    bound_responder: Option<SessionAuthContext>,
}

impl AuthorizationContext {
    pub fn new(scope: impl Into<String>, bound_responder: Option<SessionAuthContext>) -> Self {
        let snapshot = bound_responder.or_else(|| {
            current_context().and_then(|ctx| ctx.lock().get(&AUTH_KEY).cloned().flatten())
        });
        Self::with_principal_snapshot(scope, snapshot)
    }

    /// Freezes an explicitly verified identity or its absence; never falls back to later ambient auth.
    pub fn with_principal_snapshot(
        scope: impl Into<String>,
        bound_responder: Option<SessionAuthContext>,
    ) -> Self {
        Self::with_principal_snapshot_and_completion(scope, bound_responder, None)
    }

    /// A native durable step supplies its completion boundary without changing the requester.
    #[doc(hidden)]
    pub fn with_principal_snapshot_and_completion(
        scope: impl Into<String>,
        bound_responder: Option<SessionAuthContext>,
        completion: Option<CompleteAuthorizationFn>,
    ) -> Self {
        Self {
            execution: Arc::new(AuthorizationExecution::new(completion)),
            inline_auth_state: InlineAuthState::default(),
            scope: scope.into(),
            bound_responder,
        }
    }

    /// Framework approval-response construction; candidate sign-in never reads or writes the
    /// ordinary turn's terminal failure memo.
    pub(crate) fn for_approval_response(scope: &str, responder: SessionAuthContext) -> Self {
        Self {
            execution: Arc::new(AuthorizationExecution::for_approval_response()),
            inline_auth_state: InlineAuthState::default(),
            scope: scope.into(),
            bound_responder: Some(responder),
        }
    }

    /// The execution boundary, for callers that drive `run`/`handle_error` directly.
    pub fn execution(&self) -> &AuthorizationExecution {
        &self.execution
    }

    /// A shared handle on the execution boundary, for `'static` futures such as `auth.run`.
    pub fn execution_arc(&self) -> Arc<AuthorizationExecution> {
        Arc::clone(&self.execution)
    }

    pub fn scope(&self) -> &str {
        &self.scope
    }

    fn resolve(
        &self,
        provider: ToolAuthProvider,
        options: Option<&ToolAuthOptions>,
    ) -> Result<ScopedAuthorization, ConnectionAuthError> {
        build_inline_scoped_authorization(
            &self.scope,
            self.bound_responder.clone(),
            &self.inline_auth_state,
            provider,
            options,
        )
    }

    /// `ctx.get_token(provider, options)`.
    pub async fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> Result<TokenResult, ConnectionAuthError> {
        let scoped = self.resolve(provider, options.as_ref())?;
        self.execution.get_token(scoped).await
    }

    /// Looks up a separately verified approver without entering interactive authorization.
    /// Only provider/authKey ambiguity state is shared; credential caches remain principal-keyed.
    pub async fn get_responder_token(
        &self,
        responder: SessionAuthContext,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> Result<TokenResult, ConnectionAuthError> {
        if responder.principal_type == "anonymous"
            || responder.principal_id.is_empty()
            || responder.authenticator.is_empty()
        {
            return Err(crate::errors::connection_authorization_failed(
                &self.scope,
                crate::errors::ConnectionAuthorizationFailedErrorOptions {
                    message: Some(
                        "Approver credential lookup requires an authenticated principal.".into(),
                    ),
                    reason: Some("principal_required".into()),
                    retryable: Some(false),
                },
            ));
        }
        let scoped = build_inline_scoped_authorization(
            &self.scope,
            Some(responder),
            &self.inline_auth_state,
            provider,
            options.as_ref(),
        )?;
        match crate::scoped_authorization::resolve_scoped_token(&scoped).await {
            Err(ConnectionAuthError::Required(_)) => Err(crate::errors::connection_authorization_failed(
                &scoped.scope,
                crate::errors::ConnectionAuthorizationFailedErrorOptions {
                    message: Some("The approver must authorize this provider separately before this approved call can continue.".into()),
                    reason: Some("approver_authorization_required".into()),
                    retryable: Some(false),
                },
            )),
            result => result,
        }
    }

    /// `ctx.require_auth(provider, options)`.
    pub fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ConnectionAuthError {
        match self.resolve(provider, options.as_ref()) {
            Ok(scoped) => self.execution.require_auth(scoped),
            Err(error) => error,
        }
    }

    /// `auth.run(execute)`.
    pub fn run(
        &self,
        future: BoxFuture<'static, Result<ToolOutcome, ToolError>>,
    ) -> BoxFuture<'_, Result<ToolOutcome, ToolError>> {
        Box::pin(self.execution.run(future))
    }
}

fn build_inline_scoped_authorization(
    scope: &str,
    bound_responder: Option<SessionAuthContext>,
    inline_auth_state: &InlineAuthState,
    provider: ToolAuthProvider,
    options: Option<&ToolAuthOptions>,
) -> Result<ScopedAuthorization, ConnectionAuthError> {
    let authorization = normalize_inline_provider(Arc::clone(&provider), options)?;
    let scope = match options.and_then(|options| options.auth_key.as_deref()) {
        None => derive_inline_scope(scope, authorization.as_ref(), &provider, inline_auth_state)?,
        Some(auth_key) => validate_inline_auth_key(auth_key)?,
    };
    Ok(ScopedAuthorization {
        bound_responder,
        principal_binding: PrincipalBinding::Frozen,
        instance_id: None,
        scope,
        authorization,
        connection: options
            .and_then(|options| options.connection.clone())
            .unwrap_or_else(|| ConnectionAuthorizationContext { url: String::new() }),
    })
}

/// eve re-validates the authored provider object here; adam's provider is already typed, so the
/// only inline-time adjustment left is the optional `display_name` override.
fn normalize_inline_provider(
    provider: ToolAuthProvider,
    options: Option<&ToolAuthOptions>,
) -> Result<Arc<dyn Authorization>, ConnectionAuthError> {
    let Some(display_name) = options.and_then(|options| options.display_name.clone()) else {
        return Ok(provider);
    };
    if display_name.is_empty() {
        return Err(ConnectionAuthError::Other(
            "ctx.getToken: The \"options.displayName\" field must be a non-empty string."
                .to_string(),
        ));
    }
    Ok(Arc::new(DisplayNameOverride {
        inner: provider,
        display_name,
    }))
}

fn derive_inline_scope(
    scope: &str,
    authorization: &dyn Authorization,
    provider: &ToolAuthProvider,
    inline_auth_state: &InlineAuthState,
) -> Result<String, ConnectionAuthError> {
    if let Some(connector) = authorization.connector() {
        return Ok(format!("{scope}__{}", sanitize_scope_segment(connector)));
    }

    let mut anonymous = inline_auth_state.anonymous_provider.lock();
    match anonymous.as_ref() {
        None => *anonymous = Some(Arc::clone(provider)),
        Some(existing) if Arc::ptr_eq(existing, provider) => {}
        Some(_) => {
            return Err(ConnectionAuthError::Other(
                "ctx.getToken: Multiple inline auth providers without provider metadata need explicit auth keys. Pass options.authKey for each provider, for example ctx.getToken(auth, { authKey: \"github\" })."
                    .to_string(),
            ));
        }
    }
    Ok(format!("{scope}__inline_auth"))
}

fn validate_inline_auth_key(auth_key: &str) -> Result<String, ConnectionAuthError> {
    let legal = !auth_key.is_empty()
        && auth_key.chars().all(|character| {
            character.is_ascii_alphanumeric()
                || character == '_'
                || character == '-'
                || character == '.'
                || character == ':'
        });
    if !legal {
        return Err(ConnectionAuthError::Other(
            "ctx.getToken: The \"options.authKey\" field must contain only letters, digits, \"_\", \"-\", \".\", or \":\"."
                .to_string(),
        ));
    }
    Ok(auth_key.to_string())
}

fn sanitize_scope_segment(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut in_run = false;
    for character in value.chars() {
        if character.is_ascii_alphanumeric()
            || character == '_'
            || character == '-'
            || character == '.'
            || character == ':'
        {
            out.push(character);
            in_run = false;
        } else if !in_run {
            out.push('_');
            in_run = true;
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "provider".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Wraps a provider so the caller's `display_name` wins over the strategy's.
struct DisplayNameOverride {
    inner: Arc<dyn Authorization>,
    display_name: String,
}

impl Authorization for DisplayNameOverride {
    fn credential_owner(&self) -> adam_definitions::connection::CredentialOwner {
        self.inner.credential_owner()
    }
    fn display_name(&self) -> Option<&str> {
        Some(&self.display_name)
    }
    fn connector(&self) -> Option<&str> {
        self.inner.connector()
    }
    fn get_token(
        &self,
        request: adam_definitions::connection::TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        self.inner.get_token(request)
    }
    fn evict(&self, request: adam_definitions::connection::TokenRequest) -> BoxFuture<'_, ()> {
        self.inner.evict(request)
    }
    fn invalidate_rejected_token<'a>(
        &'a self,
        request: adam_definitions::connection::TokenRequest,
        rejected: &'a str,
    ) -> BoxFuture<'a, ()> {
        self.inner.invalidate_rejected_token(request, rejected)
    }
    fn interactive(&self) -> Option<&dyn adam_definitions::connection::InteractiveAuthorization> {
        self.inner.interactive()
    }
}

#[cfg(test)]
mod tests {
    use adam_definitions::connection::{CredentialOwner, GetTokenFn, StaticAuthorization};

    use super::*;

    fn provider(connector: Option<&str>) -> ToolAuthProvider {
        let get_token: GetTokenFn = Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "t".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        });
        Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: connector.map(str::to_string),
            get_token,
            evict: None,
        })
    }

    fn context() -> AuthorizationContext {
        AuthorizationContext::new("my_tool", None)
    }

    #[test]
    fn derives_a_scope_from_the_provider_connector() {
        let scoped = context()
            .resolve(provider(Some("okta/myagent")), None)
            .expect("scoped");
        assert_eq!(scoped.scope, "my_tool__okta_myagent");
    }

    #[test]
    fn derives_one_anonymous_inline_scope() {
        let ctx = context();
        let anonymous = provider(None);
        let scoped = ctx.resolve(Arc::clone(&anonymous), None).expect("scoped");
        assert_eq!(scoped.scope, "my_tool__inline_auth");
        assert_eq!(
            ctx.resolve(anonymous, None).expect("scoped").scope,
            "my_tool__inline_auth"
        );
    }

    #[test]
    fn rejects_a_second_anonymous_inline_provider() {
        let ctx = context();
        ctx.resolve(provider(None), None).expect("scoped");
        let error = ctx.resolve(provider(None), None).expect_err("rejected");
        assert!(
            error.to_string().contains("need explicit auth keys"),
            "{error}"
        );
    }

    #[test]
    fn uses_an_explicit_auth_key_as_the_scope() {
        let options = ToolAuthOptions {
            auth_key: Some("github".into()),
            ..Default::default()
        };
        let scoped = context()
            .resolve(provider(None), Some(&options))
            .expect("scoped");
        assert_eq!(scoped.scope, "github");
    }

    #[test]
    fn rejects_an_illegal_auth_key() {
        let options = ToolAuthOptions {
            auth_key: Some("git hub".into()),
            ..Default::default()
        };
        let error = context()
            .resolve(provider(None), Some(&options))
            .expect_err("rejected");
        assert!(
            error.to_string().contains("must contain only letters"),
            "{error}"
        );
    }

    #[test]
    fn overrides_the_display_name_from_the_options() {
        let options = ToolAuthOptions {
            display_name: Some("Salesforce".into()),
            ..Default::default()
        };
        let scoped = context()
            .resolve(provider(None), Some(&options))
            .expect("scoped");
        assert_eq!(scoped.authorization.display_name(), Some("Salesforce"));
    }

    #[test]
    fn rejects_an_empty_display_name() {
        let options = ToolAuthOptions {
            display_name: Some(String::new()),
            ..Default::default()
        };
        let error = context()
            .resolve(provider(None), Some(&options))
            .expect_err("rejected");
        assert!(
            error.to_string().contains("must be a non-empty string"),
            "{error}"
        );
    }

    #[test]
    fn carries_the_connection_metadata_from_the_options() {
        let options = ToolAuthOptions {
            connection: Some(ConnectionAuthorizationContext {
                url: "https://api.example.com".into(),
            }),
            ..Default::default()
        };
        let scoped = context()
            .resolve(provider(None), Some(&options))
            .expect("scoped");
        assert_eq!(scoped.connection.url, "https://api.example.com");
    }

    #[test]
    fn sanitizes_a_connector_that_is_all_separators() {
        assert_eq!(sanitize_scope_segment("///"), "provider");
        assert_eq!(sanitize_scope_segment("a b"), "a_b");
    }

    #[tokio::test]
    async fn resolves_a_token_through_the_execution_boundary() {
        let token = context()
            .get_token(provider(None), None)
            .await
            .expect("a token");
        assert_eq!(token.token, "t");
    }
}

#[cfg(test)]
mod principal_snapshot_tests {
    use super::*;
    use adam_context::{ContextContainer, scoped, share, with_context};
    use adam_definitions::connection::{ConnectionPrincipal, CredentialOwner, StaticAuthorization};

    fn auth(id: &str) -> SessionAuthContext {
        SessionAuthContext {
            attributes: Default::default(),
            authenticator: "custom-a".into(),
            issuer: Some("tenant".into()),
            principal_id: id.into(),
            principal_type: "user".into(),
            subject: None,
        }
    }
    fn user_provider() -> ToolAuthProvider {
        Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::User,
            display_name: None,
            connector: None,
            evict: None,
            get_token: Arc::new(|request| {
                Box::pin(async move {
                    Ok(TokenResult {
                        token: match request.principal {
                            ConnectionPrincipal::User { id, .. } => id,
                            _ => "app".into(),
                        },
                        expires_at: None,
                        provider_subject: None,
                    })
                })
            }),
        })
    }
    fn container(auth: Option<SessionAuthContext>) -> adam_context::SharedContext {
        let mut ctx = ContextContainer::new();
        ctx.set(&AUTH_KEY, auth);
        share(ctx)
    }

    #[tokio::test]
    async fn inline_authorization_freezes_the_verified_constructor_principal() {
        let alice = container(Some(auth("alice")));
        let authorization = with_context(&alice, || AuthorizationContext::new("tool", None));
        let bob = container(Some(auth("bob")));
        let token = scoped(bob, authorization.get_token(user_provider(), None))
            .await
            .unwrap();
        assert_eq!(token.token, "alice");
    }

    #[tokio::test]
    async fn an_explicit_missing_snapshot_never_adopts_a_later_ambient_user() {
        let authorization = AuthorizationContext::with_principal_snapshot("tool", None);
        let bob = container(Some(auth("bob")));
        assert!(
            scoped(bob, authorization.get_token(user_provider(), None))
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod invalidation_forwarding_tests {
    use super::*;
    use adam_definitions::connection::{ConnectionPrincipal, CredentialOwner, TokenRequest};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Strategy {
        evictions: Arc<AtomicUsize>,
        rejected: Arc<Mutex<Vec<String>>>,
    }
    impl Authorization for Strategy {
        fn credential_owner(&self) -> CredentialOwner {
            CredentialOwner::App
        }
        fn get_token(
            &self,
            _: TokenRequest,
        ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
            Box::pin(async { Err(ConnectionAuthError::required("test")) })
        }
        fn evict(&self, _: TokenRequest) -> BoxFuture<'_, ()> {
            self.evictions.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        }
        fn invalidate_rejected_token<'a>(
            &'a self,
            _: TokenRequest,
            rejected: &'a str,
        ) -> BoxFuture<'a, ()> {
            self.rejected.lock().push(rejected.into());
            Box::pin(async {})
        }
    }
    #[tokio::test]
    async fn display_name_override_preserves_exact_rejection_invalidation() {
        let evictions = Arc::new(AtomicUsize::new(0));
        let rejected = Arc::new(Mutex::new(Vec::new()));
        let provider = Arc::new(Strategy {
            evictions: evictions.clone(),
            rejected: rejected.clone(),
        });
        let context = AuthorizationContext::new("tool", None);
        let scoped = context
            .resolve(
                provider,
                Some(&ToolAuthOptions {
                    display_name: Some("Custom name".into()),
                    ..Default::default()
                }),
            )
            .unwrap();
        scoped
            .authorization
            .invalidate_rejected_token(
                TokenRequest {
                    principal: ConnectionPrincipal::App,
                    connection: Default::default(),
                },
                "old-token",
            )
            .await;
        assert_eq!(evictions.load(Ordering::SeqCst), 0);
        assert_eq!(*rejected.lock(), vec!["old-token"]);
    }
}

#[cfg(test)]
mod approver_tests {
    use super::*;
    use adam_context::{ContextContainer, scoped, share};
    use adam_definitions::connection::{ConnectionPrincipal, CredentialOwner, StaticAuthorization};
    use serde_json::json;
    fn actor(id: &str) -> SessionAuthContext {
        serde_json::from_value(json!({"attributes":{"private":id},"authenticator":"verified","issuer":format!("issuer-{id}"),"principalId":id,"principalType":"user"})).unwrap()
    }
    fn provider(seen: Arc<Mutex<Vec<String>>>, required: bool) -> ToolAuthProvider {
        Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::User,
            display_name: None,
            connector: None,
            evict: None,
            get_token: Arc::new(move |request| {
                let ConnectionPrincipal::User {
                    id,
                    issuer,
                    attributes,
                } = request.principal
                else {
                    panic!("user");
                };
                assert_eq!(issuer, actor(&id).issuer);
                assert_eq!(attributes, Some(actor(&id).attributes));
                seen.lock().push(id.clone());
                Box::pin(async move {
                    if required && id == "bob" {
                        Err(ConnectionAuthError::required("provider"))
                    } else {
                        Ok(TokenResult {
                            token: format!("token-{id}"),
                            expires_at: None,
                            provider_subject: None,
                        })
                    }
                })
            }),
        })
    }
    #[tokio::test]
    async fn requester_and_approver_share_auth_key_bookkeeping_but_never_principal_credentials() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let first = provider(seen.clone(), false);
        let second = provider(seen.clone(), false);
        let mut context = ContextContainer::new();
        context.set(&AUTH_KEY, Some(actor("alice")));
        scoped(share(context),async {
            let auth=AuthorizationContext::new("shared",None);
            assert_eq!(auth.get_token(first.clone(),None).await.unwrap().token,"token-alice");
            assert_eq!(auth.get_responder_token(actor("bob"),first.clone(),None).await.unwrap().token,"token-bob");
            assert!(matches!(auth.get_responder_token(actor("bob"),second.clone(),None).await,Err(ConnectionAuthError::Other(message))if message.contains("explicit auth keys")));
            let options=Some(ToolAuthOptions {auth_key:Some("explicit".into()),..Default::default()});
            assert_eq!(auth.get_token(first,options.clone()).await.unwrap().token,"token-alice");
            assert_eq!(auth.get_responder_token(actor("bob"),second,options).await.unwrap().token,"token-bob");
        }).await;
        assert_eq!(seen.lock().as_slice(), ["alice", "bob", "alice", "bob"]);
    }
    #[tokio::test]
    async fn required_approver_lookup_leaves_no_requester_auth_memo_signal_or_signin_state() {
        let mut context = ContextContainer::new();
        context.set(&AUTH_KEY, Some(actor("alice")));
        let context = share(context);
        scoped(context.clone(),async {
            let auth=AuthorizationContext::new("shared",None);let provider=provider(Arc::default(),true);
            let error=auth.get_responder_token(actor("bob"),provider.clone(),None).await.unwrap_err();
            assert!(matches!(error,ConnectionAuthError::Failed(failure) if failure.reason.as_deref()==Some("approver_authorization_required") && !failure.retryable));
            assert!(auth.execution().handle_error(ConnectionAuthError::required("shared__inline_auth"),None).await.is_err(),"no Required memo was left for later requester execution");
            assert_eq!(auth.get_token(provider,None).await.unwrap().token,"token-alice");
            let mut anonymous=actor("anonymous");anonymous.principal_type="anonymous".into();
            let app:ToolAuthProvider=Arc::new(StaticAuthorization {credential_owner:CredentialOwner::App,display_name:None,connector:None,evict:None,get_token:Arc::new(|_|panic!("anonymous approver cannot receive app credentials"))});
            assert!(matches!(auth.get_responder_token(anonymous,app,None).await,Err(ConnectionAuthError::Failed(error))if error.reason.as_deref()==Some("principal_required")));

        }).await;
        assert!(
            context
                .lock()
                .get(&adam_harness::tool_interrupts::PENDING_TOOL_INTERRUPTS_KEY)
                .is_none()
        );
        assert!(
            context
                .lock()
                .get(&adam_harness::authorization::PENDING_AUTHORIZATION_RESULT_KEY)
                .is_none()
        );
    }
}
