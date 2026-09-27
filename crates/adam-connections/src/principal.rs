//! Principal resolution for connections (`runtime/connections/principal.ts`).
//!
//! This module is the one place the runtime bridges session-layer vocabulary
//! (`"service" | "user" | "runtime" | "unknown"`) to the connection-layer vocabulary
//! (`"app" | "user"`) that connection authors see. Every runtime call site that needs a
//! [`ConnectionPrincipal`] routes through [`resolve_connection_principal`], and every cache
//! lookup keyed by principal routes through [`principal_key`].

use adam_context::keys::AUTH_KEY;
use adam_context::{ContextContainer, ContextReaderExt, current_context};
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionPrincipal, CredentialOwner,
};
use adam_protocol::{AuthAttributeValue, SessionAuthContext};

use crate::errors::{ConnectionAuthorizationFailedErrorOptions, connection_authorization_failed};

/// Stable string key identifying one principal within a connection's per-principal token cache.
///
/// - app → `"app"`, shared across all sessions.
/// - user → `["user", issuer, id]` JSON, so user-provided separators and percent sequences
///   cannot alias cache entries.
pub fn principal_key(principal: &ConnectionPrincipal) -> String {
    principal.key()
}

/// Resolves the [`ConnectionPrincipal`] for one connection from the ambient context.
pub fn resolve_connection_principal(
    connection_name: &str,
    authorization: &dyn Authorization,
) -> Result<ConnectionPrincipal, ConnectionAuthError> {
    let ctx = current_context();
    let current = ctx
        .as_ref()
        .and_then(|ctx| ctx.lock().get(&AUTH_KEY).cloned().flatten());
    resolve_connection_principal_from_auth(
        connection_name,
        authorization,
        current.as_ref(),
        ctx.is_some(),
    )
}

/// Resolves the principal against an explicitly supplied container (a durable step that
/// deserialized its own context).
pub fn resolve_connection_principal_in(
    connection_name: &str,
    authorization: &dyn Authorization,
    ctx: Option<&ContextContainer>,
) -> Result<ConnectionPrincipal, ConnectionAuthError> {
    let current = ctx.and_then(|ctx| ctx.get(&AUTH_KEY).cloned().flatten());
    resolve_connection_principal_from_auth(
        connection_name,
        authorization,
        current.as_ref(),
        ctx.is_some(),
    )
}

/// Resolves a connection principal from an explicitly bound session identity.
///
/// `has_context` distinguishes "no eve context at all" from "a context without an
/// authenticated user", which changes the diagnostic exactly as eve's does.
pub fn resolve_connection_principal_from_auth(
    connection_name: &str,
    authorization: &dyn Authorization,
    current: Option<&SessionAuthContext>,
    has_context: bool,
) -> Result<ConnectionPrincipal, ConnectionAuthError> {
    if authorization.credential_owner() == CredentialOwner::App {
        return Ok(ConnectionPrincipal::App);
    }

    let Some(current) = current.filter(|current| current.principal_type == "user") else {
        return Err(connection_authorization_failed(
            connection_name,
            ConnectionAuthorizationFailedErrorOptions {
                message: Some(build_user_principal_required_message(
                    connection_name,
                    authorization,
                    has_context,
                    current,
                )),
                reason: Some("principal_required".into()),
                retryable: Some(false),
            },
        ));
    };

    if authorization.connector().is_some() && is_development_user(current) {
        return Ok(ConnectionPrincipal::User {
            id: current
                .subject
                .clone()
                .unwrap_or_else(|| current.principal_id.clone()),
            issuer: None,
            attributes: Some(current.attributes.clone()),
        });
    }

    Ok(ConnectionPrincipal::User {
        id: current.principal_id.clone(),
        issuer: current
            .issuer
            .clone()
            .or_else(|| Some(current.authenticator.clone())),
        attributes: Some(current.attributes.clone()),
    })
}

/// A broker-issued OIDC principal minted for local development, whose subject is the raw user
/// id. eve gates this on the Vercel OIDC issuer allowlist; adam's broker replaces Vercel
/// Connect, so the gate is the connector marker plus the development environment claim.
fn is_development_user(current: &SessionAuthContext) -> bool {
    current.authenticator == "oidc"
        && attribute(current, "environment") == Some("development")
        && current.subject.is_some()
        && current.subject.as_deref() == attribute(current, "user_id")
}

fn attribute<'a>(current: &'a SessionAuthContext, name: &str) -> Option<&'a str> {
    match current.attributes.get(name) {
        Some(AuthAttributeValue::One(value)) => Some(value.as_str()),
        Some(AuthAttributeValue::Many(values)) => values.first().map(String::as_str),
        None => None,
    }
}

fn build_user_principal_required_message(
    connection_name: &str,
    authorization: &dyn Authorization,
    has_context: bool,
    current: Option<&SessionAuthContext>,
) -> String {
    let detail = if !has_context {
        "it was invoked outside an eve context, so no authenticated user can be resolved."
            .to_string()
    } else if let Some(current) = current {
        if authorization.connector().is_some() && current.authenticator == "local-dev" {
            "the local request fell back to local development access instead of authenticating a user. Ensure the deployment's route auth is configured and can mint an identity token, then retry.".to_string()
        } else {
            format!(
                "the active session is scoped to \"{}\", not an authenticated user.",
                current.principal_type
            )
        }
    } else {
        "the active session has no authenticated user.".to_string()
    };

    format!(
        "Connection \"{connection_name}\" is user-scoped, but {detail} \
User-scoped connections require route auth that resolves an authenticated user. \
If this connection should use credentials shared by the agent instead, configure it as an app-scoped connection."
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use adam_context::{share, with_context};
    use adam_definitions::connection::{GetTokenFn, StaticAuthorization, TokenResult};

    use crate::errors::is_connection_authorization_failed_error;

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

    fn authorization(owner: CredentialOwner, connector: Option<&str>) -> Arc<dyn Authorization> {
        Arc::new(StaticAuthorization {
            credential_owner: owner,
            display_name: None,
            connector: connector.map(str::to_string),
            get_token: get_token_fn(),
            evict: None,
        })
    }

    fn app_auth() -> Arc<dyn Authorization> {
        authorization(CredentialOwner::App, None)
    }

    fn user_auth_def() -> Arc<dyn Authorization> {
        authorization(CredentialOwner::User, None)
    }

    fn connect_user_auth_def() -> Arc<dyn Authorization> {
        authorization(CredentialOwner::User, Some("mcp.notion.com/notion"))
    }

    fn user_auth() -> SessionAuthContext {
        SessionAuthContext {
            attributes: BTreeMap::new(),
            authenticator: "jwt-hmac".into(),
            issuer: None,
            principal_id: "user-123".into(),
            principal_type: "user".into(),
            subject: None,
        }
    }

    fn ctx_with_auth(current: Option<SessionAuthContext>) -> ContextContainer {
        let mut container = ContextContainer::new();
        container.set(&AUTH_KEY, current);
        container
    }

    fn attributes(pairs: &[(&str, &str)]) -> BTreeMap<String, AuthAttributeValue> {
        pairs
            .iter()
            .map(|(key, value)| {
                (
                    (*key).to_string(),
                    AuthAttributeValue::One((*value).to_string()),
                )
            })
            .collect()
    }

    fn user_principal(
        id: &str,
        issuer: Option<&str>,
        attrs: BTreeMap<String, AuthAttributeValue>,
    ) -> ConnectionPrincipal {
        ConnectionPrincipal::User {
            id: id.into(),
            issuer: issuer.map(str::to_string),
            attributes: Some(attrs),
        }
    }

    // --- principal_key ---

    #[test]
    fn collapses_every_app_principal_to_the_string_app() {
        assert_eq!(principal_key(&ConnectionPrincipal::App), "app");
    }

    #[test]
    fn encodes_user_principals_with_their_issuer_to_avoid_cross_idp_collisions() {
        assert_eq!(
            principal_key(&user_principal("u1", Some("google"), BTreeMap::new())),
            "[\"user\",\"google\",\"u1\"]"
        );
        assert_eq!(
            principal_key(&user_principal("u1", Some("slack"), BTreeMap::new())),
            "[\"user\",\"slack\",\"u1\"]"
        );
    }

    #[test]
    fn differentiates_two_users_from_the_same_issuer() {
        assert_ne!(
            principal_key(&user_principal("alice", Some("google"), BTreeMap::new())),
            principal_key(&user_principal("bob", Some("google"), BTreeMap::new()))
        );
    }

    #[test]
    fn keys_an_issuerless_user_by_its_user_id() {
        assert_eq!(
            principal_key(&user_principal("user_123", None, BTreeMap::new())),
            "[\"user\",null,\"user_123\"]"
        );
    }

    #[test]
    fn does_not_collide_when_issuer_and_id_contain_separators() {
        let first = principal_key(&user_principal("b:c", Some("a"), BTreeMap::new()));
        let second = principal_key(&user_principal("c", Some("a:b"), BTreeMap::new()));
        assert_ne!(first, second);
    }

    #[test]
    fn does_not_conflate_percent_sequences_with_their_decoded_separators() {
        let encoded = principal_key(&user_principal("b%3Ac", Some("a"), BTreeMap::new()));
        let separator = principal_key(&user_principal("b:c", Some("a"), BTreeMap::new()));
        assert_ne!(encoded, separator);
    }

    // --- resolve_connection_principal ---

    #[test]
    fn returns_a_fresh_app_principal_for_app_typed_connections_without_consulting_auth() {
        let ctx = share(ctx_with_auth(None));
        let principal = with_context(&ctx, || {
            resolve_connection_principal("linear", app_auth().as_ref())
        })
        .expect("app principal");
        assert_eq!(principal, ConnectionPrincipal::App);
    }

    #[test]
    fn projects_the_current_auth_context_into_a_user_principal() {
        let ctx = share(ctx_with_auth(Some(SessionAuthContext {
            issuer: Some("idp".into()),
            ..user_auth()
        })));
        let principal = with_context(&ctx, || {
            resolve_connection_principal("linear", user_auth_def().as_ref())
        })
        .expect("user principal");
        assert_eq!(
            principal,
            user_principal("user-123", Some("idp"), BTreeMap::new())
        );
    }

    #[test]
    fn falls_back_to_authenticator_when_issuer_is_missing() {
        let ctx = share(ctx_with_auth(Some(user_auth())));
        let principal = with_context(&ctx, || {
            resolve_connection_principal("linear", user_auth_def().as_ref())
        })
        .expect("user principal");
        assert_eq!(
            principal,
            user_principal("user-123", Some("jwt-hmac"), BTreeMap::new())
        );
    }

    #[test]
    fn projects_a_development_user_without_its_reserved_oidc_issuer() {
        let attrs = attributes(&[("environment", "development"), ("user_id", "user_123")]);
        let ctx = share(ctx_with_auth(Some(SessionAuthContext {
            attributes: attrs.clone(),
            authenticator: "oidc".into(),
            issuer: Some("https://idp.example/team_123".into()),
            principal_id: "https://idp.example/team_123:user_123".into(),
            principal_type: "user".into(),
            subject: Some("user_123".into()),
        })));
        let principal = with_context(&ctx, || {
            resolve_connection_principal("notion", connect_user_auth_def().as_ref())
        })
        .expect("user principal");
        assert_eq!(principal, user_principal("user_123", None, attrs));
    }

    #[test]
    fn preserves_a_development_users_issuer_for_non_connector_authorization() {
        let attrs = attributes(&[("environment", "development"), ("user_id", "user_123")]);
        let ctx = share(ctx_with_auth(Some(SessionAuthContext {
            attributes: attrs.clone(),
            authenticator: "oidc".into(),
            issuer: Some("https://idp.example/team_123".into()),
            principal_id: "https://idp.example/team_123:user_123".into(),
            principal_type: "user".into(),
            subject: Some("user_123".into()),
        })));
        let principal = with_context(&ctx, || {
            resolve_connection_principal("custom", user_auth_def().as_ref())
        })
        .expect("user principal");
        assert_eq!(
            principal,
            user_principal(
                "https://idp.example/team_123:user_123",
                Some("https://idp.example/team_123"),
                attrs
            )
        );
    }

    #[test]
    fn preserves_the_full_session_auth_attributes_on_the_principal() {
        let attrs: BTreeMap<String, AuthAttributeValue> = BTreeMap::from([
            (
                "email".to_string(),
                AuthAttributeValue::One("a@b.com".into()),
            ),
            (
                "roles".to_string(),
                AuthAttributeValue::Many(vec!["admin".into(), "viewer".into()]),
            ),
        ]);
        let ctx = share(ctx_with_auth(Some(SessionAuthContext {
            attributes: attrs.clone(),
            ..user_auth()
        })));
        let principal = with_context(&ctx, || {
            resolve_connection_principal("linear", user_auth_def().as_ref())
        })
        .expect("user principal");
        match principal {
            ConnectionPrincipal::User { attributes, .. } => assert_eq!(attributes, Some(attrs)),
            other => panic!("expected a user principal, got {other:?}"),
        }
    }

    #[test]
    fn throws_principal_required_non_retryable_when_auth_is_null() {
        let ctx = share(ctx_with_auth(None));
        let error = with_context(&ctx, || {
            resolve_connection_principal("linear", user_auth_def().as_ref())
        })
        .expect_err("principal_required");
        assert!(is_connection_authorization_failed_error(&error));
        let ConnectionAuthError::Failed(failed) = &error else {
            panic!("failed variant");
        };
        assert_eq!(failed.reason.as_deref(), Some("principal_required"));
        assert!(!failed.retryable);
        assert_eq!(failed.connection_name, "linear");
        assert!(
            failed
                .message
                .contains("route auth that resolves an authenticated user")
        );
    }

    #[test]
    fn throws_principal_required_when_the_current_auth_is_non_user() {
        let ctx = share(ctx_with_auth(Some(SessionAuthContext {
            principal_type: "service".into(),
            ..user_auth()
        })));
        let error = with_context(&ctx, || {
            resolve_connection_principal("linear", user_auth_def().as_ref())
        })
        .expect_err("principal_required");
        assert!(
            error
                .to_string()
                .contains("the active session is scoped to \"service\""),
            "{error}"
        );
    }

    #[test]
    fn explains_when_a_local_connector_request_has_no_authenticated_user() {
        let ctx = share(ctx_with_auth(Some(SessionAuthContext {
            attributes: BTreeMap::new(),
            authenticator: "local-dev".into(),
            issuer: None,
            principal_id: "local-dev".into(),
            principal_type: "local-dev".into(),
            subject: None,
        })));
        let error = with_context(&ctx, || {
            resolve_connection_principal("notion", connect_user_auth_def().as_ref())
        })
        .expect_err("principal_required");
        assert!(
            error
                .to_string()
                .contains("fell back to local development access"),
            "{error}"
        );
    }

    #[test]
    fn accepts_an_explicit_ctx_argument_and_bypasses_the_ambient_scope() {
        let container = ctx_with_auth(Some(SessionAuthContext {
            issuer: Some("idp".into()),
            principal_id: "u1".into(),
            ..user_auth()
        }));
        let principal =
            resolve_connection_principal_in("linear", user_auth_def().as_ref(), Some(&container))
                .expect("user principal");
        assert_eq!(
            principal,
            user_principal("u1", Some("idp"), BTreeMap::new())
        );
    }

    #[test]
    fn returns_an_app_principal_when_no_context_is_active() {
        let principal = resolve_connection_principal_in("linear", app_auth().as_ref(), None)
            .expect("app principal");
        assert_eq!(principal, ConnectionPrincipal::App);
    }

    #[test]
    fn throws_principal_required_for_user_typed_connections_when_no_context_is_active() {
        let error = resolve_connection_principal_in("linear", user_auth_def().as_ref(), None)
            .expect_err("principal_required");
        assert!(is_connection_authorization_failed_error(&error));
        let ConnectionAuthError::Failed(failed) = &error else {
            panic!("failed variant");
        };
        assert_eq!(failed.reason.as_deref(), Some("principal_required"));
        assert!(!failed.retryable);
        assert!(
            failed.message.contains("outside an eve context"),
            "{failed:?}"
        );
        assert!(failed.message.contains("credentials shared by the agent"));
    }

    /// eve: "resolves from a durable-step-style ctx with AuthKey but no derived SessionKey" —
    /// guards that resolution never depends on the virtual SessionKey a durable step has not
    /// yet reconstructed (adam_context::keys::SESSION_KEY is populated only inside runStep).
    #[test]
    fn resolves_from_a_durable_step_style_ctx_with_authkey_but_no_derived_session_key() {
        let container = ctx_with_auth(Some(SessionAuthContext {
            issuer: Some("idp".into()),
            principal_id: "durable-user".into(),
            ..user_auth()
        }));
        let principal =
            resolve_connection_principal_in("linear", user_auth_def().as_ref(), Some(&container))
                .expect("user principal");
        assert_eq!(
            principal,
            user_principal("durable-user", Some("idp"), BTreeMap::new())
        );
    }
}
