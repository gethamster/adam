//! Snippets for `docs/guides/auth-and-route-protection.md`.
//!
//! `adam::channels::auth` (facade: nothing yet re-exported from `adam::`, so authors import it
//! directly — see `docs/snippets/src/channels/eve_channel.rs` for the same convention) ports
//! eve's `eve/channels/auth` module: `AuthFn`, `route_auth`, the verifier helpers, and the IP
//! allow list. `EveChannelInput::new(auth)` (`adam::channels::eve`) is the channel-level home for an
//! `AuthList`; this file exercises the lower-level pieces `route_auth` and the verifiers
//! themselves, which back it.

use std::collections::BTreeMap;

use adam::channels::auth::types::HmacAlgorithm;
use adam::channels::auth::{
    AuthError, AuthErrorOptions, AuthFn, HttpBasicAuthOptions, HttpBasicCredentials,
    OAuthResourceOptions, VerifyJwtHmacConfig, extract_bearer_token, http_basic, jwt_hmac,
    local_dev, none, oauth_resource, route_auth, verify_jwt_hmac, with_auth_challenges,
};
use adam_channel::http::{ChannelRequest, Outcome};
use adam_protocol::SessionAuthContext;

/// A custom `AuthFn` that resolves the caller from an application session cookie or header,
/// falling through (`Ok(None)`) when it doesn't recognize the caller — eve's `appSession()`
/// example. Ahead of `local_dev()`/`placeholder_auth()` in the walk, this is what a self-hosted
/// deployment with its own user/session system puts first.
pub fn app_session_auth() -> AuthFn {
    AuthFn::new(|request: ChannelRequest| async move {
        let Some(session_id) = request.header("x-app-session") else {
            return Ok(None);
        };
        // A real implementation would look the session up in the application's own store.
        if session_id.is_empty() {
            return Ok(None);
        }
        Ok(Some(SessionAuthContext {
            attributes: BTreeMap::new(),
            authenticator: "app".to_string(),
            issuer: None,
            principal_id: session_id.to_string(),
            principal_type: "user".to_string(),
            subject: None,
        }))
    })
}

/// Rejects with a precise status instead of skipping: eve's `throw new UnauthenticatedError(...)`.
pub fn reject_unless_workspace_member(is_member: bool) -> AuthFn {
    AuthFn::new(move |_request| async move {
        if is_member {
            Ok(None) // still defers to the next entry; this guard only ever forbids.
        } else {
            Err(AuthError::forbidden(AuthErrorOptions {
                message: Some("Not allowed on this workspace.".to_string()),
                ..Default::default()
            }))
        }
    })
}

/// The ordered auth walk: `route_auth` walks `auth` in order, accepting on the first
/// `SessionAuthContext`, and returns a `401` with the collected `www-authenticate` challenges
/// once every entry skips. Put app-specific authenticators ahead of `local_dev()`, the final
/// fallback that only ever matches inside an `adam dev` process.
pub async fn ordered_walk_example(request: &ChannelRequest) -> Outcome<SessionAuthContext> {
    let auth = vec![app_session_auth(), local_dev()];
    route_auth(request, &auth).await.unwrap_or_else(|_error| {
        Outcome::Response(adam::channels::auth::create_unauthorized_response(
            Default::default(),
        ))
    })
}

/// A custom HMAC-JWT verifier built from the lower-level pieces `jwt_hmac()` wraps: extract the
/// bearer token, then verify it. Useful when the route needs to do more than `jwt_hmac(config)`
/// alone (for example, looking the subject up in an application table before accepting it).
pub fn hmac_auth(secret: String) -> AuthFn {
    with_auth_challenges(
        AuthFn::new(move |request: ChannelRequest| {
            let secret = secret.clone();
            async move {
                let token = extract_bearer_token(request.header("authorization"));
                let result = verify_jwt_hmac(
                    token.as_deref(),
                    &VerifyJwtHmacConfig {
                        algorithm: HmacAlgorithm::HS256,
                        audiences: vec!["agent".to_string()],
                        issuer: "https://auth.example.com".to_string(),
                        secret,
                        clock_skew_seconds: None,
                        subjects: None,
                        claims: None,
                    },
                );
                Ok(result.into_session_auth())
            }
        }),
        vec![adam::channels::auth::UnauthorizedChallenge::bearer()],
    )
}

/// The shipped `jwt_hmac()` strategy helper does the same thing in one call.
pub fn hmac_auth_via_helper(secret: String) -> AuthFn {
    jwt_hmac(VerifyJwtHmacConfig {
        algorithm: HmacAlgorithm::HS256,
        audiences: vec!["agent".to_string()],
        issuer: "https://auth.example.com".to_string(),
        secret,
        clock_skew_seconds: None,
        subjects: None,
        claims: None,
    })
}

/// HTTP Basic for operator/service access, with a custom realm.
pub fn basic_auth() -> AuthFn {
    http_basic(
        HttpBasicCredentials {
            username: "operator".to_string(),
            password: std::env::var("ROUTE_AUTH_BASIC_PASSWORD").unwrap_or_default(),
        },
        HttpBasicAuthOptions {
            realm: Some("agent".to_string()),
        },
    )
}

/// Declares OAuth protected-resource metadata on top of an existing auth policy
/// (`oauthResource(...)` in eve).
pub fn with_oauth_resource_metadata(
    auth: Vec<AuthFn>,
) -> Result<AuthFn, adam::channels::auth::BoxError> {
    oauth_resource(
        auth,
        OAuthResourceOptions::issuer("https://auth.example.com"),
    )
}

/// Anonymous access, used as the explicit final entry when a route should accept unauthenticated
/// traffic (eve's `none()`).
pub fn anonymous_auth() -> AuthFn {
    none()
}

/// Only trust forwarded principals asserted by one named deployment (eve's `trustedForwarders` on
/// `eveChannel`). The predicate receives the *verified* route-auth principal of the forwarder
/// itself, never the forwarded identity it is vouching for.
pub fn trust_only_router_deployment() -> adam_channel::forwarded_principal::TrustedForwarders {
    adam_channel::forwarded_principal::trusted_forwarders(
        |forwarder: SessionAuthContext, _assertion| async move {
            Ok(forwarder.principal_id == "router-deployment")
        },
    )
}

/// Parses a CIDR/exact-IP allow list once and checks a caller IP against it (eve's
/// `createIpAllowList` / `isIpAllowed`, cutting a request off before auth or model work starts).
pub fn ip_allow_list_check(
    caller_ip: Option<&str>,
) -> Result<bool, adam::channels::auth::BoxError> {
    let allow_list = adam::channels::auth::create_ip_allow_list(&[
        "10.0.0.0/8".to_string(),
        "203.0.113.7".to_string(),
    ])?;
    Ok(adam::channels::auth::is_ip_allowed(caller_ip, &allow_list))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;

    fn request(header: Option<(&'static str, &str)>) -> ChannelRequest {
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("http://localhost/eve/v1/session").unwrap(),
        );
        match header {
            Some((name, value)) => request.with_header(name, value),
            None => request,
        }
    }

    #[tokio::test]
    async fn app_session_falls_through_when_unset() {
        let result = app_session_auth().call(request(None)).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn app_session_accepts_when_header_present() {
        let result = app_session_auth()
            .call(request(Some(("x-app-session", "user_1"))))
            .await
            .unwrap();
        assert_eq!(result.unwrap().principal_id, "user_1");
    }

    #[tokio::test]
    async fn ordered_walk_falls_through_to_401_outside_dev() {
        let outcome = ordered_walk_example(&request(None)).await;
        assert!(matches!(outcome, Outcome::Response(_)));
    }

    #[test]
    fn ip_allow_list_matches_cidr_and_exact() {
        assert!(ip_allow_list_check(Some("10.1.2.3")).unwrap());
        assert!(ip_allow_list_check(Some("203.0.113.7")).unwrap());
        assert!(!ip_allow_list_check(Some("198.51.100.1")).unwrap());
        assert!(!ip_allow_list_check(None).unwrap());
    }

    #[tokio::test]
    async fn trusted_forwarders_predicate_matches_router() {
        let predicate = trust_only_router_deployment();
        let forwarder = SessionAuthContext {
            attributes: BTreeMap::new(),
            authenticator: "vercel-oidc".to_string(),
            issuer: None,
            principal_id: "router-deployment".to_string(),
            principal_type: "service".to_string(),
            subject: None,
        };
        let assertion = adam_channel::forwarded_principal::ForwardedAssertion { principal: None };
        assert!(predicate(&forwarder, &assertion).await.unwrap());
    }
}
