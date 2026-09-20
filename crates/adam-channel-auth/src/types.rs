//! Resolved auth strategies and verification outcomes (`channel/auth/types.ts`).

use std::collections::BTreeMap;

use adam_protocol::{
    AuthAttributes, RuntimeSessionAuthContext, RuntimeSessionAuthenticator,
    RuntimeSessionPrincipalType,
};

/// Shared serializable token-claim projection used by auth verifiers.
pub type RouteAuthAttributes = AuthAttributes;

/// One authenticated caller normalized into eve-owned runtime metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthenticatedCallerPrincipal {
    pub attributes: RouteAuthAttributes,
    pub authenticator: RuntimeSessionAuthenticator,
    pub claims: RouteAuthAttributes,
    pub issuer: Option<String>,
    pub principal_id: String,
    pub principal_type: RuntimeSessionPrincipalType,
    pub subject: Option<String>,
}

/// Shared resolved token claim matchers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolvedTokenClaimMatchers {
    /// Per-claim membership matcher: each named claim must contain at least one listed value.
    pub claims: Option<BTreeMap<String, Vec<String>>>,
    /// AWS IAM-style `*`-wildcard patterns matched against the token `sub`.
    pub subjects: Option<Vec<String>>,
}

/// One Vercel project and environment accepted by a Vercel OIDC strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurrentVercelProject {
    pub environment: Option<String>,
    pub project_id: String,
}

/// Resolved HTTP Basic auth strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedHttpBasicAuthStrategy {
    pub password: String,
    pub username: String,
}

/// HMAC JWT algorithms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HmacAlgorithm {
    HS256,
    HS384,
    HS512,
}

impl HmacAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            HmacAlgorithm::HS256 => "HS256",
            HmacAlgorithm::HS384 => "HS384",
            HmacAlgorithm::HS512 => "HS512",
        }
    }
}

/// ECDSA JWT algorithms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EcdsaAlgorithm {
    ES256,
    ES384,
    ES512,
}

impl EcdsaAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            EcdsaAlgorithm::ES256 => "ES256",
            EcdsaAlgorithm::ES384 => "ES384",
            EcdsaAlgorithm::ES512 => "ES512",
        }
    }
}

/// Resolved HMAC JWT auth strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedJwtHmacAuthStrategy {
    pub algorithm: HmacAlgorithm,
    pub audiences: Vec<String>,
    pub clock_skew_seconds: u64,
    pub issuer: String,
    pub secret: String,
    pub matchers: ResolvedTokenClaimMatchers,
}

/// Resolved ECDSA JWT auth strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedJwtEcdsaAuthStrategy {
    pub algorithm: EcdsaAlgorithm,
    pub audiences: Vec<String>,
    pub clock_skew_seconds: u64,
    pub issuer: String,
    /// SPKI PEM or a JWK JSON object.
    pub public_key: String,
    pub matchers: ResolvedTokenClaimMatchers,
}

/// Resolved OIDC auth strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedOidcAuthStrategy {
    /// Vercel-platform extension: when `true` and the token's issuer is a Vercel OIDC issuer,
    /// tokens minted for the configured current project are accepted unconditionally.
    pub accept_current_vercel_project: bool,
    pub audiences: Vec<String>,
    pub clock_skew_seconds: u64,
    pub current_vercel_project: Option<CurrentVercelProject>,
    pub discovery_url: String,
    pub issuer: String,
    pub matchers: ResolvedTokenClaimMatchers,
}

/// Internal strategy verification outcomes used by the route-auth orchestrator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteStrategyAuthenticationResult {
    Authenticated(AuthenticatedCallerPrincipal),
    CallerNotAllowed,
    Misconfigured { message: String },
    NotAuthenticated,
}

impl RouteStrategyAuthenticationResult {
    pub fn kind(&self) -> &'static str {
        match self {
            RouteStrategyAuthenticationResult::Authenticated(_) => "authenticated",
            RouteStrategyAuthenticationResult::CallerNotAllowed => "caller-not-allowed",
            RouteStrategyAuthenticationResult::Misconfigured { .. } => "misconfigured",
            RouteStrategyAuthenticationResult::NotAuthenticated => "not-authenticated",
        }
    }
}

/// Creates the session-auth projection persisted on runtime state and exposed to authored code
/// via `ctx.session.auth`.
pub fn create_runtime_session_auth_context(
    principal: &AuthenticatedCallerPrincipal,
) -> RuntimeSessionAuthContext {
    RuntimeSessionAuthContext {
        attributes: principal.attributes.clone(),
        authenticator: principal.authenticator,
        issuer: principal.issuer.clone(),
        principal_id: principal.principal_id.clone(),
        principal_type: principal.principal_type,
        subject: principal.subject.clone(),
    }
}
