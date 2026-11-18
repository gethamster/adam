//! Public route-auth surface (`public/channels/auth.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, Outcome};
use adam_channel::ip_allow_list::{
    RuntimeIpAllowList, create_runtime_ip_allow_list, is_runtime_ip_allowed,
};
use adam_protocol::dev_client_address::{
    DEVELOPMENT_CLIENT_ADDRESS_HEADER, DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
    DEVELOPMENT_WORKFLOW_SECRET_ENV, is_trusted_development_client_address,
};
use adam_protocol::network_address::{is_local_machine_address, is_loopback_hostname};
use adam_protocol::{AuthAttributes, JsonValue, SessionAuthContext};
use futures::future::BoxFuture;
use http::StatusCode;

use crate::BoxError;
use crate::dev_environment::{deployment_env, is_eve_dev_environment};
use crate::http_basic::authenticate_http_basic_strategy;
use crate::jwt::{
    authenticate_jwt_ecdsa_strategy, authenticate_jwt_hmac_strategy, decode_jwt_payload,
};
use crate::oidc::{authenticate_oidc_strategy, is_vercel_oidc_issuer};
use crate::types::{
    CurrentVercelProject, EcdsaAlgorithm, HmacAlgorithm, ResolvedHttpBasicAuthStrategy,
    ResolvedJwtEcdsaAuthStrategy, ResolvedJwtHmacAuthStrategy, ResolvedOidcAuthStrategy,
    ResolvedTokenClaimMatchers, RouteStrategyAuthenticationResult,
    create_runtime_session_auth_context,
};
use crate::vercel_oidc_project::resolve_vercel_oidc_current_project;

// ---------------------------------------------------------------------------------------------
// Result types
// ---------------------------------------------------------------------------------------------

/// Result returned by the verifier helpers. On success `session_auth` is a fully constructed
/// [`SessionAuthContext`]; on failure no detail is returned so routes do not leak which
/// credential check failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifyResult {
    Ok { session_auth: SessionAuthContext },
    Failed,
}

impl VerifyResult {
    pub fn ok(&self) -> bool {
        matches!(self, VerifyResult::Ok { .. })
    }
    pub fn into_session_auth(self) -> Option<SessionAuthContext> {
        match self {
            VerifyResult::Ok { session_auth } => Some(session_auth),
            VerifyResult::Failed => None,
        }
    }
}

fn runtime_to_session_auth(
    context: adam_protocol::RuntimeSessionAuthContext,
) -> SessionAuthContext {
    let authenticator = serde_json::to_value(context.authenticator)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_default();
    let principal_type = serde_json::to_value(context.principal_type)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_default();
    SessionAuthContext {
        attributes: context.attributes,
        authenticator,
        issuer: context.issuer,
        principal_id: context.principal_id,
        principal_type,
        subject: context.subject,
    }
}

fn to_verify_result(result: RouteStrategyAuthenticationResult) -> VerifyResult {
    match result {
        RouteStrategyAuthenticationResult::Authenticated(principal) => VerifyResult::Ok {
            session_auth: runtime_to_session_auth(create_runtime_session_auth_context(&principal)),
        },
        _ => VerifyResult::Failed,
    }
}

// ---------------------------------------------------------------------------------------------
// HTTP Basic
// ---------------------------------------------------------------------------------------------

/// Credentials accepted by [`verify_http_basic`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpBasicCredentials {
    pub username: String,
    pub password: String,
}

/// Verifies an HTTP Basic credential against the supplied username and password. The password
/// is compared with constant-time hash equality; both values are normalized to Unicode NFC.
pub fn verify_http_basic(
    authorization_header: Option<&str>,
    credentials: &HttpBasicCredentials,
) -> VerifyResult {
    let Some(header) = authorization_header else {
        return VerifyResult::Failed;
    };
    to_verify_result(authenticate_http_basic_strategy(
        header,
        &ResolvedHttpBasicAuthStrategy {
            password: credentials.password.clone(),
            username: credentials.username.clone(),
        },
    ))
}

// ---------------------------------------------------------------------------------------------
// JWT HMAC / ECDSA
// ---------------------------------------------------------------------------------------------

/// Configuration for [`verify_jwt_hmac`].
#[derive(Clone, Debug)]
pub struct VerifyJwtHmacConfig {
    pub algorithm: HmacAlgorithm,
    pub audiences: Vec<String>,
    pub issuer: String,
    pub secret: String,
    /// Tolerance in seconds for the `exp` and `nbf` claims. Defaults to 30.
    pub clock_skew_seconds: Option<u64>,
    pub subjects: Option<Vec<String>>,
    pub claims: Option<BTreeMap<String, Vec<String>>>,
}

/// Verifies a bearer JWT signed with an HMAC secret. Pass the token without the `Bearer `
/// prefix.
pub fn verify_jwt_hmac(token: Option<&str>, config: &VerifyJwtHmacConfig) -> VerifyResult {
    let Some(token) = token.filter(|token| !token.is_empty()) else {
        return VerifyResult::Failed;
    };
    let strategy = ResolvedJwtHmacAuthStrategy {
        algorithm: config.algorithm,
        audiences: config.audiences.clone(),
        clock_skew_seconds: config.clock_skew_seconds.unwrap_or(30),
        issuer: config.issuer.clone(),
        secret: config.secret.clone(),
        matchers: ResolvedTokenClaimMatchers {
            claims: config.claims.clone(),
            subjects: config.subjects.clone(),
        },
    };
    to_verify_result(authenticate_jwt_hmac_strategy(token, &strategy))
}

/// Configuration for [`verify_jwt_ecdsa`].
#[derive(Clone, Debug)]
pub struct VerifyJwtEcdsaConfig {
    pub algorithm: EcdsaAlgorithm,
    pub audiences: Vec<String>,
    pub issuer: String,
    /// PEM-encoded ECDSA public key (`-----BEGIN PUBLIC KEY-----`) or a JWK.
    pub public_key: String,
    pub clock_skew_seconds: Option<u64>,
    pub subjects: Option<Vec<String>>,
    pub claims: Option<BTreeMap<String, Vec<String>>>,
}

/// Verifies a bearer JWT signed with an ECDSA private key against the supplied public key.
pub fn verify_jwt_ecdsa(token: Option<&str>, config: &VerifyJwtEcdsaConfig) -> VerifyResult {
    let Some(token) = token.filter(|token| !token.is_empty()) else {
        return VerifyResult::Failed;
    };
    let strategy = ResolvedJwtEcdsaAuthStrategy {
        algorithm: config.algorithm,
        audiences: config.audiences.clone(),
        clock_skew_seconds: config.clock_skew_seconds.unwrap_or(30),
        issuer: config.issuer.clone(),
        public_key: config.public_key.clone(),
        matchers: ResolvedTokenClaimMatchers {
            claims: config.claims.clone(),
            subjects: config.subjects.clone(),
        },
    };
    to_verify_result(authenticate_jwt_ecdsa_strategy(token, &strategy))
}

// ---------------------------------------------------------------------------------------------
// OIDC
// ---------------------------------------------------------------------------------------------

/// Configuration for [`verify_oidc`].
#[derive(Clone, Debug)]
pub struct VerifyOidcConfig {
    pub audiences: Vec<String>,
    pub issuer: String,
    /// Defaults to `${issuer}/.well-known/openid-configuration`.
    pub discovery_url: Option<String>,
    pub clock_skew_seconds: Option<u64>,
    pub subjects: Option<Vec<String>>,
    pub claims: Option<BTreeMap<String, Vec<String>>>,
}

/// Verifies a bearer OIDC token against an issuer's discovery URL. Never grants the Vercel
/// current-project bypass.
pub async fn verify_oidc(token: Option<&str>, config: &VerifyOidcConfig) -> VerifyResult {
    to_verify_result(run_oidc_verification(token, config, false, None).await)
}

async fn run_oidc_verification(
    token: Option<&str>,
    config: &VerifyOidcConfig,
    accept_current_vercel_project: bool,
    current_vercel_project: Option<CurrentVercelProject>,
) -> RouteStrategyAuthenticationResult {
    let Some(token) = token.filter(|token| !token.is_empty()) else {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    };
    let strategy = ResolvedOidcAuthStrategy {
        accept_current_vercel_project,
        audiences: config.audiences.clone(),
        clock_skew_seconds: config.clock_skew_seconds.unwrap_or(30),
        current_vercel_project,
        discovery_url: config.discovery_url.clone().unwrap_or_else(|| {
            format!(
                "{}/.well-known/openid-configuration",
                config.issuer.trim_end_matches('/')
            )
        }),
        issuer: config.issuer.clone(),
        matchers: ResolvedTokenClaimMatchers {
            claims: config.claims.clone(),
            subjects: config.subjects.clone(),
        },
    };
    authenticate_oidc_strategy(token, &strategy).await
}

// ---------------------------------------------------------------------------------------------
// Bearer token extraction, IP allow list
// ---------------------------------------------------------------------------------------------

/// Extracts the bearer token from an `Authorization: Bearer <token>` header.
pub fn extract_bearer_token(authorization_header: Option<&str>) -> Option<String> {
    let header = authorization_header?;
    let scheme = header.get(..6)?;
    if !scheme.eq_ignore_ascii_case("bearer") || !header[6..].starts_with(char::is_whitespace) {
        return None;
    }
    let value = header[6..].trim();
    (!value.is_empty()).then(|| value.to_string())
}

/// Parsed IP allowlist for repeated checks.
pub type IpAllowList = RuntimeIpAllowList;

/// Parses exact IP addresses or CIDR blocks into a reusable [`IpAllowList`].
pub fn create_ip_allow_list(entries: &[String]) -> Result<IpAllowList, BoxError> {
    create_runtime_ip_allow_list(entries)
}

/// Whether `ip` is permitted by `allow_list`. `None` always returns `false`.
pub fn is_ip_allowed(ip: Option<&str>, allow_list: &IpAllowList) -> bool {
    match ip {
        None => false,
        Some(ip) => is_runtime_ip_allowed(ip, allow_list).unwrap_or(false),
    }
}

// ---------------------------------------------------------------------------------------------
// Unauthorized response builder
// ---------------------------------------------------------------------------------------------

/// Auth challenge scheme.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChallengeScheme {
    Basic,
    Bearer,
}

impl ChallengeScheme {
    pub fn as_str(self) -> &'static str {
        match self {
            ChallengeScheme::Basic => "Basic",
            ChallengeScheme::Bearer => "Bearer",
        }
    }
}

/// One challenge entry attached to the `www-authenticate` header on a failure response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnauthorizedChallenge {
    pub scheme: ChallengeScheme,
    /// Rendered in insertion order.
    pub parameters: Vec<(String, String)>,
}

impl UnauthorizedChallenge {
    pub fn bearer() -> Self {
        Self {
            scheme: ChallengeScheme::Bearer,
            parameters: Vec::new(),
        }
    }
    pub fn basic(parameters: Vec<(String, String)>) -> Self {
        Self {
            scheme: ChallengeScheme::Basic,
            parameters,
        }
    }
    fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Options accepted by [`create_unauthorized_response`].
#[derive(Clone, Debug, Default)]
pub struct UnauthorizedResponseOptions {
    /// `401` (default) or `403`.
    pub status: Option<u16>,
    pub code: Option<String>,
    pub message: Option<String>,
    pub challenges: Vec<UnauthorizedChallenge>,
}

/// Builds a JSON failure response shaped like the framework's other auth failures:
/// `cache-control: no-store`, one `www-authenticate` header per challenge, and a
/// `{ ok: false, code, error }` body.
pub fn create_unauthorized_response(opts: UnauthorizedResponseOptions) -> ChannelResponse {
    let status = opts.status.unwrap_or(401);
    let forbidden = status == 403;
    let code = opts.code.unwrap_or_else(|| {
        if forbidden {
            "forbidden"
        } else {
            "unauthorized"
        }
        .to_string()
    });
    let message = opts.message.unwrap_or_else(|| {
        if forbidden {
            "Forbidden.".to_string()
        } else {
            "Authorization is required for this route.".to_string()
        }
    });
    let mut response = ChannelResponse::json(
        StatusCode::from_u16(status).unwrap_or(StatusCode::UNAUTHORIZED),
        &serde_json::json!({ "code": code, "error": message, "ok": false }),
    );
    response
        .headers
        .insert("cache-control", http::HeaderValue::from_static("no-store"));
    for challenge in &opts.challenges {
        if let Ok(value) = http::HeaderValue::from_str(&format_challenge(challenge)) {
            response.headers.append("www-authenticate", value);
        }
    }
    response
}

fn format_challenge(challenge: &UnauthorizedChallenge) -> String {
    if challenge.parameters.is_empty() {
        return challenge.scheme.as_str().to_string();
    }
    let rendered: Vec<String> = challenge
        .parameters
        .iter()
        .map(|(key, value)| format!("{key}=\"{}\"", escape_auth_challenge_parameter(value)))
        .collect();
    format!("{} {}", challenge.scheme.as_str(), rendered.join(", "))
}

/// Escapes a value for an HTTP auth challenge quoted string.
pub fn escape_auth_challenge_parameter(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn is_valid_oauth_identifier_url(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    let secure = url.scheme() == "https"
        || (url.scheme() == "http" && url.host_str().is_some_and(is_loopback_hostname));
    secure
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}

fn is_valid_metadata_path(value: &str) -> bool {
    if !value.starts_with('/') || value.starts_with("//") {
        return false;
    }
    let Ok(url) = url::Url::parse("https://eve.invalid").and_then(|base| base.join(value)) else {
        return false;
    };
    url.origin().ascii_serialization() == "https://eve.invalid"
        && url.query().is_none()
        && url.fragment().is_none()
}

// ---------------------------------------------------------------------------------------------
// Auth errors and AuthFn
// ---------------------------------------------------------------------------------------------

/// Options accepted by the auth error constructors; the constructor chooses the status.
#[derive(Clone, Debug, Default)]
pub struct AuthErrorOptions {
    pub code: Option<String>,
    pub message: Option<String>,
    pub challenges: Vec<UnauthorizedChallenge>,
}

/// Error raised by auth callbacks to reject a route with a structured response. `route_auth`
/// converts it into its response; other errors propagate through the normal channel failure
/// path.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("{}", .0.message.as_deref().unwrap_or("Authorization is required for this route."))]
    Unauthenticated(AuthErrorOptions),
    #[error("{}", .0.message.as_deref().unwrap_or("Forbidden."))]
    Forbidden(AuthErrorOptions),
    #[error("Operation key conflicts with its original request.")]
    Conflict(AuthErrorOptions),
    #[error(transparent)]
    Other(#[from] BoxError),
}

impl AuthError {
    pub fn unauthenticated(opts: AuthErrorOptions) -> Self {
        AuthError::Unauthenticated(opts)
    }
    pub fn forbidden(opts: AuthErrorOptions) -> Self {
        AuthError::Forbidden(opts)
    }
    /// The structured response for the unauthenticated / forbidden variants.
    pub fn response(&self) -> Option<ChannelResponse> {
        let (opts, status) = match self {
            AuthError::Unauthenticated(opts) => (opts, 401),
            AuthError::Forbidden(opts) => (opts, 403),
            AuthError::Conflict(opts) => (opts, 409),
            AuthError::Other(_) => return None,
        };
        Some(create_unauthorized_response(UnauthorizedResponseOptions {
            status: Some(status),
            code: opts.code.clone(),
            message: opts.message.clone(),
            challenges: opts.challenges.clone(),
        }))
    }
}

/// Result of one auth callback: `Some` accepts the request and halts the walk, `None` skips to
/// the next entry.
pub type AuthFnResult = Result<Option<SessionAuthContext>, AuthError>;

/// OAuth protected-resource metadata attached to an inbound auth policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OAuthResourceOptions {
    pub metadata_path: Option<String>,
    pub resource: Option<String>,
    pub scopes: Option<Vec<String>>,
    pub authorization_servers: Vec<String>,
}

impl OAuthResourceOptions {
    /// `issuer` shorthand for a single authorization server.
    pub fn issuer(issuer: impl Into<String>) -> Self {
        Self {
            metadata_path: None,
            resource: None,
            scopes: None,
            authorization_servers: vec![issuer.into()],
        }
    }
}

/// Verified route identity and request-local inspection permission. This is never session data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentInfoAuth {
    pub caller: SessionAuthContext,
    pub allow_agent_info: Option<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RequestAuthPurpose {
    Ordinary,
    AgentInfo,
    WorkflowAnswer,
}

struct RequestAuth {
    caller: SessionAuthContext,
    allow_agent_info: Option<bool>,
    allow_workflow_responder_forwarding: Option<bool>,
}

/// Request-local authority to assert a workflow answerer, never part of session identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowResponderAuth {
    pub caller: SessionAuthContext,
    pub allow_workflow_responder_forwarding: bool,
}

type RequestAuthResult = Result<Option<RequestAuth>, AuthError>;
type RequestAccessFn = Arc<
    dyn Fn(
            ChannelRequest,
            SessionAuthContext,
        ) -> BoxFuture<'static, Result<Option<bool>, AuthError>>
        + Send
        + Sync,
>;

/// Route auth callback with its declared challenges and request-local inspection policy.
#[derive(Clone)]
pub struct AuthFn {
    inner: Arc<
        dyn Fn(ChannelRequest, RequestAuthPurpose) -> BoxFuture<'static, RequestAuthResult>
            + Send
            + Sync,
    >,
    agent_info_access: Option<RequestAccessFn>,
    workflow_responder_forwarding: Option<RequestAccessFn>,
    local_dev: bool,
    challenges: Option<Vec<UnauthorizedChallenge>>,
    oauth_resource: Option<OAuthResourceOptions>,
}

impl std::fmt::Debug for AuthFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthFn")
            .field("has_agent_info_access", &self.agent_info_access.is_some())
            .field("challenges", &self.challenges)
            .field("oauth_resource", &self.oauth_resource)
            .finish()
    }
}

impl AuthFn {
    /// Builds a custom auth callback with no declared challenges.
    pub fn new<F, Fut>(f: F) -> Self
    where
        F: Fn(ChannelRequest) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = AuthFnResult> + Send + 'static,
    {
        Self {
            inner: Arc::new(move |request, _| {
                let result = f(request);
                Box::pin(async move {
                    Ok(result.await?.map(|caller| RequestAuth {
                        caller,
                        allow_agent_info: None,
                        allow_workflow_responder_forwarding: None,
                    }))
                })
            }),
            agent_info_access: None,
            workflow_responder_forwarding: None,
            local_dev: false,
            challenges: None,
            oauth_resource: None,
        }
    }

    pub fn call(&self, request: ChannelRequest) -> BoxFuture<'static, AuthFnResult> {
        let result = self.call_authenticated(request, RequestAuthPurpose::Ordinary);
        Box::pin(async move { Ok(result.await?.map(|auth| auth.caller)) })
    }

    fn call_authenticated(
        &self,
        request: ChannelRequest,
        purpose: RequestAuthPurpose,
    ) -> BoxFuture<'static, RequestAuthResult> {
        let result = (self.inner)(request.clone(), purpose);
        let access = self
            .agent_info_access
            .clone()
            .filter(|_| purpose == RequestAuthPurpose::AgentInfo);
        let workflow = self
            .workflow_responder_forwarding
            .clone()
            .filter(|_| purpose == RequestAuthPurpose::WorkflowAnswer);
        Box::pin(async move {
            let Some(mut auth) = result.await? else {
                return Ok(None);
            };
            if let Some(access) = access
                && let Some(allow) = access(request.clone(), auth.caller.clone()).await?
            {
                auth.allow_agent_info = Some(allow);
            }
            if let Some(workflow) = workflow
                && let Some(allow) = workflow(request.clone(), auth.caller.clone()).await?
            {
                auth.allow_workflow_responder_forwarding = Some(allow);
            }
            Ok(Some(auth))
        })
    }

    /// Authorizes this authenticator's admitted callers to assert third-party workflow answerers.
    /// An unconditional grant on a broad user authenticator authorizes every admitted user.
    pub fn allow_workflow_responder_forwarding(self, allow: bool) -> Self {
        self.with_workflow_responder_forwarding(move |_, _| async move { Ok(Some(allow)) })
    }

    /// Resolves forwarding authority for the winning request only; the default is deny.
    pub fn with_workflow_responder_forwarding<F, Fut>(mut self, access: F) -> Self
    where
        F: Fn(ChannelRequest, SessionAuthContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Option<bool>, AuthError>> + Send + 'static,
    {
        self.workflow_responder_forwarding = Some(Arc::new(move |request, caller| {
            Box::pin(access(request, caller))
        }));
        self
    }

    /// Overrides inspection access for this authenticator's admitted callers only.
    /// This permission never changes normal route authentication or enters session identity.
    pub fn allow_agent_info(self, allow: bool) -> Self {
        self.with_agent_info_access(move |_, _| async move { Ok(Some(allow)) })
    }

    /// Resolves inspection access for the winning authenticated request. `None` uses defaults.
    pub fn with_agent_info_access<F, Fut>(mut self, access: F) -> Self
    where
        F: Fn(ChannelRequest, SessionAuthContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Option<bool>, AuthError>> + Send + 'static,
    {
        self.agent_info_access = Some(Arc::new(move |request, caller| {
            Box::pin(access(request, caller))
        }));
        self
    }

    /// Whether this policy contains the real local-development authenticator.
    pub fn is_local_dev(&self) -> bool {
        self.local_dev
    }

    /// The challenges declared via [`with_auth_challenges`], or `None`.
    pub fn declared_challenges(&self) -> Option<&[UnauthorizedChallenge]> {
        self.challenges.as_deref()
    }
}

/// Attaches declared `www-authenticate` challenges to an [`AuthFn`] without changing its
/// behavior. `route_auth` reads them back when every entry in the walk skips.
pub fn with_auth_challenges(f: AuthFn, challenges: Vec<UnauthorizedChallenge>) -> AuthFn {
    AuthFn {
        challenges: Some(challenges),
        ..f
    }
}

/// One or more auth callbacks walked in order.
pub type AuthList = Vec<AuthFn>;

/// Collects the deduped, ordered set of challenges declared across `list`.
fn collect_declared_challenges(list: &[AuthFn]) -> Vec<UnauthorizedChallenge> {
    let mut seen = std::collections::HashSet::new();
    let mut challenges = Vec::new();
    for f in list {
        for challenge in f.declared_challenges().unwrap_or(&[]) {
            let rendered = format_challenge(challenge);
            if seen.insert(rendered) {
                challenges.push(challenge.clone());
            }
        }
    }
    challenges
}

/// Adds OAuth protected-resource metadata to an existing inbound auth policy. The returned value
/// remains an [`AuthFn`] preserving the ordered auth walk.
pub fn oauth_resource(auth: AuthList, options: OAuthResourceOptions) -> Result<AuthFn, BoxError> {
    if options.authorization_servers.is_empty()
        || options
            .authorization_servers
            .iter()
            .any(|value| !is_valid_oauth_identifier_url(value))
    {
        return Err("oauthResource requires at least one HTTPS authorization server URL (HTTP is allowed only on loopback).".into());
    }
    if let Some(resource) = &options.resource
        && !is_valid_oauth_identifier_url(resource)
    {
        return Err("oauthResource resource must be an HTTPS URL without credentials, query, or fragment (HTTP is allowed only on loopback).".into());
    }
    if let Some(path) = &options.metadata_path
        && !is_valid_metadata_path(path)
    {
        return Err("oauthResource metadataPath must be an absolute path without a host, query, or fragment.".into());
    }
    let list = Arc::new(auth);
    let declared = collect_declared_challenges(&list);
    let walk = list.clone();
    let composed = AuthFn {
        local_dev: walk.iter().any(AuthFn::is_local_dev),
        inner: Arc::new(move |request, purpose| {
            let walk = walk.clone();
            Box::pin(async move {
                for f in walk.iter() {
                    if let Some(result) = f.call_authenticated(request.clone(), purpose).await? {
                        return Ok(Some(result));
                    }
                }
                Ok(None)
            })
        }),
        agent_info_access: None,
        workflow_responder_forwarding: None,
        challenges: None,
        oauth_resource: None,
    };
    let mut wrapped = with_auth_challenges(
        composed,
        if declared.is_empty() {
            vec![UnauthorizedChallenge::bearer()]
        } else {
            declared
        },
    );
    wrapped.oauth_resource = Some(options);
    Ok(wrapped)
}

/// Reads OAuth resource metadata from a single auth policy (`readOAuthResourceOptions`); lists
/// never carry it.
pub fn read_oauth_resource_options(auth: &[AuthFn]) -> Option<&OAuthResourceOptions> {
    match auth {
        [single] => single.oauth_resource.as_ref(),
        _ => None,
    }
}

/// Walks the auth list in order against `request`. The first entry returning a
/// [`SessionAuthContext`] wins; if the walk exhausts without a winner, returns a 401 whose
/// `www-authenticate` challenges are collected from the entries' declared schemes, falling back
/// to `Bearer`.
pub async fn route_auth(
    request: &ChannelRequest,
    auth: &[AuthFn],
) -> Result<Outcome<SessionAuthContext>, BoxError> {
    Ok(
        match route_auth_request(request, auth, RequestAuthPurpose::Ordinary).await? {
            Outcome::Value(auth) => Outcome::Value(auth.caller),
            Outcome::Response(response) => Outcome::Response(response),
        },
    )
}

/// Authenticates an inspection request, retaining only the winning policy's local permission.
pub async fn route_auth_with_agent_info_access(
    request: &ChannelRequest,
    auth: &[AuthFn],
) -> Result<Outcome<AgentInfoAuth>, BoxError> {
    Ok(
        match route_auth_request(request, auth, RequestAuthPurpose::AgentInfo).await? {
            Outcome::Value(auth) => Outcome::Value(AgentInfoAuth {
                caller: auth.caller,
                allow_agent_info: auth.allow_agent_info,
            }),
            Outcome::Response(response) => Outcome::Response(response),
        },
    )
}

/// Authenticates a workflow-answer assertion with an explicit request-local forwarding grant.
pub async fn route_auth_for_workflow_answer(
    request: &ChannelRequest,
    auth: &[AuthFn],
) -> Result<Outcome<WorkflowResponderAuth>, BoxError> {
    Ok(
        match route_auth_request(request, auth, RequestAuthPurpose::WorkflowAnswer).await? {
            Outcome::Value(auth) => Outcome::Value(WorkflowResponderAuth {
                caller: auth.caller,
                allow_workflow_responder_forwarding: auth.allow_workflow_responder_forwarding
                    == Some(true),
            }),
            Outcome::Response(response) => Outcome::Response(response),
        },
    )
}

async fn route_auth_request(
    request: &ChannelRequest,
    auth: &[AuthFn],
    purpose: RequestAuthPurpose,
) -> Result<Outcome<RequestAuth>, BoxError> {
    for f in auth {
        match f.call_authenticated(request.clone(), purpose).await {
            Ok(Some(result)) => return Ok(Outcome::Value(result)),
            Ok(None) => {}
            Err(error) => {
                if let Some(response) = error.response() {
                    return Ok(Outcome::Response(response));
                }
                let AuthError::Other(error) = error else {
                    unreachable!("structured errors produce responses");
                };
                return Err(error);
            }
        }
    }
    let declared = collect_declared_challenges(auth);
    let challenges = if declared.is_empty() {
        vec![UnauthorizedChallenge::bearer()]
    } else {
        add_invalid_bearer_token_error(request, declared)
    };
    Ok(Outcome::Response(create_unauthorized_response(
        UnauthorizedResponseOptions {
            challenges,
            ..Default::default()
        },
    )))
}

/// A supplied Bearer credential that every declared Bearer strategy declined is invalid rather
/// than absent: add the RFC 6750 error once the whole walk has exhausted.
fn add_invalid_bearer_token_error(
    request: &ChannelRequest,
    challenges: Vec<UnauthorizedChallenge>,
) -> Vec<UnauthorizedChallenge> {
    let Some(authorization) = request.header("authorization") else {
        return challenges;
    };
    let trimmed = authorization.trim();
    let is_bearer = trimmed.len() >= 6
        && trimmed[..6].eq_ignore_ascii_case("bearer")
        && trimmed[6..].chars().next().is_none_or(char::is_whitespace);
    if !is_bearer
        || !challenges
            .iter()
            .any(|c| c.scheme == ChallengeScheme::Bearer)
    {
        return challenges;
    }
    challenges
        .into_iter()
        .map(|challenge| {
            if challenge.scheme != ChallengeScheme::Bearer || challenge.parameter("error").is_some()
            {
                return challenge;
            }
            let mut parameters = challenge.parameters;
            parameters.push(("error".into(), "invalid_token".into()));
            UnauthorizedChallenge {
                scheme: challenge.scheme,
                parameters,
            }
        })
        .collect()
}

/// Makes unfinished production auth fail as an intentional 401 rather than an internal route
/// error. Outside production it returns `None`.
pub fn placeholder_auth() -> AuthFn {
    AuthFn::new(|_| async {
        if deployment_env().as_deref() != Some("production") {
            return Ok(None);
        }
        Err(AuthError::Unauthenticated(AuthErrorOptions {
            code: Some("eve_production_auth_not_configured".into()),
            message: Some("Production auth is not configured. Replace placeholder_auth() in agent/channels/eve.rs with your app's auth provider.".into()),
            challenges: Vec::new(),
        }))
    })
}

/// Accepts any request anonymously with a synthetic `principalType: "anonymous"` principal.
pub fn none() -> AuthFn {
    AuthFn::new(|_| async { Ok(Some(anonymous_session_auth_context())) })
}

/// Authenticates a synthetic `local-dev` principal only on a development server, for requests
/// addressed to this machine with a local browser origin and no verified remote peer.
/// The deployment flag is never inferred from request headers. A local tunnel or reverse proxy
/// must authenticate its callers before this fallback because its accepted peer is local.
pub fn local_dev() -> AuthFn {
    let mut auth = AuthFn::new(|request| async move {
        Ok(
            if is_local_development_server()
                && !is_cross_site_browser_request(&request)
                && !is_from_remote_development_peer(&request)
            {
                Some(local_dev_session_auth_context())
            } else {
                None
            },
        )
    });
    auth.local_dev = true;
    auth
}

fn is_cross_site_browser_request(request: &ChannelRequest) -> bool {
    if !matches!(request.url.scheme(), "http" | "https")
        || !request.url.host_str().is_some_and(is_local_machine_address)
    {
        return true;
    }
    // The absolute URL can be reconstructed from forwarded headers. Still check the browser's
    // actual Host, so a DNS-rebound same-origin request cannot supply a local forwarded host.
    if let Some(host) = request.headers.get("host") {
        let local = host
            .to_str()
            .ok()
            .and_then(|host| host.parse::<http::uri::Authority>().ok())
            .is_some_and(|authority| is_local_machine_address(authority.host()));
        if !local {
            return true;
        }
    }
    if !request.headers.contains_key("origin") {
        return false;
    }
    let mut origins = request.headers.get_all("origin").iter();
    let local_origin = origins
        .next()
        .and_then(|origin| origin.to_str().ok())
        .and_then(|origin| url::Url::parse(origin).ok())
        .is_some_and(|origin| {
            matches!(origin.scheme(), "http" | "https")
                && origin.host_str().is_some_and(is_local_machine_address)
        });
    !local_origin || origins.next().is_some()
}

fn is_from_remote_development_peer(request: &ChannelRequest) -> bool {
    let (Some(address), Some(signature)) = (
        request.header(DEVELOPMENT_CLIENT_ADDRESS_HEADER),
        request.header(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER),
    ) else {
        return false;
    };
    is_trusted_development_client_address(
        address,
        signature,
        std::env::var(DEVELOPMENT_WORKFLOW_SECRET_ENV)
            .ok()
            .as_deref(),
    ) && !is_local_machine_address(address)
}

fn is_local_development_server() -> bool {
    if std::env::var("VERCEL").is_ok_and(|v| !v.is_empty())
        && deployment_env().as_deref() == Some("development")
    {
        return true;
    }
    is_eve_dev_environment()
}

/// The anonymous principal produced by [`none`].
pub fn anonymous_session_auth_context() -> SessionAuthContext {
    SessionAuthContext {
        attributes: AuthAttributes::new(),
        authenticator: "none".into(),
        issuer: None,
        principal_id: "anonymous".into(),
        principal_type: "anonymous".into(),
        subject: None,
    }
}

/// The local development principal produced by [`local_dev`].
pub fn local_dev_session_auth_context() -> SessionAuthContext {
    SessionAuthContext {
        attributes: AuthAttributes::new(),
        authenticator: "local-dev".into(),
        issuer: None,
        principal_id: "local-dev".into(),
        principal_type: "local-dev".into(),
        subject: None,
    }
}

// ---------------------------------------------------------------------------------------------
// Vercel OIDC
// ---------------------------------------------------------------------------------------------

/// Expected prefix for the `aud` claim of a Vercel-minted OIDC token (`https://vercel.com/<owner>`).
const VERCEL_OIDC_AUDIENCE_PREFIX: &str = "https://vercel.com/";

/// Options for [`verify_vercel_oidc`] and [`vercel_oidc`].
#[derive(Clone, Debug, Default)]
pub struct VerifyVercelOidcOptions {
    /// Explicit current-project binding. When omitted, read from `VERCEL_PROJECT_ID` and
    /// `VERCEL_TARGET_ENV` / `VERCEL_ENV`.
    pub current_vercel_project: Option<CurrentVercelProject>,
    /// Optional `sub` patterns granting other Vercel projects access on top of the always-on
    /// current-project bypass.
    pub subjects: Option<Vec<String>>,
}

/// Verifies a bearer JWT minted by Vercel OIDC. Current-project tokens are accepted regardless
/// of `subjects`; tokens from other projects only when their `sub` matches a pattern.
pub async fn verify_vercel_oidc(
    token: Option<&str>,
    opts: &VerifyVercelOidcOptions,
) -> VerifyResult {
    let Some(token) = token.filter(|token| !token.is_empty()) else {
        return VerifyResult::Failed;
    };
    let Some((issuer, audiences)) = decode_unverified_jwt_claims(token) else {
        tracing::debug!("Rejected token that failed to decode as a JWT.");
        return VerifyResult::Failed;
    };
    if !is_vercel_oidc_issuer(Some(&issuer)) {
        tracing::debug!(
            issuer,
            "Rejected token whose issuer is not a Vercel OIDC issuer."
        );
        return VerifyResult::Failed;
    }
    if audiences.is_empty() {
        tracing::debug!(issuer, "Rejected token with no audience claim.");
        return VerifyResult::Failed;
    }
    if !audiences
        .iter()
        .any(|audience| audience.starts_with(VERCEL_OIDC_AUDIENCE_PREFIX))
    {
        tracing::debug!(
            issuer,
            ?audiences,
            "Rejected token whose audience is not a Vercel audience."
        );
        return VerifyResult::Failed;
    }
    let current_vercel_project = resolve_current_vercel_project(opts);
    let result = run_oidc_verification(
        Some(token),
        &VerifyOidcConfig {
            audiences: audiences.clone(),
            issuer: issuer.clone(),
            discovery_url: None,
            clock_skew_seconds: None,
            subjects: Some(opts.subjects.clone().unwrap_or_default()),
            claims: None,
        },
        true,
        current_vercel_project,
    )
    .await;
    match result {
        RouteStrategyAuthenticationResult::Authenticated(principal) => {
            tracing::debug!(issuer, subject = ?principal.subject, "Accepted Vercel OIDC token.");
            VerifyResult::Ok {
                session_auth: runtime_to_session_auth(create_runtime_session_auth_context(
                    &principal,
                )),
            }
        }
        other => {
            tracing::debug!(
                issuer,
                ?audiences,
                reason = other.kind(),
                "Rejected Vercel OIDC token after verification."
            );
            VerifyResult::Failed
        }
    }
}

fn resolve_current_vercel_project(opts: &VerifyVercelOidcOptions) -> Option<CurrentVercelProject> {
    if let Some(project) = &opts.current_vercel_project {
        return Some(project.clone());
    }
    let project_id = std::env::var("VERCEL_PROJECT_ID")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())?;
    let environment = std::env::var("VERCEL_TARGET_ENV")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            std::env::var("VERCEL_ENV")
                .ok()
                .map(|value| value.trim().to_string())
        })
        .filter(|value| !value.is_empty());
    Some(CurrentVercelProject {
        environment,
        project_id,
    })
}

/// Allowed values for [`VercelSubjectInput::environment`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VercelSubjectEnvironment {
    #[default]
    Production,
    Preview,
    Development,
    Any,
}

impl VercelSubjectEnvironment {
    pub fn as_str(self) -> &'static str {
        match self {
            VercelSubjectEnvironment::Production => "production",
            VercelSubjectEnvironment::Preview => "preview",
            VercelSubjectEnvironment::Development => "development",
            VercelSubjectEnvironment::Any => "*",
        }
    }
}

/// Strict input shape accepted by [`vercel_subject`]: team slug and project name as embedded in
/// the `sub` claim (not the stable ids).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VercelSubjectInput {
    pub team_slug: String,
    pub project_name: String,
    /// Defaults to `production`.
    pub environment: Option<VercelSubjectEnvironment>,
}

/// Builds a Vercel OIDC `sub` matcher pattern
/// (`owner:[TEAM_SLUG]:project:[PROJECT_NAME]:environment:[ENVIRONMENT]`).
pub fn vercel_subject(input: &VercelSubjectInput) -> Result<String, BoxError> {
    assert_vercel_subject_segment("teamSlug", &input.team_slug)?;
    assert_vercel_subject_segment("projectName", &input.project_name)?;
    let environment = input.environment.unwrap_or_default();
    Ok(format!(
        "owner:{}:project:{}:environment:{}",
        input.team_slug,
        input.project_name,
        environment.as_str()
    ))
}

fn assert_vercel_subject_segment(field: &str, value: &str) -> Result<(), BoxError> {
    if value.is_empty() {
        return Err(format!("vercelSubject: {field} must be a non-empty string.").into());
    }
    if value.contains('*') || value.contains(':') {
        let offender = if value.contains(':') { "':'" } else { "'*'" };
        return Err(format!(
            "vercelSubject: {field} {} may not contain {offender}. Hand-write the subject string when wildcards are intentional.",
            JsonValue::String(value.to_string())
        )
        .into());
    }
    Ok(())
}

/// Route auth callback backed by Vercel OIDC. Declares a `Bearer` challenge.
pub fn vercel_oidc(opts: VerifyVercelOidcOptions) -> AuthFn {
    let opts = Arc::new(opts);
    with_auth_challenges(
        AuthFn::new(move |request| {
            let opts = opts.clone();
            async move {
                let token = extract_bearer_token(request.header("authorization"));
                let current = match &opts.current_vercel_project {
                    Some(project) => Some(project.clone()),
                    None if token.is_some() && is_local_development_vercel_oidc() => {
                        resolve_vercel_oidc_current_project(&request).await?
                    }
                    None => None,
                };
                let effective = match current {
                    None => (*opts).clone(),
                    Some(project) => VerifyVercelOidcOptions {
                        current_vercel_project: Some(project),
                        subjects: opts.subjects.clone(),
                    },
                };
                Ok(verify_vercel_oidc(token.as_deref(), &effective)
                    .await
                    .into_session_auth())
            }
        }),
        vec![UnauthorizedChallenge::bearer()],
    )
}

fn is_local_development_vercel_oidc() -> bool {
    match deployment_env().as_deref() {
        Some("development") => true,
        Some("preview") | Some("production") => false,
        _ => is_eve_dev_environment(),
    }
}

// ---------------------------------------------------------------------------------------------
// Strategy helpers
// ---------------------------------------------------------------------------------------------

/// Options accepted by [`http_basic`].
#[derive(Clone, Debug, Default)]
pub struct HttpBasicAuthOptions {
    /// `realm` advertised on the `WWW-Authenticate: Basic` challenge. Defaults to `eve`.
    pub realm: Option<String>,
}

/// Verifies HTTP Basic credentials. Declares a `Basic` challenge (`realm` first, then
/// `charset="UTF-8"`).
pub fn http_basic(credentials: HttpBasicCredentials, options: HttpBasicAuthOptions) -> AuthFn {
    let parameters = vec![
        (
            "realm".to_string(),
            options.realm.unwrap_or_else(|| "eve".to_string()),
        ),
        ("charset".to_string(), "UTF-8".to_string()),
    ];
    let credentials = Arc::new(credentials);
    with_auth_challenges(
        AuthFn::new(move |request| {
            let credentials = credentials.clone();
            async move {
                Ok(
                    verify_http_basic(request.header("authorization"), &credentials)
                        .into_session_auth(),
                )
            }
        }),
        vec![UnauthorizedChallenge::basic(parameters)],
    )
}

/// Verifies an HMAC-signed bearer JWT. Declares a `Bearer` challenge.
pub fn jwt_hmac(config: VerifyJwtHmacConfig) -> AuthFn {
    let config = Arc::new(config);
    with_auth_challenges(
        AuthFn::new(move |request| {
            let config = config.clone();
            async move {
                let token = extract_bearer_token(request.header("authorization"));
                Ok(verify_jwt_hmac(token.as_deref(), &config).into_session_auth())
            }
        }),
        vec![UnauthorizedChallenge::bearer()],
    )
}

/// Verifies an ECDSA-signed bearer JWT. Declares a `Bearer` challenge.
pub fn jwt_ecdsa(config: VerifyJwtEcdsaConfig) -> AuthFn {
    let config = Arc::new(config);
    with_auth_challenges(
        AuthFn::new(move |request| {
            let config = config.clone();
            async move {
                let token = extract_bearer_token(request.header("authorization"));
                Ok(verify_jwt_ecdsa(token.as_deref(), &config).into_session_auth())
            }
        }),
        vec![UnauthorizedChallenge::bearer()],
    )
}

/// Verifies an OIDC bearer token. Declares a `Bearer` challenge.
pub fn oidc(config: VerifyOidcConfig) -> AuthFn {
    let config = Arc::new(config);
    with_auth_challenges(
        AuthFn::new(move |request| {
            let config = config.clone();
            async move {
                let token = extract_bearer_token(request.header("authorization"));
                Ok(verify_oidc(token.as_deref(), &config)
                    .await
                    .into_session_auth())
            }
        }),
        vec![UnauthorizedChallenge::bearer()],
    )
}

// ---------------------------------------------------------------------------------------------
// Internals
// ---------------------------------------------------------------------------------------------

/// Decodes a bearer JWT into its issuer and audience(s) without verifying the signature.
fn decode_unverified_jwt_claims(token: &str) -> Option<(String, Vec<String>)> {
    let payload = decode_jwt_payload(token).ok()?;
    let issuer = payload
        .get("iss")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())?
        .to_string();
    let audiences = match payload.get("aud") {
        Some(JsonValue::String(aud)) => vec![aud.clone()],
        Some(JsonValue::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    };
    Some((issuer, audiences))
}

#[cfg(test)]
#[path = "auth_tests.rs"]
mod auth_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jwt::test_support::sign_hs256;
    use http::Method;
    use serde_json::json;

    fn request(authorization: Option<&str>) -> ChannelRequest {
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("http://localhost/eve/v1/session").unwrap(),
        );
        match authorization {
            Some(value) => request.with_header("authorization", value),
            None => request,
        }
    }

    #[test]
    fn bearer_extraction_and_challenges() {
        assert_eq!(
            extract_bearer_token(Some("Bearer abc ")).as_deref(),
            Some("abc")
        );
        assert_eq!(
            extract_bearer_token(Some("bearer  abc")).as_deref(),
            Some("abc")
        );
        assert_eq!(extract_bearer_token(Some("Bearer")), None);
        assert_eq!(extract_bearer_token(Some("Basic abc")), None);
        assert_eq!(extract_bearer_token(None), None);

        let response = create_unauthorized_response(UnauthorizedResponseOptions {
            challenges: vec![
                UnauthorizedChallenge::basic(vec![("realm".into(), "a\"b".into())]),
                UnauthorizedChallenge::bearer(),
            ],
            ..Default::default()
        });
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        let challenges: Vec<&str> = response
            .headers
            .get_all("www-authenticate")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(challenges, vec!["Basic realm=\"a\\\"b\"", "Bearer"]);
        assert_eq!(response.header("cache-control"), Some("no-store"));
        assert_eq!(
            response.body_json::<JsonValue>().unwrap(),
            json!({ "code": "unauthorized", "error": "Authorization is required for this route.", "ok": false })
        );
        let forbidden = create_unauthorized_response(UnauthorizedResponseOptions {
            status: Some(403),
            ..Default::default()
        });
        assert_eq!(
            forbidden.body_json::<JsonValue>().unwrap()["code"],
            "forbidden"
        );
    }

    #[tokio::test]
    async fn route_auth_walks_in_order_and_advertises_challenges() {
        let hmac = jwt_hmac(VerifyJwtHmacConfig {
            algorithm: HmacAlgorithm::HS256,
            audiences: vec!["agent".into()],
            issuer: "https://issuer".into(),
            secret: "s".into(),
            clock_skew_seconds: None,
            subjects: None,
            claims: None,
        });
        let basic = http_basic(
            HttpBasicCredentials {
                username: "u".into(),
                password: "p".into(),
            },
            HttpBasicAuthOptions::default(),
        );
        let list = vec![basic.clone(), hmac.clone()];

        let Outcome::Response(response) = route_auth(&request(None), &list).await.unwrap() else {
            panic!("expected 401");
        };
        let challenges: Vec<&str> = response
            .headers
            .get_all("www-authenticate")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(
            challenges,
            vec!["Basic realm=\"eve\", charset=\"UTF-8\"", "Bearer"]
        );

        let Outcome::Response(response) = route_auth(&request(Some("Bearer nope")), &list)
            .await
            .unwrap()
        else {
            panic!("expected 401");
        };
        let challenges: Vec<&str> = response
            .headers
            .get_all("www-authenticate")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(challenges[1], "Bearer error=\"invalid_token\"");

        let token = sign_hs256(
            "s",
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent" }),
        );
        let Outcome::Value(auth) = route_auth(&request(Some(&format!("Bearer {token}"))), &list)
            .await
            .unwrap()
        else {
            panic!("expected auth");
        };
        assert_eq!(auth.authenticator, "jwt-hmac");
        assert_eq!(auth.principal_type, "service");

        let Outcome::Response(response) = route_auth(&request(None), &[]).await.unwrap() else {
            panic!("expected 401");
        };
        assert_eq!(response.header("www-authenticate"), Some("Bearer"));

        let Outcome::Value(auth) = route_auth(&request(None), &[hmac, none()]).await.unwrap()
        else {
            panic!("expected anonymous");
        };
        assert_eq!(auth.principal_type, "anonymous");

        let forbidden = AuthFn::new(|_| async {
            Err(AuthError::Forbidden(AuthErrorOptions {
                message: Some("no".into()),
                ..Default::default()
            }))
        });
        let Outcome::Response(response) = route_auth(&request(None), &[forbidden]).await.unwrap()
        else {
            panic!("expected 403");
        };
        assert_eq!(response.status, StatusCode::FORBIDDEN);

        let failing = AuthFn::new(|_| async { Err(AuthError::Other("boom".into())) });
        assert!(route_auth(&request(None), &[failing]).await.is_err());
    }

    #[test]
    fn oauth_resource_validates_and_decorates() {
        let auth = oauth_resource(
            vec![none()],
            OAuthResourceOptions::issuer("https://auth.example"),
        )
        .unwrap();
        assert_eq!(
            auth.declared_challenges().unwrap(),
            &[UnauthorizedChallenge::bearer()]
        );
        assert!(read_oauth_resource_options(std::slice::from_ref(&auth)).is_some());
        assert!(read_oauth_resource_options(&[auth.clone(), none()]).is_none());
        assert!(
            oauth_resource(
                vec![none()],
                OAuthResourceOptions::issuer("http://auth.example")
            )
            .is_err()
        );
        assert!(
            oauth_resource(
                vec![none()],
                OAuthResourceOptions::issuer("http://localhost:3000")
            )
            .is_ok()
        );
        let bad_path = OAuthResourceOptions {
            metadata_path: Some("//x".into()),
            ..OAuthResourceOptions::issuer("https://auth.example")
        };
        assert!(oauth_resource(vec![none()], bad_path).is_err());
        let bad_resource = OAuthResourceOptions {
            resource: Some("https://a.example/x?y".into()),
            ..OAuthResourceOptions::issuer("https://auth.example")
        };
        assert!(oauth_resource(vec![none()], bad_resource).is_err());
    }

    /// Ports `oauthResource` (`public/channels/oauth-resource.test.ts`, `oauthResource`
    /// describe block). "preserves the ordered auth walk and attaches non-enumerable metadata":
    /// the call-count/ordering half is ported below; the "non-enumerable metadata" assertion
    /// (`Object.keys(auth)` stays empty even though `readOAuthResourceOptions` still reads it) is
    /// **adapted** — it exercises JS's enumerable-own-property visibility, which has no analogue
    /// on a Rust struct.
    #[tokio::test]
    async fn oauth_resource_preserves_ordered_auth_walk() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let skip_calls = Arc::new(AtomicUsize::new(0));
        let accept_calls = Arc::new(AtomicUsize::new(0));
        let skip = AuthFn::new({
            let calls = skip_calls.clone();
            move |_| {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                }
            }
        });
        let accept = AuthFn::new({
            let calls = accept_calls.clone();
            move |_| {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Some(SessionAuthContext {
                        attributes: BTreeMap::new(),
                        authenticator: "test".into(),
                        issuer: None,
                        principal_id: "user-1".into(),
                        principal_type: "user".into(),
                        subject: None,
                    }))
                }
            }
        });
        let auth = oauth_resource(
            vec![skip, accept],
            OAuthResourceOptions {
                scopes: Some(vec!["agent:invoke".into()]),
                ..OAuthResourceOptions::issuer("https://auth.example")
            },
        )
        .unwrap();

        let Outcome::Value(principal) = route_auth(&request(None), std::slice::from_ref(&auth))
            .await
            .unwrap()
        else {
            panic!("expected the accept callback's principal");
        };
        assert_eq!(principal.principal_id, "user-1");
        assert_eq!(skip_calls.load(Ordering::SeqCst), 1);
        assert_eq!(accept_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            read_oauth_resource_options(std::slice::from_ref(&auth)).unwrap(),
            &OAuthResourceOptions {
                scopes: Some(vec!["agent:invoke".into()]),
                ..OAuthResourceOptions::issuer("https://auth.example")
            }
        );
    }

    /// Ports "rejects invalid resource metadata at authoring time"
    /// (`public/channels/oauth-resource.test.ts`).
    #[test]
    fn oauth_resource_rejects_invalid_resource_metadata_at_authoring_time() {
        let empty_servers = OAuthResourceOptions {
            authorization_servers: Vec::new(),
            ..OAuthResourceOptions::issuer("https://auth.example")
        };
        let error = oauth_resource(vec![none()], empty_servers)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("at least one HTTPS authorization server URL"),
            "{error}"
        );

        let relative_path = OAuthResourceOptions {
            metadata_path: Some("oauth-protected-resource".into()),
            ..OAuthResourceOptions::issuer("https://auth.example")
        };
        let error = oauth_resource(vec![none()], relative_path)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("metadataPath must be an absolute path"),
            "{error}"
        );
    }

    /// Ports "requires secure OAuth identifiers and a same-origin metadata path"
    /// (`public/channels/oauth-resource.test.ts`).
    #[test]
    fn oauth_resource_requires_secure_identifiers_and_same_origin_metadata_path() {
        for issuer in [
            "ftp://auth.example",
            "http://auth.example",
            "http://127.attacker.example",
            "https://user:secret@auth.example",
            "https://auth.example?tenant=one",
            "https://auth.example#fragment",
        ] {
            let error = oauth_resource(vec![none()], OAuthResourceOptions::issuer(issuer))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("HTTPS authorization server URL"),
                "{issuer}: {error}"
            );
        }

        let bad_resource = OAuthResourceOptions {
            resource: Some("http://agent.example/mcp".into()),
            ..OAuthResourceOptions::issuer("https://auth.example")
        };
        let error = oauth_resource(vec![none()], bad_resource)
            .unwrap_err()
            .to_string();
        assert!(error.contains("resource must be an HTTPS URL"), "{error}");

        let protocol_relative_path = OAuthResourceOptions {
            metadata_path: Some("//attacker.example/metadata".into()),
            ..OAuthResourceOptions::issuer("https://auth.example")
        };
        let error = oauth_resource(vec![none()], protocol_relative_path)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("metadataPath must be an absolute path"),
            "{error}"
        );

        let loopback = OAuthResourceOptions {
            resource: Some("http://127.0.0.1:2117/mcp".into()),
            ..OAuthResourceOptions::issuer("http://localhost:3000")
        };
        assert!(oauth_resource(vec![none()], loopback).is_ok());
    }

    #[test]
    fn vercel_subject_patterns() {
        assert_eq!(
            vercel_subject(&VercelSubjectInput {
                team_slug: "acme".into(),
                project_name: "web".into(),
                environment: None
            })
            .unwrap(),
            "owner:acme:project:web:environment:production"
        );
        assert_eq!(
            vercel_subject(&VercelSubjectInput {
                team_slug: "acme".into(),
                project_name: "web".into(),
                environment: Some(VercelSubjectEnvironment::Any)
            })
            .unwrap(),
            "owner:acme:project:web:environment:*"
        );
        let error = vercel_subject(&VercelSubjectInput {
            team_slug: "a:b".into(),
            project_name: "web".into(),
            environment: None,
        })
        .unwrap_err()
        .to_string();
        assert_eq!(
            error,
            "vercelSubject: teamSlug \"a:b\" may not contain ':'. Hand-write the subject string when wildcards are intentional."
        );
    }

    #[tokio::test]
    async fn vercel_oidc_rejects_non_vercel_tokens_before_discovery() {
        let token = sign_hs256(
            "s",
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent" }),
        );
        assert_eq!(
            verify_vercel_oidc(Some(&token), &VerifyVercelOidcOptions::default()).await,
            VerifyResult::Failed
        );
        let foreign_aud = sign_hs256(
            "s",
            &json!({ "iss": "https://oidc.vercel.com/acme", "sub": "svc", "aud": "sts.amazonaws.com" }),
        );
        assert_eq!(
            verify_vercel_oidc(Some(&foreign_aud), &VerifyVercelOidcOptions::default()).await,
            VerifyResult::Failed
        );
        assert_eq!(
            verify_vercel_oidc(None, &VerifyVercelOidcOptions::default()).await,
            VerifyResult::Failed
        );
    }
}
