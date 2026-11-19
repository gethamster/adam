//! Scope-parameterized authorization flow shared by connections, authored tools and workflow
//! steps using inline providers (`runtime/connections/scoped-authorization.ts`).
//!
//! A *scope* names the framework-owned callback URL — a connection name for a connection, a
//! tool name for tool-hosted auth. Connection-hosted authorization also carries an opaque
//! instance id that keys its token cache and pins callback completion to the exact resolved
//! connection. Everything else (principal resolution, the park/resume webhook dance, the loop
//! guard) is identical across both, so it lives here once.

use std::collections::HashSet;
use std::sync::Arc;

use adam_context::keys::AUTH_KEY;
use adam_context::{ContextReaderExt, current_context};
use adam_definitions::authorization::{AuthorizationChallenge, AuthorizationSignal};
use adam_definitions::connection::{
    Authorization, CompleteAuthorizationRequest, ConnectionAuthError,
    ConnectionAuthorizationContext, ConnectionPrincipal, TokenRequest, TokenResult,
    supports_interactive_authorization,
};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::authorization::{
    consume_authorization_result, create_authorization_attempt, request_authorization,
};
use adam_protocol::{
    AuthorizationPrincipalIdentity, ConnectionAuthorizationChallenge, SessionAuthContext,
};
use parking_lot::Mutex;

use crate::authorization_tokens::{evict_cached_token, read_cached_token, write_cached_token};
use crate::clock::now_ms;
use crate::errors::{
    ConnectionAuthorizationFailedErrorOptions, connection_authorization_failed,
    connection_authorization_required, is_connection_authorization_required_error,
};
use crate::principal::{principal_key, resolve_connection_principal_from_auth};

// Native call mode only: persisted context/HTTP data cannot create this marker.
adam_context::context_key!(transient static STANDALONE_AUTHORIZATION: bool = "eve.internal.standaloneAuthorization");

/// Installs the model-free call boundary. Existing token lookup and eviction still apply;
/// interactive sign-in must instead return a typed authorization refusal.
#[doc(hidden)]
pub fn install_standalone_authorization(ctx: &mut adam_context::ContextContainer) {
    ctx.set_virtual_context(&STANDALONE_AUTHORIZATION, true);
}

fn is_standalone_authorization() -> bool {
    current_context().is_some_and(|ctx| {
        ctx.lock()
            .get(&STANDALONE_AUTHORIZATION)
            .copied()
            .unwrap_or(false)
    })
}

type StartSlot = Arc<tokio::sync::Mutex<Option<AuthorizationSignal>>>;
type CompletionSlot = Arc<tokio::sync::Mutex<Option<Result<TokenResult, ConnectionAuthError>>>>;

#[derive(Default)]
struct SignInScope {
    starts: Mutex<std::collections::HashMap<String, StartSlot>>,
    completions: Mutex<std::collections::HashMap<String, CompletionSlot>>,
}

adam_context::context_key!(transient static SIGN_IN_SCOPE: Arc<SignInScope> = "eve.internal.signInScope");

/// Shares native sign-in work only within this Session invocation and its caller-isolated forks.
#[doc(hidden)]
pub fn install_signin_scope(context: &mut adam_context::ContextContainer) {
    let scope = Arc::new(SignInScope::default());
    adam_harness::authorization::install_native_authorization_scope(
        context,
        Arc::new(move |context| {
            context.set_virtual_context(&SIGN_IN_SCOPE, scope.clone());
        }),
    );
}

fn signin_scope() -> Option<Arc<SignInScope>> {
    current_context().and_then(|context| context.lock().get(&SIGN_IN_SCOPE).cloned())
}

fn signin_key(
    input: &ScopedAuthorization,
    principal: &ConnectionPrincipal,
    purpose: SignInPurpose,
) -> String {
    let context = current_context();
    let owner = context.as_ref().map(|context| {
        let context = context.lock();
        (
            context.get(&adam_context::keys::SESSION_ID_KEY).cloned(),
            context
                .get(&adam_context::keys::SESSION_KEY)
                .map(|session| {
                    (
                        session.session_id.clone(),
                        session.turn.id.clone(),
                        session.turn.sequence,
                    )
                }),
            context.get(&AUTH_KEY).cloned(),
        )
    });
    // Pointer identity only isolates live provider capabilities within this one invocation;
    // it is neither durable identity nor a source of credential authority.
    serde_json::to_string(&(
        input.authorization.interactive().map(|strategy| {
            strategy as *const dyn adam_definitions::connection::InteractiveAuthorization
                as *const () as usize
        }),
        input.authorization.connector(),
        &input.scope,
        &input.instance_id,
        &input.connection,
        principal_key(principal),
        &input.bound_responder,
        matches!(purpose, SignInPurpose::ApprovalCandidate),
        owner,
    ))
    .expect("native sign-in identity serializes")
}

/// Loopback hosts a connector-marked provider requires to be spelled `localhost`.
const LOCAL_HTTP_CONNECTOR_HOSTNAMES: [&str; 2] = ["127.0.0.1", "[::1]"];

/// Whether the supplied responder is a construction-time snapshot, including explicit absence.
#[derive(Clone, Copy, Debug, Default)]
pub enum PrincipalBinding {
    #[default]
    AtMint,
    Frozen,
}

/// Everything the scoped authorization helpers need to drive one authorization strategy.
#[derive(Clone)]
pub struct ScopedAuthorization {
    pub bound_responder: Option<SessionAuthContext>,
    pub principal_binding: PrincipalBinding,
    /// Opaque resolved instance identity for connection-hosted authorization.
    pub instance_id: Option<String>,
    pub scope: String,
    pub authorization: Arc<dyn Authorization>,
    pub connection: ConnectionAuthorizationContext,
}

impl std::fmt::Debug for ScopedAuthorization {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedAuthorization")
            .field("scope", &self.scope)
            .field("instance_id", &self.instance_id)
            .field("connection", &self.connection)
            .finish()
    }
}

impl ScopedAuthorization {
    pub fn new(scope: impl Into<String>, authorization: Arc<dyn Authorization>) -> Self {
        Self {
            bound_responder: None,
            principal_binding: PrincipalBinding::AtMint,
            instance_id: None,
            scope: scope.into(),
            authorization,
            connection: ConnectionAuthorizationContext::default(),
        }
    }

    /// The cache key: the resolved instance identity, else the scope.
    pub fn cache_scope(&self) -> &str {
        self.instance_id.as_deref().unwrap_or(&self.scope)
    }
}

/// The error raised when a scope needs authorization; carries enough state for
/// [`handle_authorization_error`] to mint the challenge.
#[derive(Debug)]
pub struct ScopedAuthorizationRequiredError {
    pub scoped: ScopedAuthorization,
    pub just_authorized: bool,
    pub cause: Option<ConnectionAuthError>,
}

impl std::fmt::Display for ScopedAuthorizationRequiredError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Authorization required.")
    }
}

impl std::error::Error for ScopedAuthorizationRequiredError {}

/// Whether an error is a [`ScopedAuthorizationRequiredError`].
pub fn is_scoped_authorization_required_error(error: &BoxError) -> bool {
    error
        .downcast_ref::<ScopedAuthorizationRequiredError>()
        .is_some()
}

/// Resolves a bearer token for one scope, consulting the per-step token cache before invoking
/// the authored `get_token`.
///
/// The cache is keyed by `(instance_id ?? scope, principal_key(principal))` so concurrent users
/// and resolved connection instances never alias onto each other's bearer. Outside a runtime
/// scope the cache is unavailable, but `get_token` still runs with a framework-resolved
/// principal.
pub async fn resolve_scoped_token(
    input: &ScopedAuthorization,
) -> Result<TokenResult, ConnectionAuthError> {
    let principal = resolve_scoped_principal(input)?;
    let request = TokenRequest {
        principal: principal.clone(),
        connection: input.connection.clone(),
    };

    let Some(ctx) = current_context() else {
        return input.authorization.get_token(request).await;
    };

    let key = principal_key(&principal);
    let cache_scope = input.cache_scope().to_string();
    // `now_ms()` reads the context-bound clock, so it must not run while the context lock is
    // held: `parking_lot::Mutex` is not reentrant.
    let now = now_ms();
    let cached = {
        let guard = ctx.lock();
        read_cached_token(&guard, &cache_scope, &key, now)
    };
    if let Some(cached) = cached {
        return Ok(cached);
    }
    tracing::debug!(
        scope = %input.scope,
        cache_scope = %cache_scope,
        principal = %key,
        "no cached bearer for scope; asking the authorization strategy"
    );

    let result = input.authorization.get_token(request).await?;
    {
        let mut guard = ctx.lock();
        write_cached_token(&mut guard, &cache_scope, &key, result.clone());
    }
    Ok(result)
}

/// Best-effort removal of a rejected bearer for one scope's resolved principal, across every
/// cache layer: adam's per-step cache and the strategy's own `evict` hook.
pub async fn evict_scoped_token(input: &ScopedAuthorization) {
    let Some(ctx) = current_context() else {
        return;
    };
    let Ok(principal) = resolve_scoped_principal(input) else {
        // Eviction is best-effort; without a principal we can drop neither cache layer, so bail
        // rather than mask the authorization error.
        return;
    };
    {
        let mut guard = ctx.lock();
        evict_cached_token(&mut guard, input.cache_scope(), &principal_key(&principal));
    }
    input
        .authorization
        .evict(TokenRequest {
            principal,
            connection: input.connection.clone(),
        })
        .await;
}

/// Invalidates only the bearer actually rejected by the server. A newer cached bearer wins
/// over a late 401 from an older concurrent request; refresh credentials remain provider-owned.
pub async fn invalidate_rejected_scoped_token(input: &ScopedAuthorization, rejected: &str) {
    let Ok(principal) = resolve_scoped_principal(input) else {
        return;
    };
    if let Some(ctx) = current_context() {
        let mut guard = ctx.lock();
        if let Some(cached) =
            read_cached_token(&guard, input.cache_scope(), &principal_key(&principal), 0)
            && cached.token != rejected
        {
            return;
        }
        evict_cached_token(&mut guard, input.cache_scope(), &principal_key(&principal));
    }
    input
        .authorization
        .invalidate_rejected_token(
            TokenRequest {
                principal,
                connection: input.connection.clone(),
            },
            rejected,
        )
        .await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SignInPurpose {
    Normal,
    ApprovalCandidate,
}

/// Completes an authorization whose callback arrived this turn, caching the freshly minted
/// token under the scope.
///
/// Returns `true` when a token was minted. Callers use the boolean as a loop guard: a scope
/// authorized this turn that still reports `Required` on the immediately following call has a
/// token the server itself rejected, so it must fail terminally rather than re-challenge
/// forever.
pub async fn complete_scoped_authorization(
    input: &ScopedAuthorization,
) -> Result<bool, ConnectionAuthError> {
    complete_scoped_authorization_for(input, SignInPurpose::Normal).await
}

async fn complete_scoped_authorization_for(
    input: &ScopedAuthorization,
    purpose: SignInPurpose,
) -> Result<bool, ConnectionAuthError> {
    let Some(interactive) = input.authorization.interactive() else {
        return Ok(false);
    };

    let result = consume_authorization_result(&input.scope, input.instance_id.as_deref())
        .map_err(|error| ConnectionAuthError::Other(error.to_string()))?;
    let Some(result) = result else {
        tracing::debug!(
            scope = %input.scope,
            instance_id = ?input.instance_id,
            "no pending authorization callback result to complete"
        );
        return Ok(false);
    };
    tracing::debug!(
        scope = %input.scope,
        instance_id = ?input.instance_id,
        attempt_id = ?result.attempt_id,
        "completing authorization from its callback result"
    );

    let principal = match result.principal.clone() {
        Some(principal) => principal,
        None => resolve_scoped_principal(input)?,
    };
    let scope = signin_scope();
    let key = serde_json::to_string(&(
        signin_key(input, &principal, purpose),
        &result.attempt_id,
        &result.instance_id,
        &result.hook_url,
        &result.principal,
        &result.resume,
    ))
    .expect("native completion identity serializes");
    let slot = scope
        .as_ref()
        .map(|scope| scope.completions.lock().entry(key).or_default().clone());
    let mut completions = match &slot {
        Some(slot) => Some(slot.lock().await),
        None => None,
    };
    let completed = match completions.as_ref().and_then(|slot| slot.as_ref()).cloned() {
        Some(completed) => completed,
        None => {
            adam_harness::authorization::before_authorization_completion(&result)
                .await
                .map_err(|_| {
                    ConnectionAuthError::Other(
                        "Authorization completion could not be verified.".into(),
                    )
                })?;
            let completed = interactive
                .complete_authorization(CompleteAuthorizationRequest {
                    principal: principal.clone(),
                    connection: input.connection.clone(),
                    callback_url: result.hook_url.clone(),
                    resume: result.resume.clone(),
                    callback: result.callback.clone(),
                })
                .await;
            let reported = adam_harness::authorization::report_authorization_completion(
                result.clone(),
                completed.as_ref().map(|_| ()).map_err(Clone::clone),
            )
            .await;
            let completed = match reported {
                Ok(()) => completed,
                Err(_) => Err(ConnectionAuthError::Other(
                    "Authorization completion could not be reported.".into(),
                )),
            };
            if let Some(cache) = &mut completions {
                **cache = Some(completed.clone());
            }
            completed
        }
    };
    let token = completed.map_err(|error| {
        // Completion errors may echo the callback, verifier, or provider response. Keep the
        // original only in this invocation's native cache; the protected tool receives the
        // same typed disposition with a fixed-safe display message.
        remember_sign_in_failure(input, &principal, &error, purpose);
        match error {
            ConnectionAuthError::Failed(mut failed) => {
                failed.message = "Connection authorization could not be completed.".into();
                ConnectionAuthError::Failed(failed)
            }
            ConnectionAuthError::Other(_) => ConnectionAuthError::Other(
                "Connection authorization could not be completed.".into(),
            ),
            other => other,
        }
    })?;

    if let Some(ctx) = current_context() {
        let mut guard = ctx.lock();
        write_cached_token(
            &mut guard,
            input.cache_scope(),
            &principal_key(&principal),
            token,
        );
    }
    Ok(true)
}

/// Starts an interactive authorization for one scope and returns the [`AuthorizationSignal`] a
/// tool returns to park the turn.
///
/// Returns `None` when the strategy is not interactive or no callback URL can be minted (for
/// example outside a deployment), so callers fall through to rethrowing the original error.
pub async fn start_scoped_authorization(
    input: &ScopedAuthorization,
) -> Result<Option<AuthorizationSignal>, ConnectionAuthError> {
    start_scoped_authorization_for(input, SignInPurpose::Normal).await
}

async fn start_scoped_authorization_for(
    input: &ScopedAuthorization,
    purpose: SignInPurpose,
) -> Result<Option<AuthorizationSignal>, ConnectionAuthError> {
    if is_standalone_authorization() {
        return Err(connection_authorization_required(
            &input.scope,
            Default::default(),
        ));
    }
    let Some(interactive) = input.authorization.interactive() else {
        return Ok(None);
    };
    let Some((attempt_id, hook_url)) = create_authorization_attempt(&input.scope) else {
        return Ok(None);
    };
    let (principal, principal_identity) = resolve_scoped_identity(input)?;
    if let Some(error) = remembered_sign_in_failure(input, &principal, purpose) {
        return Err(error);
    }
    let scope = signin_scope();
    let key = signin_key(input, &principal, purpose);
    let slot = scope
        .as_ref()
        .map(|scope| scope.starts.lock().entry(key).or_default().clone());
    let mut starts = match &slot {
        Some(slot) => Some(slot.lock().await),
        None => None,
    };
    if let Some(signal) = starts.as_ref().and_then(|slot| slot.as_ref()) {
        return Ok(Some(signal.clone()));
    }
    let callback_url = resolve_authorization_callback_url(input.authorization.as_ref(), &hook_url);
    let started = interactive
        .start_authorization(
            TokenRequest {
                principal: principal.clone(),
                connection: input.connection.clone(),
            },
            callback_url.clone(),
        )
        .await
        .inspect_err(|error| remember_sign_in_failure(input, &principal, error, purpose))?;

    let signal = request_authorization(vec![AuthorizationChallenge {
        attempt_id: Some(attempt_id),
        candidate_id: None,
        instance_id: input.instance_id.clone(),
        name: input.scope.clone(),
        challenge: stamp_challenge_display_name(started.challenge, input.authorization.as_ref()),
        hook_url: callback_url,
        principal: Some(principal),
        principal_identity,
        resume: started.resume,
    }]);
    if let Some(cache) = &mut starts {
        **cache = Some(signal.clone());
    }
    Ok(Some(signal))
}

fn sign_in_identity(input: &ScopedAuthorization, principal: &ConnectionPrincipal) -> String {
    let grant = match input.authorization.connector() {
        Some(connector) => ("connector", connector),
        None => ("scope", input.cache_scope()),
    };
    serde_json::to_string(&(grant, principal_key(principal))).expect("string identity serializes")
}

fn remembered_sign_in_failure(
    input: &ScopedAuthorization,
    principal: &ConnectionPrincipal,
    purpose: SignInPurpose,
) -> Option<ConnectionAuthError> {
    if purpose != SignInPurpose::Normal
        || !supports_interactive_authorization(input.authorization.as_ref())
    {
        return None;
    }
    let reason = adam_harness::terminal_sign_in::terminal_sign_in_reason(&sign_in_identity(
        input, principal,
    ))?;
    Some(connection_authorization_failed(
        &input.scope,
        ConnectionAuthorizationFailedErrorOptions {
            message: Some(format!(
                "Authorization for \"{}\" already failed in this turn and cannot be retried.",
                input.scope
            )),
            reason,
            retryable: Some(false),
        },
    ))
}

fn remember_sign_in_failure(
    input: &ScopedAuthorization,
    principal: &ConnectionPrincipal,
    error: &ConnectionAuthError,
    purpose: SignInPurpose,
) {
    if purpose == SignInPurpose::Normal
        && supports_interactive_authorization(input.authorization.as_ref())
        && let ConnectionAuthError::Failed(failed) = error
        && !failed.retryable
    {
        adam_harness::terminal_sign_in::remember_terminal_sign_in_reason(
            sign_in_identity(input, principal),
            failed.reason.clone(),
        );
    }
}

/// Produces the shared challenge; the caller owns parking and resumption.
pub async fn handle_authorization_error(
    error: ScopedAuthorizationRequiredError,
    evict_token: bool,
) -> Result<AuthorizationSignal, ConnectionAuthError> {
    handle_authorization_error_for(error, evict_token, SignInPurpose::Normal).await
}

async fn handle_authorization_error_for(
    error: ScopedAuthorizationRequiredError,
    evict_token: bool,
    purpose: SignInPurpose,
) -> Result<AuthorizationSignal, ConnectionAuthError> {
    let scoped = error.scoped;
    if error.just_authorized {
        let failure = connection_authorization_failed(
            &scoped.scope,
            ConnectionAuthorizationFailedErrorOptions {
                message: Some(format!(
                    "Authorization for \"{}\" failed: the service rejected the token immediately after authorization.",
                    scoped.scope
                )),
                reason: Some("token_rejected_after_authorization".into()),
                retryable: Some(false),
            },
        );
        if let Ok(principal) = resolve_scoped_principal(&scoped) {
            remember_sign_in_failure(&scoped, &principal, &failure, purpose);
        }
        return Err(failure);
    }
    if let Ok(principal) = resolve_scoped_principal(&scoped)
        && let Some(error) = remembered_sign_in_failure(&scoped, &principal, purpose)
    {
        return Err(error);
    }

    if evict_token {
        evict_scoped_token(&scoped).await;
    }
    if let Some(signal) = start_scoped_authorization_for(&scoped, purpose).await? {
        return Ok(signal);
    }

    if supports_interactive_authorization(scoped.authorization.as_ref()) {
        let failure = authorization_callback_unavailable(&scoped.scope);
        if let Ok(principal) = resolve_scoped_principal(&scoped) {
            remember_sign_in_failure(&scoped, &principal, &failure, purpose);
        }
        return Err(failure);
    }
    Err(error
        .cause
        .unwrap_or_else(|| connection_authorization_required(&scoped.scope, Default::default())))
}

/// An interactive sign-in that cannot start because this run has no session identity or
/// callback origin to mint its callback URL from: it fails closed instead of reporting that
/// authorization is needed.
pub fn authorization_callback_unavailable(scope: &str) -> ConnectionAuthError {
    connection_authorization_failed(
        scope,
        ConnectionAuthorizationFailedErrorOptions {
            message: Some(format!(
                "Authorization for \"{scope}\" requires sign-in, but no authorization callback URL could be minted for this run (missing session context)."
            )),
            reason: Some("authorization_callback_unavailable".into()),
            retryable: Some(false),
        },
    )
}

fn resolve_scoped_principal(
    input: &ScopedAuthorization,
) -> Result<ConnectionPrincipal, ConnectionAuthError> {
    resolve_scoped_identity(input).map(|(principal, _)| principal)
}

fn resolve_scoped_identity(
    input: &ScopedAuthorization,
) -> Result<(ConnectionPrincipal, Option<AuthorizationPrincipalIdentity>), ConnectionAuthError> {
    let ctx = current_context();
    let auth = if matches!(input.principal_binding, PrincipalBinding::Frozen)
        || input.bound_responder.is_some()
    {
        input.bound_responder.clone()
    } else {
        ctx.as_ref()
            .and_then(|ctx| ctx.lock().get(&AUTH_KEY).cloned().flatten())
    };
    let principal = resolve_connection_principal_from_auth(
        &input.scope,
        input.authorization.as_ref(),
        auth.as_ref(),
        ctx.is_some(),
    )?;
    let identity = if matches!(&principal, ConnectionPrincipal::User { .. }) {
        auth.as_ref()
            .filter(|auth| {
                auth.principal_type == "user"
                    && !auth.principal_id.is_empty()
                    && !auth.authenticator.is_empty()
            })
            .map(AuthorizationPrincipalIdentity::from)
    } else {
        None
    };
    Ok((principal, identity))
}

/// Normalizes callback URLs for providers with localhost requirements.
pub fn resolve_authorization_callback_url(
    authorization: &dyn Authorization,
    callback_url: &str,
) -> String {
    if authorization.connector().is_none() {
        return callback_url.to_string();
    }
    let Ok(mut url) = url::Url::parse(callback_url) else {
        return callback_url.to_string();
    };
    let hostname = url.host_str().unwrap_or_default().to_string();
    let bracketed = format!("[{hostname}]");
    if url.scheme() != "http"
        || !(LOCAL_HTTP_CONNECTOR_HOSTNAMES.contains(&hostname.as_str())
            || LOCAL_HTTP_CONNECTOR_HOSTNAMES.contains(&bracketed.as_str()))
    {
        return callback_url.to_string();
    }
    if url.set_host(Some("localhost")).is_err() {
        return callback_url.to_string();
    }
    url.to_string()
}

/// Resolves the user-facing `display_name` onto a challenge before it is surfaced on
/// `authorization.required`. The author's definition-level value wins over the strategy's.
pub fn stamp_challenge_display_name(
    challenge: ConnectionAuthorizationChallenge,
    authorization: &dyn Authorization,
) -> ConnectionAuthorizationChallenge {
    let display_name = authorization
        .display_name()
        .map(str::to_string)
        .or_else(|| challenge.display_name.clone());
    if display_name == challenge.display_name {
        return challenge;
    }
    ConnectionAuthorizationChallenge {
        display_name,
        ..challenge
    }
}

/// Completes a pending authorization for one scope; substituted in tests.
pub type CompleteAuthorizationFn = Arc<
    dyn Fn(ScopedAuthorization) -> BoxFuture<'static, Result<bool, ConnectionAuthError>>
        + Send
        + Sync,
>;

/// One execution's token capability and authorization interruption boundary
/// (`createAuthorizationExecution`).
pub struct AuthorizationExecution {
    just_authorized: Mutex<HashSet<String>>,
    /// The scope whose `Required` error is currently in flight, so [`AuthorizationExecution::run`]
    /// can recover the challenge from a [`ToolError::Authorization`] raised deep inside an
    /// authored executor (Rust cannot attach the scope to the typed error itself).
    pending: Mutex<Vec<ScopedAuthorizationRequiredError>>,
    complete_authorization: Option<CompleteAuthorizationFn>,
    purpose: SignInPurpose,
}

impl Default for AuthorizationExecution {
    fn default() -> Self {
        Self::new(None)
    }
}

impl AuthorizationExecution {
    pub fn new(complete_authorization: Option<CompleteAuthorizationFn>) -> Self {
        Self {
            just_authorized: Mutex::new(HashSet::new()),
            pending: Mutex::new(Vec::new()),
            complete_authorization,
            purpose: SignInPurpose::Normal,
        }
    }

    pub(crate) fn for_approval_response() -> Self {
        Self {
            purpose: SignInPurpose::ApprovalCandidate,
            ..Self::default()
        }
    }

    /// Completes a callback that arrived this turn, recording the loop guard.
    pub async fn complete(&self, scoped: &ScopedAuthorization) -> Result<(), ConnectionAuthError> {
        let key = scoped.cache_scope().to_string();
        if self.just_authorized.lock().contains(&key) {
            return Ok(());
        }
        let completed = match &self.complete_authorization {
            Some(complete) => complete(scoped.clone()).await?,
            None => complete_scoped_authorization_for(scoped, self.purpose).await?,
        };
        if completed {
            self.just_authorized.lock().insert(key);
        }
        Ok(())
    }

    /// `auth.getToken`: completes any pending callback, then resolves the bearer.
    pub async fn get_token(
        &self,
        scoped: ScopedAuthorization,
    ) -> Result<TokenResult, ConnectionAuthError> {
        self.complete(&scoped).await?;
        match resolve_scoped_token(&scoped).await {
            Ok(token) => Ok(token),
            Err(error) if is_connection_authorization_required_error(&error) => {
                Err(self.require_auth_with_cause(scoped, Some(error)))
            }
            Err(error) => {
                if let Ok(principal) = resolve_scoped_principal(&scoped) {
                    remember_sign_in_failure(&scoped, &principal, &error, self.purpose);
                }
                Err(error)
            }
        }
    }

    /// `auth.requireAuth`: records the scope and returns the error a tool propagates.
    pub fn require_auth(&self, scoped: ScopedAuthorization) -> ConnectionAuthError {
        self.require_auth_with_cause(scoped, None)
    }

    fn require_auth_with_cause(
        &self,
        scoped: ScopedAuthorization,
        cause: Option<ConnectionAuthError>,
    ) -> ConnectionAuthError {
        let just_authorized = self.just_authorized.lock().contains(scoped.cache_scope());
        let scope = scoped.scope.clone();
        self.pending.lock().push(ScopedAuthorizationRequiredError {
            scoped,
            just_authorized,
            cause,
        });
        connection_authorization_required(&scope, Default::default())
    }

    /// Takes the recorded scoped error matching `error`, if any.
    fn take_pending(
        &self,
        error: &ConnectionAuthError,
    ) -> Option<ScopedAuthorizationRequiredError> {
        let name = crate::errors::connection_auth_error_name(error)?;
        let mut pending = self.pending.lock();
        let index = pending
            .iter()
            .rposition(|entry| entry.scoped.scope == name)?;
        Some(pending.remove(index))
    }

    /// `auth.handleError`: maps a connection `Required` error into a challenge.
    pub async fn handle_error(
        &self,
        error: ConnectionAuthError,
        scoped: Option<&ScopedAuthorization>,
    ) -> Result<AuthorizationSignal, ConnectionAuthError> {
        if let Some(scoped) = scoped
            && is_connection_authorization_required_error(&error)
        {
            let just_authorized = self.just_authorized.lock().contains(scoped.cache_scope());
            return handle_authorization_error_for(
                ScopedAuthorizationRequiredError {
                    scoped: scoped.clone(),
                    just_authorized,
                    cause: Some(error),
                },
                // Connection transports evict refused bearers when classifying their errors.
                false,
                self.purpose,
            )
            .await;
        }
        match self.take_pending(&error) {
            Some(pending) => handle_authorization_error_for(pending, true, self.purpose).await,
            None => Err(error),
        }
    }

    /// `auth.run`: runs one authored executor inside the authorization boundary, converting a
    /// recorded `Required` error into the park signal the turn loop understands.
    pub async fn run(
        &self,
        future: BoxFuture<'static, Result<ToolOutcome, ToolError>>,
    ) -> Result<ToolOutcome, ToolError> {
        match future.await {
            Ok(outcome) => Ok(outcome),
            Err(ToolError::Authorization(error)) => {
                let Some(pending) = self.take_pending(&error) else {
                    return Err(ToolError::Authorization(error));
                };
                match handle_authorization_error_for(pending, true, self.purpose).await {
                    Ok(signal) => Ok(ToolOutcome::Authorization(signal)),
                    Err(error) => Err(ToolError::Authorization(error)),
                }
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
#[path = "scoped_authorization_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "terminal_sign_in_tests.rs"]
mod terminal_sign_in_tests;
