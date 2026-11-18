//! Port of eve's `cli/dev/tui/remote-connection-types.ts`.
//!
//! eve's remote connection flow is Vercel-specific: the target is a deployment fronted by
//! Vercel's Deployment Protection, authenticated through the Vercel CLI and an OIDC token scoped
//! to a Vercel project. adam self-hosts and is not tied to Vercel, so the *types* here drop the
//! `Vercel` prefix in favor of `Deployment*` / `TrustedSources*` names — but the protocol shapes
//! (an OIDC-token challenge, a deployment-protection challenge, a trusted-sources grant) are kept
//! intact, because a self-hosted adam server can still sit behind a real Vercel deployment and
//! adam's remote client must still be able to complete that dance. User-visible strings that name
//! the concrete product (e.g. `VERCEL_AUTOMATION_BYPASS_SECRET`) are kept verbatim.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use adam_client::agent_info::AgentInfoResult;
use adam_client::cancel::CancelSignal;

use crate::remote_auth_result::RemoteAuthCompletedMutation;
use crate::target::RemoteDevelopmentTarget;

/// A boxed future returned by a remote-connection call.
pub type RemoteFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Which authentication challenge a remote target is presenting (eve's `RemoteAuthChallenge`).
///
/// eve's two kinds are `eve-oidc` (the deployment's own bearer-token gate) and
/// `vercel-deployment-protection` (Vercel's SSO challenge fronting the deployment). Renamed here
/// to `EveOidc` / `DeploymentProtection` since only the second is Vercel-specific product
/// behavior; the underlying protocol shapes are unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteAuthChallenge {
    /// `eve-oidc`: the deployment itself is rejecting unauthenticated requests.
    EveOidc,
    /// `vercel-deployment-protection`: a Vercel Deployment Protection SSO challenge is fronting
    /// the deployment.
    DeploymentProtection,
}

/// A non-successful remote request, reduced to its display shape (eve's inline
/// `RemoteRequestFailure`).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RemoteRequestFailure {
    /// Stable machine-readable code, when the failure carries one.
    pub code: Option<String>,
    /// Human-readable message.
    pub message: String,
}

/// The remote target's connection lifecycle (eve's `RemoteConnectionState`).
#[derive(Clone, Debug)]
pub enum RemoteConnectionState {
    /// A probe is in flight.
    Checking,
    /// The connection is usable. `info` is best-effort: absent when the deployment's
    /// `/eve/v1/info` is missing or returns an unrecognized shape (e.g. version skew); the
    /// conversation transport does not depend on it.
    Ready {
        /// The parsed inspection payload, when available. Shared (`Arc`) because the same
        /// snapshot is handed to every `onChange` observer.
        info: Option<Arc<AgentInfoResult>>,
        /// Inspection-only recovery guidance; conversation access remains usable.
        warning: Option<String>,
    },
    /// The target demands authentication before it will serve requests.
    AuthRequired {
        /// Which challenge is blocking access.
        challenge: RemoteAuthChallenge,
    },
    /// An authentication flow is running.
    Authenticating {
        /// The challenge that triggered the flow.
        challenge: RemoteAuthChallenge,
    },
    /// An authentication attempt failed; the target is still presenting `challenge`.
    AuthFailed {
        /// The challenge that remains unresolved.
        challenge: RemoteAuthChallenge,
    },
    /// The target could not be reached or returned an error unrelated to authentication.
    Unavailable {
        /// The failure.
        failure: RemoteRequestFailure,
    },
}

impl RemoteConnectionState {
    /// The state's discriminant name, matching eve's `state` field spelling.
    #[must_use]
    pub fn state_name(&self) -> &'static str {
        match self {
            Self::Checking => "checking",
            Self::Ready { .. } => "ready",
            Self::AuthRequired { .. } => "auth-required",
            Self::Authenticating { .. } => "authenticating",
            Self::AuthFailed { .. } => "auth-failed",
            Self::Unavailable { .. } => "unavailable",
        }
    }
}

impl PartialEq for RemoteConnectionState {
    /// Structural equality, except `Ready.info` — a foreign type with no `PartialEq` impl — which
    /// compares by `Arc` identity. Every info payload this module produces originates from one
    /// parsed response shared via `Arc`, so identity equality is exactly "the same snapshot".
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Checking, Self::Checking) => true,
            (
                Self::Ready {
                    info: a,
                    warning: aw,
                },
                Self::Ready {
                    info: b,
                    warning: bw,
                },
            ) => {
                aw == bw
                    && match (a, b) {
                        (None, None) => true,
                        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                        _ => false,
                    }
            }
            (Self::AuthRequired { challenge: a }, Self::AuthRequired { challenge: b })
            | (Self::Authenticating { challenge: a }, Self::Authenticating { challenge: b })
            | (Self::AuthFailed { challenge: a }, Self::AuthFailed { challenge: b }) => a == b,
            (Self::Unavailable { failure: a }, Self::Unavailable { failure: b }) => a == b,
            _ => false,
        }
    }
}

/// Deployment identity resolved for a remote target (generalized from eve's
/// `ResolvedVercelDeployment`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedDeploymentIdentity {
    /// The Vercel team/owner id that owns the project.
    pub owner_id: String,
    /// The Vercel project id.
    pub project_id: String,
    /// The project's display name.
    pub project_name: String,
    /// The deployment environment (`development` | `preview` | `production` | a custom slug).
    pub environment: String,
}

/// A deployment identity verified against the exact target host (eve's `VerifiedVercelTarget`).
///
/// A separate type from [`ResolvedDeploymentIdentity`] because callers that hold one have proven
/// it corresponds to the target's origin — an ambient OIDC token must only be resolved after
/// that proof, never before.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedDeploymentTarget {
    /// The verified deployment identity.
    pub deployment: ResolvedDeploymentIdentity,
}

/// One snapshot of a remote target's connection (eve's `RemoteConnectionSnapshot`).
#[derive(Clone, Debug)]
pub struct RemoteConnectionSnapshot {
    /// The target this snapshot describes.
    pub target: RemoteDevelopmentTarget,
    /// The current connection state.
    pub connection: RemoteConnectionState,
    /// Last deployment identity resolved for this target.
    pub deployment: Option<ResolvedDeploymentIdentity>,
}

impl PartialEq for RemoteConnectionSnapshot {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
            && self.connection == other.connection
            && self.deployment == other.deployment
    }
}

/// What an authentication attempt produced (eve's `RemoteAuthCompletion`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteAuthCompletion {
    /// The connection is now authenticated.
    Authenticated,
    /// The user backed out; `completed_mutations` lists anything already applied that cannot be
    /// rolled back automatically.
    Cancelled {
        /// Mutations already applied before cancellation.
        completed_mutations: Vec<RemoteAuthCompletedMutation>,
    },
    /// The attempt failed.
    Failed {
        /// The failure message, already including any completed-mutation summary.
        message: String,
    },
    /// The target could not be reached to verify the new credential.
    Unavailable {
        /// The failure.
        failure: RemoteRequestFailure,
    },
}

/// A future-returning token resolver (eve's `() => Promise<string>`).
pub type TokenFuture = Pin<Box<dyn Future<Output = String> + Send>>;

/// A cheaply cloneable token resolver.
pub type ResolveTokenFn = Arc<dyn Fn() -> TokenFuture + Send + Sync>;

/// Stacked credential authority for one remote target (eve's `DevelopmentCredentialGate`,
/// `services/dev-client/credential-gate.ts`).
///
/// Every outbound request to the target resolves its bearer token through
/// [`DevelopmentCredentialGate::resolve_token`] at call time, so a newly authorized credential
/// (or a restored prior one) takes effect on the very next request without re-issuing in-flight
/// ones.
pub trait DevelopmentCredentialGate: Send + Sync {
    /// Pushes `target`'s token resolver as the active credential. Returns a restore callback that
    /// removes exactly this authorization (not necessarily the top of the stack — a cancelled
    /// candidate authorization can be removed out of order while an older one remains active).
    fn authorize(
        &self,
        target: VerifiedDeploymentTarget,
        resolve_token: ResolveTokenFn,
    ) -> Box<dyn FnOnce() + Send>;

    /// The active credential's token, trimmed; `""` when no credential is authorized (an
    /// anonymous request).
    fn resolve_token(&self) -> RemoteFuture<'_, String>;
}

/// The production [`DevelopmentCredentialGate`]: an in-memory authorization stack.
pub struct SharedCredentialGate {
    server_url: String,
    stack: Arc<Mutex<Vec<(u64, VerifiedDeploymentTarget, ResolveTokenFn)>>>,
    next_id: std::sync::atomic::AtomicU64,
}

impl SharedCredentialGate {
    /// Creates an empty credential gate for `server_url` (eve's
    /// `createDevelopmentCredentialGate`).
    #[must_use]
    pub fn new(server_url: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            server_url: server_url.into(),
            stack: Arc::new(Mutex::new(Vec::new())),
            next_id: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// The server URL this gate was created for.
    #[must_use]
    pub fn server_url(&self) -> &str {
        &self.server_url
    }
}

impl DevelopmentCredentialGate for SharedCredentialGate {
    fn authorize(
        &self,
        target: VerifiedDeploymentTarget,
        resolve_token: ResolveTokenFn,
    ) -> Box<dyn FnOnce() + Send> {
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.stack.lock().unwrap().push((id, target, resolve_token));
        let stack = Arc::clone(&self.stack);
        Box::new(move || {
            stack
                .lock()
                .unwrap()
                .retain(|(entry_id, _, _)| *entry_id != id);
        })
    }

    fn resolve_token(&self) -> RemoteFuture<'_, String> {
        let active = self
            .stack
            .lock()
            .unwrap()
            .last()
            .map(|(_, _, resolve)| resolve.clone());
        Box::pin(async move {
            match active {
                Some(resolve) => resolve().await.trim().to_string(),
                None => String::new(),
            }
        })
    }
}

/// Owns one remote target's connection lifecycle (eve's `RemoteConnectionController`).
pub trait RemoteConnectionController: Send + Sync {
    /// The current snapshot.
    fn current(&self) -> RemoteConnectionSnapshot;

    /// Re-probes the target and returns the resulting state.
    fn check(&self) -> RemoteFuture<'_, RemoteConnectionState>;

    /// Runs an authentication attempt: `prepare` resolves a token (or reports cancellation /
    /// failure), then the controller verifies it against the target before adopting it.
    fn authenticate<'a>(
        &'a self,
        prepare: Box<
            dyn FnOnce(
                    CancelSignal,
                )
                    -> RemoteFuture<'static, crate::remote_auth_result::RemoteAuthPreparation>
                + Send
                + 'a,
        >,
        signal: Option<CancelSignal>,
    ) -> RemoteFuture<'a, RemoteAuthCompletion>;

    /// Classifies an out-of-band failure (e.g. one raised by a conversation request) as the new
    /// connection state, without running a fresh probe.
    fn report_failure(
        &self,
        error: crate::remote_connection_probe::RemoteProbeError,
    ) -> RemoteConnectionState;

    /// Stops future changes and aborts any in-flight operation.
    fn dispose(&self);
}

/// Constructor options for the production [`RemoteConnectionController`] (eve's
/// `RemoteConnectionControllerOptions`).
pub struct RemoteConnectionControllerOptions {
    /// The client bound to the target's host.
    pub client: Arc<adam_client::Client>,
    /// The credential authority requests are signed with.
    pub credentials: Arc<dyn DevelopmentCredentialGate>,
    /// The remote target.
    pub target: RemoteDevelopmentTarget,
    /// Resolves an ambient token only after the exact target origin is proven. `None` disables
    /// ambient (ownerless) authentication.
    pub resolve_oidc_token: Option<
        Arc<
            dyn Fn(
                    ResolvedDeploymentIdentity,
                ) -> RemoteFuture<'static, DevelopmentOidcTokenResolution>
                + Send
                + Sync,
        >,
    >,
    /// Resolves the target's deployment identity for ambient authentication. `None` disables it.
    pub resolve_deployment: Option<
        Arc<dyn Fn(CancelSignal) -> RemoteFuture<'static, DeploymentResolution> + Send + Sync>,
    >,
    /// Invoked with every new snapshot.
    pub on_change: Box<dyn Fn(RemoteConnectionSnapshot) + Send + Sync>,
}

/// Outcome of resolving a remote target's deployment identity (generalized from eve's
/// `VercelDeploymentResolution`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeploymentResolution {
    /// The target was resolved and verified.
    Resolved {
        /// The verified target.
        target: VerifiedDeploymentTarget,
    },
    /// The user cancelled an interactive step of the resolution (e.g. team selection).
    Cancelled,
    /// The active scope cannot see the deployment.
    Forbidden,
    /// No deployment matches the target host in the active scope.
    NotFound,
    /// The resolution found a deployment, but for a different project than expected.
    ProjectMismatch {
        /// The project id Vercel actually resolved.
        actual_project_id: String,
        /// The project id the caller expected.
        expected_project_id: String,
    },
    /// Resolution failed outright.
    Failed {
        /// The failure.
        failure: DeploymentResolutionFailure,
    },
}

/// Why a [`DeploymentResolution::Failed`] resolution failed (eve's
/// `VercelDeploymentResolutionFailure`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeploymentResolutionFailure {
    /// The Vercel CLI/API call itself failed.
    Api {
        /// The API failure's message.
        message: String,
        /// The process exit code.
        code: i32,
        /// Captured stdout.
        stdout: String,
        /// Captured stderr.
        stderr: String,
    },
    /// Any other resolution failure.
    Other {
        /// The failure message.
        message: String,
    },
}

impl DeploymentResolutionFailure {
    /// The failure's display message (eve's `deploymentFailureMessage`: `cause === "vercel" ?
    /// failure.failure.message : failure.message`).
    #[must_use]
    pub fn message(&self) -> &str {
        match self {
            Self::Api { message, .. } | Self::Other { message } => message,
        }
    }
}

/// A local Vercel OIDC token resolution (eve's `DevelopmentOidcTokenResolution` /
/// `DevelopmentOidcTokenFailure`, `services/dev-client/request-headers.ts`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DevelopmentOidcTokenResolution {
    /// A token was resolved.
    Resolved {
        /// The raw token.
        token: String,
    },
    /// The token could not be resolved at all.
    ResolutionFailed {
        /// Why.
        message: String,
    },
    /// The token was resolved but is not a well-formed JWT.
    MalformedToken {
        /// Which part was malformed.
        reason: OidcTokenMalformedReason,
    },
    /// The token's claims failed validation.
    InvalidClaims {
        /// The claim names that failed validation.
        invalid_claims: Vec<String>,
    },
    /// The token's claims do not match the resolved deployment.
    TargetMismatch {
        /// The claim names that mismatched.
        mismatched_claims: Vec<String>,
    },
}

/// Which part of a malformed OIDC token was unusable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OidcTokenMalformedReason {
    /// The JWT has no payload segment.
    MissingPayload,
    /// The payload segment is not valid JSON.
    InvalidPayloadJson,
}

/// eve's `formatDevelopmentOidcTokenFailure`.
#[must_use]
pub fn format_development_oidc_token_failure(failure: &DevelopmentOidcTokenResolution) -> String {
    match failure {
        DevelopmentOidcTokenResolution::Resolved { .. } => String::new(),
        DevelopmentOidcTokenResolution::ResolutionFailed { message } => {
            format!("The local Vercel OIDC token could not be resolved: {message}")
        }
        DevelopmentOidcTokenResolution::MalformedToken { reason } => match reason {
            OidcTokenMalformedReason::MissingPayload => {
                "Vercel returned a local OIDC token without a JWT payload.".to_string()
            }
            OidcTokenMalformedReason::InvalidPayloadJson => {
                "Vercel returned a local OIDC token whose payload is not valid JSON.".to_string()
            }
        },
        DevelopmentOidcTokenResolution::InvalidClaims { invalid_claims } => format!(
            "The local Vercel OIDC token has invalid claims: {}.",
            invalid_claims.join(", ")
        ),
        DevelopmentOidcTokenResolution::TargetMismatch { mismatched_claims } => format!(
            "The local Vercel OIDC token does not match the resolved deployment: {}.",
            mismatched_claims.join(", ")
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(project_id: &str) -> VerifiedDeploymentTarget {
        VerifiedDeploymentTarget {
            deployment: ResolvedDeploymentIdentity {
                owner_id: "team_a".into(),
                project_id: project_id.into(),
                project_name: "demo".into(),
                environment: "production".into(),
            },
        }
    }

    fn resolver(token: &'static str) -> ResolveTokenFn {
        Arc::new(move || Box::pin(async move { token.to_string() }))
    }

    #[tokio::test]
    async fn resolves_empty_token_when_nothing_is_authorized() {
        let gate = SharedCredentialGate::new("https://example.com");
        assert_eq!(gate.resolve_token().await, "");
    }

    #[tokio::test]
    async fn resolves_and_trims_the_active_token() {
        let gate = SharedCredentialGate::new("https://example.com");
        let restore = gate.authorize(target("prj_a"), resolver("  token-a  "));
        assert_eq!(gate.resolve_token().await, "token-a");
        restore();
        assert_eq!(gate.resolve_token().await, "");
    }

    #[tokio::test]
    async fn stacks_and_restores_out_of_order() {
        let gate = SharedCredentialGate::new("https://example.com");
        let restore_a = gate.authorize(target("prj_a"), resolver("token-a"));
        let restore_b = gate.authorize(target("prj_b"), resolver("token-b"));
        assert_eq!(gate.resolve_token().await, "token-b");

        // Cancelling the newer candidate while an older authorization remains active restores
        // the older one, even though it was authorized first.
        restore_b();
        assert_eq!(gate.resolve_token().await, "token-a");
        restore_a();
        assert_eq!(gate.resolve_token().await, "");
    }

    #[test]
    fn ready_states_compare_by_info_identity() {
        assert_eq!(
            RemoteConnectionState::Ready {
                info: None,
                warning: None
            },
            RemoteConnectionState::Ready {
                info: None,
                warning: None
            }
        );
        assert_ne!(
            RemoteConnectionState::Ready {
                info: None,
                warning: None
            },
            RemoteConnectionState::Checking
        );
    }

    #[test]
    fn challenge_states_compare_structurally() {
        assert_eq!(
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::EveOidc
            },
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::EveOidc
            }
        );
        assert_ne!(
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::EveOidc
            },
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection
            }
        );
    }
}
