//! Port of eve's `services/dev-client/credential-gate.ts`: per-client authority for resolving and
//! emitting remote Vercel credentials.
//!
//! This is a dependency of `services/dev-client/client-options.ts`
//! (see [`crate::dev_client_options::resolve_remote_development_client_options`]), which is a
//! dependency of one of this crate's assigned eve test files
//! (`services/dev-client/client-options.test.ts`, ported in [`crate::dev_client_options`]).
//! `services/dev-client/credential-gate.test.ts` itself is a separate eve file, assigned
//! elsewhere; only the production semantics this crate's own tests exercise are ported here.
//!
//! eve's `DevelopmentCredentialGrant.target` is a full `VerifiedVercelTarget` (`#setup/
//! vercel-deployment.js`); `adam-client` has no dependency on `adam-setup` (and must not gain one
//! — see `HANDOFF.md`'s crate-DAG rules), so [`DevelopmentCredentialGrant`] carries only the
//! verified origin the real caller needs to check.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::dev_request_headers::{DevelopmentHeaderEnv, VERCEL_PROTECTION_BYPASS_HEADER};

pub use crate::dev_request_headers::DevelopmentOidcTokenResolution;

/// Why a grant's token could not be used: every [`DevelopmentOidcTokenResolution`] variant except
/// `Resolved` (eve's `DevelopmentOidcTokenFailure`).
pub type DevelopmentOidcTokenFailure = DevelopmentOidcTokenResolution;

/// What a grant's resolver returns: a token already validated by the caller, or a full resolution
/// to claim-check (eve's `Promise<DevelopmentOidcTokenResolution | string>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GrantTokenResolution {
    Token(String),
    Resolution(DevelopmentOidcTokenResolution),
}

/// Resolves a grant's token on demand (eve's `DevelopmentCredentialGrant.resolveToken`).
pub type GrantTokenResolver =
    Arc<dyn Fn() -> futures::future::BoxFuture<'static, GrantTokenResolution> + Send + Sync>;

/// Authority to install on a [`DevelopmentCredentialGate`] once Vercel verifies the exact origin.
#[derive(Clone)]
pub struct DevelopmentCredentialGrant {
    /// The verified target's origin. `authorize` refuses a grant whose origin does not match the
    /// gate's own `server_origin`.
    pub target_origin: String,
    pub resolve_token: GrantTokenResolver,
}

/// Per-client authority for resolving and emitting remote Vercel credentials.
#[async_trait]
pub trait DevelopmentCredentialGate: Send + Sync {
    /// The origin this gate is permanently bound to.
    fn server_origin(&self) -> &str;
    /// Installs authority after Vercel verifies the exact origin. Returns a rollback that
    /// restores the prior grant if this grant is still current.
    fn authorize(
        &self,
        grant: DevelopmentCredentialGrant,
    ) -> Result<Box<dyn FnOnce() + Send>, String>;
    /// The verified target's OIDC token for one request, or `""` when unavailable.
    async fn resolve_token(&self) -> String;
    /// Non-credential Vercel headers (protection bypass), or empty when anonymous.
    async fn resolve_bypass_headers(&self) -> Vec<(String, String)>;
    /// Token failure from the most recent [`DevelopmentCredentialGate::resolve_token`], or `None`
    /// if it resolved one.
    fn last_token_failure(&self) -> Option<DevelopmentOidcTokenFailure>;
}

#[derive(Clone)]
enum GateAuthority {
    Anonymous,
    Vercel(GrantTokenResolver),
}

struct GateState {
    authority: GateAuthority,
    /// Bumped on every `authorize`; a rollback only applies if this still matches the generation
    /// it was minted with (eve's `state === next` identity check).
    generation: u64,
}

struct RealDevelopmentCredentialGate {
    server_origin: String,
    env: DevelopmentHeaderEnv,
    state: Arc<Mutex<GateState>>,
    next_generation: AtomicU64,
    last_token_failure: Arc<Mutex<Option<DevelopmentOidcTokenFailure>>>,
}

#[async_trait]
impl DevelopmentCredentialGate for RealDevelopmentCredentialGate {
    fn server_origin(&self) -> &str {
        &self.server_origin
    }

    fn authorize(
        &self,
        grant: DevelopmentCredentialGrant,
    ) -> Result<Box<dyn FnOnce() + Send>, String> {
        if grant.target_origin != self.server_origin {
            return Err(format!(
                "Verified Vercel origin {} does not match client origin {}.",
                grant.target_origin, self.server_origin
            ));
        }
        let next_generation = self.next_generation.fetch_add(1, Ordering::SeqCst) + 1;
        let (previous_authority, previous_generation, previous_failure) = {
            let mut state = self.state.lock().unwrap();
            let previous = (
                state.authority.clone(),
                state.generation,
                self.last_token_failure(),
            );
            state.authority = GateAuthority::Vercel(grant.resolve_token);
            state.generation = next_generation;
            previous
        };
        *self.last_token_failure.lock().unwrap() = None;

        let state = Arc::clone(&self.state);
        let last_token_failure = Arc::clone(&self.last_token_failure);
        Ok(Box::new(move || {
            let mut guard = state.lock().unwrap();
            if guard.generation == next_generation {
                guard.authority = previous_authority;
                guard.generation = previous_generation;
                drop(guard);
                *last_token_failure.lock().unwrap() = previous_failure;
            }
        }))
    }

    async fn resolve_token(&self) -> String {
        let (authority, generation) = {
            let state = self.state.lock().unwrap();
            (state.authority.clone(), state.generation)
        };
        let GateAuthority::Vercel(resolver) = authority else {
            return String::new();
        };
        let resolution = resolver().await;
        let failure = match &resolution {
            GrantTokenResolution::Token(_) => None,
            GrantTokenResolution::Resolution(DevelopmentOidcTokenResolution::Resolved {
                ..
            }) => None,
            GrantTokenResolution::Resolution(other) => Some(other.clone()),
        };
        if self.state.lock().unwrap().generation == generation {
            *self.last_token_failure.lock().unwrap() = failure;
        }
        match resolution {
            GrantTokenResolution::Token(token) => token.trim().to_string(),
            GrantTokenResolution::Resolution(DevelopmentOidcTokenResolution::Resolved {
                token,
            }) => token.trim().to_string(),
            GrantTokenResolution::Resolution(_) => String::new(),
        }
    }

    async fn resolve_bypass_headers(&self) -> Vec<(String, String)> {
        let anonymous = matches!(
            self.state.lock().unwrap().authority,
            GateAuthority::Anonymous
        );
        if anonymous {
            return Vec::new();
        }
        match self
            .env
            .automation_bypass_secret
            .as_deref()
            .map(str::trim)
            .filter(|secret| !secret.is_empty())
        {
            Some(secret) => vec![(
                VERCEL_PROTECTION_BYPASS_HEADER.to_string(),
                secret.to_string(),
            )],
            None => Vec::new(),
        }
    }

    fn last_token_failure(&self) -> Option<DevelopmentOidcTokenFailure> {
        self.last_token_failure.lock().unwrap().clone()
    }
}

/// Creates an anonymous credential gate bound to one client origin.
pub fn create_development_credential_gate(
    server_url: &str,
    env: DevelopmentHeaderEnv,
) -> Arc<dyn DevelopmentCredentialGate> {
    let server_origin = url::Url::parse(server_url)
        .expect("server_url must be a valid URL")
        .origin()
        .ascii_serialization();
    Arc::new(RealDevelopmentCredentialGate {
        server_origin,
        env,
        state: Arc::new(Mutex::new(GateState {
            authority: GateAuthority::Anonymous,
            generation: 0,
        })),
        next_generation: AtomicU64::new(0),
        last_token_failure: Arc::new(Mutex::new(None)),
    })
}
