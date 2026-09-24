//! Port of eve's `services/dev-client/credential-gate.ts`: per-client authority for resolving and
//! emitting remote Vercel credentials.
//!
//! This is a dependency of `services/dev-client/client-options.ts`
//! (see [`crate::dev_client_options::resolve_remote_development_client_options`]), which is a
//! dependency of one of this crate's assigned eve test files
//! (`services/dev-client/client-options.test.ts`, ported in [`crate::dev_client_options`]).
//!
//! All 6 cases of `services/dev-client/credential-gate.test.ts` are ported below as `eve_ports`
//! tests, against the anonymous/authorized state machine implemented here. None are adapted.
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

/// Ports of eve `services/dev-client/credential-gate.test.ts`
/// (`createDevelopmentCredentialGate`). All 6 cases are ported below; none are adapted.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::dev_request_headers::OidcClaim;
    use futures::executor::block_on;
    use std::sync::atomic::AtomicUsize;

    const ORIGIN: &str = "https://verified.example.com";

    fn resolver_once(resolution: DevelopmentOidcTokenResolution) -> GrantTokenResolver {
        Arc::new(move || {
            let resolution = resolution.clone();
            Box::pin(async move { GrantTokenResolution::Resolution(resolution) })
        })
    }

    fn resolver_sequence(
        resolutions: Vec<DevelopmentOidcTokenResolution>,
    ) -> (GrantTokenResolver, Arc<AtomicUsize>) {
        let resolutions = Arc::new(resolutions);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_closure = calls.clone();
        let resolver: GrantTokenResolver = Arc::new(move || {
            let resolutions = resolutions.clone();
            let calls = calls_for_closure.clone();
            Box::pin(async move {
                let index = calls.fetch_add(1, Ordering::SeqCst);
                GrantTokenResolution::Resolution(resolutions[index].clone())
            })
        });
        (resolver, calls)
    }

    fn grant(target_origin: &str, resolve_token: GrantTokenResolver) -> DevelopmentCredentialGrant {
        DevelopmentCredentialGrant {
            target_origin: target_origin.to_string(),
            resolve_token,
        }
    }

    #[test]
    fn stays_anonymous_until_an_authoritative_target_is_installed() {
        let env = DevelopmentHeaderEnv {
            automation_bypass_secret: Some("ambient-bypass".to_string()),
            vercel_oidc_token: None,
        };
        let gate = create_development_credential_gate(&format!("{ORIGIN}/path"), env);

        assert_eq!(block_on(gate.resolve_token()), "");
        assert_eq!(block_on(gate.resolve_bypass_headers()), Vec::new());

        let _restore = gate
            .authorize(grant(
                ORIGIN,
                resolver_once(DevelopmentOidcTokenResolution::Resolved {
                    token: " oidc-token ".to_string(),
                }),
            ))
            .unwrap();

        assert_eq!(block_on(gate.resolve_token()), "oidc-token");
        assert_eq!(
            block_on(gate.resolve_bypass_headers()),
            vec![(
                VERCEL_PROTECTION_BYPASS_HEADER.to_string(),
                "ambient-bypass".to_string()
            )]
        );
    }

    #[test]
    fn rejects_authority_for_a_different_origin_without_replacing_current_authority() {
        let gate = create_development_credential_gate(ORIGIN, DevelopmentHeaderEnv::default());
        let _restore = gate
            .authorize(grant(
                ORIGIN,
                resolver_once(DevelopmentOidcTokenResolution::Resolved {
                    token: "first-token".to_string(),
                }),
            ))
            .unwrap();

        let result = gate.authorize(grant(
            "https://other.example.com",
            resolver_once(DevelopmentOidcTokenResolution::Resolved {
                token: "other-token".to_string(),
            }),
        ));
        let error = match result {
            Ok(_) => panic!("expected authorize to reject a mismatched origin"),
            Err(error) => error,
        };
        assert!(error.contains("does not match"), "{error}");
        assert_eq!(block_on(gate.resolve_token()), "first-token");
    }

    #[test]
    fn permits_an_automation_bypass_only_after_origin_verification() {
        let env = DevelopmentHeaderEnv {
            automation_bypass_secret: Some("verified-bypass".to_string()),
            vercel_oidc_token: None,
        };
        let gate = create_development_credential_gate(ORIGIN, env);
        assert_eq!(block_on(gate.resolve_bypass_headers()), Vec::new());

        let failure = DevelopmentOidcTokenResolution::InvalidClaims {
            invalid_claims: vec![OidcClaim::ProjectId],
        };
        let _restore = gate
            .authorize(grant(ORIGIN, resolver_once(failure.clone())))
            .unwrap();

        assert_eq!(block_on(gate.resolve_token()), "");
        assert_eq!(
            block_on(gate.resolve_bypass_headers()),
            vec![(
                VERCEL_PROTECTION_BYPASS_HEADER.to_string(),
                "verified-bypass".to_string()
            )]
        );
        assert_eq!(gate.last_token_failure(), Some(failure));
    }

    #[test]
    fn resolves_the_current_token_for_every_request() {
        let gate = create_development_credential_gate(ORIGIN, DevelopmentHeaderEnv::default());
        let (resolver, calls) = resolver_sequence(vec![
            DevelopmentOidcTokenResolution::Resolved {
                token: " first-token ".to_string(),
            },
            DevelopmentOidcTokenResolution::Resolved {
                token: "second-token".to_string(),
            },
        ]);
        let _restore = gate.authorize(grant(ORIGIN, resolver)).unwrap();

        assert_eq!(block_on(gate.resolve_token()), "first-token");
        assert_eq!(block_on(gate.resolve_token()), "second-token");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn clears_a_reported_failure_after_a_later_token_refresh_succeeds() {
        let failure = DevelopmentOidcTokenResolution::ResolutionFailed {
            message: "refresh failed".to_string(),
        };
        let gate = create_development_credential_gate(ORIGIN, DevelopmentHeaderEnv::default());
        let (resolver, _calls) = resolver_sequence(vec![
            failure.clone(),
            DevelopmentOidcTokenResolution::Resolved {
                token: "fresh-token".to_string(),
            },
        ]);
        let _restore = gate.authorize(grant(ORIGIN, resolver)).unwrap();

        assert_eq!(block_on(gate.resolve_token()), "");
        assert_eq!(gate.last_token_failure(), Some(failure));
        assert_eq!(block_on(gate.resolve_token()), "fresh-token");
        assert_eq!(gate.last_token_failure(), None);
    }

    #[test]
    fn keeps_a_restored_grants_failure_when_a_retired_request_completes() {
        let failure = DevelopmentOidcTokenResolution::ResolutionFailed {
            message: "previous grant failed".to_string(),
        };
        let gate = create_development_credential_gate(ORIGIN, DevelopmentHeaderEnv::default());
        let _first_restore = gate
            .authorize(grant(ORIGIN, resolver_once(failure.clone())))
            .unwrap();
        assert_eq!(block_on(gate.resolve_token()), "");

        // The second grant's resolver blocks on a oneshot until the main thread signals it, so
        // the in-flight `resolve_token()` call below is guaranteed to have captured this grant's
        // generation (inside `resolve_token`, before `resolver().await`) before `restore()` rolls
        // the gate back to the first grant — the same generation-based race eve's `state ===
        // authorized` identity check targets.
        let (tx, rx) = futures::channel::oneshot::channel::<GrantTokenResolution>();
        let rx = Arc::new(Mutex::new(Some(rx)));
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let resolver: GrantTokenResolver = Arc::new(move || {
            let rx = rx.clone();
            let started_tx = started_tx.clone();
            Box::pin(async move {
                let receiver = rx.lock().unwrap().take().expect("resolver invoked once");
                started_tx.send(()).ok();
                receiver.await.expect("sender not dropped before send")
            })
        });
        let restore = gate.authorize(grant(ORIGIN, resolver)).unwrap();

        let gate_for_thread = Arc::clone(&gate);
        let handle = std::thread::spawn(move || block_on(gate_for_thread.resolve_token()));

        started_rx
            .recv()
            .expect("resolver signals once it is blocked on the oneshot");
        restore();
        tx.send(GrantTokenResolution::Resolution(
            DevelopmentOidcTokenResolution::Resolved {
                token: "candidate-token".to_string(),
            },
        ))
        .expect("receiver not dropped");

        let in_flight = handle.join().expect("resolve_token thread panicked");
        assert_eq!(in_flight, "candidate-token");
        assert_eq!(gate.last_token_failure(), Some(failure));
    }
}
