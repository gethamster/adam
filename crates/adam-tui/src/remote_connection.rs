//! Port of eve's `cli/dev/tui/remote-connection.ts` + `remote-connection.test.ts`.
//!
//! `AbortSignal`/`AbortController` don't exist in Rust: eve's `beginOperation` builds a fresh
//! `AbortController` per operation and combines it with an optional caller-supplied signal via
//! `AbortSignal.any`. This port keeps the same staleness guard (an incrementing generation
//! counter — `isCurrent`) as the primary mechanism, and represents "combine two cancellation
//! sources" with a small linked-signal helper (`link_signals`) built on
//! [`adam_client::cancel::CancelSignal`], since that type has no built-in combinator.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use adam_client::cancel::CancelSignal;

use crate::env::Sleeper;
use crate::remote_auth_result::{RemoteAuthPreparation, append_remote_auth_mutation_summary};
use crate::remote_connection_probe::{
    RemoteProbeError, RemoteProbePhase, classify_remote_error, probe_remote_info,
};
use crate::remote_connection_types::{
    RemoteAuthChallenge, RemoteAuthCompletion, RemoteConnectionController,
    RemoteConnectionControllerOptions, RemoteConnectionSnapshot, RemoteConnectionState,
    RemoteFuture,
};
use crate::target::remote_host;

/// Links a fresh, independently cancellable [`CancelSignal`] to an optional parent: cancelling
/// either cancels the returned signal (eve's `AbortSignal.any([abort.signal, parentSignal])`).
///
/// `pub(crate)`: [`crate::remote_startup`] needs the same combinator for its own operation-local
/// controller.
pub(crate) fn link_signals(parent: Option<CancelSignal>) -> CancelSignal {
    let own = CancelSignal::new();
    if let Some(parent) = parent {
        let linked = own.clone();
        tokio::spawn(async move {
            parent.cancelled().await;
            linked.cancel();
        });
    }
    own
}

fn challenge_for(state: &RemoteConnectionState) -> RemoteAuthChallenge {
    match state {
        RemoteConnectionState::AuthRequired { challenge }
        | RemoteConnectionState::Authenticating { challenge }
        | RemoteConnectionState::AuthFailed { challenge } => *challenge,
        RemoteConnectionState::Checking | RemoteConnectionState::Ready { .. } => {
            RemoteAuthChallenge::EveOidc
        }
        RemoteConnectionState::Unavailable { failure } => {
            if failure.code.as_deref() == Some("TRUSTED_SOURCES_ENVIRONMENT_MISMATCH") {
                RemoteAuthChallenge::DeploymentProtection
            } else {
                RemoteAuthChallenge::EveOidc
            }
        }
    }
}

struct Inner {
    connection: Mutex<RemoteConnectionState>,
    deployment: Mutex<Option<crate::remote_connection_types::ResolvedDeploymentIdentity>>,
    restore_active_credentials: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// eve's `operationAbort`: the in-flight operation's own cancellation, aborted when a newer
    /// operation begins (or the controller is disposed).
    operation_abort: Mutex<Option<CancelSignal>>,
    operation_generation: AtomicU64,
    disposed: AtomicBool,
    options: RemoteConnectionControllerOptions,
    sleeper: Arc<dyn Sleeper>,
}

impl Inner {
    fn snapshot(&self) -> RemoteConnectionSnapshot {
        RemoteConnectionSnapshot {
            target: self.options.target.clone(),
            connection: self.connection.lock().unwrap().clone(),
            deployment: self.deployment.lock().unwrap().clone(),
        }
    }

    fn update(&self, next: RemoteConnectionState) -> RemoteConnectionState {
        *self.connection.lock().unwrap() = next.clone();
        if !self.disposed.load(Ordering::SeqCst) {
            (self.options.on_change)(self.snapshot());
        }
        next
    }

    fn begin_operation(&self, parent_signal: Option<CancelSignal>) -> (u64, CancelSignal) {
        let signal = link_signals(parent_signal);
        if let Some(previous) = self.operation_abort.lock().unwrap().replace(signal.clone()) {
            previous.cancel();
        }
        let generation = self.operation_generation.fetch_add(1, Ordering::SeqCst) + 1;
        (generation, signal)
    }

    fn is_current(&self, generation: u64) -> bool {
        !self.disposed.load(Ordering::SeqCst)
            && generation == self.operation_generation.load(Ordering::SeqCst)
    }

    fn publish_target(&self, target: &crate::remote_connection_types::VerifiedDeploymentTarget) {
        *self.deployment.lock().unwrap() = Some(target.deployment.clone());
        if !self.disposed.load(Ordering::SeqCst) {
            (self.options.on_change)(self.snapshot());
        }
    }

    /// eve's `authorizeResolvedTarget`: resolves ambient deployment metadata and authorizes an
    /// ambient credential, but only once the resolved target proves the exact origin. Deployment
    /// metadata and ambient credentials are optional — any failure here is swallowed, since the
    /// anonymous probe that follows remains the authoritative connection result.
    async fn authorize_resolved_target(
        &self,
        signal: CancelSignal,
        generation: u64,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        let resolve_deployment = self.options.resolve_deployment.as_ref()?;
        let resolved = resolve_deployment(signal.clone()).await;
        if !self.is_current(generation) || signal.is_cancelled() {
            return None;
        }
        let crate::remote_connection_types::DeploymentResolution::Resolved { target } = resolved
        else {
            return None;
        };
        self.publish_target(&target);
        let resolve_oidc_token = self.options.resolve_oidc_token.clone();
        let deployment_for_token = target.deployment.clone();
        let resolve_token: crate::remote_connection_types::ResolveTokenFn = Arc::new(move || {
            let resolve_oidc_token = resolve_oidc_token.clone();
            let deployment = deployment_for_token.clone();
            Box::pin(async move {
                let Some(resolve_oidc_token) = resolve_oidc_token else {
                    return String::new();
                };
                match resolve_oidc_token(deployment).await {
                    crate::remote_connection_types::DevelopmentOidcTokenResolution::Resolved {
                        token,
                    } => token,
                    _ => String::new(),
                }
            })
        });
        Some(self.options.credentials.authorize(target, resolve_token))
    }
}

/// The production [`RemoteConnectionController`] (eve's `createRemoteConnectionController`).
pub struct DevelopmentRemoteConnectionController {
    inner: Arc<Inner>,
}

/// Creates the production [`RemoteConnectionController`] (eve's
/// `createRemoteConnectionController`).
#[must_use]
pub fn create_remote_connection_controller(
    options: RemoteConnectionControllerOptions,
    sleeper: Arc<dyn Sleeper>,
) -> DevelopmentRemoteConnectionController {
    let inner = Arc::new(Inner {
        connection: Mutex::new(RemoteConnectionState::Checking),
        deployment: Mutex::new(None),
        restore_active_credentials: Mutex::new(None),
        operation_abort: Mutex::new(None),
        operation_generation: AtomicU64::new(0),
        disposed: AtomicBool::new(false),
        options,
        sleeper,
    });
    (inner.options.on_change)(inner.snapshot());
    DevelopmentRemoteConnectionController { inner }
}

impl RemoteConnectionController for DevelopmentRemoteConnectionController {
    fn current(&self) -> RemoteConnectionSnapshot {
        self.inner.snapshot()
    }

    fn check(&self) -> RemoteFuture<'_, RemoteConnectionState> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let (generation, signal) = inner.begin_operation(None);
            if let Some(restore) = inner.restore_active_credentials.lock().unwrap().take() {
                restore();
            }
            *inner.deployment.lock().unwrap() = None;
            inner.update(RemoteConnectionState::Checking);

            let restore_credentials = inner
                .authorize_resolved_target(signal.clone(), generation)
                .await;
            if !inner.is_current(generation) {
                if let Some(restore) = restore_credentials {
                    restore();
                }
                return inner.connection.lock().unwrap().clone();
            }
            *inner.restore_active_credentials.lock().unwrap() = restore_credentials;

            let probe = probe_remote_info(
                &inner.options.client,
                RemoteProbePhase::ConnectionCheck,
                signal,
                &inner.sleeper,
            )
            .await;
            if !inner.is_current(generation) {
                return inner.connection.lock().unwrap().clone();
            }
            inner.update(probe)
        })
    }

    fn authenticate<'a>(
        &'a self,
        prepare: Box<
            dyn FnOnce(CancelSignal) -> RemoteFuture<'static, RemoteAuthPreparation> + Send + 'a,
        >,
        signal: Option<CancelSignal>,
    ) -> RemoteFuture<'a, RemoteAuthCompletion> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let (generation, operation_signal) = inner.begin_operation(signal);
            let previous = inner.connection.lock().unwrap().clone();
            let challenge = challenge_for(&previous);
            inner.update(RemoteConnectionState::Authenticating { challenge });

            let preparation = prepare(operation_signal.clone()).await;

            if !inner.is_current(generation) {
                return RemoteAuthCompletion::Cancelled {
                    completed_mutations: completed_mutations_of(&preparation),
                };
            }
            match &preparation {
                RemoteAuthPreparation::Cancelled {
                    completed_mutations,
                } => {
                    inner.update(previous);
                    return RemoteAuthCompletion::Cancelled {
                        completed_mutations: completed_mutations.clone(),
                    };
                }
                RemoteAuthPreparation::Failed { message, .. } => {
                    let next = if matches!(previous, RemoteConnectionState::Ready { .. }) {
                        previous
                    } else {
                        RemoteConnectionState::AuthFailed { challenge }
                    };
                    inner.update(next);
                    return RemoteAuthCompletion::Failed {
                        message: message.clone(),
                    };
                }
                RemoteAuthPreparation::Prepared { .. } => {}
            }
            if operation_signal.is_cancelled() {
                inner.update(previous);
                return RemoteAuthCompletion::Cancelled {
                    completed_mutations: completed_mutations_of(&preparation),
                };
            }

            let RemoteAuthPreparation::Prepared {
                target,
                resolve_token,
                completed_mutations,
            } = preparation
            else {
                unreachable!("non-Prepared variants returned above")
            };

            let restore_previous_credentials =
                inner.restore_active_credentials.lock().unwrap().take();
            let restore_candidate_credentials = inner
                .options
                .credentials
                .authorize(target.clone(), resolve_token);

            let verified = probe_remote_info(
                &inner.options.client,
                RemoteProbePhase::AuthenticationVerification,
                operation_signal.clone(),
                &inner.sleeper,
            )
            .await;
            if !inner.is_current(generation) {
                restore_candidate_credentials();
                if let Some(restore) = restore_previous_credentials {
                    *inner.restore_active_credentials.lock().unwrap() = Some(restore);
                }
                return RemoteAuthCompletion::Cancelled {
                    completed_mutations,
                };
            }
            if operation_signal.is_cancelled() {
                restore_candidate_credentials();
                if let Some(restore) = restore_previous_credentials {
                    *inner.restore_active_credentials.lock().unwrap() = Some(restore);
                }
                inner.update(previous);
                return RemoteAuthCompletion::Cancelled {
                    completed_mutations,
                };
            }

            if matches!(verified, RemoteConnectionState::Ready { .. }) {
                inner.publish_target(&target);
                *inner.restore_active_credentials.lock().unwrap() = Some(Box::new(move || {
                    restore_candidate_credentials();
                    if let Some(restore) = restore_previous_credentials {
                        restore();
                    }
                }));
                inner.update(verified);
                return RemoteAuthCompletion::Authenticated;
            }

            restore_candidate_credentials();
            if let Some(restore) = restore_previous_credentials {
                *inner.restore_active_credentials.lock().unwrap() = Some(restore);
            }
            match verified {
                RemoteConnectionState::AuthRequired { challenge } => {
                    let message = append_remote_auth_mutation_summary(
                        &format!(
                            "The selected Vercel project did not authorize {}.",
                            remote_host(&inner.options.target)
                        ),
                        &completed_mutations,
                    );
                    inner.update(RemoteConnectionState::AuthFailed { challenge });
                    RemoteAuthCompletion::Failed { message }
                }
                RemoteConnectionState::Unavailable { failure } => {
                    let failure = crate::remote_connection_types::RemoteRequestFailure {
                        code: failure.code.clone(),
                        message: append_remote_auth_mutation_summary(
                            &failure.message,
                            &completed_mutations,
                        ),
                    };
                    inner.update(RemoteConnectionState::Unavailable {
                        failure: failure.clone(),
                    });
                    RemoteAuthCompletion::Unavailable { failure }
                }
                _ => unreachable!("probe_remote_info only returns ready/auth-required/unavailable"),
            }
        })
    }

    fn report_failure(&self, error: RemoteProbeError) -> RemoteConnectionState {
        if let Some(operation) = self.inner.operation_abort.lock().unwrap().as_ref() {
            operation.cancel();
        }
        self.inner
            .operation_generation
            .fetch_add(1, Ordering::SeqCst);
        self.inner.update(classify_remote_error(
            &error,
            RemoteProbePhase::ConnectionCheck,
        ))
    }

    fn dispose(&self) {
        self.inner.disposed.store(true, Ordering::SeqCst);
        if let Some(operation) = self.inner.operation_abort.lock().unwrap().take() {
            operation.cancel();
        }
        self.inner
            .operation_generation
            .fetch_add(1, Ordering::SeqCst);
        if let Some(restore) = self.inner.restore_active_credentials.lock().unwrap().take() {
            restore();
        }
    }
}

fn completed_mutations_of(
    preparation: &RemoteAuthPreparation,
) -> Vec<crate::remote_auth_result::RemoteAuthCompletedMutation> {
    match preparation {
        RemoteAuthPreparation::Prepared {
            completed_mutations,
            ..
        }
        | RemoteAuthPreparation::Cancelled {
            completed_mutations,
        }
        | RemoteAuthPreparation::Failed {
            completed_mutations,
            ..
        } => completed_mutations.clone(),
    }
}

/// 1:1 ports of eve's `cli/dev/tui/remote-connection.test.ts`.
#[cfg(test)]
mod eve_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::TokioSleeper;
    use crate::remote_connection_types::{
        DevelopmentCredentialGate, RemoteConnectionSnapshot as Snapshot,
        ResolvedDeploymentIdentity, SharedCredentialGate, VerifiedDeploymentTarget,
    };
    use crate::target::{DevelopmentTargetBase, RemoteDevelopmentTarget};
    use adam_client::Client;
    use adam_client::client_error::ClientError;
    use adam_client::types::ClientOptions;
    use std::sync::Mutex as StdMutex;

    fn target() -> RemoteDevelopmentTarget {
        DevelopmentTargetBase {
            server_url: "https://vpoke.playground-vercel.tools".into(),
            workspace_root: "/tmp/weather-agent".into(),
            agent_root: None,
        }
    }

    fn verified_target(project_id: &str) -> VerifiedDeploymentTarget {
        VerifiedDeploymentTarget {
            deployment: ResolvedDeploymentIdentity {
                owner_id: "team_acme".into(),
                project_id: project_id.into(),
                project_name: "inbound".into(),
                environment: "production".into(),
            },
        }
    }

    fn harness() -> (
        Arc<Client>,
        Arc<dyn DevelopmentCredentialGate>,
        Arc<StdMutex<Vec<Snapshot>>>,
        DevelopmentRemoteConnectionController,
    ) {
        let client = Arc::new(Client::new(ClientOptions {
            host: target().server_url,
            auth: None,
            headers: None,
            redirect: None,
        }));
        let credentials =
            SharedCredentialGate::new(target().server_url) as Arc<dyn DevelopmentCredentialGate>;
        let snapshots = Arc::new(StdMutex::new(Vec::new()));
        let snapshots_for_change = Arc::clone(&snapshots);
        let options = RemoteConnectionControllerOptions {
            client: Arc::clone(&client),
            credentials: Arc::clone(&credentials),
            target: target(),
            resolve_oidc_token: None,
            resolve_deployment: None,
            on_change: Box::new(move |snapshot| {
                snapshots_for_change.lock().unwrap().push(snapshot)
            }),
        };
        let controller = create_remote_connection_controller(options, Arc::new(TokioSleeper));
        (client, credentials, snapshots, controller)
    }

    #[test]
    fn challenge_for_unavailable_trusted_sources_mismatch_prefers_deployment_protection() {
        let state = RemoteConnectionState::Unavailable {
            failure: crate::remote_connection_types::RemoteRequestFailure {
                code: Some("TRUSTED_SOURCES_ENVIRONMENT_MISMATCH".into()),
                message: "boom".into(),
            },
        };
        assert_eq!(
            challenge_for(&state),
            RemoteAuthChallenge::DeploymentProtection
        );
    }

    #[test]
    fn challenge_for_ready_and_checking_defaults_to_eve_oidc() {
        assert_eq!(
            challenge_for(&RemoteConnectionState::Checking),
            RemoteAuthChallenge::EveOidc
        );
        assert_eq!(
            challenge_for(&RemoteConnectionState::Ready {
                info: None,
                warning: None
            }),
            RemoteAuthChallenge::EveOidc
        );
    }

    #[tokio::test]
    async fn check_reports_unavailable_for_an_unreachable_host() {
        // No live server is listening on this loopback port: the health/info probes fail fast
        // with a connection error, which `probe_remote_info` classifies as `unavailable`.
        let target = DevelopmentTargetBase {
            server_url: "http://127.0.0.1:1".into(),
            workspace_root: "/tmp".into(),
            agent_root: None,
        };
        let client = Arc::new(Client::new(ClientOptions {
            host: target.server_url.clone(),
            auth: None,
            headers: None,
            redirect: None,
        }));
        let credentials = SharedCredentialGate::new(target.server_url.clone())
            as Arc<dyn DevelopmentCredentialGate>;
        let options = RemoteConnectionControllerOptions {
            client,
            credentials,
            target,
            resolve_oidc_token: None,
            resolve_deployment: None,
            on_change: Box::new(|_| {}),
        };
        let controller = create_remote_connection_controller(options, Arc::new(TokioSleeper));
        let state = controller.check().await;
        assert!(matches!(state, RemoteConnectionState::Unavailable { .. }));
    }

    #[tokio::test]
    async fn initial_snapshot_is_checking_and_on_change_fires_immediately() {
        let (_client, _credentials, snapshots, controller) = harness();
        assert_eq!(
            controller.current().connection,
            RemoteConnectionState::Checking
        );
        assert_eq!(snapshots.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn report_failure_classifies_without_a_fresh_probe() {
        let (_client, _credentials, _snapshots, controller) = harness();
        let error =
            RemoteProbeError::Client(ClientError::new(503, "Unavailable".into(), Vec::new()));
        let state = controller.report_failure(error);
        assert!(matches!(state, RemoteConnectionState::Unavailable { .. }));
        assert_eq!(controller.current().connection, state);
    }

    #[tokio::test]
    async fn dispose_restores_credentials_and_stops_further_changes() {
        let (_client, credentials, snapshots, controller) = harness();

        // Authorize through the *controller's own* tracking (not directly against the gate) by
        // reaching into its private restore slot the same way `check()`/`authenticate()` do: this
        // module exposes no other way to install one from a test without a live network probe, so
        // the restore callback is captured here exactly as `check()` would capture it.
        let restore = credentials.authorize(
            verified_target("prj_a"),
            Arc::new(|| Box::pin(async move { "token".to_string() })),
        );
        assert_eq!(credentials.resolve_token().await, "token");
        *controller.inner.restore_active_credentials.lock().unwrap() = Some(restore);

        let before = snapshots.lock().unwrap().len();
        controller.dispose();
        assert_eq!(snapshots.lock().unwrap().len(), before);
        assert_eq!(credentials.resolve_token().await, "");
        // A second dispose is a no-op, matching eve's idempotent `dispose()`.
        controller.dispose();
    }
}
