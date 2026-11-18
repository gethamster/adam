//! 1:1 ports of eve's `cli/dev/tui/remote-connection.test.ts`.
//!
//! eve spies `client.info`/`client.health` and reads the credential gate inside the spy; here the
//! controller's client runs over [`ScriptTransport`], whose handler sees each request's path and
//! the bearer the client resolved from the gate for it.

use std::collections::VecDeque;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::AtomicUsize;

use adam_client::Client;
use adam_client::transport::{HttpTransport, TransportError, TransportRequest, TransportResponse};
use adam_client::types::{ClientAuth, ClientOptions, TokenValue};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::*;
use crate::remote_auth_result::RemoteAuthCompletedMutation;
use crate::remote_connection_types::{
    DeploymentResolution, DevelopmentCredentialGate, DevelopmentOidcTokenResolution,
    RemoteRequestFailure, ResolvedDeploymentIdentity, SharedCredentialGate,
    VerifiedDeploymentTarget,
};
use crate::target::{DevelopmentTargetBase, RemoteDevelopmentTarget};

const SERVER_URL: &str = "https://vpoke.playground-vercel.tools";
const VERCEL_SSO_CHALLENGE: &str = "\n<title>Authentication Required</title>\n<a href=\"https://vercel.com/sso-api?url=https%3A%2F%2Fvpoke.playground-vercel.tools\">\n  Vercel Authentication\n</a>";
const VERCEL_SSO_URL: &str =
    "https://vercel.com/sso-api?url=https%3A%2F%2Fvpoke.playground-vercel.tools&nonce=test";
const TRUSTED_SOURCES_MISMATCH: &str =
    "The caller environment is not permitted.\n\nTRUSTED_SOURCES_ENVIRONMENT_MISMATCH";

type BoxFut<T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send>>;

/// One scripted HTTP answer.
enum Reply {
    Json(u16, Value),
    Text(u16, String, Vec<(String, String)>),
    Fail(String),
}

/// One request as the server saw it.
#[derive(Clone, Debug)]
struct Seen {
    path: String,
    /// The bearer token the client attached (`""` for an anonymous request).
    token: String,
}

type Handler = Arc<dyn Fn(Seen) -> BoxFut<Reply> + Send + Sync>;

struct ScriptTransport {
    handler: Handler,
    seen: Arc<StdMutex<Vec<Seen>>>,
}

#[async_trait::async_trait]
impl HttpTransport for ScriptTransport {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        let path = request
            .url
            .split_once("://")
            .and_then(|(_, rest)| rest.find('/').map(|index| rest[index..].to_string()))
            .unwrap_or_default();
        let path = path.split('?').next().unwrap_or_default().to_string();
        let token = request
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .and_then(|(_, value)| value.strip_prefix("Bearer "))
            .unwrap_or_default()
            .to_string();
        let seen = Seen { path, token };
        self.seen.lock().unwrap().push(seen.clone());
        let signal = request.signal.clone().unwrap_or_default();
        let reply = tokio::select! {
            reply = (self.handler)(seen) => reply,
            () = signal.cancelled() => return Err(TransportError::Aborted),
        };
        let (status, headers, body) = match reply {
            Reply::Json(status, value) => (
                status,
                vec![("content-type".to_string(), "application/json".to_string())],
                value.to_string(),
            ),
            Reply::Text(status, body, headers) => (status, headers, body),
            Reply::Fail(message) => return Err(TransportError::Other(message)),
        };
        Ok(TransportResponse {
            status,
            headers,
            body: Box::pin(futures::stream::once(async move {
                Ok(bytes::Bytes::from(body))
            })),
        })
    }
}

fn target() -> RemoteDevelopmentTarget {
    DevelopmentTargetBase {
        server_url: SERVER_URL.into(),
        workspace_root: "/tmp/weather-agent".into(),
        agent_root: None,
    }
}

fn verified_target(project_id: &str, project_name: &str) -> VerifiedDeploymentTarget {
    VerifiedDeploymentTarget {
        deployment: ResolvedDeploymentIdentity {
            owner_id: "team_test".into(),
            project_id: project_id.into(),
            project_name: project_name.into(),
            environment: "production".into(),
        },
    }
}

/// eve's `VERIFIED_TARGET`.
fn verified() -> VerifiedDeploymentTarget {
    verified_target("prj_inbound", "inbound")
}

/// eve's `NEWER_VERIFIED_TARGET`.
fn newer_verified() -> VerifiedDeploymentTarget {
    verified_target("prj_inbound_next", "inbound-next")
}

/// eve's `INFO`: `createTestAgentInfoResult({ name: "Weather Agent", modelId: "gpt-5" })`.
fn info() -> Value {
    crate::runner::harness::weather_info()
}

fn info_reply() -> Reply {
    Reply::Json(200, info())
}

fn eve_unauthorized_body(error: &str) -> String {
    json!({"code": "unauthorized", "error": error, "ok": false}).to_string()
}

fn eve_unauthorized() -> Reply {
    Reply::Text(
        401,
        eve_unauthorized_body("Authorization is required for this route."),
        Vec::new(),
    )
}

fn healthy() -> Reply {
    Reply::Json(
        200,
        json!({"ok": true, "status": "ready", "workflowId": "wf_test"}),
    )
}

type ResolveDeploymentFn = Arc<
    dyn Fn(
            CancelSignal,
        ) -> crate::remote_connection_types::RemoteFuture<'static, DeploymentResolution>
        + Send
        + Sync,
>;
type ResolveOidcFn = Arc<
    dyn Fn(
            ResolvedDeploymentIdentity,
        )
            -> crate::remote_connection_types::RemoteFuture<'static, DevelopmentOidcTokenResolution>
        + Send
        + Sync,
>;

/// eve's `createHarness`.
struct Harness {
    controller: DevelopmentRemoteConnectionController,
    credentials: Arc<dyn DevelopmentCredentialGate>,
    seen: Arc<StdMutex<Vec<Seen>>>,
}

impl Harness {
    fn new(
        handler: impl Fn(Seen) -> BoxFut<Reply> + Send + Sync + 'static,
        resolve_deployment: Option<ResolveDeploymentFn>,
        resolve_oidc_token: Option<ResolveOidcFn>,
    ) -> Self {
        let credentials =
            SharedCredentialGate::new(SERVER_URL) as Arc<dyn DevelopmentCredentialGate>;
        let gate = Arc::clone(&credentials);
        let mut options = ClientOptions::new(SERVER_URL);
        options.auth = Some(ClientAuth::Bearer(TokenValue::Resolver(Arc::new(
            move || {
                let gate = Arc::clone(&gate);
                Box::pin(async move { gate.resolve_token().await })
            },
        ))));
        let seen = Arc::new(StdMutex::new(Vec::new()));
        let client = Arc::new(Client::with_transport(
            options,
            Arc::new(ScriptTransport {
                handler: Arc::new(handler),
                seen: Arc::clone(&seen),
            }),
            Arc::new(adam_client::clock::TokioSleeper),
        ));
        let controller = create_remote_connection_controller(
            RemoteConnectionControllerOptions {
                client,
                credentials: Arc::clone(&credentials),
                target: target(),
                resolve_oidc_token,
                resolve_deployment,
                on_change: Box::new(|_| {}),
            },
            Arc::new(crate::env::TokioSleeper),
        );
        Self {
            controller,
            credentials,
            seen,
        }
    }

    /// Answers every info request with `info` and every health request with `health`.
    fn routes(
        info: impl Fn(&Seen) -> Reply + Send + Sync + 'static,
        health: impl Fn() -> Reply + Send + Sync + 'static,
    ) -> Self {
        Self::new(
            move |seen| {
                let reply = if seen.path.ends_with("/health") {
                    health()
                } else {
                    info(&seen)
                };
                Box::pin(std::future::ready(reply))
            },
            None,
            None,
        )
    }

    fn info_requests(&self) -> Vec<Seen> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| seen.path.ends_with("/info"))
            .cloned()
            .collect()
    }

    fn health_requests(&self) -> usize {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| seen.path.ends_with("/health"))
            .count()
    }
}

fn not_found() -> Reply {
    Reply::Text(404, "Not Found".into(), Vec::new())
}

fn is_ready_with_info(state: &RemoteConnectionState) -> bool {
    matches!(state, RemoteConnectionState::Ready { info: Some(info), .. } if info.agent.name == "Weather Agent")
}

fn prepared(
    target: VerifiedDeploymentTarget,
    resolve_token: crate::remote_connection_types::ResolveTokenFn,
    completed_mutations: Vec<RemoteAuthCompletedMutation>,
) -> Box<dyn FnOnce(CancelSignal) -> RemoteFuture<'static, RemoteAuthPreparation> + Send> {
    Box::new(move |_| {
        Box::pin(std::future::ready(RemoteAuthPreparation::Prepared {
            target,
            resolve_token,
            completed_mutations,
        }))
    })
}

fn fixed_token(token: &'static str) -> crate::remote_connection_types::ResolveTokenFn {
    Arc::new(move || Box::pin(std::future::ready(token.to_string())))
}

/// "classifies $name"
#[tokio::test]
async fn classifies_name() {
    let unavailable = |code: Option<&'static str>, message: Option<&'static str>| {
        move |state: &RemoteConnectionState| match state {
            RemoteConnectionState::Unavailable {
                failure:
                    RemoteRequestFailure {
                        code: c,
                        message: m,
                    },
            } => {
                code.is_none_or(|code| c.as_deref() == Some(code))
                    && message.is_none_or(|message| m == message)
            }
            _ => false,
        }
    };
    let auth = |challenge: RemoteAuthChallenge| {
        move |state: &RemoteConnectionState| {
            *state == RemoteConnectionState::AuthRequired { challenge }
        }
    };
    type Check = Box<dyn Fn(&RemoteConnectionState) -> bool>;
    let cases: Vec<(&str, Box<dyn Fn() -> Reply + Send + Sync>, Check)> = vec![
        (
            "the exact Eve OIDC challenge",
            Box::new(eve_unauthorized),
            Box::new(auth(RemoteAuthChallenge::EveOidc)),
        ),
        (
            "an Eve-shaped 401 with different copy",
            Box::new(|| {
                Reply::Text(
                    401,
                    eve_unauthorized_body("Authenticate with this unrelated service."),
                    Vec::new(),
                )
            }),
            Box::new(unavailable(None, None)),
        ),
        (
            "the Vercel Deployment Protection challenge",
            Box::new(|| Reply::Text(401, VERCEL_SSO_CHALLENGE.into(), Vec::new())),
            Box::new(auth(RemoteAuthChallenge::DeploymentProtection)),
        ),
        (
            "the Vercel Deployment Protection redirect",
            Box::new(|| {
                Reply::Text(
                    302,
                    "Redirecting...".into(),
                    vec![("location".into(), VERCEL_SSO_URL.into())],
                )
            }),
            Box::new(auth(RemoteAuthChallenge::DeploymentProtection)),
        ),
        (
            "the structured Vercel Deployment Protection challenge",
            Box::new(|| {
                Reply::Text(
                    401,
                    json!({
                        "error": {"code": "401", "message": "Protected deployment"},
                        "protection": {"vercel_auth_callback": VERCEL_SSO_URL},
                    })
                    .to_string(),
                    Vec::new(),
                )
            }),
            Box::new(auth(RemoteAuthChallenge::DeploymentProtection)),
        ),
        (
            "Vercel's credentialed Deployment Protection rejection",
            Box::new(|| {
                Reply::Text(
                    401,
                    "You must sign in\n\nUNAUTHORIZED\n\niad1::request-id\n".into(),
                    vec![("x-vercel-error".into(), "UNAUTHORIZED".into())],
                )
            }),
            Box::new(auth(RemoteAuthChallenge::DeploymentProtection)),
        ),
        (
            "a 403 Trusted Sources environment mismatch",
            Box::new(|| Reply::Text(403, TRUSTED_SOURCES_MISMATCH.into(), Vec::new())),
            Box::new(auth(RemoteAuthChallenge::DeploymentProtection)),
        ),
        (
            "the same Trusted Sources code on a non-403 response",
            Box::new(|| Reply::Text(500, TRUSTED_SOURCES_MISMATCH.into(), Vec::new())),
            Box::new(unavailable(
                Some("TRUSTED_SOURCES_ENVIRONMENT_MISMATCH"),
                None,
            )),
        ),
        (
            "an ordinary HTTP failure",
            Box::new(|| Reply::Text(503, "Unavailable".into(), Vec::new())),
            Box::new(unavailable(None, Some("Unavailable"))),
        ),
        (
            "a network failure",
            Box::new(|| Reply::Fail("offline".into())),
            Box::new(unavailable(None, Some("offline"))),
        ),
    ];
    for (name, reply, check) in cases {
        let reply: Arc<dyn Fn() -> Reply + Send + Sync> = Arc::from(reply);
        let harness = Harness::routes(move |_| reply(), not_found);
        let state = harness.controller.check().await;
        assert!(check(&state), "{name}: {state:?}");
    }
}

/// "retries a transient info failure before declaring the remote unavailable"
#[tokio::test]
async fn retries_a_transient_info_failure_before_declaring_the_remote_unavailable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let harness = Harness::routes(
        move |_| {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                Reply::Text(
                    500,
                    "Runner did not become ready in time".into(),
                    Vec::new(),
                )
            } else {
                info_reply()
            }
        },
        not_found,
    );
    let state = harness.controller.check().await;
    assert!(is_ready_with_info(&state), "{state:?}");
    assert_eq!(harness.info_requests().len(), 2);
}

/// "stays ready after an unusable info payload when health confirms Eve"
#[tokio::test]
async fn stays_ready_after_an_unusable_info_payload_when_health_confirms_eve() {
    let harness = Harness::routes(|_| Reply::Json(200, json!({"not": "info"})), healthy);
    assert_eq!(
        harness.controller.check().await,
        RemoteConnectionState::Ready {
            info: None,
            warning: None
        }
    );
    assert_eq!(harness.health_requests(), 1);
}

/// "is unavailable after an unusable info payload when health cannot confirm Eve"
#[tokio::test]
async fn is_unavailable_after_an_unusable_info_payload_when_health_cannot_confirm_eve() {
    let harness = Harness::routes(|_| Reply::Json(200, json!({"not": "info"})), not_found);
    assert!(matches!(
        harness.controller.check().await,
        RemoteConnectionState::Unavailable { .. }
    ));
}

/// "stays ready when the info route is missing but health confirms a live deployment"
#[tokio::test]
async fn stays_ready_when_the_info_route_is_missing_but_health_confirms_a_live_deployment() {
    let harness = Harness::routes(|_| not_found(), healthy);
    assert_eq!(
        harness.controller.check().await,
        RemoteConnectionState::Ready {
            info: None,
            warning: None
        }
    );
}

/// "is unavailable when the info route is missing and health does not confirm a deployment"
#[tokio::test]
async fn is_unavailable_when_the_info_route_is_missing_and_health_does_not_confirm_a_deployment() {
    let harness = Harness::routes(|_| not_found(), not_found);
    assert!(matches!(
        harness.controller.check().await,
        RemoteConnectionState::Unavailable { .. }
    ));
}

/// Always answers info with [`info`], recording nothing else.
fn info_always(_: Seen) -> BoxFut<Reply> {
    Box::pin(std::future::ready(info_reply()))
}

/// "resolves ambient credentials only after deployment authority is established"
#[tokio::test]
async fn resolves_ambient_credentials_only_after_deployment_authority_is_established() {
    let (release, pending) = oneshot::channel::<DeploymentResolution>();
    let pending = Arc::new(StdMutex::new(Some(pending)));
    let lookups = Arc::new(AtomicUsize::new(0));
    let lookups_seen = Arc::clone(&lookups);
    let resolve_deployment: ResolveDeploymentFn = Arc::new(move |_| {
        lookups_seen.fetch_add(1, Ordering::SeqCst);
        let pending = pending.lock().unwrap().take().expect("one lookup");
        Box::pin(async move { pending.await.expect("released") })
    });
    let oidc_calls = Arc::new(StdMutex::new(Vec::new()));
    let oidc_seen = Arc::clone(&oidc_calls);
    let resolve_oidc_token: ResolveOidcFn = Arc::new(move |deployment| {
        oidc_seen.lock().unwrap().push(deployment);
        Box::pin(std::future::ready(
            DevelopmentOidcTokenResolution::Resolved {
                token: " ambient-token ".into(),
            },
        ))
    });
    let harness = Arc::new(Harness::new(
        info_always,
        Some(resolve_deployment),
        Some(resolve_oidc_token),
    ));

    let checking = Arc::clone(&harness);
    let check = tokio::spawn(async move { checking.controller.check().await });
    for _ in 0..1000 {
        if lookups.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(lookups.load(Ordering::SeqCst), 1);
    assert!(harness.info_requests().is_empty());
    assert!(oidc_calls.lock().unwrap().is_empty());

    release
        .send(DeploymentResolution::Resolved { target: verified() })
        .expect("send");
    let state = check.await.expect("joined");
    assert!(is_ready_with_info(&state), "{state:?}");
    assert_eq!(
        harness.controller.current().deployment,
        Some(verified().deployment)
    );
    assert_eq!(*oidc_calls.lock().unwrap(), vec![verified().deployment]);
    assert_eq!(harness.info_requests()[0].token, "ambient-token");
}

/// "probes anonymously when Vercel resolves the host as %s"
#[tokio::test]
async fn probes_anonymously_when_vercel_resolves_the_host_as_kind() {
    for resolution in [
        DeploymentResolution::NotFound,
        DeploymentResolution::Forbidden,
    ] {
        let resolve_deployment: ResolveDeploymentFn =
            Arc::new(move |_| Box::pin(std::future::ready(resolution.clone())));
        let harness = Harness::new(info_always, Some(resolve_deployment), None);
        let state = harness.controller.check().await;
        assert!(is_ready_with_info(&state), "{state:?}");
        let tokens: Vec<String> = harness
            .info_requests()
            .into_iter()
            .map(|seen| seen.token)
            .collect();
        assert_eq!(tokens, vec![String::new()]);
    }
}

/// "uses the authenticated token resolver for every request"
#[tokio::test]
async fn uses_the_authenticated_token_resolver_for_every_request() {
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    let harness = Harness::routes(
        move |seen| {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                return eve_unauthorized();
            }
            assert_eq!(seen.token, "first-token");
            info_reply()
        },
        not_found,
    );
    let tokens = Arc::new(StdMutex::new(VecDeque::from([
        " first-token ".to_string(),
        "second-token".to_string(),
    ])));
    let resolutions = Arc::new(AtomicUsize::new(0));
    let (tokens_for, resolutions_for) = (Arc::clone(&tokens), Arc::clone(&resolutions));
    let resolve_token: crate::remote_connection_types::ResolveTokenFn = Arc::new(move || {
        resolutions_for.fetch_add(1, Ordering::SeqCst);
        let token = tokens_for.lock().unwrap().pop_front().unwrap_or_default();
        Box::pin(std::future::ready(token))
    });

    harness.controller.check().await;
    assert_eq!(
        harness
            .controller
            .authenticate(prepared(verified(), resolve_token, Vec::new()), None)
            .await,
        RemoteAuthCompletion::Authenticated
    );
    assert_eq!(resolutions.load(Ordering::SeqCst), 1);
    assert_eq!(harness.credentials.resolve_token().await, "second-token");
    assert!(is_ready_with_info(&harness.controller.current().connection));
}

/// "keeps a ready connection when manual authentication preparation fails"
#[tokio::test]
async fn keeps_a_ready_connection_when_manual_authentication_preparation_fails() {
    let harness = Harness::routes(|_| info_reply(), not_found);
    assert!(is_ready_with_info(&harness.controller.check().await));
    let completion = harness
        .controller
        .authenticate(
            Box::new(|_| {
                Box::pin(std::future::ready(RemoteAuthPreparation::Failed {
                    message: "Vercel login failed.".into(),
                    completed_mutations: Vec::new(),
                }))
            }),
            None,
        )
        .await;
    assert_eq!(
        completion,
        RemoteAuthCompletion::Failed {
            message: "Vercel login failed.".into()
        }
    );
    assert!(is_ready_with_info(&harness.controller.current().connection));
}

/// "reports a rejected token and its completed mutations without retrying"
#[tokio::test]
async fn reports_a_rejected_token_and_its_completed_mutations_without_retrying() {
    let harness = Harness::routes(|_| eve_unauthorized(), not_found);
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);

    harness.controller.check().await;
    let completion = harness
        .controller
        .authenticate(
            Box::new(move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
                Box::pin(std::future::ready(RemoteAuthPreparation::Prepared {
                    target: verified(),
                    resolve_token: fixed_token("rejected-token"),
                    completed_mutations: vec![RemoteAuthCompletedMutation::TrustedSourcesUpdated {
                        target_project_name: "remote-agent".into(),
                    }],
                }))
            }),
            None,
        )
        .await;
    assert_eq!(
        completion,
        RemoteAuthCompletion::Failed {
            message:
                "The selected Vercel project did not authorize vpoke.playground-vercel.tools. \
                Completed before the failure: updated Trusted Sources for remote-agent."
                    .into()
        }
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(harness.info_requests().len(), 2);
    assert_eq!(harness.credentials.resolve_token().await, "");
}

/// "restores prior connection authority when verification is cancelled"
#[tokio::test]
async fn restores_prior_connection_authority_when_verification_is_cancelled() {
    let requests = Arc::new(AtomicUsize::new(0));
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let started_tx = Arc::new(StdMutex::new(Some(started_tx)));
    let (verify_tx, verify_rx) = oneshot::channel::<()>();
    let verify_rx = Arc::new(StdMutex::new(Some(verify_rx)));
    let counter = Arc::clone(&requests);
    let harness = Arc::new(Harness::new(
        move |seen| {
            if seen.path.ends_with("/health") {
                return Box::pin(std::future::ready(not_found()));
            }
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                return Box::pin(std::future::ready(eve_unauthorized()));
            }
            if let Some(started) = started_tx.lock().unwrap().take() {
                let _ = started.send(());
            }
            let verify = verify_rx.lock().unwrap().take();
            Box::pin(async move {
                if let Some(verify) = verify {
                    let _ = verify.await;
                }
                info_reply()
            })
        },
        None,
        None,
    ));
    let _previous_authority = harness
        .credentials
        .authorize(verified(), fixed_token("previous-token"));
    harness.controller.check().await;
    let previous = harness.controller.current().connection;

    let abort = CancelSignal::new();
    let authenticating = Arc::clone(&harness);
    let abort_for = abort.clone();
    let authentication = tokio::spawn(async move {
        authenticating
            .controller
            .authenticate(
                prepared(newer_verified(), fixed_token("candidate-token"), Vec::new()),
                Some(abort_for),
            )
            .await
    });
    started_rx.await.expect("verification started");
    abort.cancel();
    let _ = verify_tx.send(());
    assert_eq!(
        authentication.await.expect("joined"),
        RemoteAuthCompletion::Cancelled {
            completed_mutations: Vec::new()
        }
    );
    assert_eq!(harness.controller.current().connection, previous);
    assert_eq!(harness.controller.current().deployment, None);
    assert_eq!(harness.credentials.resolve_token().await, "previous-token");
}

/// "clears an authenticated credential before starting a new check"
#[tokio::test]
async fn clears_an_authenticated_credential_before_starting_a_new_check() {
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    let harness = Harness::routes(
        move |_| {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                eve_unauthorized()
            } else {
                info_reply()
            }
        },
        not_found,
    );
    assert!(matches!(
        harness.controller.check().await,
        RemoteConnectionState::AuthRequired { .. }
    ));
    assert_eq!(
        harness
            .controller
            .authenticate(
                prepared(verified(), fixed_token("authenticated-token"), Vec::new()),
                None,
            )
            .await,
        RemoteAuthCompletion::Authenticated
    );
    assert!(is_ready_with_info(&harness.controller.check().await));
    let tokens: Vec<String> = harness
        .info_requests()
        .into_iter()
        .map(|seen| seen.token)
        .collect();
    assert_eq!(tokens, vec!["", "authenticated-token", ""]);
}

/// "clears ambient credentials before a later unresolved deployment check"
#[tokio::test]
async fn clears_ambient_credentials_before_a_later_unresolved_deployment_check() {
    let resolutions = Arc::new(StdMutex::new(VecDeque::from([
        DeploymentResolution::Resolved { target: verified() },
        DeploymentResolution::NotFound,
    ])));
    let resolve_deployment: ResolveDeploymentFn = Arc::new(move |_| {
        let next = resolutions.lock().unwrap().pop_front().expect("resolution");
        Box::pin(std::future::ready(next))
    });
    let resolve_oidc_token: ResolveOidcFn = Arc::new(|_| {
        Box::pin(std::future::ready(
            DevelopmentOidcTokenResolution::Resolved {
                token: "ambient-token".into(),
            },
        ))
    });
    let harness = Harness::new(
        info_always,
        Some(resolve_deployment),
        Some(resolve_oidc_token),
    );
    assert!(is_ready_with_info(&harness.controller.check().await));
    assert!(is_ready_with_info(&harness.controller.check().await));
    let tokens: Vec<String> = harness
        .info_requests()
        .into_iter()
        .map(|seen| seen.token)
        .collect();
    assert_eq!(tokens, vec!["ambient-token", ""]);
    assert_eq!(harness.controller.current().deployment, None);
    assert_eq!(harness.credentials.resolve_token().await, "");
}

/// "does not publish a stale deployment lookup"
#[tokio::test]
async fn does_not_publish_a_stale_deployment_lookup() {
    type Pending = (CancelSignal, oneshot::Sender<DeploymentResolution>);
    let pending: Arc<StdMutex<Vec<Pending>>> = Arc::new(StdMutex::new(Vec::new()));
    let lookups = Arc::clone(&pending);
    let resolve_deployment: ResolveDeploymentFn = Arc::new(move |signal| {
        let (resolve, resolution) = oneshot::channel();
        lookups.lock().unwrap().push((signal, resolve));
        Box::pin(async move { resolution.await.unwrap_or(DeploymentResolution::NotFound) })
    });
    let resolve_oidc_token: ResolveOidcFn = Arc::new(|_| {
        Box::pin(std::future::ready(
            DevelopmentOidcTokenResolution::Resolved {
                token: "ambient-token".into(),
            },
        ))
    });
    let harness = Arc::new(Harness::new(
        info_always,
        Some(resolve_deployment),
        Some(resolve_oidc_token),
    ));
    let wait_for = |count: usize| {
        let pending = Arc::clone(&pending);
        async move {
            for _ in 0..1000 {
                if pending.lock().unwrap().len() == count {
                    return;
                }
                tokio::task::yield_now().await;
            }
            panic!("expected {count} deployment lookups");
        }
    };

    let first_checking = Arc::clone(&harness);
    let first = tokio::spawn(async move { first_checking.controller.check().await });
    wait_for(1).await;
    let second_checking = Arc::clone(&harness);
    let second = tokio::spawn(async move { second_checking.controller.check().await });
    wait_for(2).await;
    let (newer_signal, newer) = pending.lock().unwrap().pop().expect("newer");
    let (older_signal, older) = pending.lock().unwrap().pop().expect("older");
    assert!(older_signal.is_cancelled());
    assert!(!newer_signal.is_cancelled());

    newer
        .send(DeploymentResolution::Resolved {
            target: newer_verified(),
        })
        .expect("send");
    second.await.expect("joined");
    let _ = older.send(DeploymentResolution::Resolved { target: verified() });
    first.await.expect("joined");
    assert_eq!(
        harness.controller.current().deployment,
        Some(newer_verified().deployment)
    );
    assert_eq!(harness.credentials.resolve_token().await, "ambient-token");

    harness.controller.dispose();
    assert_eq!(harness.credentials.resolve_token().await, "");
}
