//! 1:1 ports of eve's `runner.test.ts` `EveTUIRunner remote authentication` cases, driven
//! through [`crate::runner::harness`] with a remote target and eve's `runAuthFlow` test seam.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use serde_json::json;

use crate::remote_auth::RunRemoteAuthFlowInput;
use crate::remote_auth_result::{RemoteAuthCompletedMutation, RemoteAuthPreparation};
use crate::remote_connection_types::{
    DeploymentResolution, DevelopmentOidcTokenResolution, ResolvedDeploymentIdentity,
    SharedCredentialGate, VerifiedDeploymentTarget,
};
use crate::remote_startup::RemoteAuthFlow;
use crate::runner::harness::{
    Deferred, FakeEve, FakeRenderer, FakeSession, FakeSetupFlow, PromptStep, Reply, info_reply,
    options, ready, run, weather_info,
};
use crate::runner::{RemoteRunnerOptions, ResultTone, RunnerOptions};
use crate::setup_flow::SetupFlowInterrupt;
use crate::target::{DevelopmentTargetBase, DevelopmentTuiTarget};

const SERVER_URL: &str = "https://vpoke.playground-vercel.tools";
const WORKSPACE_ROOT: &str = "/tmp/weather-agent";
const VERCEL_SSO_URL: &str =
    "https://vercel.com/sso-api?url=https%3A%2F%2Fvpoke.playground-vercel.tools&nonce=test";

fn target() -> DevelopmentTargetBase {
    DevelopmentTargetBase {
        server_url: SERVER_URL.into(),
        workspace_root: WORKSPACE_ROOT.into(),
        agent_root: None,
    }
}

/// eve's `REMOTE_VERIFIED_TARGET`.
fn verified_target() -> VerifiedDeploymentTarget {
    VerifiedDeploymentTarget {
        deployment: ResolvedDeploymentIdentity {
            owner_id: "team_inbound".into(),
            project_id: "prj_inbound".into(),
            project_name: "inbound".into(),
            environment: "production".into(),
        },
    }
}

/// eve's `unresolvedDeployment`.
fn unresolved_deployment() -> DeploymentResolution {
    DeploymentResolution::Failed {
        failure: crate::remote_connection_types::DeploymentResolutionFailure::Api {
            message: "Vercel deployment lookup failed.".into(),
            code: 1,
            stdout: String::new(),
            stderr: String::new(),
        },
    }
}

/// eve's `remoteOptions(resolveDeployment)`.
fn remote_options(
    resolve_deployment: DeploymentResolution,
    run_auth_flow: Option<RemoteAuthFlow>,
) -> RemoteRunnerOptions {
    RemoteRunnerOptions {
        target: target(),
        credentials: SharedCredentialGate::new(SERVER_URL),
        resolve_oidc_token: Some(Arc::new(|_| {
            Box::pin(std::future::ready(
                DevelopmentOidcTokenResolution::ResolutionFailed {
                    message: "No ambient token in this test.".into(),
                },
            ))
        })),
        resolve_deployment: Some(Arc::new(move |_| {
            Box::pin(std::future::ready(resolve_deployment.clone()))
        })),
        run_auth_flow,
        auth_deps: None,
    }
}

/// eve's `new ClientError(401, '{"ok":false,"code":"unauthorized",...}')`.
fn unauthorized() -> Reply {
    Reply::status(
        401,
        r#"{"ok":false,"code":"unauthorized","error":"Authorization is required for this route."}"#,
    )
}

fn sso_redirect() -> Reply {
    Reply::Text(
        302,
        "Redirecting...".into(),
        vec![("location".into(), VERCEL_SSO_URL.into())],
    )
}

/// The inputs every flow call saw.
#[derive(Default)]
struct FlowCalls(Mutex<Vec<(bool, String, String)>>);

/// eve's `successfulAuth(completedMutations)`.
fn successful_auth(
    calls: Arc<FlowCalls>,
    completed_mutations: Vec<RemoteAuthCompletedMutation>,
) -> RemoteAuthFlow {
    Arc::new(move |input: RunRemoteAuthFlowInput| {
        calls.0.lock().push((
            input.configure_trusted_sources,
            input.workspace_root.clone(),
            input.server_url.clone(),
        ));
        let completed_mutations = completed_mutations.clone();
        Box::pin(async move {
            RemoteAuthPreparation::Prepared {
                target: verified_target(),
                resolve_token: Arc::new(|| Box::pin(async { "fresh-token".to_string() })),
                completed_mutations,
            }
        })
    })
}

/// eve's `runRemoteAuth({ client, flow, renderer, initialInput, resolveDeployment })`.
fn remote_run(
    eve: &Arc<FakeEve>,
    renderer: &Arc<FakeRenderer>,
    flow: RemoteAuthFlow,
    resolve_deployment: DeploymentResolution,
) -> RunnerOptions {
    let session = FakeSession::stub("session_test");
    let mut options = options(
        renderer,
        eve.source_at(SERVER_URL, Some(&session), false),
        "eve",
    );
    options.target = DevelopmentTuiTarget::Remote(target());
    options.server_url = Some(SERVER_URL.into());
    options.available_prompt_commands = crate::prompt_commands::prompt_commands_for(
        crate::prompt_commands::PromptCommandTarget::Remote,
    );
    options.remote = Some(remote_options(resolve_deployment, Some(flow)));
    options
}

/// "does not open login after a remote authentication challenge"
#[tokio::test(start_paused = true)]
async fn does_not_open_login_after_a_remote_authentication_challenge() {
    let eve = FakeEve::new();
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let infos = order.clone();
    let mut calls = 0;
    eve.info_always(move |_| {
        infos.lock().push("info");
        calls += 1;
        ready(if calls == 1 {
            unauthorized()
        } else {
            Reply::Json(200, weather_info())
        })
    });
    let logins = order.clone();
    let flow: RemoteAuthFlow = Arc::new(move |_| {
        logins.lock().push("login");
        Box::pin(async {
            RemoteAuthPreparation::Prepared {
                target: verified_target(),
                resolve_token: Arc::new(|| Box::pin(async { "fresh-token".to_string() })),
                completed_mutations: Vec::new(),
            }
        })
    });
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    run(remote_run(
        &eve,
        &renderer,
        flow,
        DeploymentResolution::NotFound,
    ))
    .await
    .expect("run");

    assert_eq!(*order.lock(), vec!["info"]);
    assert!(renderer.log.lock().invocations.is_empty());
}

async fn repairs_deployment_protection(challenge: fn() -> Reply) {
    let eve = FakeEve::new();
    eve.info_once(move |_| ready(challenge()));
    eve.info_once(|_| info_reply(weather_info()));
    let calls = Arc::new(FlowCalls::default());
    let flow = successful_auth(calls.clone(), Vec::new());
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    run(remote_run(&eve, &renderer, flow, unresolved_deployment()))
        .await
        .expect("run");

    assert_eq!(
        *calls.0.lock(),
        vec![(true, WORKSPACE_ROOT.to_string(), SERVER_URL.to_string())]
    );
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    let log = renderer.log.lock();
    assert!(
        log.remote.contains(&"authenticating".to_string()),
        "{:?}",
        log.remote
    );
    assert_eq!(log.remote.last().map(String::as_str), Some("ready"));
    let last_header = log.headers.last().expect("a header");
    assert_eq!(
        last_header
            .info
            .as_ref()
            .and_then(|info| info.agent.model.id.clone())
            .as_deref(),
        Some("gpt-5")
    );
    assert!(log.invocations.is_empty());
}

/// "repairs Deployment Protection at startup without echoing a login command (%s)" (SSO
/// redirect)
#[tokio::test(start_paused = true)]
async fn repairs_deployment_protection_at_startup_without_echoing_a_login_command_sso_redirect() {
    repairs_deployment_protection(sso_redirect).await;
}

/// "repairs Deployment Protection at startup without echoing a login command (%s)" (Trusted
/// Sources mismatch)
#[tokio::test(start_paused = true)]
async fn repairs_deployment_protection_at_startup_without_echoing_a_login_command_trusted_sources()
{
    repairs_deployment_protection(|| Reply::status(403, "TRUSTED_SOURCES_ENVIRONMENT_MISMATCH"))
        .await;
}

/// "does not open setup when existing remote credentials already work"
#[tokio::test(start_paused = true)]
async fn does_not_open_setup_when_existing_remote_credentials_already_work() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let calls = Arc::new(FlowCalls::default());
    let setup = FakeSetupFlow::new();
    let renderer = FakeRenderer::new(Vec::new()).with_setup(setup.clone());
    run(remote_run(
        &eve,
        &renderer,
        successful_auth(calls.clone(), Vec::new()),
        unresolved_deployment(),
    ))
    .await
    .expect("run");
    assert!(calls.0.lock().is_empty());
    assert_eq!(setup.begins.load(Ordering::SeqCst), 0);
}

/// "sends the first message after the repaired connection is verified"
#[tokio::test(start_paused = true)]
async fn sends_the_first_message_after_the_repaired_connection_is_verified() {
    let eve = FakeEve::new();
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    eve.info_once(|_| ready(sso_redirect()));
    let verified = order.clone();
    eve.info_once(move |_| {
        verified.lock().push("verified");
        info_reply(weather_info())
    });
    let session = FakeSession::yielding("session_test", vec![json!({"type": "session.waiting"})]);
    let prompted = order.clone();
    let renderer = FakeRenderer::new(vec![PromptStep::Await(Box::pin(async move {
        prompted.lock().push("prompt");
        Some("Hello Alice".to_string())
    }))])
    .with_setup(FakeSetupFlow::new());
    let mut options = options(
        &renderer,
        eve.source_at(SERVER_URL, Some(&session), false),
        "eve",
    );
    options.target = DevelopmentTuiTarget::Remote(target());
    options.server_url = Some(SERVER_URL.into());
    options.remote = Some(remote_options(
        unresolved_deployment(),
        Some(successful_auth(Arc::default(), Vec::new())),
    ));
    run(options).await.expect("run");

    assert_eq!(*order.lock(), vec!["verified", "prompt"]);
    assert_eq!(session.sent_messages(), vec!["Hello Alice"]);
    assert_eq!(renderer.log.lock().streams.len(), 1);
}

async fn preserves_the_draft_and_closes_remote_setup(cancelled: bool) {
    let eve = FakeEve::new();
    eve.info_always(|_| ready(sso_redirect()));
    let flow_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = flow_calls.clone();
    let flow: RemoteAuthFlow = Arc::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if cancelled {
                RemoteAuthPreparation::Cancelled {
                    completed_mutations: Vec::new(),
                }
            } else {
                RemoteAuthPreparation::Failed {
                    message:
                        "Could not update Trusted Sources. Check project permissions, then reconnect."
                            .into(),
                    completed_mutations: Vec::new(),
                }
            }
        })
    });
    let setup = FakeSetupFlow::new();
    let renderer = FakeRenderer::new(Vec::new()).with_setup(setup.clone());
    let mut options = remote_run(&eve, &renderer, flow, unresolved_deployment());
    options.initial_input = Some("Hello Alice".into());
    run(options).await.expect("run");

    assert_eq!(flow_calls.load(Ordering::SeqCst), 1);
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*setup.ends.lock(), vec![false]);
    let log = renderer.log.lock();
    assert_eq!(
        log.prompt_reads[0].initial_draft.as_deref(),
        Some("Hello Alice")
    );
    if cancelled {
        assert!(log.results.is_empty(), "{:?}", log.results);
    } else {
        assert_eq!(log.results.len(), 1);
        assert!(log.results[0].0.contains("Check project permissions"));
        assert_eq!(log.results[0].1, ResultTone::Error);
    }
}

/// "preserves the draft and closes %s remote setup without retrying" (cancelled)
#[tokio::test(start_paused = true)]
async fn preserves_the_draft_and_closes_cancelled_remote_setup_without_retrying() {
    preserves_the_draft_and_closes_remote_setup(true).await;
}

/// "preserves the draft and closes %s remote setup without retrying" (failed)
#[tokio::test(start_paused = true)]
async fn preserves_the_draft_and_closes_failed_remote_setup_without_retrying() {
    preserves_the_draft_and_closes_remote_setup(false).await;
}

/// "reports a failed access check after applying Trusted Sources instead of declaring success"
#[tokio::test(start_paused = true)]
async fn reports_a_failed_access_check_after_applying_trusted_sources_instead_of_declaring_success()
{
    let eve = FakeEve::new();
    eve.info_always(|_| ready(sso_redirect()));
    let calls = Arc::new(FlowCalls::default());
    let flow = successful_auth(
        calls.clone(),
        vec![RemoteAuthCompletedMutation::TrustedSourcesUpdated {
            target_project_name: "inbound".into(),
        }],
    );
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    run(remote_run(&eve, &renderer, flow, unresolved_deployment()))
        .await
        .expect("run");

    assert_eq!(calls.0.lock().len(), 1);
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    let log = renderer.log.lock();
    assert_eq!(log.remote.last().map(String::as_str), Some("auth-failed"));
    assert_eq!(log.results.len(), 1, "{:?}", log.results);
    assert!(
        log.results[0]
            .0
            .contains("updated Trusted Sources for inbound"),
        "{:?}",
        log.results
    );
    assert_eq!(log.results[0].1, ResultTone::Error);
}

/// "aborts remote setup during an idle wait and waits for cleanup before releasing input"
#[tokio::test(start_paused = true)]
async fn aborts_remote_setup_during_an_idle_wait_and_waits_for_cleanup_before_releasing_input() {
    let eve = FakeEve::new();
    eve.info_always(|_| ready(sso_redirect()));
    let interrupt = Deferred::<SetupFlowInterrupt>::new();
    let cleaned_up = Arc::new(AtomicBool::new(false));
    let fired = interrupt.clone();
    let cleaned = cleaned_up.clone();
    let flow: RemoteAuthFlow = Arc::new(move |input: RunRemoteAuthFlowInput| {
        let fired = fired.clone();
        let cleaned = cleaned.clone();
        Box::pin(async move {
            fired.resolve(SetupFlowInterrupt::Escape);
            if let Some(signal) = input.signal {
                signal.cancelled().await;
            }
            cleaned.store(true, Ordering::SeqCst);
            RemoteAuthPreparation::Cancelled {
                completed_mutations: Vec::new(),
            }
        })
    });
    let setup = FakeSetupFlow::new();
    let trap = interrupt.clone();
    *setup.interrupt.lock() = Some(Box::new(move || trap.wait()));
    let checked = cleaned_up.clone();
    *setup.on_end.lock() = Some(Box::new(move || {
        assert!(
            checked.load(Ordering::SeqCst),
            "cleanup finished before end"
        );
    }));
    let renderer = FakeRenderer::new(Vec::new()).with_setup(setup.clone());
    run(remote_run(&eve, &renderer, flow, unresolved_deployment()))
        .await
        .expect("run");

    assert!(cleaned_up.load(Ordering::SeqCst));
    assert_eq!(setup.disposals.load(Ordering::SeqCst), 1);
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 1);
}

/// "does not start authentication for an ordinary remote HTTP failure"
#[tokio::test(start_paused = true)]
async fn does_not_start_authentication_for_an_ordinary_remote_http_failure() {
    let eve = FakeEve::new();
    eve.info_always(|_| ready(Reply::status(503, "Unavailable")));
    let calls = Arc::new(FlowCalls::default());
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    run(remote_run(
        &eve,
        &renderer,
        successful_auth(calls.clone(), Vec::new()),
        unresolved_deployment(),
    ))
    .await
    .expect("run");
    assert!(calls.0.lock().is_empty());
}

/// "demotes a ready remote after turn dispatch fails"
#[tokio::test(start_paused = true)]
async fn demotes_a_ready_remote_after_turn_dispatch_fails() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let session = FakeSession::stub("session_test")
        .on_post(|_| Some(ready(Reply::Fail("socket down".into()))));
    let renderer = FakeRenderer::submitting(&["hello"]);
    let mut options = options(
        &renderer,
        eve.source_at(SERVER_URL, Some(&session), false),
        "eve",
    );
    options.target = DevelopmentTuiTarget::Remote(target());
    options.server_url = Some(SERVER_URL.into());
    options.remote = Some(remote_options(unresolved_deployment(), None));
    run(options).await.expect("run");
    assert_eq!(
        renderer.log.lock().remote.last().map(String::as_str),
        Some("unavailable")
    );
}

/// "keeps a ready remote connected after an agent session failure"
#[tokio::test(start_paused = true)]
async fn keeps_a_ready_remote_connected_after_an_agent_session_failure() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let session = FakeSession::yielding(
        "session_test",
        vec![
            json!({"type": "session.failed", "data": {"code": "HookConflictError", "message": "HookConflictError: token in use"}}),
        ],
    );
    let renderer = FakeRenderer::submitting(&["hello"]);
    let mut options = options(
        &renderer,
        eve.source_at(SERVER_URL, Some(&session), false),
        "eve",
    );
    options.target = DevelopmentTuiTarget::Remote(target());
    options.server_url = Some(SERVER_URL.into());
    options.remote = Some(remote_options(unresolved_deployment(), None));
    run(options).await.expect("run");
    let log = renderer.log.lock();
    assert_eq!(log.remote.last().map(String::as_str), Some("ready"));
    assert!(!log.remote.contains(&"unavailable".to_string()));
}

#[tokio::test(start_paused = true)]
async fn inspection_denial_warns_without_blocking_the_first_conversation_message() {
    let eve = FakeEve::new();
    eve.info_always(|_| {
        ready(Reply::Json(
            403,
            json!({
                "ok":false,"code":adam_protocol::routes::AGENT_INFO_FORBIDDEN_CODE,
                "error":adam_protocol::routes::AGENT_INFO_FORBIDDEN_MESSAGE,
            }),
        ))
    });
    let calls = Arc::new(FlowCalls::default());
    let setup = FakeSetupFlow::new();
    let renderer = FakeRenderer::submitting(&["hello"]).with_setup(setup.clone());
    let session = FakeSession::yielding("session_test", vec![json!({"type":"session.waiting"})]);
    let mut options = options(
        &renderer,
        eve.source_at(SERVER_URL, Some(&session), false),
        "eve",
    );
    options.target = DevelopmentTuiTarget::Remote(target());
    options.server_url = Some(SERVER_URL.into());
    options.remote = Some(remote_options(
        unresolved_deployment(),
        Some(successful_auth(calls.clone(), Vec::new())),
    ));
    run(options).await.expect("run");
    assert_eq!(session.sent_messages(), vec!["hello"]);
    assert!(
        calls.0.lock().is_empty(),
        "inspection refusal must not trigger login repair"
    );
    assert_eq!(setup.begins.load(Ordering::SeqCst), 0);
    let log = renderer.log.lock();
    assert_eq!(log.remote.last().map(String::as_str), Some("ready"));
    assert!(
        log.warnings
            .iter()
            .any(|warning| warning.contains("GET /eve/v1/info")
                && warning.contains("operator credentials")),
        "{:?}",
        log.warnings
    );
}
