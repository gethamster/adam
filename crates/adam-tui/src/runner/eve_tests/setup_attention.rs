//! 1:1 ports of eve's `runner.test.ts` `EveTUIRunner Vercel status line` and `EveTUIRunner boot
//! setup detection` cases, driven through [`crate::runner::harness`].

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::prompt_command_handler::PromptCommandOutcome;
use crate::prompt_commands::PromptCommandExtensionName;
use crate::remote_connection_types::RemoteFuture;
use crate::runner::harness::{
    Deferred, FakeDetection, FakeEve, FakeHandler, FakeRenderer, FakeSession, FakeSetupFlow, HOST,
    PromptStep, Reply, StubEnv, ambient, info_reply, options, outcome, ready, revision, run,
    settle, wait_for, weather_info, weather_info_with_model,
};
use crate::setup_commands::{ModelAccessModel, SetupCommandEffect};
use crate::setup_issues::{GatewayCredential, ModelEndpoint, SetupIssue};
use crate::vercel_status::{ProjectIdentity, ProjectIdentityDetector, VercelStatusSnapshot};

const APP_ROOT: &str = "/tmp/weather-agent";

struct Detector<F>(F);

impl<F> ProjectIdentityDetector for Detector<F>
where
    F: Fn(String) -> RemoteFuture<'static, Option<ProjectIdentity>> + Send + Sync,
{
    fn detect(
        &self,
        app_root: String,
        _signal: adam_client::cancel::CancelSignal,
    ) -> RemoteFuture<'_, Option<ProjectIdentity>> {
        (self.0)(app_root)
    }
}

fn identity() -> ProjectIdentity {
    // adapted: adam's `ProjectIdentity` carries the project name only (eve's also has `teamName`).
    ProjectIdentity {
        project_name: "my-agent".into(),
    }
}

// ---- EveTUIRunner Vercel status line ----------------------------------------------------------

/// "probes the link identity at startup and pushes it to the renderer"
#[tokio::test(start_paused = true)]
async fn probes_the_link_identity_at_startup_and_pushes_it_to_the_renderer() {
    let eve = FakeEve::new();
    let probed = Arc::new(Mutex::new(Vec::new()));
    let seen = probed.clone();
    let log_slot = Arc::new(Mutex::new(None::<Arc<Mutex<crate::runner::harness::Log>>>));
    let slot = log_slot.clone();
    // Hold the prompt open until the async probe lands, so the run loop cannot exit (and
    // dispose the tracker) before the push arrives.
    let renderer = FakeRenderer::new(vec![PromptStep::Await(Box::pin(async move {
        let log = slot.lock().clone().expect("log");
        wait_for(|| !log.lock().vercel.is_empty()).await;
        None
    }))]);
    *log_slot.lock() = Some(renderer.log.clone());
    let session = FakeSession::stub("session_test");
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.app_root = Some(APP_ROOT.into());
    options.detect_project_identity = Some(Arc::new(Detector(move |app_root: String| {
        seen.lock().push(app_root);
        Box::pin(std::future::ready(Some(identity()))) as RemoteFuture<'static, _>
    })));
    run(options).await.expect("run");

    assert_eq!(
        renderer.log.lock().vercel,
        vec![VercelStatusSnapshot {
            identity: Some(identity()),
            model_team_slug: None,
        }]
    );
    assert_eq!(*probed.lock(), vec![APP_ROOT.to_string()]);
}

/// "applies deploy effects and re-probes"
#[tokio::test(start_paused = true)]
async fn applies_deploy_effects_and_re_probes() {
    let eve = FakeEve::new();
    let probes = Arc::new(AtomicUsize::new(0));
    let counted = probes.clone();
    let renderer_log = Arc::new(Mutex::new(None::<Arc<Mutex<crate::runner::harness::Log>>>));
    let settled_log = renderer_log.clone();
    let renderer = FakeRenderer::new(vec![
        PromptStep::Submit("/deploy".into()),
        PromptStep::Await(Box::pin(async move {
            let log = settled_log.lock().clone().expect("log");
            wait_for(|| log.lock().vercel.len() >= 2).await;
            None
        })),
    ]);
    *renderer_log.lock() = Some(renderer.log.clone());
    let handler = FakeHandler::new(|command| {
        assert_eq!(command.name, PromptCommandExtensionName::Deploy);
        ready(PromptCommandOutcome {
            message: Some("Deployed.".into()),
            tone: None,
            summary: None,
            effect: Some(SetupCommandEffect::Deployed),
            cancelled: false,
        })
    });
    let session = FakeSession::stub("session_test");
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.app_root = Some(APP_ROOT.into());
    options.prompt_command_handler = Some(handler);
    // The startup probe never resolves; only the post-deploy re-probe lands, which keeps the
    // push order deterministic.
    options.detect_project_identity = Some(Arc::new(Detector(move |_| {
        let probe = counted.fetch_add(1, Ordering::SeqCst) + 1;
        if probe == 1 {
            Box::pin(std::future::pending()) as RemoteFuture<'static, _>
        } else {
            Box::pin(std::future::ready(Some(identity())))
        }
    })));
    run(options).await.expect("run");

    assert_eq!(
        renderer.log.lock().vercel,
        vec![
            VercelStatusSnapshot::default(),
            VercelStatusSnapshot {
                identity: Some(identity()),
                model_team_slug: None,
            },
        ]
    );
    assert_eq!(probes.load(Ordering::SeqCst), 2);
}

async fn refreshes_agent_info_and_only_rebuilds_when_requested(reload: bool) {
    let eve = FakeEve::new();
    eve.runtime_artifacts(|_| revision("snapshot-a"));
    eve.info_always(|_| info_reply(weather_info()));
    let info_calls_at_prompt = Arc::new(Mutex::new(Vec::new()));
    let step = |text: Option<&'static str>| {
        let eve = eve.clone();
        let calls = info_calls_at_prompt.clone();
        PromptStep::Await(Box::pin(async move {
            calls.lock().push(eve.info_calls.load(Ordering::SeqCst));
            text.map(str::to_string)
        }))
    };
    let renderer = FakeRenderer::new(vec![
        step(Some("/deploy")),
        step(Some("/model")),
        step(None),
    ]);
    let handler = FakeHandler::new(move |command| {
        ready(if command.name == PromptCommandExtensionName::Model {
            PromptCommandOutcome {
                message: Some("Connected to AI Gateway.".into()),
                tone: None,
                summary: None,
                effect: Some(SetupCommandEffect::ModelAccessChanged {
                    reload,
                    model: None,
                }),
                cancelled: false,
            }
        } else {
            PromptCommandOutcome {
                message: Some("Deployed.".into()),
                tone: None,
                summary: None,
                effect: Some(SetupCommandEffect::Deployed),
                cancelled: false,
            }
        })
    });
    let session = FakeSession::stub("session_test");
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    options.app_root = Some(APP_ROOT.into());
    options.prompt_command_handler = Some(handler);
    options.detect_project_identity = Some(Arc::new(Detector(|_| {
        Box::pin(std::future::ready(None)) as RemoteFuture<'static, _>
    })));
    run(options).await.expect("run");

    assert_eq!(*info_calls_at_prompt.lock(), vec![1, 1, 2]);
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    let forced_rebuild = eve
        .requests_to("/eve/v1/dev/runtime-artifacts/rebuild")
        .iter()
        .any(|request| {
            matches!(request.method, adam_client::transport::Method::Post)
                && request.param("force").as_deref() == Some("1")
        });
    assert_eq!(forced_rebuild, reload);
}

/// "refreshes agent info and only rebuilds when requested (reload: %s)" (true)
#[tokio::test(start_paused = true)]
async fn refreshes_agent_info_and_only_rebuilds_when_requested_reload_true() {
    refreshes_agent_info_and_only_rebuilds_when_requested(true).await;
}

/// "refreshes agent info and only rebuilds when requested (reload: %s)" (false)
#[tokio::test(start_paused = true)]
async fn refreshes_agent_info_and_only_rebuilds_when_requested_reload_false() {
    refreshes_agent_info_and_only_rebuilds_when_requested(false).await;
}

/// "never pushes Vercel status for a remote --url session"
#[tokio::test(start_paused = true)]
async fn never_pushes_vercel_status_for_a_remote_url_session() {
    let eve = FakeEve::new();
    let renderer = FakeRenderer::new(Vec::new());
    let session = FakeSession::stub("session_test");
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.detect_project_identity = Some(Arc::new(Detector(|_| {
        Box::pin(std::future::ready(Some(identity()))) as RemoteFuture<'static, _>
    })));
    run(options).await.expect("run");
    settle().await;
    assert!(renderer.log.lock().vercel.is_empty());
}

// ---- EveTUIRunner boot setup detection --------------------------------------------------------

fn disconnected_gateway_info() -> Value {
    weather_info_with_model(json!({
        "id": "gpt-5",
        "routing": {"kind": "gateway", "target": "openai"},
        "endpoint": {"kind": "gateway", "connected": false},
    }))
}

async fn boot_runner(app_root: Option<&str>, issues: Vec<SetupIssue>) -> Vec<String> {
    let eve = FakeEve::new();
    let renderer = FakeRenderer::new(Vec::new());
    let session = FakeSession::yielding("session_test", Vec::new());
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.boot_detections = vec![FakeDetection::reporting(issues).boxed()];
    options.app_root = app_root.map(str::to_string);
    run(options).await.expect("run");
    renderer.log.lock().warnings.clone()
}

/// "surfaces detected issues as the attention line at boot"
#[tokio::test(start_paused = true)]
async fn surfaces_detected_issues_as_the_attention_line_at_boot() {
    let warnings = boot_runner(
        Some(APP_ROOT),
        vec![SetupIssue::attention("AI Gateway credentials", "/model")],
    )
    .await;
    assert_eq!(
        warnings,
        vec!["1 setup issue: AI Gateway credentials · /model"]
    );
}

/// "stays quiet without a local setup context, even with issues"
#[tokio::test(start_paused = true)]
async fn stays_quiet_without_a_local_setup_context_even_with_issues() {
    let warnings = boot_runner(
        None,
        vec![SetupIssue::attention("AI Gateway credentials", "/model")],
    )
    .await;
    assert!(warnings.is_empty());
}

/// "stays quiet when detection finds nothing"
#[tokio::test(start_paused = true)]
async fn stays_quiet_when_detection_finds_nothing() {
    let warnings = boot_runner(Some(APP_ROOT), Vec::new()).await;
    assert!(warnings.is_empty());
}

/// "clears a startup warning when a later agent-info probe reports connected OAuth"
#[tokio::test(start_paused = true)]
async fn clears_a_startup_warning_when_a_later_agent_info_probe_reports_connected_oauth() {
    let eve = FakeEve::new();
    eve.runtime_artifacts(|_| revision("snapshot-a"));
    // eve's `new Error("server not ready")` is not retryable; an unparseable payload is adam's
    // non-retryable inspection failure.
    eve.info_once(|_| ready(Reply::Json(200, json!({"not": "info"}))));
    let connected = weather_info_with_model(json!({
        "id": "gpt-5",
        "routing": {"kind": "gateway", "target": "openai"},
        "endpoint": {"kind": "gateway", "connected": true, "credential": "oauth", "team": "alice"},
    }));
    eve.info_always(move |_| info_reply(connected.clone()));
    let detection = FakeDetection::new(|info| {
        ready(if info.is_none() {
            vec![SetupIssue::attention("connect a model", "/login")]
        } else {
            Vec::new()
        })
    });
    let log_slot = Arc::new(Mutex::new(None::<Arc<Mutex<crate::runner::harness::Log>>>));
    let slot = log_slot.clone();
    let renderer = FakeRenderer::new(vec![PromptStep::Await(Box::pin(async move {
        let log = slot.lock().clone().expect("log");
        wait_for(|| log.lock().warning_clears > 0).await;
        None
    }))]);
    *log_slot.lock() = Some(renderer.log.clone());
    let session = FakeSession::stub("session_test");
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    options.app_root = Some(APP_ROOT.into());
    options.boot_detections = vec![detection.boxed()];
    options.detect_project_identity = Some(Arc::new(Detector(|_| {
        Box::pin(std::future::ready(None)) as RemoteFuture<'static, _>
    })));
    run(options).await.expect("run");

    let log = renderer.log.lock();
    assert_eq!(
        log.warnings,
        vec!["1 setup issue: connect a model · /login"]
    );
    assert!(log.warning_clears > 0);
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    let last = detection.calls.lock().last().cloned().flatten();
    assert_eq!(
        last.and_then(|info| info.endpoint),
        Some(ModelEndpoint::Gateway {
            connected: true,
            credential: GatewayCredential::OAuth,
        })
    );
}

/// "does not auto-open /model outside the prefilled onboarding launch"
#[tokio::test(start_paused = true)]
async fn does_not_auto_open_model_outside_the_prefilled_onboarding_launch() {
    let eve = FakeEve::new();
    let handler = FakeHandler::new(|_| ready(outcome("/model dismissed.")));
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    let session = FakeSession::yielding("session_test", Vec::new());
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.app_root = Some(APP_ROOT.into());
    options.boot_detections = vec![
        FakeDetection::reporting(vec![SetupIssue::attention(
            "model provider not linked",
            "/model",
        )])
        .boxed(),
    ];
    options.prompt_command_handler = Some(handler.clone());
    run(options).await.expect("run");
    assert!(handler.handled.lock().is_empty());
}

/// "keeps a prefilled /model editable without a local app root"
#[tokio::test(start_paused = true)]
async fn keeps_a_prefilled_model_editable_without_a_local_app_root() {
    let eve = FakeEve::new();
    let handler = FakeHandler::new(|_| ready(outcome("/model dismissed.")));
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    let session = FakeSession::yielding("session_test", Vec::new());
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.initial_input = Some("/model".into());
    options.prompt_command_handler = Some(handler.clone());
    run(options).await.expect("run");
    assert_eq!(
        renderer.log.lock().prompt_reads[0].initial_draft.as_deref(),
        Some("/model")
    );
    assert!(handler.handled.lock().is_empty());
}

/// eve's `providerSetupRefreshRunner`: onboarding whose login settles a connected model, over
/// an agent whose first inspection is disconnected and whose refresh is `refresh_info`.
struct ProviderSetup {
    eve: Arc<FakeEve>,
    renderer: Arc<FakeRenderer>,
    options: crate::runner::RunnerOptions,
}

fn provider_setup_refresh_runner(
    refresh_info: impl FnMut(&crate::runner::harness::Recorded) -> crate::runner::harness::BoxFut<Reply>
    + Send
    + 'static,
    detections: Option<Vec<Box<dyn crate::setup_issues::BootDetection>>>,
    renderer: Arc<FakeRenderer>,
    env: Arc<StubEnv>,
) -> ProviderSetup {
    let eve = FakeEve::new();
    eve.info_once(|_| info_reply(disconnected_gateway_info()));
    eve.info_once(refresh_info);
    let renderer = renderer.with_setup(FakeSetupFlow::new());
    let handler = FakeHandler::new(|command| {
        ready(if command.name == PromptCommandExtensionName::Login {
            PromptCommandOutcome {
                message: Some("AI Gateway via API key selected.".into()),
                tone: None,
                summary: None,
                effect: Some(SetupCommandEffect::ModelAccessChanged {
                    reload: false,
                    model: Some(ModelAccessModel {
                        id: Some("gpt-5".into()),
                        routing: Some(json!({"kind": "gateway", "target": "openai"})),
                        endpoint: Some(
                            json!({"kind": "gateway", "connected": true, "credential": "api-key"}),
                        ),
                    }),
                }),
                cancelled: false,
            }
        } else {
            outcome("/add dismissed.")
        })
    });
    let session = FakeSession::stub("session_test");
    let mut options = options(&renderer, eve.source(Some(&session), true), "Weather Agent");
    options.server_url = Some(HOST.into());
    options.app_root = Some(APP_ROOT.into());
    options.onboard = true;
    options.boot_detections = detections.unwrap_or_else(|| {
        vec![
            FakeDetection::reporting(vec![SetupIssue::attention(
                "model provider not linked",
                "/model",
            )])
            .boxed(),
        ]
    });
    options.detect_project_identity = Some(Arc::new(Detector(|_| {
        Box::pin(std::future::ready(None)) as RemoteFuture<'static, _>
    })));
    options.vercel_auth_status = Some(Arc::new(|_, _| {
        Box::pin(std::future::ready(Ok(
            crate::runner::VercelAuthStatus::Authenticated,
        )))
    }));
    options.prompt_command_handler = Some(handler);
    options.ambient = ambient(env);
    ProviderSetup {
        eve,
        renderer,
        options,
    }
}

/// "releases the composer while /info is still pending and ignores its result after exit"
#[tokio::test(start_paused = true)]
async fn releases_the_composer_while_info_is_still_pending_and_ignores_its_result_after_exit() {
    let refreshed = Deferred::<()>::new();
    let released = refreshed.clone();
    let setup = provider_setup_refresh_runner(
        move |_| {
            let released = released.clone();
            Box::pin(async move {
                released.wait().await;
                Reply::Json(200, weather_info())
            })
        },
        Some(Vec::new()),
        FakeRenderer::new(Vec::new()),
        Arc::default(),
    );
    let ProviderSetup {
        eve,
        renderer,
        options,
    } = setup;
    run(options).await.expect("run");

    {
        let log = renderer.log.lock();
        assert_eq!(log.prompt_reads.len(), 1);
        assert!(log.results.is_empty());
        assert!(log.warnings.is_empty());
        assert_eq!(log.phases.last(), Some(&None));
    }
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    let paints = renderer.log.lock().headers.len();
    refreshed.resolve(());
    settle().await;
    assert_eq!(renderer.log.lock().headers.len(), paints);
}

/// "sends the first message while post-login info is pending"
#[tokio::test(start_paused = true)]
async fn sends_the_first_message_while_post_login_info_is_pending() {
    let eve = FakeEve::new();
    eve.runtime_artifacts(|_| revision("snapshot-a"));
    eve.info_once(|_| info_reply(disconnected_gateway_info()));
    let refreshed = Deferred::<()>::new();
    let released = refreshed.clone();
    eve.info_always(move |_| {
        let released = released.clone();
        Box::pin(async move {
            released.wait().await;
            Reply::Json(200, weather_info())
        })
    });
    let session = FakeSession::yielding("session_test", Vec::new());
    let handler = FakeHandler::new(|_| {
        ready(PromptCommandOutcome {
            message: Some("Connected.".into()),
            tone: None,
            summary: None,
            effect: Some(SetupCommandEffect::ModelAccessChanged {
                reload: false,
                model: Some(ModelAccessModel {
                    id: Some("gpt-5".into()),
                    routing: Some(json!({"kind": "gateway", "target": "openai"})),
                    endpoint: Some(
                        json!({"kind": "gateway", "connected": true, "credential": "oauth", "team": "alice"}),
                    ),
                }),
            }),
            cancelled: false,
        })
    });
    let renderer = FakeRenderer::submitting(&["Hello"]).with_setup(FakeSetupFlow::new());
    let mut options = options(&renderer, eve.source(Some(&session), true), "Weather Agent");
    options.server_url = Some(HOST.into());
    options.app_root = Some(APP_ROOT.into());
    options.onboard = true;
    options.prompt_command_handler = Some(handler);
    options.detect_project_identity = Some(Arc::new(Detector(|_| {
        Box::pin(std::future::ready(None)) as RemoteFuture<'static, _>
    })));
    let running = tokio::spawn(run(options));
    wait_for(|| !session.sends.lock().is_empty()).await;
    refreshed.resolve(());
    running.await.expect("joins").expect("run");
}

/// "releases the composer without waiting on unrelated setup diagnostics"
#[tokio::test(start_paused = true)]
async fn releases_the_composer_without_waiting_on_unrelated_setup_diagnostics() {
    let diagnostics = Deferred::<()>::new();
    let released = diagnostics.clone();
    let detection = FakeDetection::new(move |_| {
        let released = released.clone();
        Box::pin(async move {
            released.wait().await;
            Vec::new()
        })
    });
    let setup = provider_setup_refresh_runner(
        |_| info_reply(weather_info()),
        Some(vec![detection.boxed()]),
        FakeRenderer::new(Vec::new()),
        Arc::default(),
    );
    let renderer = setup.renderer.clone();
    let running = tokio::spawn(run(setup.options));
    wait_for(|| renderer.log.lock().prompt_reads.len() == 1).await;
    assert_eq!(detection.calls.lock().len(), 1);
    diagnostics.resolve(());
    running.await.expect("joins").expect("run");
}

fn provider_not_linked(info: Option<&crate::setup_issues::AgentModelSnapshot>) -> Vec<SetupIssue> {
    match info.and_then(|info| info.endpoint) {
        Some(ModelEndpoint::Gateway {
            connected: false, ..
        }) => vec![SetupIssue::attention("model provider not linked", "/model")],
        _ => Vec::new(),
    }
}

/// "normalizes a committed local key after automatic provider setup"
#[tokio::test(start_paused = true)]
async fn normalizes_a_committed_local_key_after_automatic_provider_setup() {
    let env = Arc::new(StubEnv::default());
    let committed = env.clone();
    let detection = FakeDetection::new(|info| ready(provider_not_linked(info)));
    let setup = provider_setup_refresh_runner(
        move |_| {
            committed.set("AI_GATEWAY_API_KEY", "test-key");
            info_reply(disconnected_gateway_info())
        },
        Some(vec![detection.boxed()]),
        FakeRenderer::new(Vec::new()),
        env,
    );
    let ProviderSetup {
        eve,
        renderer,
        options,
    } = setup;
    run(options).await.expect("run");
    wait_for(|| renderer.log.lock().warning_clears > 0).await;

    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    let connected_key = ModelEndpoint::Gateway {
        connected: true,
        credential: GatewayCredential::ApiKey,
    };
    assert_eq!(
        detection
            .calls
            .lock()
            .last()
            .cloned()
            .flatten()
            .and_then(|info| info.endpoint),
        Some(connected_key)
    );
    let endpoints: Vec<Option<Value>> = renderer
        .log
        .lock()
        .headers
        .iter()
        .map(|header| {
            header
                .info
                .as_ref()
                .and_then(|info| info.agent.model.endpoint.clone())
        })
        .collect();
    assert_eq!(
        endpoints,
        vec![Some(
            json!({"kind": "gateway", "connected": true, "credential": "api-key"})
        )]
    );
}

/// "drops stale disconnected evidence when the post-setup info refresh fails"
#[tokio::test(start_paused = true)]
async fn drops_stale_disconnected_evidence_when_the_post_setup_info_refresh_fails() {
    let detection = FakeDetection::new(|info| ready(provider_not_linked(info)));
    let setup = provider_setup_refresh_runner(
        |_| ready(Reply::status(401, "info unavailable")),
        Some(vec![detection.boxed()]),
        FakeRenderer::new(Vec::new()),
        Arc::default(),
    );
    let ProviderSetup {
        eve,
        renderer,
        options,
    } = setup;
    run(options).await.expect("run");
    wait_for(|| renderer.log.lock().warning_clears > 0).await;

    let log = renderer.log.lock();
    assert!(log.results.is_empty());
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    assert!(detection.calls.lock().is_empty());
    let endpoint = log
        .headers
        .last()
        .and_then(|header| header.info.as_ref())
        .and_then(|info| info.agent.model.endpoint.clone())
        .expect("an endpoint");
    assert_eq!(endpoint["kind"], json!("gateway"));
    assert_eq!(endpoint["connected"], json!(true));
}
