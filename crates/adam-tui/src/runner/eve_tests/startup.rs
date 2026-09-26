//! 1:1 ports of eve's `runner.test.ts` startup cases (`EveTUIRunner agent header`,
//! `development session continuity`, `initial input`), driven through
//! [`crate::runner::harness`] with tokio's paused clock as eve's fake timers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::runner::harness::{
    Deferred, FakeEve, FakeHandler, FakeRenderer, FakeSession, FakeSetupFlow, FakeStartup, HOST,
    PromptStep, Reply, info_reply, never, options, ready, revision, run, settle, wait_for,
    weather_info, weather_info_with_model,
};
use crate::runner::{BootProgressEvent, ResultTone};

fn waiting() -> Value {
    json!({"type": "session.waiting"})
}

fn sonnet_info() -> Value {
    weather_info_with_model(json!({
        "id": "anthropic/claude-sonnet-5",
        "routing": {"kind": "gateway", "target": "anthropic"},
    }))
}

fn model_id(header: &crate::runner::AgentTUIAgentHeader) -> Option<String> {
    header
        .info
        .as_ref()
        .and_then(|info| info.agent.model.id.clone())
}

// ---- EveTUIRunner agent header ----------------------------------------------------------------

/// "opens the prompt after two seconds when startup inspection stalls"
#[tokio::test(start_paused = true)]
async fn opens_the_prompt_after_two_seconds_when_startup_inspection_stalls() {
    let eve = FakeEve::new();
    eve.info_always(|_| never());
    let session = FakeSession::stub("session_test");
    let renderer = FakeRenderer::new(Vec::new());
    let mut options = options(&renderer, eve.source(Some(&session), false), "eve");
    options.server_url = Some(HOST.into());
    let run = tokio::spawn(run(options));
    tokio::time::advance(Duration::from_millis(1999)).await;
    settle().await;
    assert!(renderer.log.lock().prompt_reads.is_empty());
    tokio::time::advance(Duration::from_millis(1)).await;
    run.await.expect("joins").expect("run");
    assert!(!renderer.log.lock().prompt_reads.is_empty());
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 1);
}

/// "reports the paint boundary before rendering the startup header"
#[tokio::test(start_paused = true)]
async fn reports_the_paint_boundary_before_rendering_the_startup_header() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let session = FakeSession::stub("session_test");
    let renderer = FakeRenderer::new(Vec::new());
    let log = renderer.log.clone();
    let mut options = options(&renderer, eve.source(Some(&session), false), "eve");
    options.server_url = Some(HOST.into());
    options.on_boot_progress = Some(Arc::new(move |event| {
        let name = match event {
            BootProgressEvent::PhaseStarted(_) => "phase-started",
            BootProgressEvent::PhaseFinished { .. } => "phase-finished",
            BootProgressEvent::BeforeFirstPaint => "before-first-paint",
        };
        log.lock().calls.push(name.to_string());
    }));
    run(options).await.expect("run");

    let order: Vec<String> = renderer
        .log
        .lock()
        .calls
        .iter()
        .filter(|call| !call.starts_with("read_prompt") && *call != "shutdown")
        .map(|call| {
            if call == "render_agent_header" {
                "render".to_string()
            } else {
                call.clone()
            }
        })
        .collect();
    assert_eq!(
        order,
        vec![
            "phase-started",
            "phase-finished",
            "before-first-paint",
            "render"
        ]
    );
}

/// "fetches agent info and renders the startup header"
#[tokio::test(start_paused = true)]
async fn fetches_agent_info_and_renders_the_startup_header() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let session = FakeSession::stub("session_test");
    let renderer = FakeRenderer::new(Vec::new());
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    run(options).await.expect("run");

    let log = renderer.log.lock();
    assert_eq!(log.headers.len(), 1);
    assert_eq!(log.headers[0].name, "Weather Agent");
    assert_eq!(log.headers[0].server_url, HOST);
    assert_eq!(model_id(&log.headers[0]).as_deref(), Some("gpt-5"));
    assert_eq!(
        log.headers[0]
            .info
            .as_ref()
            .map(|info| info.agent.name.clone()),
        Some("Weather Agent".to_string())
    );
    assert!(!log.prompt_reads.is_empty());
}

/// "still renders a header when info cannot be fetched"
#[tokio::test(start_paused = true)]
async fn still_renders_a_header_when_info_cannot_be_fetched() {
    let eve = FakeEve::new();
    eve.info_always(|_| ready(Reply::status(401, "unauthorized")));
    let session = FakeSession::stub("session_test");
    let renderer = FakeRenderer::new(Vec::new());
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    run(options).await.expect("run");

    let log = renderer.log.lock();
    assert_eq!(log.headers.len(), 1);
    assert!(log.headers[0].info.is_none());
    assert_eq!(log.headers[0].name, "Weather Agent");
}

/// "retries a transient info failure before rendering the startup header"
#[tokio::test(start_paused = true)]
async fn retries_a_transient_info_failure_before_rendering_the_startup_header() {
    let eve = FakeEve::new();
    eve.info_once(|_| ready(Reply::status(500, "Runner did not become ready in time")));
    eve.info_once(|_| info_reply(weather_info()));
    let session = FakeSession::stub("session_test");
    let renderer = FakeRenderer::new(Vec::new());
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    let run = tokio::spawn(run(options));
    settle().await;
    tokio::time::advance(Duration::from_millis(100)).await;
    run.await.expect("joins").expect("run");

    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    let log = renderer.log.lock();
    assert_eq!(log.headers.len(), 1);
    assert_eq!(log.headers[0].name, "Weather Agent");
    assert_eq!(model_id(&log.headers[0]).as_deref(), Some("gpt-5"));
}

/// "refreshes the agent header when a dev artifact refresh changes the model"
#[tokio::test(start_paused = true)]
async fn refreshes_the_agent_header_when_a_dev_artifact_refresh_changes_the_model() {
    let eve = FakeEve::new();
    eve.info_once(|_| info_reply(weather_info()));
    eve.info_once(|_| info_reply(sonnet_info()));
    let renderer = FakeRenderer::submitting(&["first", "second"]);
    let log = renderer.log.clone();
    // eve's `prompts.length >= 2 ? "snapshot-a" : "snapshot-b"`, counted from prompt reads.
    eve.runtime_artifacts(move |_| {
        let remaining = 3usize.saturating_sub(log.lock().prompt_reads.len());
        revision(if remaining >= 2 {
            "snapshot-a"
        } else {
            "snapshot-b"
        })
    });
    let session = FakeSession::yielding("session_test", vec![waiting()]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    run(options).await.expect("run");
    settle().await;

    let log = renderer.log.lock();
    assert_eq!(log.headers.len(), 2);
    assert_eq!(model_id(&log.headers[0]).as_deref(), Some("gpt-5"));
    assert_eq!(
        model_id(&log.headers[1]).as_deref(),
        Some("anthropic/claude-sonnet-5")
    );
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 2);
    assert_eq!(session.sends.lock().len(), 2);
}

/// "retries a transient info failure while refreshing the agent header"
#[tokio::test(start_paused = true)]
async fn retries_a_transient_info_failure_while_refreshing_the_agent_header() {
    let eve = FakeEve::new();
    eve.info_once(|_| info_reply(weather_info()));
    eve.info_once(|_| ready(Reply::status(500, "Runner did not become ready in time")));
    eve.info_once(|_| info_reply(sonnet_info()));
    let revisions = Arc::new(Mutex::new(vec!["snapshot-a", "snapshot-b"]));
    let fetches = Arc::new(AtomicUsize::new(0));
    let counted = fetches.clone();
    eve.runtime_artifacts(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        let mut revisions = revisions.lock();
        let next = if revisions.is_empty() {
            "snapshot-b"
        } else {
            revisions.remove(0)
        };
        revision(next)
    });
    let prompt = Deferred::<Option<String>>::new();
    let renderer = FakeRenderer::new(vec![PromptStep::Await(prompt.wait())]);
    let session = FakeSession::yielding("session_test", vec![waiting()]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    let run = tokio::spawn(run(options));
    settle().await;
    tokio::time::advance(Duration::ZERO).await;
    assert_eq!(renderer.log.lock().headers.len(), 1);
    assert_eq!(fetches.load(Ordering::SeqCst), 1);

    tokio::time::advance(Duration::from_millis(500)).await;
    settle().await;
    tokio::time::advance(Duration::from_millis(100)).await;
    settle().await;

    {
        let log = renderer.log.lock();
        assert_eq!(log.headers.len(), 2);
        assert_eq!(
            model_id(&log.headers[1]).as_deref(),
            Some("anthropic/claude-sonnet-5")
        );
    }
    assert_eq!(eve.info_calls.load(Ordering::SeqCst), 3);
    assert!(session.sends.lock().is_empty());

    prompt.resolve(None);
    run.await.expect("joins").expect("run");
}

/// "waits for an in-flight idle refresh before sending a prompt"
#[tokio::test(start_paused = true)]
async fn waits_for_an_in_flight_idle_refresh_before_sending_a_prompt() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let revision_response = Deferred::<()>::new();
    let released = revision_response.clone();
    eve.runtime_artifacts(move |_| {
        let released = released.clone();
        Box::pin(async move {
            released.wait().await;
            Reply::Json(200, json!({"revision": "snapshot-a"}))
        })
    });
    let session = FakeSession::yielding("session_test", vec![waiting()]);
    let prompt = Deferred::<Option<String>>::new();
    let renderer = FakeRenderer::new(vec![PromptStep::Await(prompt.wait())]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    let run = tokio::spawn(run(options));
    settle().await;
    prompt.resolve(Some("hello".into()));
    settle().await;

    assert!(session.sends.lock().is_empty());

    revision_response.resolve(());
    run.await.expect("joins").expect("run");
    assert_eq!(session.sends.lock().len(), 1);
}

// ---- EveTUIRunner development session continuity ----------------------------------------------

/// "keeps the REPL session when HMR publishes a new runtime revision"
#[tokio::test(start_paused = true)]
async fn keeps_the_repl_session_when_hmr_publishes_a_new_runtime_revision() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let revisions = ["revision-a", "revision-a", "revision-b", "revision-b"];
    let next = Arc::new(AtomicUsize::new(0));
    eve.runtime_artifacts(move |_| {
        let index = next.fetch_add(1, Ordering::SeqCst).min(revisions.len() - 1);
        revision(revisions[index])
    });
    let session = FakeSession::yielding("session-1", vec![waiting()]);
    let renderer = FakeRenderer::submitting(&["first", "second"]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.server_url = Some(HOST.into());
    run(options).await.expect("run");

    assert_eq!(eve.creates.load(Ordering::SeqCst), 0);
    let posts: Vec<String> = eve
        .requests
        .lock()
        .iter()
        .filter(|request| {
            matches!(request.method, adam_client::transport::Method::Post)
                && request.path.starts_with("/eve/v1/session")
        })
        .map(|request| request.path.clone())
        .collect();
    assert_eq!(
        posts,
        vec!["/eve/v1/session/session-1", "/eve/v1/session/session-1"]
    );
}

// ---- EveTUIRunner initial input ---------------------------------------------------------------

/// "uses the startup draft captured after the agent info probe"
#[tokio::test(start_paused = true)]
async fn uses_the_startup_draft_captured_after_the_agent_info_probe() {
    let eve = FakeEve::new();
    let info = Deferred::<()>::new();
    let released = info.clone();
    eve.info_always(move |_| {
        let released = released.clone();
        Box::pin(async move {
            released.wait().await;
            Reply::Json(200, weather_info())
        })
    });
    let startup = FakeStartup::new("typed while loading", None);
    let renderer = FakeRenderer::new(Vec::new());
    let session = FakeSession::stub("session_test");
    let mut options = options(&renderer, eve.source(Some(&session), false), "eve");
    options.server_url = Some(HOST.into());
    options.startup = Some(startup.clone());
    let run = tokio::spawn(run(options));
    settle().await;
    assert_eq!(startup.finishes.load(Ordering::SeqCst), 0);
    info.resolve(());
    run.await.expect("joins").expect("run");

    assert_eq!(startup.finishes.load(Ordering::SeqCst), 1);
    assert_eq!(
        renderer.log.lock().prompt_reads[0].initial_draft.as_deref(),
        Some("typed while loading")
    );
}

async fn keeps_startup_input_through_login(cancelled: bool) {
    let eve = FakeEve::new();
    let login = Deferred::<()>::new();
    let startup = FakeStartup::new("still editing", Some("Hello Alice"));
    let released = login.clone();
    let handler = FakeHandler::new(move |_| {
        let released = released.clone();
        Box::pin(async move {
            released.wait().await;
            if cancelled {
                crate::prompt_command_handler::PromptCommandOutcome {
                    message: Some("Connect a model with /login when you’re ready.".into()),
                    tone: None,
                    summary: None,
                    effect: None,
                    cancelled: true,
                }
            } else {
                crate::prompt_command_handler::PromptCommandOutcome {
                    message: Some("Could not connect. Retry with /login.".into()),
                    tone: Some(crate::prompt_command_handler::PromptCommandTone::Error),
                    summary: None,
                    effect: None,
                    cancelled: false,
                }
            }
        })
    });
    let session = FakeSession::stub("session_test");
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    let mut options = options(&renderer, eve.source(Some(&session), false), "eve");
    options.startup = Some(startup.clone());
    options.app_root = Some("/tmp/agent".into());
    options.onboard = true;
    options.prompt_command_handler = Some(handler.clone());
    let run = tokio::spawn(run(options));
    wait_for(|| handler.handled.lock().len() == 1).await;
    assert_eq!(startup.finishes.load(Ordering::SeqCst), 0);
    login.resolve(());
    run.await.expect("joins").expect("run");

    assert_eq!(startup.finishes.load(Ordering::SeqCst), 1);
    assert!(session.sends.lock().is_empty());
    let log = renderer.log.lock();
    assert_eq!(
        log.prompt_reads[0].initial_draft.as_deref(),
        Some("Hello Alice\n\nstill editing")
    );
    assert!(log.invocations.is_empty());
    let expected = if cancelled {
        (
            "Connect a model with /login when you’re ready.".to_string(),
            ResultTone::Neutral,
        )
    } else {
        (
            "Could not connect. Retry with /login.".to_string(),
            ResultTone::Error,
        )
    };
    assert_eq!(log.results, vec![expected]);
}

/// "keeps startup input through login and restores queued messages on %s" (cancelled)
#[tokio::test(start_paused = true)]
async fn keeps_startup_input_through_login_and_restores_queued_messages_on_cancelled() {
    keeps_startup_input_through_login(true).await;
}

/// "keeps startup input through login and restores queued messages on %s" (error)
#[tokio::test(start_paused = true)]
async fn keeps_startup_input_through_login_and_restores_queued_messages_on_error() {
    keeps_startup_input_through_login(false).await;
}

/// "sends startup messages queued while the agent builds"
#[tokio::test(start_paused = true)]
async fn sends_startup_messages_queued_while_the_agent_builds() {
    let eve = FakeEve::new();
    eve.info_always(|_| info_reply(weather_info()));
    let session = FakeSession::yielding("session_test", vec![waiting()]);
    let startup = FakeStartup::new("still editing", Some("first message\n\nsecond message"));
    let renderer = FakeRenderer::new(Vec::new());
    let mut options = options(&renderer, eve.source(Some(&session), false), "eve");
    options.server_url = Some(HOST.into());
    options.startup = Some(startup);
    run(options).await.expect("run");

    assert_eq!(
        session.sent_messages(),
        vec!["first message\n\nsecond message"]
    );
    assert_eq!(session.sends.lock()[0]["turnPolicy"], json!("queue"));
    assert_eq!(
        renderer.log.lock().prompt_reads[0].initial_draft.as_deref(),
        Some("still editing")
    );
}

/// "seeds only the first prompt's editable buffer with --input text"
#[tokio::test(start_paused = true)]
async fn seeds_only_the_first_prompts_editable_buffer_with_input_text() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", vec![waiting()]);
    let renderer = FakeRenderer::submitting(&["edited and sent"]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.initial_input = Some("draft me".into());
    run(options).await.expect("run");

    let log = renderer.log.lock();
    assert_eq!(
        log.prompt_reads[0].initial_draft.as_deref(),
        Some("draft me")
    );
    assert_eq!(log.prompt_reads[1].initial_draft, None);
    // The seed is a draft, not an auto-submit: the turn carries the text the user sent.
    assert_eq!(session.sent_messages(), vec!["edited and sent"]);
    assert_eq!(session.sends.lock()[0]["turnPolicy"], json!("queue"));
}
