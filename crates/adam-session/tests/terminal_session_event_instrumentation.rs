//! Out-of-turn terminal events route through the installed session instrumentation
//! (`execution/terminal-session-event.ts`): eve's `emitTerminalSessionEvent` binds
//! `bindSessionInstrumentation({ agentName: bundle.turnAgent.id, ctx, rootSessionId, sessionId })`,
//! hands the event to `createHandleEvent({ handleEvent, turnId })` inside the session's context,
//! and flushes afterwards.
//!
//! This is its own test binary because the installer seam is process-global.

#[path = "support/mod.rs"]
mod support;

#[path = "terminal_session_event_instrumentation/stream_close.rs"]
mod stream_close;

#[path = "terminal_session_event_instrumentation/callback_context.rs"]
mod callback_context;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::ContextReaderExt;
use adam_context::keys::{PARENT_SESSION_KEY, SESSION_ID_KEY};
use adam_harness::types::HandleEventFn;
use adam_protocol::{JsonObject, SessionParent, SessionTurn};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_session::session::instrumentation::{
    BindTerminalSessionEventInput, BoundTerminalSessionEvent, SessionInstrumentationInstaller,
};
use adam_session::terminal_session_event::{
    emit_terminal_session_completion, emit_terminal_session_failure,
};
use parking_lot::Mutex;
use serde_json::json;

/// Serializes the tests: the installer is process-global.
static INSTALLER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone, Debug, PartialEq)]
struct BindCall {
    agent_name: String,
    root_session_id: String,
    session_id: String,
    turn_id: Option<String>,
}

/// An event type the wrapper saw, and the ambient session id while it ran.
type WrappedEvent = (String, Option<String>);

/// Records every terminal binding, the event types its wrapper saw (and whether the session's
/// context was ambient while it ran), and every flush.
#[derive(Default)]
struct RecordingInstaller {
    binds: Mutex<Vec<BindCall>>,
    wrapped: Arc<Mutex<Vec<WrappedEvent>>>,
    flushes: Arc<AtomicUsize>,
}

impl SessionInstrumentationInstaller for RecordingInstaller {
    fn bind<'a>(
        &'a self,
        _input: adam_session::session::instrumentation::BindSessionInstrumentationInput<'a>,
    ) -> adam_definitions::BoxFuture<'a, adam_session::BoundSessionInstrumentation> {
        Box::pin(async { Default::default() })
    }

    fn bind_terminal_session_event(
        &self,
        input: BindTerminalSessionEventInput<'_>,
    ) -> Option<BoundTerminalSessionEvent> {
        self.binds.lock().push(BindCall {
            agent_name: input.agent_name.to_string(),
            root_session_id: input.root_session_id.to_string(),
            session_id: input.session_id.to_string(),
            turn_id: input.turn_id.map(str::to_string),
        });
        let inner = input.handle_event;
        let wrapped = self.wrapped.clone();
        let handle_event: HandleEventFn = Arc::new(move |event, messages| {
            // eve runs the wrapped handler inside `contextStorage.run(ctx, ...)`.
            let ambient_session = adam_context::current_context()
                .and_then(|ctx| ctx.lock().get(&SESSION_ID_KEY).cloned());
            wrapped
                .lock()
                .push((event.event_type().to_string(), ambient_session));
            inner(event, messages)
        });
        let flushes = self.flushes.clone();
        Some(BoundTerminalSessionEvent {
            handle_event,
            flush: Arc::new(move || {
                flushes.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            }),
        })
    }
}

async fn serialized_context(parent: Option<SessionParent>) -> (JsonObject, String) {
    support::bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
    let agent_name = bundle.turn_agent().id;
    let mut context = adam_context::ContextContainer::new();
    context.set(&BUNDLE_KEY, bundle);
    context.set(&SESSION_ID_KEY, "child-session".to_string());
    if let Some(parent) = parent {
        context.set(&PARENT_SESSION_KEY, parent);
    }
    (
        adam_context::serialize_context(&context).expect("serializes the context"),
        agent_name,
    )
}

async fn stream_event_types(engine: &adam_workflow::Engine, run_id: &str) -> Vec<String> {
    engine
        .store()
        .stream_chunks(run_id, "default", 0, 100)
        .await
        .map(|page| {
            page.chunks
                .iter()
                .filter_map(|chunk| serde_json::from_slice::<serde_json::Value>(chunk).ok())
                .filter_map(|event| event.get("type")?.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn a_terminal_failure_is_handled_by_the_installed_instrumentation_and_flushed() {
    let _guard = INSTALLER_LOCK.lock().await;
    let parent = SessionParent {
        call_id: "call-1".into(),
        root_session_id: "root-session".into(),
        session_id: "parent-session".into(),
        turn: SessionTurn {
            id: "parent-turn".into(),
            sequence: 1,
        },
    };
    let (context, agent_name) = serialized_context(Some(parent)).await;
    let installer = Arc::new(RecordingInstaller::default());
    adam_session::install_session_instrumentation(installer.clone());

    let (engine, outcome) = support::run_ctx("terminal-failure-instrumented", move |ctx| {
        let context = context.clone();
        async move {
            let writable = ctx.writable(None);
            emit_terminal_session_failure(
                &ctx,
                &context,
                &writable,
                &json!({ "name": "Error", "message": "workflow loop threw" }),
                Some("turn-7"),
            )
            .await
            .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::Value::Null)
        }
    })
    .await;
    adam_session::reset_session_instrumentation();
    outcome.expect("the terminal failure step completes");

    assert_eq!(
        installer.binds.lock().clone(),
        vec![BindCall {
            agent_name,
            root_session_id: "root-session".into(),
            session_id: "child-session".into(),
            turn_id: Some("turn-7".into()),
        }]
    );
    assert_eq!(
        installer.wrapped.lock().clone(),
        vec![(
            "session.failed".to_string(),
            Some("child-session".to_string())
        )],
        "the event passes through the instrumentation wrapper inside the session's context"
    );
    assert_eq!(installer.flushes.load(Ordering::SeqCst), 1);
    // The wrapped handler is still the one that writes the durable stream.
    assert_eq!(
        stream_event_types(&engine, "terminal-failure-instrumented").await,
        vec!["session.failed".to_string()]
    );
}

#[tokio::test]
async fn a_terminal_completion_is_handled_by_the_installed_instrumentation_and_flushed() {
    let _guard = INSTALLER_LOCK.lock().await;
    let (context, agent_name) = serialized_context(None).await;
    let installer = Arc::new(RecordingInstaller::default());
    adam_session::install_session_instrumentation(installer.clone());

    let (engine, outcome) = support::run_ctx("terminal-completion-instrumented", move |ctx| {
        let context = context.clone();
        async move {
            let writable = ctx.writable(None);
            emit_terminal_session_completion(&ctx, &context, &writable)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::Value::Null)
        }
    })
    .await;
    adam_session::reset_session_instrumentation();
    outcome.expect("the terminal completion step completes");

    // Without a parent the session is its own root.
    assert_eq!(
        installer.binds.lock().clone(),
        vec![BindCall {
            agent_name,
            root_session_id: "child-session".into(),
            session_id: "child-session".into(),
            turn_id: None,
        }]
    );
    assert_eq!(
        installer.wrapped.lock().clone(),
        vec![(
            "session.completed".to_string(),
            Some("child-session".to_string())
        )]
    );
    assert_eq!(installer.flushes.load(Ordering::SeqCst), 1);
    assert_eq!(
        stream_event_types(&engine, "terminal-completion-instrumented").await,
        vec!["session.completed".to_string()]
    );
}
