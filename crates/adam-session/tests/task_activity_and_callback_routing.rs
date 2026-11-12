//! `execution/session/turn-step.test.ts`: "projects inherited task tool activity while routing
//! HITL only to the parent callback".
//!
//! The event sink (`adam-session/src/session/event_sink.rs`) already runs both concerns
//! unconditionally for every event: `forward_task_event_to_session_callback` (suppressing a
//! forwarded event from the local channel adapter and its own stream) and
//! `session_activity_projection::prepare_session_activity` (posting to the `ActivityObserverKey`
//! sink, forwarded or not). Neither has a test driving both a `SessionCallbackKey` and an
//! `ActivityObserverKey` together through a real `run_session_step`, which is the actual gap this
//! ports. This is its own test binary because the child-session runtime and the task-activity
//! submitter are both process-global seams.

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::ContextContainer;
use adam_context::keys::{
    ACTIVITY_OBSERVER_KEY, AUTH_KEY, CONTINUATION_TOKEN_KEY, MODE_KEY, SESSION_CALLBACK_KEY,
    SESSION_ID_KEY,
};
use adam_harness::types::{HarnessSession, StepDone, StepNext, StepResult};
use adam_protocol::activity::ActivityEventV1;
use adam_protocol::{
    ActionsRequestedData, ActivityObserverConfig, ActivitySinkV1, InputRequestedData, JsonObject,
    RunMode, SessionCallback, StreamEventBody,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_session::child_session_runtime::{
    ChildSessionRuntime, clear_default_child_session_runtime, set_default_child_session_runtime,
};
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::error::SessionResult;
use adam_session::session::turn_step::{
    HarnessStepCall, HarnessStepRunner, TurnStepDependencies, run_session_step,
};
use adam_session::session::turn_step_types::{TurnStepInput, TurnStepPayload};
use adam_session::tasks::child::notify::{
    TaskActivitySubmitter, install_task_activity_submitter, reset_task_activity_submitter,
};
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

/// Serializes the tests: the child-session runtime and activity submitter are process-global.
static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// eve's `remote-task-test` adapter: its `input.requested` handler must never run for a
/// task-owned child whose HITL routes to the parent callback.
struct RemoteTaskAdapter {
    input_requested_calls: Arc<Mutex<u32>>,
}

impl AdapterBehavior for RemoteTaskAdapter {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        *self.input_requested_calls.lock() += 1;
        Box::pin(async { Ok(()) })
    }
}

/// Records every event forwarded to a parent session callback (stands in for
/// `adam-subagents`'s real `fireTaskEventCallbackStep` HTTP implementation).
#[derive(Default)]
struct RecordingChildSessionRuntime {
    forwarded: Mutex<Vec<(String, String)>>,
}

impl ChildSessionRuntime for RecordingChildSessionRuntime {
    fn fire_task_event_callback<'a>(
        &'a self,
        callback: &'a SessionCallback,
        _child_continuation_token: &'a str,
        _child_session_id: &'a str,
        event: &'a StreamEventBody,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.forwarded
            .lock()
            .push((callback.url.clone(), event.event_type().to_string()));
        Box::pin(async { Ok(()) })
    }
}

/// Records every activity batch submitted (stands in for `adam-subagents`'s real
/// `submitActivity` HTTP implementation). `submit_activity` runs off a spawned task, so the test
/// receives batches over a channel instead of polling a shared list.
struct RecordingActivitySubmitter {
    tx: UnboundedSender<(ActivitySinkV1, Vec<ActivityEventV1>)>,
}

impl TaskActivitySubmitter for RecordingActivitySubmitter {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
    fn submit<'a>(
        &'a self,
        sink: &'a ActivitySinkV1,
        events: Vec<ActivityEventV1>,
    ) -> BoxFuture<'a, ()> {
        let _ = self.tx.send((sink.clone(), events));
        Box::pin(async {})
    }
}

/// The harness model call is scripted, so nothing ever resolves a model.
struct NoModels;

impl adam_model::resolve::ModelResolver for NoModels {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&adam_definitions::agent::ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        unreachable!("the scripted harness step never resolves a model")
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        unreachable!("the scripted harness step never resolves a model")
    }
}

fn activity_observer() -> ActivityObserverConfig {
    serde_json::from_value(json!({
        "sink": {
            "url": "https://parent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456",
            "version": 1,
        },
        "workIdentity": {
            "callId": "parent-call",
            "id": "work:child",
            "kind": "task",
            "name": "remote-worker",
            "rootSessionId": "root",
            "rootTurnId": "turn-root",
        },
    }))
    .expect("activity observer")
}

fn session_callback() -> SessionCallback {
    serde_json::from_value(json!({
        "callId": "parent-call",
        "subagentName": "remote-worker",
        "taskId": "task_abc",
        "token": "task-token",
        "url": "https://parent.example/eve/v1/callback/task-token",
    }))
    .expect("session callback")
}

fn scripted_step() -> HarnessStepRunner {
    Arc::new(|call: HarnessStepCall| {
        Box::pin(async move {
            let actions: ActionsRequestedData = serde_json::from_value(json!({
                "actions": [{
                    "callId": "tool-call-1",
                    "input": { "query": "activity" },
                    "kind": "tool-call",
                    "toolName": "search_slack",
                }],
                "sequence": 1,
                "stepIndex": 2,
                "turnId": "turn-child",
            }))
            .expect("actions requested");
            (call.handle_event)(StreamEventBody::ActionsRequested(actions), None).await?;

            let input_requested: InputRequestedData = serde_json::from_value(json!({
                "requests": [{
                    "action": {
                        "callId": "tool-call-1",
                        "input": {},
                        "kind": "tool-call",
                        "toolName": "dangerous_tool",
                    },
                    "kind": "tool-approval",
                    "options": [
                        { "id": "approve", "label": "Approve" },
                        { "id": "cancel", "label": "Cancel" },
                    ],
                    "prompt": "Approve?",
                    "requestId": "request-1",
                }],
                "sequence": 1,
                "stepIndex": 2,
                "turnId": "turn-child",
            }))
            .expect("input requested");
            (call.handle_event)(StreamEventBody::InputRequested(input_requested), None).await?;

            Ok(StepResult::new(
                StepNext::Done(StepDone::output("ok")),
                call.session,
            ))
        })
    })
}

async fn serialized_context(adapter: ChannelAdapter) -> JsonObject {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        adam_session::node_step::install_default_model_resolver(Arc::new(NoModels));
    });
    support::bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
    let mut ctx = ContextContainer::new();
    ctx.set(&ACTIVITY_OBSERVER_KEY, activity_observer());
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle);
    ctx.set(&CHANNEL_KEY, adapter);
    ctx.set(&CONTINUATION_TOKEN_KEY, "child-token".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_CALLBACK_KEY, session_callback());
    ctx.set(&SESSION_ID_KEY, "child-session".to_string());
    adam_context::serialize_context(&ctx).expect("serializes the context")
}

async fn local_stream_event_count(engine: &adam_workflow::Engine, run_id: &str) -> usize {
    let mut count = 0;
    for stream in engine.store().list_streams(run_id).await.expect("streams") {
        let chunks = engine
            .store()
            .stream_chunks(run_id, &stream, 0, 10_000)
            .await
            .expect("chunks");
        for chunk in chunks.chunks {
            count += String::from_utf8_lossy(&chunk)
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
        }
    }
    count
}

async fn recv_activity(
    rx: &mut UnboundedReceiver<(ActivitySinkV1, Vec<ActivityEventV1>)>,
) -> (ActivitySinkV1, Vec<ActivityEventV1>) {
    // Submission runs on a spawned task (`event_sink.rs`'s best-effort activity fan-out); no
    // wall-clock wait is needed since the sender always completes before dropping its handle.
    rx.recv().await.expect("the submitter channel stays open")
}

/// eve: "projects inherited task tool activity while routing HITL only to the parent callback".
#[tokio::test]
async fn projects_inherited_task_tool_activity_while_routing_hitl_only_to_the_parent_callback() {
    let _guard = TEST_LOCK.lock().await;
    let runtime = Arc::new(RecordingChildSessionRuntime::default());
    set_default_child_session_runtime(runtime.clone());
    let (tx, mut rx) = unbounded_channel();
    install_task_activity_submitter(Arc::new(RecordingActivitySubmitter { tx }));

    let input_requested_calls = Arc::new(Mutex::new(0));
    let adapter = ChannelAdapter {
        kind: "remote-task-test".into(),
        state: None,
        behavior: Arc::new(RemoteTaskAdapter {
            input_requested_calls: input_requested_calls.clone(),
        }),
        activity_presentation: None,
    };
    // Registered before the bundle is first resolved (`serialized_context` below), so
    // `deserialize_context` can rehydrate this kind from the framework registry: serializing the
    // context keeps only `{ kind, state }`, so this is the instance the deserialized step
    // actually runs against, not the one set directly on `CHANNEL_KEY` below.
    adam_runtime::compiled_agent_cache::register_framework_adapter(adapter.clone());

    let serialized_context = serialized_context(adapter).await;
    let session_state = create_durable_session_state(&HarnessSession {
        continuation_token: "child-token".into(),
        session_id: "child-session".into(),
        ..Default::default()
    });
    let harness_step = scripted_step();
    let result: Arc<Mutex<Option<SessionResult<()>>>> = Arc::new(Mutex::new(None));

    let run_id = "task-activity-routing";
    let (engine, outcome) = support::run_ctx(run_id, {
        let slot = result.clone();
        move |ctx| {
            let serialized_context = serialized_context.clone();
            let session_state = session_state.clone();
            let harness_step = harness_step.clone();
            let slot = slot.clone();
            async move {
                let workflow_ctx = ctx.clone();
                ctx.step(
                    "turnStep",
                    serde_json::Value::Null,
                    move |step_ctx, _payload| {
                        let (serialized_context, session_state, harness_step, ctx, slot) = (
                            serialized_context.clone(),
                            session_state.clone(),
                            harness_step.clone(),
                            workflow_ctx.clone(),
                            slot.clone(),
                        );
                        async move {
                            let mut deps = TurnStepDependencies::new(ctx.writable(None));
                            deps.harness_step = Some(harness_step);
                            let input = TurnStepInput {
                                abort: None,
                                steering: None,
                                input: Some(TurnStepPayload::delivery(
                                    serde_json::from_value(json!({
                                        "kind": "deliver",
                                        "payloads": [{ "message": "run the task" }],
                                    }))
                                    .expect("deliver payload"),
                                )),
                                serialized_context,
                                session_state,
                            };
                            let outcome = run_session_step(&input, &deps, &ctx, step_ctx.engine())
                                .await
                                .map(|_| ());
                            *slot.lock() = Some(outcome);
                            Ok(serde_json::Value::Null)
                        }
                    },
                )
                .await?;
                Ok(serde_json::Value::Null)
            }
        }
    })
    .await;
    outcome.expect("the harness run completes");
    result
        .lock()
        .take()
        .expect("the turn step ran")
        .expect("the turn step completes");

    // The tool-approval `input.requested` never reaches the local channel adapter: it is
    // forwarded to the parent's session callback instead.
    assert_eq!(
        *input_requested_calls.lock(),
        0,
        "the local channel adapter's input.requested handler must not run"
    );
    assert_eq!(
        runtime.forwarded.lock().clone(),
        vec![(
            "https://parent.example/eve/v1/callback/task-token".to_string(),
            "input.requested".to_string()
        )]
    );
    // Only `actions.requested` is written to this session's own stream; the forwarded
    // `input.requested` is suppressed locally.
    assert_eq!(local_stream_event_count(&engine, run_id).await, 1);

    // Both events still project onto the parent's activity feed: the tool call as an action, and
    // the tool-approval request as a blocker.
    let (first_sink, first_events) = recv_activity(&mut rx).await;
    let (second_sink, second_events) = recv_activity(&mut rx).await;
    for sink in [&first_sink, &second_sink] {
        assert_eq!(
            sink.url,
            "https://parent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456"
        );
    }
    let all_events: Vec<serde_json::Value> = first_events
        .iter()
        .chain(second_events.iter())
        .map(|event| serde_json::to_value(event).expect("serializes"))
        .collect();
    assert!(
        all_events.iter().any(|event| {
            event.get("action").is_some_and(|action| {
                action.get("parentWorkId") == Some(&json!("work:child"))
                    && action.get("name") == Some(&json!("search_slack"))
            })
        }),
        "expected a projected action for search_slack, got {all_events:?}"
    );
    assert!(
        all_events
            .iter()
            .any(|event| event.get("kind") == Some(&json!("blocker.started"))),
        "expected a projected blocker.started event, got {all_events:?}"
    );

    clear_default_child_session_runtime();
    reset_task_activity_submitter();
}
