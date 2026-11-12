//! `execution/session/turn-step.test.ts`: "prepares the session trace boundary before
//! instrumenting a first-turn delivery".
//!
//! eve mocks the whole `instrumentationRuntime` (`prepareSessionTrace`/`prepareTurnTrace`/hooks)
//! and asserts the publish order `turnStep` produces. adam's `HarnessInstrumentation` trait is the
//! same seam `turn_step.rs` calls directly (`prepare_preamble` then `start_channel_deliveries`,
//! see the doc comment at that call site), so this stands in a recording fake for the
//! host-installed `adam-instrumentation-runtime` crate and drives a real `run_session_step`. This
//! is its own test binary because the session-instrumentation installer is process-global.

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_context::ContextContainer;
use adam_context::keys::{AUTH_KEY, CONTINUATION_TOKEN_KEY, MODE_KEY, SESSION_ID_KEY};
use adam_definitions::BoxFuture;
use adam_harness::error::HarnessResult;
use adam_harness::types::{
    HarnessInstrumentation, HarnessSession, PreparePreambleInput, StartChannelDeliveriesInput,
    StepDone, StepNext, StepResult,
};
use adam_protocol::{JsonObject, RunMode, RuntimeTraceContext};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::instrumentation::{
    BindSessionInstrumentationInput, BoundSessionInstrumentation, SessionInstrumentationInstaller,
};
use adam_session::session::turn_step::{
    HarnessStepCall, HarnessStepRunner, TurnStepDependencies, run_session_step,
};
use adam_session::session::turn_step_types::{TurnStepInput, TurnStepPayload};
use parking_lot::Mutex;
use serde_json::json;

/// Serializes the tests: the installer is process-global.
static INSTALLER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Records the publish order the eve test checks: `prepareSessionTrace` (adam's
/// `prepare_preamble`), then `channel.delivery.started` (adam's `start_channel_deliveries`).
#[derive(Default)]
struct RecordingHarnessInstrumentation {
    published: Mutex<Vec<&'static str>>,
}

impl HarnessInstrumentation for RecordingHarnessInstrumentation {
    fn prepare_preamble(
        &self,
        input: PreparePreambleInput,
    ) -> BoxFuture<'_, HarnessResult<Option<RuntimeTraceContext>>> {
        Box::pin(async move {
            // eve's `prepareTurnTraceContext` only calls `prepareTurnTrace` when a turn id is
            // given; turn-step.ts's own call to `preparePreamble` omits it, unlike the tool
            // loop's `preparePreambleTrace`. An empty turn id is adam's "no turn" sentinel.
            assert!(
                input.turn_id.is_empty(),
                "this call site prepares the session boundary only, never a turn trace"
            );
            self.published.lock().push("prepareSessionTrace");
            Ok(None)
        })
    }

    fn start_channel_deliveries(
        &self,
        _input: StartChannelDeliveriesInput,
    ) -> BoxFuture<'_, HarnessResult<()>> {
        Box::pin(async move {
            self.published.lock().push("channel.delivery.started");
            Ok(())
        })
    }
}

struct RecordingInstaller {
    harness: Arc<RecordingHarnessInstrumentation>,
}

impl SessionInstrumentationInstaller for RecordingInstaller {
    fn bind<'a>(
        &'a self,
        _input: BindSessionInstrumentationInput<'a>,
    ) -> BoxFuture<'a, BoundSessionInstrumentation> {
        Box::pin(async move {
            BoundSessionInstrumentation {
                harness: Some(self.harness.clone()),
                ..Default::default()
            }
        })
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

async fn serialized_context() -> JsonObject {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        adam_runtime::compiled_agent_cache::register_framework_adapter(ChannelAdapter::bare(
            "test",
        ));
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
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle);
    ctx.set(&CHANNEL_KEY, ChannelAdapter::bare("test"));
    ctx.set(&CONTINUATION_TOKEN_KEY, "http:trace-boundary".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "session-1".to_string());
    adam_context::serialize_context(&ctx).expect("serializes the context")
}

fn done_step() -> HarnessStepRunner {
    Arc::new(|call: HarnessStepCall| {
        Box::pin(async move {
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("ok")),
                call.session,
            ))
        })
    })
}

/// eve: "prepares the session trace boundary before instrumenting a first-turn delivery".
#[tokio::test]
async fn prepares_the_session_trace_boundary_before_instrumenting_a_first_turn_delivery() {
    let _guard = INSTALLER_LOCK.lock().await;
    let harness = Arc::new(RecordingHarnessInstrumentation::default());
    adam_session::install_session_instrumentation(Arc::new(RecordingInstaller {
        harness: harness.clone(),
    }));

    let serialized_context = serialized_context().await;
    let session_state = create_durable_session_state(&HarnessSession {
        continuation_token: "http:trace-boundary".into(),
        session_id: "session-1".into(),
        ..Default::default()
    });
    let harness_step = done_step();
    let result: Arc<Mutex<Option<adam_session::error::SessionResult<()>>>> =
        Arc::new(Mutex::new(None));

    let (_, outcome) = support::run_ctx("trace-boundary", {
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
                                        "payloads": [{ "message": "hello" }],
                                        "deliveryMetadata": [{
                                            "channelKind": "http",
                                            "channelName": "web",
                                            "deliveryId": "delivery-1",
                                            "payloadIndex": 0,
                                        }],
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
    adam_session::reset_session_instrumentation();
    outcome.expect("the harness run completes");
    result
        .lock()
        .take()
        .expect("the turn step ran")
        .expect("the turn step completes");

    let published = harness.published.lock().clone();
    let delivery_index = published
        .iter()
        .position(|event| *event == "channel.delivery.started")
        .expect("channel.delivery.started is published");
    assert!(
        published[..delivery_index].contains(&"prepareSessionTrace"),
        "expected prepareSessionTrace before channel.delivery.started, got {published:?}"
    );
}
