//! Binds adapter context and event fan-out to one step's stream writer
//! (`execution/session/event-sink.ts`).
//!
//! Every event the harness emits passes through here: the adapter's own event handler may
//! transform it, it is stamped once (so the persisted chunk and the hook subscribers agree on the
//! id), written to the run's append-only stream, and then dispatched to the authored stream-event
//! hooks. `adam-instrumentation` and the dynamic-resolver lifecycles attach through
//! [`SessionEventSinkExtensions`], which the host installs; a deployment without them pays
//! nothing.

use std::sync::Arc;

use adam_channel::adapter::{ChannelAdapter, call_adapter_event_handler};
use adam_channel::adapter_context::{AdapterContext, build_adapter_context};
use adam_context::SharedContext;
use adam_context::callback_context::build_callback_context_from;
use adam_definitions::BoxFuture;
use adam_definitions::hook::{HookAgentInfo, HookChannelInfo, HookContext};
use adam_harness::types::HarnessEmitFn;
use adam_protocol::{
    JsonObject, ModelMessage, StreamEvent, StreamEventBody, encode_message_stream_event,
    stamp_message_stream_event,
};
use adam_runtime::hook_registry::RuntimeHookRegistry;
use adam_workflow::RunWritable;

use crate::channel_context::set_channel_context;
use crate::error::SessionResult;

/// Optional per-event extensions installed by the host (instrumentation, dynamic resolvers,
/// activity observation). Each hook runs after the event is durably written.
pub trait SessionEventSinkExtensions: Send + Sync {
    /// Observes one stamped event.
    fn observe<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        _event: &'a StreamEvent,
        _messages: Option<&'a [ModelMessage]>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

/// The no-op extension set.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoSessionEventSinkExtensions;

impl SessionEventSinkExtensions for NoSessionEventSinkExtensions {}

/// Everything one step needs to emit events.
pub struct SessionEventSink {
    pub adapter_ctx: AdapterContext,
    pub handle_event: HarnessEmitFn,
    writable: RunWritable,
}

/// Inputs to [`create_session_event_sink`].
pub struct SessionEventSinkInput {
    pub adapter: ChannelAdapter,
    pub ctx: SharedContext,
    pub agent_id: String,
    pub agent_name: Option<String>,
    pub hook_registry: Arc<RuntimeHookRegistry>,
    pub session_writable: RunWritable,
    pub session_id: String,
    pub extensions: Arc<dyn SessionEventSinkExtensions>,
}

/// Builds the event sink for one durable step.
pub fn create_session_event_sink(input: SessionEventSinkInput) -> SessionEventSink {
    let adapter_ctx = build_adapter_context(&input.adapter, input.ctx.clone());
    let writable = input.session_writable.clone();
    let adapter = input.adapter.clone();
    let ctx = input.ctx.clone();
    let emit_adapter_ctx = adapter_ctx.clone();
    let hook_registry = input.hook_registry.clone();
    let extensions = input.extensions.clone();
    let agent_id = input.agent_id.clone();
    let agent_name = input.agent_name.clone();
    let session_id = input.session_id.clone();
    let stream = writable.clone();

    let handle_event: HarnessEmitFn = Arc::new(move |event: StreamEventBody, messages| {
        let adapter = adapter.clone();
        let adapter_ctx = emit_adapter_ctx.clone();
        let ctx = ctx.clone();
        let hook_registry = hook_registry.clone();
        let extensions = extensions.clone();
        let stream = stream.clone();
        let agent_id = agent_id.clone();
        let agent_name = agent_name.clone();
        let session_id = session_id.clone();
        Box::pin(async move {
            let to_emit = call_adapter_event_handler(&adapter, &event, &adapter_ctx).await;
            let state = adapter_ctx.state_snapshot();
            let delivery_ids = {
                let mut guard = ctx.lock();
                set_channel_context(&mut guard, adapter.with_state(state));
                adam_context::ContextReaderExt::get(
                    &*guard,
                    &adam_context::keys::TURN_DELIVERY_IDS_KEY,
                )
                .cloned()
            };
            let stamped = stamp_message_stream_event(to_emit, delivery_ids.as_deref());
            stream
                .write(encode_message_stream_event(&stamped))
                .await
                .map_err(|error| adam_harness::HarnessError::message(error.to_string()))?;
            if let Err(error) = extensions
                .observe(&ctx, &stamped, messages.as_deref())
                .await
            {
                tracing::warn!(%error, "session event observer failed");
            }
            dispatch_stream_event_hooks(
                &hook_registry,
                &ctx,
                &stamped,
                &agent_id,
                agent_name.as_deref(),
                &adapter.kind,
                &session_id,
            )
            .await;
            Ok(())
        })
    });

    SessionEventSink {
        adapter_ctx,
        handle_event,
        writable,
    }
}

impl SessionEventSink {
    /// Closes the session stream; only a terminal `done` step does this.
    pub async fn close(&self) -> SessionResult<()> {
        self.writable.close().await?;
        Ok(())
    }
}

/// Dispatches one recorded event to the authored stream-event hooks. Handler failures are
/// logged and swallowed: a hook can never corrupt the event stream.
async fn dispatch_stream_event_hooks(
    registry: &RuntimeHookRegistry,
    ctx: &SharedContext,
    event: &StreamEvent,
    agent_id: &str,
    agent_name: Option<&str>,
    channel_kind: &str,
    session_id: &str,
) {
    let subscribers = registry.subscribers(event.event_type());
    if subscribers.is_empty() {
        return;
    }
    let (session_context, continuation_token) = {
        let guard = ctx.lock();
        let session_context = match build_callback_context_from(&*guard) {
            Ok(context) => Arc::new(context) as Arc<dyn adam_definitions::context::SessionContext>,
            Err(error) => {
                tracing::error!(%error, session_id, "cannot build the hook session context");
                return;
            }
        };
        let continuation_token = adam_context::ContextReaderExt::get(
            &*guard,
            &adam_context::keys::CONTINUATION_TOKEN_KEY,
        )
        .cloned();
        (session_context, continuation_token)
    };
    for entry in subscribers {
        let handler = entry.handler.clone();
        let event = event.clone();
        let hook_context = HookContext {
            session: session_context.clone(),
            agent: HookAgentInfo {
                name: agent_name.unwrap_or(agent_id).to_string(),
                node_id: None,
            },
            channel: HookChannelInfo {
                kind: Some(channel_kind.to_string()),
                continuation_token: continuation_token.clone(),
            },
        };
        let outcome = adam_context::scoped(ctx.clone(), handler(event, hook_context)).await;
        if let Err(error) = outcome {
            tracing::error!(slug = %entry.slug, %error, "stream event hook failed");
        }
    }
}

/// The step's serialized adapter state, for writing back onto the context.
pub fn adapter_state_snapshot(adapter_ctx: &AdapterContext) -> JsonObject {
    adapter_ctx.state_snapshot()
}
