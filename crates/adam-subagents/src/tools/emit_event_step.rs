//! Emitting one agent-invocation event on the parent stream
//! (`execution/tools/subagent/emit-event-step.ts`).

use std::sync::Arc;

use adam_context::{ContextContainer, SharedContext, serialize_context};
use adam_protocol::{JsonObject, StreamEventBody};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_workflow::RunWritable;
use parking_lot::Mutex;

use adam_context::ContextReaderExt;
use adam_session::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};

/// Emits `event` on `session_id`'s stream through the parent's own channel adapter, returning the
/// serialized context the adapter's state changes left behind.
pub async fn emit_subagent_event(
    container: ContextContainer,
    session_id: &str,
    session_writable: RunWritable,
    event: StreamEventBody,
) -> Result<JsonObject, String> {
    let bundle = container
        .get(&BUNDLE_KEY)
        .cloned()
        .ok_or_else(|| "The compiled bundle is missing from the run context.".to_string())?;
    let adapter = container
        .get(&CHANNEL_KEY)
        .cloned()
        .ok_or_else(|| "The channel adapter is missing from the run context.".to_string())?;
    let ctx: SharedContext = Arc::new(Mutex::new(container));
    let sink = create_session_event_sink(SessionEventSinkInput {
        adapter,
        ctx: ctx.clone(),
        agent_id: session_id.to_string(),
        agent_name: None,
        hook_registry: Arc::new(bundle.hook_registry().clone()),
        session_writable,
        session_id: session_id.to_string(),
        is_first_turn: false,
        extensions: Arc::new(NoSessionEventSinkExtensions),
    });
    (sink.handle_event)(event, None)
        .await
        .map_err(|error| error.to_string())?;
    let guard = ctx.lock();
    serialize_context(&guard).map_err(|error| error.to_string())
}
