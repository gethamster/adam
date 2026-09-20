//! Memory lifecycle fan-out (`context/memory-event-lifecycle.ts`).
//!
//! The four dispatchers themselves live in `adam-memory` (which sits below the runtime and only
//! ever sees an `adam_context::ContextContainer`); this module maps one stream event onto them
//! and projects the runtime's resolved memory definitions onto the shape they take.

use adam_context::{ContextContainer, SharedContext};
use adam_definitions::context::CancelToken;
use adam_memory::{
    MemoryInstrumentation, MemoryLifecycleEvent, MemoryLifecycleEventInput,
    ResolvedMemoryDefinition as MemoryResolvedDefinition, dispatch_memory_lifecycle_event,
};
use adam_protocol::{ModelMessage, StreamEventBody};

use crate::BoxError;
use crate::types::ResolvedMemoryDefinition;

/// Projects the runtime's resolved memory definitions onto the dispatcher's shape.
///
/// `adam-memory` cannot depend on `adam-runtime`, so it declares its own
/// [`MemoryResolvedDefinition`]; the two carry the same fields.
pub fn to_memory_definitions(
    memories: &[ResolvedMemoryDefinition],
) -> Vec<MemoryResolvedDefinition> {
    memories
        .iter()
        .map(|memory| MemoryResolvedDefinition {
            logical_path: memory.source.logical_path.clone(),
            slot: memory.slot.clone(),
            visibility: memory.visibility,
            definition: memory.definition.clone(),
        })
        .collect()
}

/// Inputs to [`dispatch_memory_lifecycle_stream_event`].
pub struct DispatchMemoryLifecycleEventInput<'a> {
    pub abort: CancelToken,
    pub app_root: &'a str,
    pub ctx: &'a mut ContextContainer,
    pub event: &'a StreamEventBody,
    pub memories: &'a [MemoryResolvedDefinition],
    pub messages: Option<&'a [ModelMessage]>,
    pub node_id: &'a str,
    pub channel_kind: Option<String>,
    pub instrumentation: Option<&'a dyn MemoryInstrumentation>,
}

/// `dispatchMemoryLifecycleEvent`: routes one stream event to the memory dispatchers and returns
/// the (possibly recalled or compacted) message history.
pub async fn dispatch_memory_lifecycle_stream_event(
    input: DispatchMemoryLifecycleEventInput<'_>,
) -> Result<Vec<ModelMessage>, BoxError> {
    let messages = input
        .messages
        .map(<[ModelMessage]>::to_vec)
        .unwrap_or_default();
    if input.memories.is_empty() {
        return Ok(messages);
    }
    let lifecycle_event = match input.event {
        StreamEventBody::TurnStarted(data) => MemoryLifecycleEvent::TurnStarted(data),
        StreamEventBody::CompactionRequested(data) => {
            MemoryLifecycleEvent::CompactionRequested(data)
        }
        StreamEventBody::CompactionCompleted(data) => {
            MemoryLifecycleEvent::CompactionCompleted(data)
        }
        StreamEventBody::TurnCompleted(data) => MemoryLifecycleEvent::TurnCompleted(data),
        _ => return Ok(messages),
    };
    dispatch_memory_lifecycle_event(MemoryLifecycleEventInput {
        abort: input.abort,
        app_root: input.app_root,
        ctx: input.ctx,
        event: lifecycle_event,
        memories: input.memories,
        messages: input.messages,
        node_id: input.node_id,
        channel_kind: input.channel_kind,
        instrumentation: input.instrumentation,
    })
    .await
    .map_err(|error| Box::new(error) as BoxError)
}

/// Runs `f` with exclusive ownership of the shared container.
///
/// The memory dispatchers are the only lifecycle stage that needs `&mut ContextContainer` across
/// an await, and a `parking_lot` guard cannot cross one in a `Send` future. The container is
/// therefore moved out and moved back. This is sound at the lifecycle fan-out points the memory
/// dispatchers observe (`turn.started`, `compaction.*`, `turn.completed`): the event sink awaits
/// one handler at a time and no authored code runs against the same context concurrently.
pub async fn with_owned_context<T, F, Fut>(ctx: &SharedContext, f: F) -> T
where
    F: FnOnce(ContextContainer) -> Fut,
    Fut: std::future::Future<Output = (ContextContainer, T)>,
{
    let taken = std::mem::take(&mut *ctx.lock());
    let (restored, value) = f(taken).await;
    *ctx.lock() = restored;
    value
}
