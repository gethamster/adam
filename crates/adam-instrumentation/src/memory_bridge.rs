//! Bridges [`crate::memory::MemoryInstrumentation`] (the dispatch-bound concrete bridge this
//! crate builds from `InstrumentationHooks`) onto `adam_memory::MemoryInstrumentation`, the
//! object-safe trait the memory lifecycle dispatchers in `adam-memory` consume
//! (`instrumentMemoryOperation` in eve's `context/memory-lifecycle.ts`).
//!
//! The two shapes exist for different reasons: [`crate::memory::MemoryInstrumentation::execute`]
//! wraps one whole async operation (so it can open/close a span around it in one call, and so
//! `serde_json::Value`-shaped errors round-trip through the instrumentation event bus exactly as
//! eve's loosely typed errors do); `adam_memory::MemoryInstrumentation` is an object-safe
//! `started`/`completed`/`failed` trait so the dispatchers in `adam-memory` — which cannot depend
//! on this crate's `InstrumentationHooks`/`Dispatcher` machinery without an upward dependency —
//! can drive it without boxing a generic closure. This bridge adapts one to the other by
//! publishing the same three `InstrumentationEvent::MemoryOperation*` events
//! [`crate::memory::MemoryInstrumentation::execute`] would have, split across the trait's three
//! calls instead of one wrapped call.

use std::sync::Arc;

use adam_memory::instrumentation::{
    InstrumentationMemoryOperation as MemoryOperation, InstrumentationMemoryOperationName,
    MemoryInstrumentationOutcome,
};

use crate::dispatch::InstrumentationHooks;
use crate::lifecycle::InstrumentationEvent;
use crate::memory::{
    InstrumentationMemoryOperation, InstrumentationMemoryOperationCompletedEvent,
    InstrumentationMemoryOperationFailedEvent,
    InstrumentationMemoryOperationName as WireOperationName,
    InstrumentationMemoryOperationStartedEvent, InstrumentationMemoryRecord,
};

/// Adapts one bound trace's [`InstrumentationHooks`] into `adam_memory::MemoryInstrumentation`.
///
/// `resolve_context` is called once per operation (matching
/// [`crate::memory::MemoryInstrumentation::new`]'s deferred binding), so a session that only
/// resolves its trace lazily — or never installs one — still costs nothing until a memory
/// operation actually runs.
pub struct MemoryInstrumentationBridge {
    resolve_context: Box<dyn Fn() -> (InstrumentationHooks, String) + Send + Sync>,
    session_id: String,
}

impl MemoryInstrumentationBridge {
    pub fn new(
        session_id: impl Into<String>,
        resolve_context: impl Fn() -> (InstrumentationHooks, String) + Send + Sync + 'static,
    ) -> Self {
        Self {
            resolve_context: Box::new(resolve_context),
            session_id: session_id.into(),
        }
    }
}

fn wire_operation_name(name: InstrumentationMemoryOperationName) -> WireOperationName {
    match name {
        InstrumentationMemoryOperationName::SearchMemory => WireOperationName::SearchMemory,
        InstrumentationMemoryOperationName::UpsertMemory => WireOperationName::UpsertMemory,
    }
}

fn wire_operation(operation: &MemoryOperation) -> InstrumentationMemoryOperation {
    InstrumentationMemoryOperation {
        idempotency_key: operation.idempotency_key.clone(),
        operation_name: wire_operation_name(operation.operation_name),
        phase: operation.phase.to_string(),
        slot: operation.slot.clone(),
        store_id: operation.store_id.clone(),
        turn_id: operation.turn_id.clone(),
    }
}

#[async_trait::async_trait]
impl adam_memory::MemoryInstrumentation for MemoryInstrumentationBridge {
    async fn started(&self, operation: &MemoryOperation) {
        let (hooks, root_session_id) = (self.resolve_context)();
        let wire = wire_operation(operation);
        hooks
            .publish(InstrumentationEvent::MemoryOperationStarted(
                InstrumentationMemoryOperationStartedEvent {
                    idempotency_key: wire.idempotency_key,
                    operation_name: wire.operation_name,
                    phase: wire.phase,
                    slot: wire.slot,
                    store_id: wire.store_id,
                    turn_id: wire.turn_id,
                    root_session_id,
                    session_id: self.session_id.clone(),
                },
            ))
            .await;
    }

    async fn completed(&self, operation: &MemoryOperation, outcome: &MemoryInstrumentationOutcome) {
        let (hooks, root_session_id) = (self.resolve_context)();
        let wire = wire_operation(operation);
        let output_records = outcome.output_records.as_ref().map(|records| {
            records
                .iter()
                .map(|record| InstrumentationMemoryRecord {
                    content: record.content.clone(),
                    id: record.id.clone(),
                })
                .collect::<Vec<_>>()
        });
        hooks
            .publish(InstrumentationEvent::MemoryOperationCompleted(
                InstrumentationMemoryOperationCompletedEvent {
                    idempotency_key: wire.idempotency_key,
                    operation_name: wire.operation_name,
                    phase: wire.phase,
                    slot: wire.slot,
                    store_id: wire.store_id,
                    turn_id: wire.turn_id,
                    root_session_id,
                    session_id: self.session_id.clone(),
                    record_count: outcome.record_count.map(|count| count as u64),
                    output_records,
                },
            ))
            .await;
    }

    async fn failed(&self, operation: &MemoryOperation, error: &str) {
        let (hooks, root_session_id) = (self.resolve_context)();
        let wire = wire_operation(operation);
        hooks
            .publish(InstrumentationEvent::MemoryOperationFailed(
                InstrumentationMemoryOperationFailedEvent {
                    idempotency_key: wire.idempotency_key,
                    operation_name: wire.operation_name,
                    phase: wire.phase,
                    slot: wire.slot,
                    store_id: wire.store_id,
                    turn_id: wire.turn_id,
                    root_session_id,
                    session_id: self.session_id.clone(),
                    error: Some(serde_json::Value::String(error.to_string())),
                },
            ))
            .await;
    }
}

/// Convenience constructor returning the trait object `SessionLifecyclesInput::memory_instrumentation`
/// expects.
pub fn memory_instrumentation_bridge(
    session_id: impl Into<String>,
    resolve_context: impl Fn() -> (InstrumentationHooks, String) + Send + Sync + 'static,
) -> Arc<dyn adam_memory::MemoryInstrumentation> {
    Arc::new(MemoryInstrumentationBridge::new(
        session_id,
        resolve_context,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::{CreateInstrumentationHooksOptions, create_instrumentation_hooks};
    use crate::lifecycle::{InstrumentationEventKind, InstrumentationProviderDefinition};
    use crate::trace_policy::TraceCaptureContext;
    use adam_memory::MemoryInstrumentation as _;
    use adam_protocol::ChannelAudience;
    use adam_protocol::conversation::ConversationEnvironment;
    use parking_lot::Mutex;

    fn recording_hooks() -> (InstrumentationHooks, Arc<Mutex<Vec<InstrumentationEvent>>>) {
        let events: Arc<Mutex<Vec<InstrumentationEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let captured = events.clone();
        let handler: crate::lifecycle::InstrumentationEventHandler =
            Arc::new(move |event, _ctx| {
                let captured = captured.clone();
                Box::pin(async move {
                    captured.lock().push(event);
                })
            });
        let mut provider_events = std::collections::HashMap::new();
        provider_events.insert(
            InstrumentationEventKind::MemoryOperationStarted,
            handler.clone(),
        );
        provider_events.insert(
            InstrumentationEventKind::MemoryOperationCompleted,
            handler.clone(),
        );
        provider_events.insert(InstrumentationEventKind::MemoryOperationFailed, handler);
        let provider = InstrumentationProviderDefinition {
            name: "test".to_string(),
            events: provider_events,
            ..Default::default()
        };
        let root_hooks = create_instrumentation_hooks(
            vec![provider].into(),
            CreateInstrumentationHooksOptions::default(),
        );
        let bound_hooks = root_hooks
            .for_trace(
                TraceCaptureContext {
                    agent_name: "test-agent".to_string(),
                    audience: ChannelAudience::Private,
                    environment: ConversationEnvironment::Development,
                    ..Default::default()
                },
                Default::default(),
            )
            .expect("root hooks support binding to a trace");
        (bound_hooks, events)
    }

    #[tokio::test]
    async fn publishes_started_completed_and_failed_as_the_matching_wire_events() {
        let (hooks, events) = recording_hooks();
        let bridge = MemoryInstrumentationBridge::new("session_1", move || {
            (hooks.clone(), "root_session_1".to_string())
        });
        let operation = MemoryOperation {
            idempotency_key: "op_1".to_string(),
            operation_name: InstrumentationMemoryOperationName::SearchMemory,
            phase: "turn.started",
            slot: "profile".to_string(),
            store_id: "store_1".to_string(),
            turn_id: Some("turn_0".to_string()),
        };
        bridge.started(&operation).await;
        bridge
            .completed(
                &operation,
                &MemoryInstrumentationOutcome {
                    record_count: Some(1),
                    output_records: None,
                },
            )
            .await;
        bridge.failed(&operation, "boom").await;

        let recorded = events.lock();
        assert_eq!(recorded.len(), 3);
        assert!(matches!(
            recorded[0],
            InstrumentationEvent::MemoryOperationStarted(_)
        ));
        assert!(matches!(
            recorded[1],
            InstrumentationEvent::MemoryOperationCompleted(_)
        ));
        assert!(matches!(
            recorded[2],
            InstrumentationEvent::MemoryOperationFailed(_)
        ));
    }
}
