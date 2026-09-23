//! 1:1 port of eve's `public/instrumentation/provider.test.ts` (`defineInstrumentation`,
//! `isInstrumentationProvider`, `disableInstrumentation`).
//!
//! eve brands a provider object; adam's brand is the [`Export::Instrumentation`] entry whose
//! payload downcasts back to [`InstrumentationProviderDefinition`], so "is a provider" is
//! [`as_instrumentation_provider`]`.is_some()`. The event-contract cases are compile-time checks in
//! eve (a handler reading fields its event type must expose); here each handler destructures the
//! [`InstrumentationEvent`] variant it is registered for and reads the same fields. eve's
//! `rejects %p` rows (`null`, `undefined`, `"provider"`, `42`) are the non-instrumentation
//! exports a slot can hold.

use std::collections::HashMap;
use std::sync::Arc;

use adam_definitions::instrumentation::InstrumentationExport;

use super::*;
use crate::lifecycle::{
    InstrumentationEvent, InstrumentationEventHandler, InstrumentationEventKind as K,
};
use crate::memory::{
    InstrumentationMemoryOperation, InstrumentationMemoryOperationCompletedEvent,
    InstrumentationMemoryOperationFailedEvent, InstrumentationMemoryOperationName,
    InstrumentationMemoryOperationStartedEvent, InstrumentationMemoryRecord,
};
use crate::trace_policy::{TraceCapturePolicy, TracePolicyDecision};

fn handler(
    read: impl Fn(InstrumentationEvent) + Send + Sync + 'static,
) -> InstrumentationEventHandler {
    Arc::new(move |event, _ctx| {
        read(event);
        Box::pin(async {})
    })
}

fn define(events: Vec<(K, InstrumentationEventHandler)>) -> Export {
    define_instrumentation(InstrumentationProviderDefinition {
        name: "test".into(),
        events: events.into_iter().collect::<HashMap<_, _>>(),
        ..Default::default()
    })
}

fn is_instrumentation_provider(export: &Export) -> bool {
    as_instrumentation_provider(export).is_some()
}

/// eve: "brands a provider-shaped declaration".
#[test]
fn brands_a_provider_shaped_declaration() {
    let provider = define(vec![(
        K::SessionStarted,
        handler(|event| {
            if let InstrumentationEvent::SessionStarted(event) = event {
                let _ = event.session_id;
            }
        }),
    )]);
    assert!(is_instrumentation_provider(&provider));
}

/// eve: "preserves a provider trace policy".
#[test]
fn preserves_a_provider_trace_policy() {
    let trace_policy: TraceCapturePolicy = Arc::new(|context| {
        Ok(TracePolicyDecision::Emit {
            record_inputs: context.audience == adam_protocol::ChannelAudience::Public,
            record_outputs: false,
        })
    });
    let provider = define_instrumentation(InstrumentationProviderDefinition {
        name: "test".into(),
        trace_policy: Some(trace_policy.clone()),
        ..Default::default()
    });
    let preserved = as_instrumentation_provider(&provider)
        .and_then(|provider| provider.trace_policy.clone())
        .expect("trace policy");
    assert!(Arc::ptr_eq(&preserved, &trace_policy));
}

/// eve: "infers terminal handler events from union-typed discriminants".
#[test]
fn infers_terminal_handler_events_from_union_typed_discriminants() {
    let provider = define(vec![
        (
            K::ActionCompleted,
            handler(|event| {
                if let InstrumentationEvent::ActionCompleted(event) = event {
                    let _ = (event.accepted_at_ms, event.outcome, event.usage);
                }
            }),
        ),
        (
            K::ActionFailed,
            handler(|event| {
                if let InstrumentationEvent::ActionFailed(event) = event {
                    let _ = (event.accepted_at_ms, event.error_code, event.outcome);
                }
            }),
        ),
        (
            K::SessionCompleted,
            handler(|event| {
                if let InstrumentationEvent::SessionCompleted(event) = event {
                    let _ = event.session_id;
                }
            }),
        ),
        (
            K::StepAttemptCompleted,
            handler(|event| {
                if let InstrumentationEvent::StepAttemptCompleted(event) = event {
                    let _ = event.scope;
                }
            }),
        ),
        (
            K::TurnFailed,
            handler(|event| {
                if let InstrumentationEvent::TurnFailed(event) = event {
                    let _ = event.error;
                }
            }),
        ),
    ]);
    assert!(is_instrumentation_provider(&provider));
}

/// eve: "exposes durable input request and resolution events".
#[test]
fn exposes_durable_input_request_and_resolution_events() {
    let provider = define(vec![
        (
            K::InputRequested,
            handler(|event| {
                if let InstrumentationEvent::InputRequested(event) = event {
                    let _ = event.action.call_id;
                }
            }),
        ),
        (
            K::InputResolved,
            handler(|event| {
                if let InstrumentationEvent::InputResolved(event) = event {
                    let _ = event.outcome;
                }
            }),
        ),
    ]);
    assert!(is_instrumentation_provider(&provider));
}

/// eve: "exposes channel delivery lifecycle events".
#[test]
fn exposes_channel_delivery_lifecycle_events() {
    let provider = define(vec![
        (
            K::ChannelDeliveryStarted,
            handler(|event| {
                if let InstrumentationEvent::ChannelDeliveryStarted(event) = event {
                    let _ = event.delivery.delivery_id;
                }
            }),
        ),
        (
            K::ChannelDeliveryCompleted,
            handler(|event| {
                if let InstrumentationEvent::ChannelDeliveryCompleted(event) = event {
                    let _ = event.outcome;
                }
            }),
        ),
        (
            K::ChannelDeliveryFailed,
            handler(|event| {
                if let InstrumentationEvent::ChannelDeliveryFailed(event) = event {
                    let _ = event.error_code;
                }
            }),
        ),
    ]);
    assert!(is_instrumentation_provider(&provider));
}

/// eve: "exports memory operation event contracts".
#[test]
fn exports_memory_operation_event_contracts() {
    let operation = InstrumentationMemoryOperation {
        idempotency_key: "memory:search".into(),
        operation_name: InstrumentationMemoryOperationName::SearchMemory,
        phase: "turn.started".into(),
        slot: "profile".into(),
        store_id: "scope".into(),
        turn_id: Some("turn-1".into()),
    };
    let record = InstrumentationMemoryRecord {
        content: "Prefers dark mode.".into(),
        id: Some("theme".into()),
    };
    let started = InstrumentationMemoryOperationStartedEvent {
        idempotency_key: operation.idempotency_key.clone(),
        operation_name: operation.operation_name,
        phase: operation.phase.clone(),
        slot: operation.slot.clone(),
        store_id: operation.store_id.clone(),
        turn_id: operation.turn_id.clone(),
        root_session_id: "root-session".into(),
        session_id: "session-1".into(),
    };
    let completed = InstrumentationMemoryOperationCompletedEvent {
        idempotency_key: started.idempotency_key.clone(),
        operation_name: started.operation_name,
        phase: started.phase.clone(),
        slot: started.slot.clone(),
        store_id: started.store_id.clone(),
        turn_id: started.turn_id.clone(),
        root_session_id: started.root_session_id.clone(),
        session_id: started.session_id.clone(),
        record_count: Some(1),
        output_records: Some(vec![record]),
    };
    let failed = InstrumentationMemoryOperationFailedEvent {
        idempotency_key: started.idempotency_key.clone(),
        operation_name: started.operation_name,
        phase: started.phase.clone(),
        slot: started.slot.clone(),
        store_id: started.store_id.clone(),
        turn_id: started.turn_id.clone(),
        root_session_id: started.root_session_id.clone(),
        session_id: started.session_id.clone(),
        error: Some(serde_json::json!({ "message": "failed" })),
    };
    let terminals = [
        InstrumentationEvent::MemoryOperationCompleted(completed),
        InstrumentationEvent::MemoryOperationFailed(failed),
    ];
    assert_eq!(
        terminals
            .iter()
            .map(|event| event.kind().as_str())
            .collect::<Vec<_>>(),
        ["memory.operation.completed", "memory.operation.failed"]
    );
    assert!(terminals.iter().all(InstrumentationEvent::is_terminal));
}

/// eve: "preserves the authored fields".
#[test]
fn preserves_the_authored_fields() {
    let flush: Arc<dyn Fn() -> adam_definitions::BoxFuture<'static, ()> + Send + Sync> =
        Arc::new(|| Box::pin(async {}));
    let declaration = define_instrumentation(InstrumentationProviderDefinition {
        name: "authored".into(),
        state_namespace: Some("authored-state".into()),
        flush: Some(flush.clone()),
        ..Default::default()
    });
    let provider = as_instrumentation_provider(&declaration).expect("provider");
    assert_eq!(provider.name, "authored");
    assert_eq!(provider.state_namespace.as_deref(), Some("authored-state"));
    assert!(Arc::ptr_eq(provider.flush.as_ref().expect("flush"), &flush));
}

/// eve: "rejects a value that never went through defineInstrumentation".
#[test]
fn rejects_a_value_that_never_went_through_define_instrumentation() {
    struct ProviderShaped;
    impl InstrumentationExport for ProviderShaped {
        fn name(&self) -> &str {
            "provider-shaped"
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }
    assert!(!is_instrumentation_provider(&Export::Instrumentation(
        Arc::new(ProviderShaped)
    )));
}

/// eve: "rejects %p".
#[test]
fn rejects_p() {
    for value in [
        Export::DisabledTool,
        Export::DisabledRoute,
        Export::Instructions(Arc::new(adam_definitions::InstructionsDefinition {
            content: "provider".into(),
            role: None,
        })),
    ] {
        assert!(!is_instrumentation_provider(&value));
    }
}

/// eve: "is recognizable as a disabled slot rather than a provider".
#[test]
fn is_recognizable_as_a_disabled_slot_rather_than_a_provider() {
    let disabled = disable_instrumentation();
    assert!(is_instrumentation_disabled(&disabled));
    assert!(!is_instrumentation_provider(&disabled));
}

/// eve: "does not treat a provider as a disabled slot".
#[test]
fn does_not_treat_a_provider_as_a_disabled_slot() {
    assert!(!is_instrumentation_disabled(&define_instrumentation(
        InstrumentationProviderDefinition::default()
    )));
}
