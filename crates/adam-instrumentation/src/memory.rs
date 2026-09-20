//! Memory operation instrumentation (`instrumentation/memory.ts`).

use adam_definitions::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::dispatch::InstrumentationHooks;

/// Standard GenAI memory operations that eve can identify from its lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstrumentationMemoryOperationName {
    SearchMemory,
    UpsertMemory,
}

/// One memory record in the OpenTelemetry GenAI memory-records shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationMemoryRecord {
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Stable framework context for one memory operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationMemoryOperation {
    pub idempotency_key: String,
    pub operation_name: InstrumentationMemoryOperationName,
    /// The operation phase that caused eve to call the memory provider. This is eve-specific
    /// context; `operation_name` is the corresponding OpenTelemetry GenAI operation.
    pub phase: String,
    /// The path-derived memory slot.
    pub slot: String,
    /// The opaque memory scope key, used as eve's memory-store identifier.
    pub store_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationMemoryOperationStartedEvent {
    pub idempotency_key: String,
    pub operation_name: InstrumentationMemoryOperationName,
    pub phase: String,
    pub slot: String,
    pub store_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub root_session_id: String,
    pub session_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationMemoryOperationCompletedEvent {
    pub idempotency_key: String,
    pub operation_name: InstrumentationMemoryOperationName,
    pub phase: String,
    pub slot: String,
    pub store_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub root_session_id: String,
    pub session_id: String,
    /// The number of records the operation returned or changed, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_count: Option<u64>,
    /// Content. Absent unless this provider's trace policy records inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_records: Option<Vec<InstrumentationMemoryRecord>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentationMemoryOperationFailedEvent {
    pub idempotency_key: String,
    pub operation_name: InstrumentationMemoryOperationName,
    pub phase: String,
    pub slot: String,
    pub store_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub root_session_id: String,
    pub session_id: String,
    /// Content. Absent unless this provider's trace policy records outputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
}

/// The terminal details a memory operation reports to instrumentation.
pub struct MemoryInstrumentationResult<T> {
    pub value: T,
    pub record_count: Option<u64>,
    pub output_records: Option<Vec<InstrumentationMemoryRecord>>,
}

/// Runtime bridge from memory providers to the active instrumentation pipeline.
pub struct MemoryInstrumentation {
    resolve_context: Box<dyn Fn() -> (InstrumentationHooks, String) + Send + Sync>,
    session_id: String,
}

impl MemoryInstrumentation {
    pub fn new(
        session_id: impl Into<String>,
        resolve_context: impl Fn() -> (InstrumentationHooks, String) + Send + Sync + 'static,
    ) -> Self {
        Self {
            resolve_context: Box::new(resolve_context),
            session_id: session_id.into(),
        }
    }

    pub async fn execute<T: Send + 'static>(
        &self,
        operation: InstrumentationMemoryOperation,
        execute: impl FnOnce() -> BoxFuture<
            'static,
            Result<MemoryInstrumentationResult<T>, serde_json::Value>,
        >,
    ) -> Result<T, serde_json::Value> {
        let (hooks, root_session_id) = (self.resolve_context)();
        hooks
            .publish(
                crate::lifecycle::InstrumentationEvent::MemoryOperationStarted(
                    InstrumentationMemoryOperationStartedEvent {
                        idempotency_key: operation.idempotency_key.clone(),
                        operation_name: operation.operation_name,
                        phase: operation.phase.clone(),
                        slot: operation.slot.clone(),
                        store_id: operation.store_id.clone(),
                        turn_id: operation.turn_id.clone(),
                        root_session_id: root_session_id.clone(),
                        session_id: self.session_id.clone(),
                    },
                ),
            )
            .await;
        match execute().await {
            Ok(result) => {
                hooks
                    .publish(
                        crate::lifecycle::InstrumentationEvent::MemoryOperationCompleted(
                            InstrumentationMemoryOperationCompletedEvent {
                                idempotency_key: operation.idempotency_key.clone(),
                                operation_name: operation.operation_name,
                                phase: operation.phase.clone(),
                                slot: operation.slot.clone(),
                                store_id: operation.store_id.clone(),
                                turn_id: operation.turn_id.clone(),
                                root_session_id,
                                session_id: self.session_id.clone(),
                                record_count: result.record_count,
                                output_records: result.output_records,
                            },
                        ),
                    )
                    .await;
                Ok(result.value)
            }
            Err(error) => {
                hooks
                    .publish(
                        crate::lifecycle::InstrumentationEvent::MemoryOperationFailed(
                            InstrumentationMemoryOperationFailedEvent {
                                idempotency_key: operation.idempotency_key,
                                operation_name: operation.operation_name,
                                phase: operation.phase,
                                slot: operation.slot,
                                store_id: operation.store_id,
                                turn_id: operation.turn_id,
                                root_session_id,
                                session_id: self.session_id.clone(),
                                error: Some(error.clone()),
                            },
                        ),
                    )
                    .await;
                Err(error)
            }
        }
    }
}

/// Runs one provider operation under memory instrumentation, when installed.
pub async fn instrument_memory_operation<T: Send + 'static>(
    instrumentation: Option<&MemoryInstrumentation>,
    operation: InstrumentationMemoryOperation,
    execute: impl FnOnce() -> BoxFuture<
        'static,
        Result<MemoryInstrumentationResult<T>, serde_json::Value>,
    >,
) -> Result<T, serde_json::Value> {
    match instrumentation {
        None => Ok(execute().await?.value),
        Some(instrumentation) => instrumentation.execute(operation, execute).await,
    }
}
