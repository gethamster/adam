//! Memory operation instrumentation shapes (`instrumentation/memory.ts`).
//!
//! `adam-instrumentation` (the crate that will own the 28-variant `InstrumentationEvent` union,
//! `Dispatcher`, and OTel GenAI span wiring) does not exist yet, and `adam-memory` cannot depend on
//! the runtime/session layer that would host it anyway. These are the framework-context and result
//! shapes the lifecycle dispatchers pass through; [`MemoryInstrumentation`] is the seam a future
//! `adam-instrumentation` bridge implements.
//!
//! eve's `MemoryInstrumentation.execute(operation, execute)` wraps one async call so an OTel
//! implementation can open a span before `execute` runs and close it after. The same effect is
//! expressed here as three imperative calls (`started`/`completed`/`failed`) instead of one
//! higher-order wrapping call, which keeps the trait object-safe without boxing a generic closure
//! per call; an OTel bridge opens its span in `started` and closes it in `completed`/`failed`.

use adam_definitions::BoxError;

/// Standard GenAI memory operations eve can identify from its lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstrumentationMemoryOperationName {
    SearchMemory,
    UpsertMemory,
}

impl InstrumentationMemoryOperationName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SearchMemory => "search_memory",
            Self::UpsertMemory => "upsert_memory",
        }
    }
}

/// One memory record in the OpenTelemetry GenAI memory-records shape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstrumentationMemoryRecord {
    pub content: String,
    pub id: Option<String>,
}

/// Stable framework context for one memory operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstrumentationMemoryOperation {
    pub idempotency_key: String,
    pub operation_name: InstrumentationMemoryOperationName,
    /// The operation phase that caused eve to call the memory provider (`turn.started`,
    /// `compaction.requested`, `compaction.completed`, `turn.completed`). eve-specific context;
    /// `operation_name` is the corresponding OpenTelemetry GenAI operation.
    pub phase: &'static str,
    /// The path-derived memory slot.
    pub slot: String,
    /// The opaque memory scope key, used as eve's memory-store identifier.
    pub store_id: String,
    pub turn_id: Option<String>,
}

/// The terminal details a completed memory operation reports to instrumentation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemoryInstrumentationOutcome {
    /// The number of records the operation returned or changed, when known.
    pub record_count: Option<usize>,
    /// Content. Only populated when the provider's trace policy records outputs.
    pub output_records: Option<Vec<InstrumentationMemoryRecord>>,
}

/// The terminal details an execute closure reports back to [`instrument_memory_operation`].
pub struct MemoryInstrumentationResult<T> {
    pub value: T,
    pub outcome: MemoryInstrumentationOutcome,
}

/// Runtime bridge from memory providers to the active instrumentation pipeline.
#[async_trait::async_trait]
pub trait MemoryInstrumentation: Send + Sync {
    async fn started(&self, operation: &InstrumentationMemoryOperation);
    async fn completed(
        &self,
        operation: &InstrumentationMemoryOperation,
        outcome: &MemoryInstrumentationOutcome,
    );
    async fn failed(&self, operation: &InstrumentationMemoryOperation, error: &str);
}

/// Runs one provider operation under memory instrumentation, when installed
/// (`instrumentMemoryOperation` in eve).
pub async fn instrument_memory_operation<T, Fut>(
    instrumentation: Option<&dyn MemoryInstrumentation>,
    operation: InstrumentationMemoryOperation,
    execute: impl FnOnce() -> Fut,
) -> Result<T, BoxError>
where
    Fut: std::future::Future<Output = Result<MemoryInstrumentationResult<T>, BoxError>>,
{
    let Some(instrumentation) = instrumentation else {
        return Ok(execute().await?.value);
    };
    instrumentation.started(&operation).await;
    match execute().await {
        Ok(result) => {
            instrumentation.completed(&operation, &result.outcome).await;
            Ok(result.value)
        }
        Err(error) => {
            instrumentation.failed(&operation, &error.to_string()).await;
            Err(error)
        }
    }
}
