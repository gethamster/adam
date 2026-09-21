//! `adam-memory`: eve's `public/memory/*` and the resolver/provider-driven slice of
//! `context/memory-lifecycle.ts` / `context/memory-event-lifecycle.ts`.
//!
//! - [`mod@file`]: the bounded memory file provider (`fileMemory()`), its storage seam
//!   ([`file::MemoryDocumentBackend`]) and backends (in-memory, lazy, fs, sqlite, object_store),
//!   and format v1 parse/format.
//! - [`resolved`]: [`resolved::ResolvedMemoryDefinition`], the compiled-source-resolved
//!   `MemoryDefinition` the dispatchers and (later) `adam-runtime`/`adam-session` share.
//! - [`instrumentation`]: memory operation instrumentation shapes.
//! - [`dispatch`]: the lifecycle dispatchers over `adam_context::ContextContainer`.
//!
//! `define_memory`, `MemoryDefinition`, and the `MemoryProvider` trait already live in
//! `adam_definitions::memory` (the `Export::Memory` variant requires them there); this crate
//! consumes that trait rather than redefining it.

pub mod dispatch;
pub mod file;
pub mod instrumentation;
pub mod resolved;

pub use dispatch::{
    CompactionCompletedInput, CompactionRequestedInput, MemoryDispatchError, MemoryLifecycleEvent,
    MemoryLifecycleEventInput, TurnCompletedInput, TurnStartedInput,
    dispatch_memory_compaction_completed, dispatch_memory_compaction_requested,
    dispatch_memory_lifecycle_event, dispatch_memory_turn_completed, dispatch_memory_turn_started,
    memory_operation_id,
};
pub use instrumentation::{
    InstrumentationMemoryOperation, InstrumentationMemoryOperationName,
    InstrumentationMemoryRecord, MemoryInstrumentation, MemoryInstrumentationOutcome,
    MemoryInstrumentationResult, instrument_memory_operation,
};
pub use resolved::ResolvedMemoryDefinition;

// Re-exported so callers of `adam-memory` don't also need a direct `adam-definitions` dependency
// just to build a `MemoryDefinition`/`MemoryProvider`.
pub use adam_definitions::memory::{
    self as definitions, MemoryDefinition, MemoryProvider, MemoryScope, MemoryScopeValue,
    MemoryVisibility, by_principal, default_namespace,
};
