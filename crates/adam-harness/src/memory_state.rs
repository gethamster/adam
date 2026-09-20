//! Memory record attribution and canonicalization (`shared/memory-state.ts`).
//!
//! Moved to `adam-context::memory_state` so `adam-memory`'s lifecycle dispatchers (which cannot
//! depend on `adam-harness`) can share it too. Re-exported here so existing `crate::memory_state`
//! call sites in this crate keep compiling unchanged.

pub use adam_context::memory_state::*;
