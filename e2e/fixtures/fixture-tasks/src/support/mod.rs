//! Plain helper modules for the workflow-tool/channel bodies (eve's `agent/lib/*.ts`).
//!
//! These carry no tool/channel identity of their own, so they live outside `agent/` entirely
//! (see `src/main.rs`) instead of under `agent/lib/`, where adam-discover's `lib/` convention
//! would require each file to export `__adam_default` like a slot module.

pub mod lifecycle;
