//! Plain helper modules for the workflow-tool bodies (eve's `agent/lib/*.ts`).
//!
//! These carry no tool/channel/connection identity of their own, so they live outside `agent/`
//! entirely (see `src/main.rs`) instead of under `agent/lib/`, where adam-discover's `lib/`
//! convention would require each file to export `__adam_default` like a slot module.

pub mod fake_auth;
pub mod fake_service;
pub mod plan;
pub mod subagent_hook_audit;
pub mod webhook;
