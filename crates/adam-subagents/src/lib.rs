//! Subagents: local, remote and workspace child dispatch (`subagents/*`,
//! `execution/tools/subagent/*`).

// Dispatch plans and hook payloads carry whole protocol envelopes; boxing them would only move
// the allocation without making a variant smaller (`adam-client`, `adam-evals` do the same).
#![allow(clippy::large_enum_variant, clippy::type_complexity)]
// `HarnessError` is the harness's own error type; the seams below return it verbatim.
#![allow(clippy::result_large_err)]

pub mod activity_work;
pub mod adapter;
pub mod adapter_state;
pub mod agent_handle_errors;
mod answer_receipts;
mod callback_http;
pub mod callback_route;
pub mod callback_step;
pub mod cancel_descendant_turns;
mod child_binding;
mod child_credentials;
pub mod child_runtime;
#[doc(hidden)]
pub use child_binding::ChildBindingLog;
pub mod dynamic_tools;
pub mod event_proxy_step;
pub mod execute_workflow;
pub mod handle_dispatch;
pub mod hitl_proxy;
pub mod http;
pub mod invocation;
pub mod parent_notification;
pub mod parent_result;
pub mod proxied_deliver;
pub mod remote_dispatch;
pub mod remote_route_url;
pub mod runtime;
pub mod start_local;
pub mod start_remote;
pub mod stream_proxy;
pub mod submit_activity;
pub mod task_input_route;
pub mod terminate_child_sessions;
#[cfg(test)]
mod test_support;
pub mod token_budget;
pub mod tool;
pub mod tools;
pub mod workflow_delegate;

mod session_model_override;

mod workflow_answer;
