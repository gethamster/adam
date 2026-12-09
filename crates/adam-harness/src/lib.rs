//! `adam-harness`: the eve tool-loop harness (`packages/eve/src/harness/*`) on adam's own model
//! client.
//!
//! One harness step runs exactly one model call with inline tool execution, emits the v25 stream
//! events for it, and returns the updated durable session plus an instruction for the session
//! loop (`StepNext`). Everything eve delegates to the AI SDK `ToolLoopAgent` (`stopWhen:
//! isStepCount(1)`) is implemented here in [`model_call`]: tool-set assembly, approval gates,
//! parallel inline tool execution, approval-resume, and the step result projection.
//!
//! Module names mirror eve's file names one-to-one so the two trees can be reviewed side by side.

// The harness is an I/O crate: it drives real model calls, retries with wall-clock backoff and
// stamps approval deadlines. The workflow-body determinism rules in `clippy.toml` apply to the
// session workflow bodies that call it, not to the harness itself.
#![allow(
    clippy::disallowed_methods,
    clippy::result_large_err,
    clippy::large_enum_variant,
    clippy::type_complexity,
    clippy::too_many_arguments
)]

pub mod action_presentation;
pub mod action_result_helpers;
pub mod action_results;
pub mod active_turn_id;
pub mod advertised_tools;
pub mod agent_approval;
pub mod announcements;
pub mod applied_session;
pub mod approval_candidates;
pub mod approval_delivery_coordinator;
pub mod approval_memory;
#[doc(hidden)]
pub mod approval_tool_bindings;
mod attachment_fetch;
pub mod attachment_staging;
mod attempt_usage;
pub mod authorization;
pub mod background_tools;
pub mod cancelled_turn_emission;
pub mod compaction;
pub mod compaction_prompt;
pub mod coordination;
pub mod current_messages;
pub mod dynamic_tools;
pub mod emission;
pub mod emission_state;
pub mod error;
pub mod execute_tool;
pub mod final_output;
pub mod finish_reason;
pub mod generation_steering;
pub mod handles;
mod held_turn;
pub mod history_view;
pub mod hitl;
pub mod inline_completion;
pub mod inline_tool_authorization;
pub mod input_extraction;
pub mod input_request_class;
pub mod input_request_resolution;
pub mod input_requests;
pub mod interruptible_stream;
pub mod memory_state;
pub mod messages;
pub mod model_call;
pub mod model_call_error;
pub mod model_call_recovery;
#[doc(hidden)]
pub mod native_call_publication;
pub mod ordered_stream_emitter;
pub mod pending_input_batches;
pub mod presentation_text;
mod prompt_origins;
pub mod prompt_selection;
#[doc(hidden)]
pub mod provider_call_ids;
pub mod provider_safety;
pub mod provider_tool_history;
pub mod provider_tools;
pub mod proxy_input_requests;
pub mod request_envelope;
pub mod request_input_tool;
pub mod runtime_action_settlement_state;
pub mod semantic_errors;
pub mod session_limit_continuation;
pub mod session_limit_enforcement;
pub mod session_stream_write_error;
pub mod session_usage_limits;
mod signin_resume;
pub mod stale_input_responses;
mod steered_sign_in;
pub mod step_hooks;
pub mod stream_actions;
mod task_prompt_publication;
pub mod terminal_sign_in;
pub mod token_estimate;
pub mod tool_auth;
pub mod tool_call_action;
pub mod tool_call_input_errors;
mod tool_history_repair;
pub mod tool_interrupts;
pub mod tool_loop;
pub mod tool_model_output;
pub mod tool_output_serialization;
pub mod tool_presentation;
pub mod tools;
pub mod turn_cancellation;
pub mod turn_client_context;
mod turn_input;
pub mod turn_tag_state;
pub mod types;
pub mod workflow_admission;
pub mod workflow_stream_error;

pub use error::*;
pub use execute_tool::*;
pub use tool_loop::*;
pub use types::*;

#[doc(hidden)]
pub mod usage_handoff;

#[doc(hidden)]
pub mod clear_context;

pub mod session_history;
