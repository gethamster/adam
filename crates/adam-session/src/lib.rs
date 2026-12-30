//! `adam-session`: eve's `execution/*` tier.
//!
//! A session is one long-lived durable workflow run (`session_id == run_id`) that executes every
//! turn inline. Ingress is the [`adam_channel::Runtime`] trait, implemented by
//! [`workflow_runtime::SessionRuntime`]: `send`, `cancel`, `compact`, `clear` and `reset` are
//! hook resumes into the session's inbox, and the event stream is the run's own append-only
//! stream.
//!
//! Module names mirror eve's file names one-to-one so the two trees can be reviewed side by
//! side. Two eve families are intentionally absent: `session/handoff*.ts` (adam's engine gives
//! streams that outlive their run, so a session never has to move its stream to a successor) and
//! `legacy-session/*` (retained events are converted read-only by `adam-protocol::current_history`).

// The session tier is an I/O crate: the `SessionRuntime` ingress, its steps and the workflow-tool
// bridge all touch the world. Determinism is enforced where it matters — the workflow bodies in
// `session::entry`, `session::program`, `session::turn`, `session::timeout_workflow` and
// `tools::*` reach the world only through `WorkflowCtx` and the journaled steps in this crate.
#![allow(
    clippy::disallowed_methods,
    clippy::result_large_err,
    clippy::large_enum_variant,
    clippy::type_complexity,
    clippy::too_many_arguments
)]

pub mod activity_cohort;
pub mod activity_collector;
pub mod activity_route;
pub mod agent_handle_errors;
pub mod allowance_top_up;
pub mod authorization_callback_match;
pub mod cancel_indexed_session_tasks_step;
pub mod cancelled_model_call_batch;
pub mod cancelled_turn_message;
pub mod channel_context;
mod channel_source;
pub mod child_session_runtime;
pub mod child_session_steps;
mod child_turn_observation;
pub mod compaction;
pub mod connection_authorization_resume;
pub mod connection_provider;
pub mod continuation_conflict_step;
pub mod coordination_dispatch_step;
pub mod create_session_step;
pub mod deliver_payloads;
#[cfg(test)]
#[path = "../tests/support/drive_limit.rs"]
mod drive_limit;
pub mod durable_session_store;
pub mod effective_agent_config;
pub mod effective_output_schema;
pub mod error;
pub mod eve_workflow_attributes;
mod failure_log_reason;
pub mod history_view;
pub mod hook_ownership;
#[doc(hidden)]
pub mod inline_completion;
pub mod model_call_batching;
pub mod ndjson_stream;
pub mod node_step;
pub mod reconcile_session_continuation_token;
pub mod report_dropped_wire_payload_step;
pub mod run_session_limits;
pub mod runtime_context;
pub mod sandbox_provider;
pub mod scheduled_launch_delivery;
pub mod session;
pub mod session_activity;
pub mod session_activity_projection;
pub mod session_activity_renderer_step;
pub mod session_inbox;
pub mod session_workflow_tool_run;
pub mod settle_cancelled_turn_step;
pub mod skills_provider;
pub mod task_event_callback;
pub mod task_input_capability;
pub mod tasks;
pub mod terminal_session_event;
pub mod tools;
mod usage_handoff;
pub mod workflow_callback_url;
pub mod workflow_errors;
pub mod workflow_registry;
pub mod workflow_runtime;
pub mod workflow_webhook_route;

pub use child_session_runtime::{
    CHILD_SESSION_RUNTIME_KEY, ChildSessionRuntime, RootOnlyChildSessionRuntime, RoutedDelivery,
    SessionStateTransition, child_session_runtime, set_child_session_runtime,
};
pub use connection_authorization_resume::SessionResumeAuthorizationCallback;
pub use connection_provider::{
    RuntimeConnectionRegistry, connection_registry_for_session, forget_connection_registry,
    install_connection_context,
};
pub use durable_session_store::{DURABLE_SESSION_VERSION, DurableSession, DurableSessionState};
pub use error::{SessionError, SessionResult};
pub use node_step::{
    default_model_catalog, default_model_resolver, default_prepared_tool_lowering,
    install_default_harness_clock, install_default_model_catalog, install_default_model_resolver,
    install_default_prepared_tool_lowering,
};
pub use sandbox_provider::{
    SandboxProvider, default_sandbox_backend, install_default_sandbox_backend,
};
pub use session::entry::workflow_entry;
pub use session::event_sink::{NoSessionEventSinkExtensions, SessionEventSinkExtensions};
pub use session::instrumentation::{
    BindSessionInstrumentationInput, BindTerminalSessionEventInput, BoundSessionInstrumentation,
    BoundTerminalSessionEvent, PublishBackgroundTaskSettlementsInput,
    SessionInstrumentationInstaller, install_session_instrumentation,
    reset_session_instrumentation, session_instrumentation_installer,
};
pub use session::timeout::DEFAULT_SESSION_TIMEOUT_MS;
pub use skills_provider::SkillsProvider;
pub use tools::registry::{register_workflow, register_workflow_tools};
pub use workflow_registry::{register_framework_workflow_tools, register_session_workflows};
pub use workflow_runtime::{SessionRuntime, SessionRuntimeConfig};

mod invocation_start;

/// Native model-free compiled authored tool invocation.
pub mod invoke_tool;
