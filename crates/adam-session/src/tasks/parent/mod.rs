//! The parent (session) side of a session-owned workflow tool run (`execution/tasks/parent/*`).

pub mod control_shared;
pub mod delegate;
pub mod dispatch;
pub mod hitl_proxy_steps;
pub mod run_parent;
pub mod steer_seam;
pub mod subagent_task_projection;
pub mod task_cancel;
pub mod tool_execution;
