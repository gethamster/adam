//! Library half of the `adam` CLI: every command's implementation, plus the `dev` supervisor's
//! internals. Split out from the `adam` binary (`src/main.rs`, which owns only the clap surface
//! and dispatch) so `tests/dev_supervisor.rs` can drive the supervisor directly instead of only
//! through a spawned `adam` subprocess.
#![allow(clippy::disallowed_methods)]

pub mod acp;
pub mod agent_command;
pub mod bridge;
pub mod build;
pub mod channels;
pub mod deploy;
pub mod dev;
pub mod dev_environment;
pub mod eval;
pub mod extension_cmd;
pub mod info;
pub mod init;
pub mod init_agent_workspace;
pub mod integration;
pub mod invoke;
pub mod link;
pub mod live_row;
pub mod logs;
pub mod output_publication;
pub mod project;
pub mod registry_add;
pub mod registry_cmd;
pub mod set;
pub mod setup_tui_bridge;
pub mod shutdown;
pub mod start;
pub mod telemetry;
pub mod trace_detail;
pub mod traces;
pub mod tui_trace_store;
pub mod ui;
pub mod url_target;
