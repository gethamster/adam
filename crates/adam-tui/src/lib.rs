//! `adam-tui`: the `adam dev` terminal UI.
//!
//! A module-for-module port of eve's `packages/eve/src/cli/dev/tui/*` (plus the scripted
//! scenarios under `packages/eve/test/tui-client`). eve hand-rolls ANSI; adam renders through
//! `ratatui` + `crossterm` but keeps the *screen content* identical — the same glyph grammar,
//! slash-command names, key bindings, layouts and strings.
//!
//! Layering: this crate is presentation only. It talks to a running agent through
//! [`adam_client`]'s `AgentStore`, reads the model catalog from [`adam_model`] /
//! [`adam_catalog`], rewrites `agent.rs` through [`adam_source_change`], and reaches the setup
//! wizard / `adam deploy` only through the [`setup_bridge::SetupBridge`] trait object that
//! `adam-cli` supplies. It never depends on the host, session, runtime or harness tiers.
//!
//! Determinism: no module calls the clock, sleeps, or reads the environment directly — every
//! such need goes through [`env::Clock`], [`env::Sleeper`] and [`env::EnvReader`], which the
//! scripted scenario tests replace with deterministic fakes.

#![forbid(unsafe_code)]
// Wire- and UI-shaped enums mirror eve's TypeScript unions verbatim (same rationale as
// `adam-protocol`); boxing every large variant would only obscure them. The renderer's
// state-threading signatures and callback plumbing are inherently wide.
#![allow(clippy::large_enum_variant, clippy::type_complexity)]

pub mod agent_header;
pub mod argument_typeahead;
pub mod blocks;
pub mod client_turns;
pub mod clipboard;
pub mod command_typeahead;
pub mod dev_host;
pub mod dev_rebuild_status;
pub mod dev_watcher_log;
pub mod diagnostic_presentation;
pub mod diagnostics;
pub mod env;
pub mod errors;
pub mod file_content_cache;
pub mod flow_drawer;
pub mod line_diff;
pub mod line_editor;
pub mod log_display_mode;
pub mod markdown;
pub mod mcp_connection_status;
pub mod message_queue;
pub mod mock;
pub mod model_catalog;
pub mod model_login_options;
pub mod model_picker;
pub mod option_row;
pub mod prompt_command_handler;
pub mod prompt_commands;
pub mod provider_picker;
pub mod question_panel;
pub mod rail;
pub mod registry_result_message;
pub mod remote_auth;
pub mod remote_auth_result;
pub mod remote_connection;
pub mod remote_connection_probe;
pub mod remote_connection_types;
pub mod remote_startup;
pub mod run_loop;
pub mod runner;
pub mod runtime_artifacts;
pub mod screen;
pub mod session_hooks;
pub mod setup_bridge;
pub mod setup_commands;
pub mod setup_flow;
pub mod setup_flow_pump;
pub mod setup_issues;
pub mod setup_panel;
pub mod setup_selection_input;
pub mod status_line;
pub mod steering_stream;
pub mod stream_format;
pub mod subagent_pump;
pub mod target;
pub mod terminal_background;
pub mod terminal_input;
pub mod terminal_renderer;
pub mod terminal_text;
pub mod theme;
pub mod todo_panel;
pub mod tool_block_groups;
pub mod tool_format;
pub mod tool_presentation;
pub mod tool_rows;
pub mod trace_store;
pub mod traces;
pub mod tui;
pub mod tui_prompter;
pub mod turn_clock;
pub mod types;
pub mod vercel_status;
pub mod vercel_trusted_sources;
pub mod vercel_trusted_sources_policy;

pub use env::{Clock, EnvReader, Sleeper, SystemClock, SystemEnv, TokioSleeper};
pub use errors::{TuiError, TuiResult};
pub use log_display_mode::LogDisplayMode;
pub use mock::{MockScreen, MockUserInput};
pub use runner::{
    AgentTUIAgentHeader, AgentTUIInputQuestion, AgentTUIInputQuestionResponse, AgentTUIRenderer,
    AgentTUISessionOptions, AgentTUIStreamEvent, AgentTUIStreamUsage, AgentTUIToolApprovalRequest,
    AgentTUIToolApprovalResponse, ConnectionAuthState, ConnectionAuthUpdate, OnboardingReporter,
    Runner, RunnerOptions, ScriptedTurnSource, TurnSource,
};
pub use screen::{Cell, Screen, ScreenGrid};
pub use setup_bridge::SetupBridge;
pub use terminal_renderer::TerminalRenderer;
pub use theme::Theme;
pub use trace_store::{LocalTrace, LocalTraceSpan, TraceStore, TraceStoreEntry};
pub use tui::{TuiOptions, run_tui};
pub use types::{AssistantResponseStatsMode, TerminalPartDisplayMode, TuiDisplayOptions};
