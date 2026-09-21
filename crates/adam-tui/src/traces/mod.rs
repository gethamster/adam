//! Port of eve's `cli/dev/tui/traces/*`: the `/traces` viewer.
//!
//! The viewer is a full-screen view layered over the transcript. It lists the traces in the
//! local spool, opens one as a span tree or a reconstructed conversation, and lets the user
//! move through them with the same key grammar as the rest of the TUI. It reads the spool only
//! through [`crate::trace_store::TraceStore`], so `adam-tui` never depends on `adam-tracing`.

pub mod trace_content;
pub mod trace_conversation;
pub mod trace_surfaces;
pub mod trace_view;
pub mod trace_viewer_session;
pub mod trace_viewer_state;
