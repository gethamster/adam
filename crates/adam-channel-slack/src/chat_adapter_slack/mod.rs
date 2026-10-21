//! Reconstruction of the vendored `@chat-adapter/slack` entry points eve's Slack channel imports
//! (`#compiled/@chat-adapter/slack/{api,blocks,format,webhook}.js`).
//!
//! The original port reconstructed these entry points from Eve's call sites and tests. The
//! upstream catch-up now also reads pinned Chat SDK source and regressions directly. Source,
//! native behavior and remaining differences are recorded in `docs/upstream-channels.md`.
//! `layout` exposes typed body extraction independently from Eve's richer context extension.

pub mod api;
pub mod blocks;
pub mod format;
pub mod layout;
pub mod webhook;
