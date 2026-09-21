//! Reconstruction of the vendored `@chat-adapter/slack` entry points eve's Slack channel imports
//! (`#compiled/@chat-adapter/slack/{api,blocks,format,webhook}.js`).
//!
//! eve vendors the compiled npm package at build time rather than checking it in, so the package
//! source is not part of the eve tree this port reads. Every function here is reconstructed from
//! its eve call sites plus the behaviour eve's own `*.test.ts` files assert, exactly as
//! `adam-chat-adapter` reconstructs the `chat` runtime. Module names mirror the vendored entry
//! points so the mapping stays reviewable.

pub mod api;
pub mod blocks;
pub mod format;
pub mod webhook;
