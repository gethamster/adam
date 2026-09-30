//! `adam-web`: the Leptos CSR chat UI (eve's `client/{react,vue,svelte}` `useAgent` hooks +
//! the `apps/docs/registry/channel/web` chat template), compiled to WASM by `trunk` and embedded
//! into `adam-host` via `rust-embed`.
//!
//! Per the plan's decision 12, this is a browser-hosted CSR app, not a server-rendered one: there
//! is no `ssr`/`hydrate` half. Two halves live in this one crate, split by target so a native
//! `cargo build -p adam-web` never touches Leptos or any wasm-bindgen crate:
//!
//! - **Always compiled** (native *and* wasm32): [`assets`] (the `rust-embed` bundle, read by
//!   `adam-host` on the native side) and [`agent_bridge`] (the target-agnostic glue between
//!   [`adam_client::eve_agent_store::AgentStore`] and a plain, pollable snapshot — this is what
//!   `cargo test -p adam-web` exercises; see `tests/agent_bridge.rs`).
//! - **wasm32 only**: `use_agent` (the actual Leptos hook, a thin `RwSignal` wrapper around
//!   [`agent_bridge::AgentBridge`]) and `app`/`components` (the chat UI itself, driven by
//!   `use_agent::use_agent`). `#[wasm_bindgen(start)]` in `app` is the crate's mount entry
//!   point, invoked by the wasm-bindgen glue `trunk` generates — the only JS in the build
//!   (decision 12).

pub mod agent_bridge;
pub mod assets;
#[cfg(target_arch = "wasm32")]
pub mod auth_shell;
pub mod browser_auth;
pub mod delivery;
#[cfg(target_arch = "wasm32")]
pub mod delivery_ui;

#[cfg(target_arch = "wasm32")]
pub mod app;
#[cfg(target_arch = "wasm32")]
pub mod components;
#[cfg(target_arch = "wasm32")]
pub mod use_agent;
