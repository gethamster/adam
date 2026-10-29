//! `adam-model`: adam's own streaming language-model client.
//!
//! eve delegates model calls to the Vercel AI SDK; adam talks to providers directly. The crate
//! exposes one [`LanguageModel`] trait with a streaming [`ModelStreamPart`] vocabulary that mirrors
//! the AI SDK v3 stream parts the harness consumes, provider clients for Anthropic Messages, OpenAI
//! Chat Completions, OpenAI Responses and any OpenAI-compatible gateway, deterministic
//! [`mock::MockModel`] and [`bootstrap::BootstrapModel`] implementations, token pricing, the
//! structured [`evaluate()`] helper and the `auto()` model router.
//!
//! This crate performs network I/O and reads process configuration; it never runs inside a
//! durable workflow body, so the workflow-body method restrictions do not apply here.
#![allow(clippy::disallowed_methods)]
// `ModelError::ApiCall` carries the provider's response body and parsed JSON so callers can
// classify failures; boxing it would push that cost into every provider client instead.
#![allow(clippy::result_large_err)]

pub mod approval;
pub mod auto;
pub mod bootstrap;
pub mod catalog;
pub mod error;
pub mod evaluate;
pub mod files;
pub mod gateway_models;
pub mod host_model;
pub mod http;
pub mod mock;
pub mod mock_authored;
pub mod model;
pub mod model_auth;
pub mod pricing;
pub mod prompt_cache;
pub mod providers;
pub mod resolve;
pub mod sse;
pub mod types;
pub mod usage;
pub mod web_search;

pub use approval::{AutoApprovalOptions, always, auto as auto_approval, never, once};
pub use auto::*;
pub use bootstrap::*;
pub use catalog::*;
pub use error::*;
pub use evaluate::*;
pub use mock::*;
pub use mock_authored::{
    MOCK_RUNTIME_MODEL_PROVIDER, MockAuthoredModel, should_mock_authored_runtime_models,
};
pub use model::*;
pub use pricing::*;
pub use prompt_cache::*;
pub use resolve::*;
pub use types::*;
pub use usage::*;
pub use web_search::*;
