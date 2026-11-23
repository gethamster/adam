//! `adam-context`: eve's `context/*` tier.
//!
//! A [`ContextContainer`] backs one execution scope. Durable values are serialized across
//! workflow steps and turns; virtual values are rebuilt each step by framework providers and are
//! never serialized. Authored callbacks reach the active container through the ambient scope
//! ([`load_context`]), which is a plain thread-local stack driven by [`scoped`] futures so the
//! crate needs no async runtime.
//!
//! Keys are typed [`ContextKey`]s registered process-wide (through `inventory` for statics, or on
//! first use) so [`deserialize_context`] can resolve serialized slot names back to codecs.

// Persisted unions mirror eve's discriminated unions verbatim; boxing would only obscure them.
#![allow(clippy::large_enum_variant)]

pub mod accessors;
pub mod approval_recheck;
pub mod approved_call;
pub mod callback_context;
pub mod channel_completion;
pub mod container;
#[doc(hidden)]
pub mod credential_restore;
pub mod durable_callbacks;
#[doc(hidden)]
pub mod dynamic_evaluation;
pub mod dynamic_memo;
pub mod dynamic_resolve_context;
pub mod dynamic_tool_metadata;
pub mod effective_model;
pub mod emission_state;
pub mod error;
pub mod key;
pub mod key_names;
pub mod keys;
pub mod lifecycles;
pub mod memory_state;
pub mod nested_actions;
pub mod provider;
pub mod sandbox_access;
mod sandbox_filesystem_abort;
pub mod serialize;
pub mod serialized_dynamic_model_selection;
pub mod session_provider;
pub mod state;
pub mod state_layout;
pub mod tool_context;

pub use accessors::*;
pub use callback_context::*;
pub use container::*;
pub use durable_callbacks::*;
pub use dynamic_resolve_context::*;
pub use dynamic_tool_metadata::*;
pub use effective_model::*;
pub use emission_state::*;
pub use error::*;
pub use key::*;
pub use key_names::*;
pub use keys::*;
pub use lifecycles::*;
pub use memory_state::*;
pub use provider::*;
pub use sandbox_access::*;
pub use serialize::*;
pub use serialized_dynamic_model_selection::*;
pub use session_provider::*;
pub use state::{StateHandle, define_state};
pub use tool_context::*;

// Re-exported for the `context_key!` macro.
#[doc(hidden)]
pub use inventory;
