//! Runtime-side entry to `context/dynamic-resolve-context.ts`.
//!
//! `adam-context` owns [`adam_context::dynamic_resolve_context::build_resolve_context`], which
//! reads a borrowed context. The lifecycle dispatchers hold a [`SharedContext`] and need the
//! active channel adapter's kind, which only the runtime can read (`eve.channel` is a
//! runtime-tier key whose codec lives in [`crate::runtime_context_keys`]). This module joins the
//! two so every dispatcher builds the same resolve context eve does.

use adam_context::dynamic_resolve_context::build_resolve_context;
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::dynamic::DynamicResolveContext;
use adam_protocol::ModelMessage;

use crate::BoxError;
use crate::runtime_context_keys::CHANNEL_KEY;

/// The active channel adapter's kind (`getAdapterKind(ctx.get(ChannelKey))`).
pub fn active_channel_kind(ctx: &SharedContext) -> Option<String> {
    ctx.lock().get(&CHANNEL_KEY).map(|a| a.kind.clone())
}

/// Builds the [`DynamicResolveContext`] handed to every dynamic resolver.
///
/// `channel_kind` overrides the adapter kind read from context; the dispatchers pass the value
/// they already resolved so one event fan-out reads the adapter once.
pub fn build_lifecycle_resolve_context(
    ctx: &SharedContext,
    messages: Vec<ModelMessage>,
    channel_kind: Option<String>,
) -> Result<DynamicResolveContext, BoxError> {
    let guard = ctx.lock();
    let kind = channel_kind.or_else(|| guard.get(&CHANNEL_KEY).map(|a| a.kind.clone()));
    build_resolve_context(&*guard, messages, kind).map_err(|error| Box::new(error) as BoxError)
}
