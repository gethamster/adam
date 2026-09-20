//! Builds the resolve context handed to dynamic resolvers (`context/dynamic-resolve-context.ts`).

use adam_definitions::dynamic::{
    DynamicResolveContext, ResolveChannelInfo, ResolveModelRef, ResolveSessionInfo,
};
use adam_protocol::{ModelMessage, SessionAuth};

use crate::effective_model::get_effective_model_selection;
use crate::error::ContextResult;
use crate::key::{ContextReader, ContextReaderExt};
use crate::keys::{
    AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, CONTINUATION_TOKEN_KEY, CONVERSATION_CONTEXT_KEY,
    INITIATOR_AUTH_KEY, SESSION_ID_KEY,
};

/// Builds the [`DynamicResolveContext`] from the active context.
///
/// Shared by the dynamic lifecycle dispatchers (tools, skills, instructions, ...) so resolver
/// handlers receive a consistent context shape. `channel_kind` is the active channel adapter's
/// kind, which the runtime reads from its own `eve.channel` key.
pub fn build_resolve_context(
    ctx: &(impl ContextReader + ?Sized),
    messages: Vec<ModelMessage>,
    channel_kind: Option<String>,
) -> ContextResult<DynamicResolveContext> {
    let session_id = ctx.get(&SESSION_ID_KEY).cloned().unwrap_or_default();
    let current_auth = ctx.get(&AUTH_KEY).cloned().flatten();
    let initiator_auth = ctx.get(&INITIATOR_AUTH_KEY).cloned().flatten();
    let continuation_token = ctx.get(&CONTINUATION_TOKEN_KEY).cloned();
    let channel_instrumentation = ctx.get(&CHANNEL_INSTRUMENTATION_KEY);
    let effective_model = get_effective_model_selection(ctx)?;

    Ok(DynamicResolveContext {
        abort: None,
        model: effective_model.map(|selection| ResolveModelRef {
            id: selection.reference.id().to_string(),
        }),
        session: ResolveSessionInfo {
            id: session_id,
            auth: SessionAuth {
                current: current_auth,
                initiator: initiator_auth,
            },
        },
        channel: ResolveChannelInfo {
            kind: channel_kind,
            continuation_token,
            metadata: channel_instrumentation.map(|projection| projection.metadata.clone()),
        },
        conversation: ctx.get(&CONVERSATION_CONTEXT_KEY).cloned(),
        messages,
    })
}
