//! The bootstrap context of one run (`execution/runtime-context.ts`).

use adam_channel::runtime::RunInput;
use adam_context::ContextContainer;
use adam_context::keys::*;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CompiledBundle};

use crate::channel_context::set_channel_context;
use crate::error::SessionResult;
use crate::eve_workflow_attributes::{derive_session_title, derive_session_title_from_text};

/// Builds the bootstrap [`ContextContainer`] for one run.
///
/// `run.limits` deliberately never enters the context: inherited limits ride the typed
/// workflow-entry payload into the create-session step and live on the session from then on.
pub fn build_run_context(
    bundle: CompiledBundle,
    run: &RunInput,
) -> SessionResult<ContextContainer> {
    let mut ctx = ContextContainer::new();
    ctx.set(&BUNDLE_KEY, bundle);
    set_channel_context(&mut ctx, run.adapter.clone());
    if let Some(conversation_id) = &run.conversation_id {
        ctx.set(&CONVERSATION_ID_KEY, conversation_id.clone());
    }
    if run.parent.is_none() {
        // eve: `deriveSessionTitle(run.title ?? run.input.message)`.
        let title = match &run.title {
            Some(title) => derive_session_title_from_text(title),
            None => run.input.message.as_ref().and_then(derive_session_title),
        };
        if let Some(title) = title {
            ctx.set(&SESSION_TITLE_KEY, title);
        }
    }
    if let Some(metadata) = &run.channel_metadata {
        ctx.set(&CHANNEL_INSTRUMENTATION_KEY, metadata.clone());
    }
    if let Some(continuation_token) = &run.continuation_token {
        ctx.set(&CONTINUATION_TOKEN_KEY, continuation_token.clone());
        ctx.set(
            &CONTINUATION_HOOK_TOKENS_KEY,
            vec![continuation_token.clone()],
        );
    }
    ctx.set(&MODE_KEY, run.mode);
    ctx.set(&AUTH_KEY, run.auth.clone());
    if run.initiator_auth.is_some() || run.input.message.is_some() {
        ctx.set(&INITIATOR_AUTH_KEY, run.effective_initiator_auth());
    }
    if let Some(capabilities) = run.capabilities {
        ctx.set(&CAPABILITIES_KEY, capabilities);
    }
    if let Some(request_id) = &run.request_id {
        ctx.set(&CHANNEL_REQUEST_ID_KEY, request_id.clone());
    }
    // A session created inside a schedule dispatch carries that schedule's provenance.
    let schedule_id = adam_context::container::current_context().and_then(|scope| {
        adam_context::ContextReaderExt::get(&*scope.lock(), &SCHEDULE_ID_KEY).cloned()
    });
    if let Some(schedule_id) = schedule_id {
        ctx.set(&SCHEDULE_ID_KEY, schedule_id);
    }
    if let Some(delivery) = &run.delivery {
        ctx.set(&CHANNEL_DELIVERY_KEY, delivery.clone());
    }
    if let Some(callback) = &run.callback {
        ctx.set(&SESSION_CALLBACK_KEY, callback.clone());
    }
    if let Some(observer) = &run.activity_observer {
        ctx.set(&ACTIVITY_OBSERVER_KEY, observer.clone());
    }
    if let Some(parent) = &run.parent {
        ctx.set(&PARENT_SESSION_KEY, parent.clone());
    }
    if let Some(trace) = &run.parent_trace_context {
        ctx.set(&PARENT_TRACE_CONTEXT_KEY, trace.clone());
    }
    if let Some(conversation) = &run.inherited_conversation {
        ctx.set(&CONVERSATION_CONTEXT_KEY, conversation.clone());
    }
    Ok(ctx)
}
