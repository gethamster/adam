//! Authored stream-event hook fan-out (`context/hook-lifecycle.ts`).
//!
//! Errors propagate: the harness error paths convert them into the recoverable `turn.failed`
//! cascade. A failure raised while dispatching `turn.started` or `step.started` is wrapped as
//! [`HarnessError::BoundaryHook`] (eve's `BoundaryHookError`) so the tool loop can recover the
//! turn instead of failing the session.

use std::sync::Arc;

use adam_context::callback_context::build_callback_context_from;
use adam_context::keys::CONTINUATION_TOKEN_KEY;
use adam_context::{ContextReaderExt, SharedContext, scoped};
use adam_definitions::context::SessionContext;
use adam_definitions::hook::{HookAgentInfo, HookChannelInfo, HookContext};
use adam_harness::error::{HarnessError, HarnessResult};
use adam_protocol::StreamEvent;

use crate::hook_registry::RuntimeHookRegistry;
use crate::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};

/// Inputs to [`dispatch_stream_event_hooks`].
pub struct DispatchStreamEventHooksInput<'a> {
    pub ctx: &'a SharedContext,
    pub registry: &'a RuntimeHookRegistry,
    pub event: &'a StreamEvent,
}

/// Fans one runtime stream event out to every matching subscriber.
pub async fn dispatch_stream_event_hooks(
    input: DispatchStreamEventHooksInput<'_>,
) -> HarnessResult<()> {
    let subscribers = input.registry.subscribers(input.event.event_type());
    if subscribers.is_empty() {
        return Ok(());
    }
    let parts = build_hook_context_parts(input.ctx)?;
    for entry in subscribers {
        let handler = entry.handler.clone();
        let event = input.event.clone();
        let outcome = scoped(input.ctx.clone(), handler(event, parts.build())).await;
        if let Err(error) = outcome {
            let error = HarnessError::from_box(error);
            return Err(match input.event.event_type() {
                "turn.started" | "step.started" => HarnessError::boundary_hook(error),
                _ => error,
            });
        }
    }
    Ok(())
}

/// The reusable pieces of the [`HookContext`] surfaced to each handler. `HookContext` itself is
/// not `Clone` (its session handle is a trait object), so it is rebuilt per subscriber.
struct HookContextParts {
    session: Arc<dyn SessionContext>,
    agent_name: String,
    node_id: Option<String>,
    kind: Option<String>,
    continuation_token: Option<String>,
}

impl HookContextParts {
    fn build(&self) -> HookContext {
        HookContext {
            session: self.session.clone(),
            agent: HookAgentInfo {
                name: self.agent_name.clone(),
                node_id: self.node_id.clone(),
            },
            channel: HookChannelInfo {
                kind: self.kind.clone(),
                continuation_token: self.continuation_token.clone(),
            },
        }
    }
}

/// Builds the [`HookContext`] surfaced to one handler.
fn build_hook_context_parts(ctx: &SharedContext) -> HarnessResult<HookContextParts> {
    let guard = ctx.lock();
    let bundle = guard
        .require(&BUNDLE_KEY)
        .map_err(HarnessError::Context)?
        .clone();
    let kind = guard.get(&CHANNEL_KEY).map(|adapter| adapter.kind.clone());
    let continuation_token = guard.get(&CONTINUATION_TOKEN_KEY).cloned();
    let callback_ctx = build_callback_context_from(&*guard).map_err(HarnessError::Context)?;
    let turn_agent = bundle.turn_agent();
    Ok(HookContextParts {
        session: Arc::new(callback_ctx) as Arc<dyn SessionContext>,
        agent_name: turn_agent.id.clone(),
        node_id: bundle.node_id.clone(),
        kind,
        continuation_token,
    })
}
