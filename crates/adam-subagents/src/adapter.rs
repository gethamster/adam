//! The framework adapter that bridges a child subagent session to its parent
//! (`subagents/adapter.ts`).
//!
//! It proxies the child's `input.requested` and authorization events upward so the parent channel
//! can render HITL prompts and route responses back down to the child.

use std::sync::Arc;

use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::ContextReaderExt;
use adam_context::keys::{CONTINUATION_TOKEN_KEY, SESSION_ID_KEY};
use adam_protocol::{
    HookPayload, StreamEventBody, SubagentAuthorizationEvent,
    SubagentAuthorizationEventHookPayload, SubagentInputRequestEvent,
    SubagentInputRequestHookPayload,
};

use crate::adapter_state::{SUBAGENT_ADAPTER_KIND, read_subagent_adapter_state};

/// Resumes one hook on the durable engine. Installed once at boot by
/// [`crate::runtime::install_subagent_runtime`].
pub trait ParentHookResumer: Send + Sync {
    fn resume<'a>(
        &'a self,
        token: &'a str,
        payload: HookPayload,
    ) -> BoxFuture<'a, Result<(), BoxError>>;
}

static RESUMER: std::sync::RwLock<Option<Arc<dyn ParentHookResumer>>> =
    std::sync::RwLock::new(None);

/// Installs the process-wide parent-hook resumer the subagent adapter forwards through.
pub fn set_parent_hook_resumer(resumer: Arc<dyn ParentHookResumer>) {
    *RESUMER.write().unwrap_or_else(|error| error.into_inner()) = Some(resumer);
}

/// Clears the installed resumer (tests).
pub fn clear_parent_hook_resumer() {
    *RESUMER.write().unwrap_or_else(|error| error.into_inner()) = None;
}

fn parent_hook_resumer() -> Option<Arc<dyn ParentHookResumer>> {
    RESUMER
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// The behavior half of [`subagent_adapter`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SubagentAdapterBehavior;

impl AdapterBehavior for SubagentAdapterBehavior {
    fn event_types(&self) -> Vec<&'static str> {
        vec![
            "approval.candidate",
            "approval.settled",
            "authorization.required",
            "authorization.completed",
            "input.requested",
        ]
    }

    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let state = ctx.state_snapshot();
            let Some(state) = read_subagent_adapter_state(Some(&state)) else {
                return Ok(());
            };
            let (child_session_id, child_continuation_token, child_session_inbox) = {
                let guard = ctx.ctx.lock();
                (
                    guard.get(&SESSION_ID_KEY).cloned().unwrap_or_default(),
                    guard
                        .get(&CONTINUATION_TOKEN_KEY)
                        .cloned()
                        .unwrap_or_default(),
                    guard.get(&adam_context::keys::SESSION_INBOX_KEY).cloned(),
                )
            };

            let payload = match event.clone() {
                StreamEventBody::InputRequested(data) => {
                    HookPayload::SubagentInputRequest(SubagentInputRequestHookPayload {
                        call_id: state.call_id.clone(),
                        child_continuation_token,
                        child_session_id: child_session_id.clone(),
                        child_session_inbox,
                        event: SubagentInputRequestEvent {
                            requests: data.requests,
                            sequence: data.sequence,
                            step_index: data.step_index,
                            turn_id: data.turn_id,
                        },
                        kind: Default::default(),
                        subagent_name: state.subagent_name.clone(),
                    })
                }
                other => match SubagentAuthorizationEvent::try_from(other) {
                    Err(_) => return Ok(()),
                    Ok(event) => HookPayload::SubagentAuthorizationEvent(
                        SubagentAuthorizationEventHookPayload {
                            call_id: state.call_id.clone(),
                            child_session_id: child_session_id.clone(),
                            event,
                            kind: Default::default(),
                            subagent_name: state.subagent_name.clone(),
                        },
                    ),
                },
            };

            let Some(resumer) = parent_hook_resumer() else {
                // Without an installed resumer the child cannot reach its parent; failing here
                // parks the child instead of silently dropping a human's prompt.
                return Err("The subagent adapter has no parent hook resumer installed.".into());
            };
            if let Err(error) = resumer
                .resume(&state.parent_continuation_token, payload)
                .await
            {
                tracing::warn!(
                    call_id = %state.call_id,
                    child_session_id = %child_session_id,
                    parent_continuation_token = %state.parent_continuation_token,
                    subagent_name = %state.subagent_name,
                    %error,
                    "failed to forward a child event to its parent"
                );
                return Err(error);
            }
            Ok(())
        })
    }
}

/// The framework subagent adapter, registered through `create_runtime_adapter_registry`'s
/// `framework_adapters`.
pub fn subagent_adapter() -> ChannelAdapter {
    ChannelAdapter {
        kind: SUBAGENT_ADAPTER_KIND.to_string(),
        state: None,
        behavior: Arc::new(SubagentAdapterBehavior),
        activity_presentation: None,
    }
}

/// Registers the subagent adapter on the runtime's framework-adapter set, so every bundle's
/// adapter registry can rehydrate a live subagent adapter for a delegated child run.
pub fn register_subagent_adapter() {
    adam_runtime::compiled_agent_cache::register_framework_adapter(subagent_adapter());
}

/// The framework adapters a deployment with subagents serves: the channel crate's own plus the
/// subagent adapter.
pub fn framework_adapters() -> Vec<ChannelAdapter> {
    let mut adapters = adam_channel::registry::default_framework_adapters();
    adapters.push(subagent_adapter());
    adapters
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_subagent_adapter_declares_the_five_proxied_events() {
        let adapter = subagent_adapter();
        assert_eq!(adapter.kind, SUBAGENT_ADAPTER_KIND);
        assert_eq!(
            adapter.behavior.event_types(),
            vec![
                "approval.candidate",
                "approval.settled",
                "authorization.required",
                "authorization.completed",
                "input.requested",
            ]
        );
        assert!(!adapter.behavior.has_deliver());
    }

    #[test]
    fn the_framework_adapter_set_includes_the_subagent_adapter() {
        assert!(
            framework_adapters()
                .iter()
                .any(|adapter| adapter.kind == SUBAGENT_ADAPTER_KIND)
        );
    }
}
