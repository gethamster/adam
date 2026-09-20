//! Overlaying current dynamic credentials without replacing stored delivery coordinates
//! (`subagents/continuation-bundle.ts`).
//!
//! eve rewrites the compiled bundle's subagent registry so a continuation resolves the *current*
//! dynamic remote agent while still delivering to the address recorded on the handle. adam keeps
//! the bundle immutable and passes the overlay explicitly:
//! [`crate::remote_dispatch::resolve_remote_agent_for_action`] takes the dynamic config and its
//! credentials, and the delivery site substitutes the handle's recorded `url`. This module owns
//! the rule that picks the overlay.

use adam_context::ContextContainer;
use adam_context::keys::{DurableDynamicSubagentSelectionValue, DynamicRemoteAgentConfig};
use adam_protocol::RuntimeAgentDispatchRequest;
use adam_runtime::lifecycles::dynamic_subagent_lifecycle::get_dynamic_subagent_selection;

/// The dynamic remote agent a continuation must resolve against, if any.
///
/// Only a `remote-agent-call` can carry one; a local subagent continuation always resolves
/// through its recorded node.
pub fn agent_continuation_dynamic_remote_agent(
    ctx: &ContextContainer,
    action: &RuntimeAgentDispatchRequest,
    node_id: &str,
) -> Option<DynamicRemoteAgentConfig> {
    if !matches!(action, RuntimeAgentDispatchRequest::RemoteAgentCall { .. }) {
        return None;
    }
    match get_dynamic_subagent_selection(ctx, node_id) {
        Some(DurableDynamicSubagentSelectionValue::Remote { remote_agent, .. }) => {
            Some(remote_agent)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::JsonObject;

    fn local_action() -> RuntimeAgentDispatchRequest {
        RuntimeAgentDispatchRequest::SubagentCall {
            call_id: "c".into(),
            description: String::new(),
            input: JsonObject::new(),
            name: "writer".into(),
            node_id: "n".into(),
            subagent_name: "writer".into(),
        }
    }

    #[test]
    fn a_local_continuation_never_takes_a_remote_overlay() {
        let ctx = ContextContainer::new();
        assert_eq!(
            agent_continuation_dynamic_remote_agent(&ctx, &local_action(), "n"),
            None
        );
    }
}
