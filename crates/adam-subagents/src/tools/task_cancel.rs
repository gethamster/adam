//! Cancelling child turns still owned by a background task
//! (`execution/tools/subagent/task-cancel.ts`).

use std::sync::Arc;

use adam_channel::runtime::{Runtime, RuntimeExt};
use adam_context::ContextContainer;
use adam_context::ContextReaderExt;
use adam_context::keys::DurableDynamicSubagentSelectionValue;
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::{AgentAddress, AgentHandle};
use adam_harness::types::SessionStateMap;
use adam_runtime::lifecycles::dynamic_subagent_lifecycle::get_dynamic_subagent_selection;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;

use crate::http::RemoteHttp;
use crate::remote_dispatch::{cancel_remote_agent_turn, resolve_remote_agent_for_action};

/// Cancels all child turns still claimed by one owner (a background task, or a completed
/// workflow-tool run).
pub async fn cancel_agent_invocation_owner(
    ctx: &ContextContainer,
    owner_id: &str,
    state: Option<&SessionStateMap>,
    local_runtime: Arc<dyn Runtime>,
    http: &dyn RemoteHttp,
) -> Result<(), String> {
    let handles: Vec<AgentHandle> = read_agent_handles(state)
        .into_iter()
        .filter(|handle| {
            matches!(handle, AgentHandle::Claimed { owner_id: owner, .. } if owner == owner_id)
        })
        .collect();
    if handles.is_empty() {
        return Ok(());
    }
    let mut failures: Vec<String> = Vec::new();
    for handle in &handles {
        let Some(address) = handle.address() else {
            continue;
        };
        match address {
            AgentAddress::Remote {
                session_id, url, ..
            } => {
                let Some(bundle) = ctx.get(&BUNDLE_KEY).cloned() else {
                    failures.push("The compiled bundle is missing from the run context.".into());
                    continue;
                };
                let identity = handle.identity();
                let selection = get_dynamic_subagent_selection(ctx, &identity.node_id);
                let dynamic_remote_agent = match &selection {
                    Some(DurableDynamicSubagentSelectionValue::Remote { remote_agent, .. }) => {
                        Some(remote_agent.clone())
                    }
                    _ => None,
                };
                match resolve_remote_agent_for_action(
                    bundle.subagent_registry(),
                    &identity.node_id,
                    &identity.name,
                    dynamic_remote_agent.as_ref(),
                    None,
                ) {
                    Err(error) => failures.push(error.to_string()),
                    Ok(remote) => {
                        let remote = adam_runtime::types::ResolvedRuntimeRemoteAgentNode {
                            url: url.clone(),
                            ..remote
                        };
                        if let Err(error) =
                            cancel_remote_agent_turn(http, &remote, session_id, None, None, None)
                                .await
                        {
                            failures.push(error.to_string());
                        }
                    }
                }
            }
            other => {
                if let Err(error) = local_runtime
                    .cancel_session(other.session_id(), adam_protocol::CancelCommand::default())
                    .await
                {
                    failures.push(error.to_string());
                }
            }
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Failed to cancel owned agent turns.: {}",
            failures.join("; ")
        ))
    }
}
