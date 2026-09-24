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
                        if let Err(error) = cancel_remote_agent_turn(
                            http,
                            &remote,
                            session_id,
                            None,
                            Some(true),
                            None,
                            None,
                        )
                        .await
                        {
                            failures.push(error.to_string());
                        }
                    }
                }
            }
            other => {
                if let Err(error) = local_runtime
                    .cancel_session(
                        other.session_id(),
                        adam_protocol::CancelCommand {
                            tasks: Some(true),
                            ..Default::default()
                        },
                    )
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

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/task-cancel.test.ts`.
    //!
    //! eve has two entry points (`cancelBackgroundAgentTask` for a background task entry and
    //! `cancelAgentInvocationOwnerStep` for a waiting owner) over one `cancelOwnedAgentTurns`; adam
    //! exposes the shared core, which both of adam's callers (`cancel_task_owned_work`,
    //! `cancel_workflow_agent_owner`) invoke.

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use crate::test_support::RecordingRuntimes;
    use adam_harness::handles::store::{AgentHandleStore, set_agent_handle_store};
    use serde_json::json;

    fn claimed(id: &str, owner_id: &str) -> AgentHandle {
        serde_json::from_value(json!({
            "phase": "claimed",
            "ownerId": owner_id,
            "operationId": format!("op-{id}"),
            "identity": { "id": id, "name": "research", "nodeId": "subagents/research" },
            "address": {
                "kind": "agent/local",
                "sessionId": id,
                "continuationToken": format!("token-{id}"),
            },
        }))
        .expect("claimed handle")
    }

    fn state() -> SessionStateMap {
        let available: AgentHandle = serde_json::from_value(json!({
            "phase": "available",
            "identity": { "id": "idle", "name": "research", "nodeId": "subagents/research" },
            "address": { "kind": "agent/local", "sessionId": "idle", "continuationToken": "idle" },
        }))
        .expect("available handle");
        set_agent_handle_store(
            None,
            &AgentHandleStore {
                handles: vec![
                    claimed("child-a", "owner"),
                    claimed("child-b", "owner"),
                    claimed("other-child", "other-owner"),
                    available,
                ],
                extra: Default::default(),
            },
        )
        .expect("handle store")
    }

    async fn cancel(runtimes: &RecordingRuntimes) -> Result<(), String> {
        let state = state();
        cancel_agent_invocation_owner(
            &ContextContainer::new(),
            "owner",
            Some(&state),
            runtimes.runtime.clone(),
            &FakeRemoteHttp::constant(500, ""),
        )
        .await
    }

    fn dispatched(runtimes: &RecordingRuntimes) -> Vec<String> {
        runtimes.runtime.dispatched.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn cancels_every_claimed_child_of_a_background_or_waiting_owner_leaving_unrelated_children_alone()
     {
        let runtimes = RecordingRuntimes::new("unused", None);
        cancel(&runtimes).await.expect("cancellation succeeds");
        assert_eq!(dispatched(&runtimes), vec!["child-a", "child-b"]);
    }

    #[tokio::test]
    async fn propagates_child_cancellation_failure_so_background_cancellation_can_retry() {
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .failing
            .lock()
            .unwrap()
            .push("child-a".into());
        let error = cancel(&runtimes).await.expect_err("the failure propagates");
        assert!(
            error.contains("Failed to cancel owned agent turns"),
            "{error}"
        );
        assert_eq!(dispatched(&runtimes).len(), 2);
    }

    #[tokio::test]
    async fn waits_for_sibling_cancellation_requests_before_returning_a_failure() {
        // eve settles every sibling request (`Promise.allSettled`) before rejecting; adam issues
        // them in order and reports only after the last one, so a first-child failure still
        // reaches the second child before the error returns.
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .failing
            .lock()
            .unwrap()
            .push("child-a".into());
        let error = cancel(&runtimes).await.expect_err("the failure propagates");
        assert!(error.contains("child-a unavailable"), "{error}");
        assert_eq!(dispatched(&runtimes), vec!["child-a", "child-b"]);
    }

    #[tokio::test]
    async fn cancels_remote_children_at_their_recorded_address() {
        let handle: AgentHandle = serde_json::from_value(json!({
            "phase": "claimed",
            "ownerId": "owner",
            "operationId": "op-remote",
            "identity": { "id": "remote", "name": "research", "nodeId": "subagents/research" },
            "address": {
                "kind": "agent/remote",
                "sessionId": "remote",
                "url": "https://original.example",
                "callbackBaseUrl": "https://parent.example",
            },
        }))
        .expect("remote handle");
        let state = set_agent_handle_store(
            None,
            &AgentHandleStore {
                handles: vec![handle],
                extra: Default::default(),
            },
        )
        .expect("handle store");
        let mut registry = adam_runtime::subagent_registry::RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "subagents/research".into(),
            adam_runtime::subagent_registry::RuntimeRegisteredSubagent {
                definition: adam_runtime::types::ResolvedRuntimeDelegationNode::Remote(
                    adam_runtime::types::ResolvedRuntimeRemoteAgentNode {
                        name: "research".into(),
                        node_id: "subagents/research".into(),
                        description: "Research".into(),
                        auth: None,
                        forward_principal: false,
                        headers: None,
                        output_schema: None,
                        path: "/research".into(),
                        tool: None,
                        url: "https://new.example".into(),
                        source: adam_definitions::source_ref::ModuleSourceRef::new(
                            "src",
                            "agent/subagents/research",
                        ),
                    },
                ),
                prepared: None,
            },
        );
        let mut ctx = ContextContainer::new();
        ctx.set(
            &BUNDLE_KEY,
            crate::test_support::bundle_with(None, None, registry).await,
        );
        let http = FakeRemoteHttp::constant(
            200,
            json!({ "ok": true, "sessionId": "remote", "status": "accepted" }).to_string(),
        );
        let runtimes = RecordingRuntimes::new("unused", None);
        cancel_agent_invocation_owner(&ctx, "owner", Some(&state), runtimes.runtime.clone(), &http)
            .await
            .expect("remote cancellation succeeds");
        let request = http.last_request().expect("cancel request");
        assert!(
            request.url.starts_with("https://original.example/"),
            "{}",
            request.url
        );
        assert!(dispatched(&runtimes).is_empty());
    }
}
