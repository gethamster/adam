//! Starting one local subagent after dispatch planning selected its target
//! (`subagents/start-local.ts`).

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_context::keys::DynamicSubagentAgentConfig;
use adam_harness::handles::store::AgentAddress;
use adam_protocol::RuntimeAgentDispatchRequest;

use crate::agent_handle_errors::SUBAGENT_START_FAILED;
use crate::child_runtime::ChildRuntimeFactory;
use crate::handle_dispatch::{DispatchOutcome, create_agent_error_result};
use crate::tool::{
    BuildSubagentRunInput, SubagentInputSource, build_subagent_run_input, dispatch_action_name,
    read_dispatch_action,
};

/// Input to [`start_local_subagent`]. Mirrors `startLocalSubagent`'s parameter object; the
/// build-time half is forwarded verbatim to [`build_subagent_run_input`].
pub struct StartLocalSubagent<'a> {
    pub action: &'a RuntimeAgentDispatchRequest,
    pub build: BuildSubagentRunInput<'a>,
    pub current_session: adam_harness::types::HarnessSession,
    pub dynamic_subagent_agent_config: Option<DynamicSubagentAgentConfig>,
    pub runtimes: &'a dyn ChildRuntimeFactory,
    pub source: &'a SubagentInputSource,
}

/// Starts one local subagent: a sibling workflow run with its own session and stream.
pub async fn start_local_subagent(input: StartLocalSubagent<'_>) -> DispatchOutcome {
    let StartLocalSubagent {
        action,
        build,
        current_session,
        dynamic_subagent_agent_config,
        runtimes,
        source,
    } = input;
    let (call_id, node_id, subagent_name, _) = read_dispatch_action(action);
    let name = dispatch_action_name(action).to_string();
    let expected_session_id = build.allowance.identity.child_session_id.clone();
    let built = build_subagent_run_input(build);
    let child_continuation_token = built.child_continuation_token.clone();

    let started = async {
        let overrides = crate::session_model_override::normalize_model_override(
            read_dispatch_action(action).3.get("model"),
        )
        .await?;
        let child_runtime = runtimes.child_runtime_with_overrides(
            Some(node_id),
            dynamic_subagent_agent_config.clone(),
            overrides,
        )?;
        if let Some(owner) = child_runtime
            .resolve_continuation(&child_continuation_token)
            .await?
            && owner.session_id != expected_session_id
        {
            return Err(adam_session::error::SessionError::message(
                "The local continuation is owned by a different immutable child identity.",
            )
            .into());
        }
        let candidate = child_runtime.create_session(built.run_input).await?;
        if candidate.session_id != expected_session_id {
            return Err(adam_session::error::SessionError::message(
                "Local start returned a different immutable child identity.",
            )
            .into());
        }
        Ok::<_, adam_channel::BoxError>(candidate.session_id)
    };
    match started.await {
        Ok(session_id) => {
            let address = if source.is_runtime() {
                AgentAddress::SelfAgent {
                    session_id,
                    continuation_token: child_continuation_token,
                }
            } else {
                AgentAddress::Local {
                    session_id,
                    continuation_token: child_continuation_token,
                }
            };
            DispatchOutcome::Called {
                address,
                call_id: call_id.to_string(),
                name,
                session: current_session,
                tool_name: subagent_name.to_string(),
            }
        }
        Err(error) => {
            tracing::warn!(
                call_id = %call_id,
                node_id = %node_id,
                subagent_name = %subagent_name,
                error = %error,
                "local subagent start failed"
            );
            DispatchOutcome::Error {
                delivery_ambiguous: None,
                delivery_permanent: None,
                result: create_agent_error_result(
                    action,
                    SUBAGENT_START_FAILED,
                    &error.to_string(),
                ),
                session: current_session,
            }
        }
    }
}

/// The subagent adapter one child run carries, looked up from the bundle's adapter registry so
/// the child's proxy behavior is live rather than a bare discriminator.
pub fn subagent_adapter_from_registry(
    registry: &adam_channel::registry::RuntimeAdapterRegistry,
) -> Option<ChannelAdapter> {
    registry
        .adapters_by_kind
        .get(crate::adapter_state::SUBAGENT_ADAPTER_KIND)
        .cloned()
}

/// Shared handle type for a child runtime factory.
pub type SharedChildRuntimeFactory = Arc<dyn ChildRuntimeFactory>;

#[cfg(test)]
mod tests {
    //! Port of `subagents/start-local.test.ts`.

    use super::*;
    use crate::invocation::SubagentParentContext;
    use crate::test_support::{RecordingRuntimes, subagent_adapter};
    use adam_harness::types::HarnessSession;
    use adam_protocol::activity::{ActivityVersion1, ActivityWorkIdentityV1, ActivityWorkKind};
    use adam_protocol::{
        ActivityObserverConfig, ActivitySinkV1, JsonObject, SessionParent, SessionTurn,
    };

    fn action(name: &str) -> RuntimeAgentDispatchRequest {
        RuntimeAgentDispatchRequest::SubagentCall {
            call_id: "call-1".into(),
            description: String::new(),
            input: JsonObject::new(),
            name: name.into(),
            node_id: format!("subagents/{name}"),
            subagent_name: name.into(),
        }
    }

    fn parent() -> SubagentParentContext {
        SubagentParentContext {
            conversation_id: None,
            lineage: Some(SessionParent {
                call_id: "call-1".into(),
                root_session_id: "parent-session".into(),
                session_id: "parent-session".into(),
                turn: SessionTurn {
                    id: "turn-1".into(),
                    sequence: 0,
                },
            }),
            continuation_token: Some("parent-token".into()),
            trace_context: None,
            origin_audience: None,
        }
    }

    async fn start(
        runtimes: &RecordingRuntimes,
        action: &RuntimeAgentDispatchRequest,
        description: &str,
        activity_observer: Option<ActivityObserverConfig>,
    ) -> (DispatchOutcome, String) {
        let parent = parent();
        let session = HarnessSession {
            session_id: "parent-session".into(),
            continuation_token: "parent-token".into(),
            ..Default::default()
        };
        let source = SubagentInputSource::Local {
            description: description.into(),
            output_schema: None,
        };
        let build = BuildSubagentRunInput {
            action,
            auth: None,
            capabilities: None,
            channel_metadata: None,
            inherited_conversation: None,
            allowance: crate::test_support::authorized_grant(
                &session,
                &parent,
                action,
                &runtimes.runtime.candidate_session_id,
            ),
            initiator_auth: None,
            graph: None,
            sandbox_session_id: Some("parent-session".into()),
            self_agent: false,
            parent: &parent,
            activity_observer,
            session: &session,
            source: &source,
            task_id: None,
            adapter: subagent_adapter(),
        };
        let child_token =
            adam_session::session::mint_subagent_continuation_token("parent-session:call-1");
        let outcome = start_local_subagent(StartLocalSubagent {
            action,
            build,
            current_session: session.clone(),
            dynamic_subagent_agent_config: None,
            runtimes,
            source: &source,
        })
        .await;
        (outcome, child_token)
    }

    #[tokio::test]
    async fn custom_factories_must_support_an_override_before_any_child_starts() {
        let runtimes = RecordingRuntimes::new("candidate", None);
        let mut action = action("research");
        if let RuntimeAgentDispatchRequest::SubagentCall { input, .. } = &mut action {
            input.insert(
                "model".into(),
                serde_json::json!({"model":"custom/model","modelContextWindowTokens":32768}),
            );
        }
        let (result, _) = start(&runtimes, &action, "Research", None).await;
        assert!(matches!(result, DispatchOutcome::Error { .. }));
        assert!(runtimes.created().is_empty());
        assert_eq!(runtimes.runtime_calls(), 0);
    }

    #[tokio::test]
    async fn rejects_a_conflicting_continuation_before_starting_a_child() {
        let runtimes = RecordingRuntimes::new("candidate-session", Some("winning-session"));
        let action = action("research");
        let (outcome, _child_token) = start(&runtimes, &action, "Research", None).await;

        assert_eq!(
            runtimes.runtime_calls(),
            1,
            "createWorkflowRuntime called once"
        );
        assert!(matches!(&outcome, DispatchOutcome::Error { .. }));
        assert!(format!("{outcome:?}").contains("owned by a different immutable child identity"));
        assert!(runtimes.runtime.created.lock().expect("created").is_empty());
    }

    #[tokio::test]
    async fn passes_an_inherited_task_activity_observer_through_unchanged() {
        let activity_observer = ActivityObserverConfig {
            sink: ActivitySinkV1 {
                url: "https://parent.example/activity".into(),
                version: ActivityVersion1,
            },
            work_identity: Some(ActivityWorkIdentityV1 {
                extra: Default::default(),
                call_id: None,
                id: "work:task".into(),
                kind: ActivityWorkKind::Task,
                label: None,
                name: Some("slack".into()),
                parent_id: Some("work:root".into()),
                root_session_id: "root-session".into(),
                root_turn_id: "root-turn".into(),
                session_id: None,
                turn_id: None,
            }),
        };
        let runtimes = RecordingRuntimes::new("candidate-session", None);
        let action = action("slack");
        start(
            &runtimes,
            &action,
            "Search Slack",
            Some(activity_observer.clone()),
        )
        .await;

        let created = runtimes.created();
        assert_eq!(created.len(), 1, "createSession called once");
        assert_eq!(created[0].activity_observer, Some(activity_observer));
    }
}
