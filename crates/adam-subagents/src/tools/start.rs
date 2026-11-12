//! Starting one planned fresh child against its local or remote target
//! (`execution/tools/subagent/start.ts`).

use adam_context::keys::{DynamicRemoteAgentConfig, DynamicSubagentAgentConfig};
use adam_protocol::{RuntimeAgentDispatchRequest, SessionParent, SessionTurn};

use crate::handle_dispatch::DispatchOutcome;
use crate::invocation::SubagentParentContext;
use crate::start_local::{StartLocalSubagent, start_local_subagent};
use crate::start_remote::{StartRemoteSubagent, start_remote_subagent};
use crate::tool::{BuildSubagentRunInput, SubagentInputSource, read_dispatch_action};

/// Which target a planned fresh start dispatches against.
#[derive(Clone, Debug, PartialEq)]
pub enum SubagentStartTarget {
    Local {
        action: RuntimeAgentDispatchRequest,
        dynamic_subagent_agent_config: Option<DynamicSubagentAgentConfig>,
        source: SubagentInputSource,
    },
    Remote {
        action: RuntimeAgentDispatchRequest,
        dynamic_remote_agent: Option<DynamicRemoteAgentConfig>,
    },
}

impl SubagentStartTarget {
    pub fn action(&self) -> &RuntimeAgentDispatchRequest {
        match self {
            SubagentStartTarget::Local { action, .. }
            | SubagentStartTarget::Remote { action, .. } => action,
        }
    }
    pub fn is_local(&self) -> bool {
        matches!(self, SubagentStartTarget::Local { .. })
    }
}

/// The lineage a child inherits from its dispatching parent turn.
#[allow(clippy::too_many_arguments)]
pub fn subagent_parent_context(
    call_id: &str,
    conversation_id: Option<String>,
    parent_continuation_token: Option<String>,
    parent_session_id: &str,
    root_session_id: Option<&str>,
    turn_id: &str,
    turn_sequence: u64,
    trace_context: Option<adam_protocol::SessionTraceContext>,
    origin_audience: Option<adam_protocol::ChannelAudience>,
) -> SubagentParentContext {
    SubagentParentContext {
        conversation_id,
        lineage: Some(SessionParent {
            call_id: call_id.to_string(),
            root_session_id: root_session_id.unwrap_or(parent_session_id).to_string(),
            session_id: parent_session_id.to_string(),
            turn: SessionTurn {
                id: turn_id.to_string(),
                sequence: turn_sequence,
            },
        }),
        continuation_token: parent_continuation_token,
        trace_context,
        origin_audience,
    }
}

/// Dispatches one planned fresh start to its local or remote path.
pub async fn start_subagent<'a>(
    target: &'a SubagentStartTarget,
    local: impl FnOnce(&'a RuntimeAgentDispatchRequest) -> StartLocalSubagentPlan<'a>,
    remote: impl FnOnce(&'a RuntimeAgentDispatchRequest) -> StartRemoteSubagent<'a>,
) -> DispatchOutcome {
    match target {
        SubagentStartTarget::Local {
            action,
            dynamic_subagent_agent_config,
            source,
        } => {
            let plan = local(action);
            start_local_subagent(StartLocalSubagent {
                action,
                build: plan.build,
                current_session: plan.current_session,
                dynamic_subagent_agent_config: dynamic_subagent_agent_config.clone(),
                runtimes: plan.runtimes,
                source,
            })
            .await
        }
        SubagentStartTarget::Remote { action, .. } => start_remote_subagent(remote(action)).await,
    }
}

/// The caller-supplied half of one local start.
pub struct StartLocalSubagentPlan<'a> {
    pub build: BuildSubagentRunInput<'a>,
    pub current_session: adam_harness::types::HarnessSession,
    pub runtimes: &'a dyn crate::child_runtime::ChildRuntimeFactory,
}

/// The call id of a planned start, read without matching on the target kind.
pub fn start_target_call_id(target: &SubagentStartTarget) -> &str {
    read_dispatch_action(target.action()).0
}

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/start.test.ts`.
    //!
    //! eve's `startSubagent` derives the parent context itself and mocks both start paths; adam's
    //! caller derives it with [`subagent_parent_context`] and hands each path a closure, so "the
    //! other path is not called" is "the other closure never runs".

    use std::cell::{Cell, RefCell};

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use crate::test_support::{RecordingRuntimes, subagent_adapter};
    use adam_harness::types::HarnessSession;
    use adam_protocol::{ChannelAudience, JsonObject, SessionTraceContext};
    use adam_runtime::subagent_registry::RuntimeSubagentRegistry;
    use serde_json::json;

    fn caller() -> SessionTraceContext {
        SessionTraceContext {
            decision: None,
            forwarded_trace_policy: None,
            span_id: "2".repeat(16),
            trace_flags: 1,
            trace_id: "1".repeat(32),
        }
    }

    fn parent() -> SubagentParentContext {
        subagent_parent_context(
            "child-action",
            Some("root-session".into()),
            Some("parent-token".into()),
            "parent-session",
            Some("root-session"),
            "turn-1",
            1,
            Some(caller()),
            Some(ChannelAudience::Private),
        )
    }

    fn expected_parent() -> SubagentParentContext {
        SubagentParentContext {
            conversation_id: Some("root-session".into()),
            continuation_token: Some("parent-token".into()),
            lineage: Some(SessionParent {
                call_id: "child-action".into(),
                root_session_id: "root-session".into(),
                session_id: "parent-session".into(),
                turn: SessionTurn {
                    id: "turn-1".into(),
                    sequence: 1,
                },
            }),
            trace_context: Some(caller()),
            origin_audience: Some(ChannelAudience::Private),
        }
    }

    fn action(remote: bool) -> RuntimeAgentDispatchRequest {
        if remote {
            RuntimeAgentDispatchRequest::RemoteAgentCall {
                call_id: "child-action".into(),
                description: String::new(),
                input: JsonObject::new(),
                name: "child".into(),
                node_id: "remoteAgents/child".into(),
                remote_agent_name: "child".into(),
            }
        } else {
            RuntimeAgentDispatchRequest::SubagentCall {
                call_id: "child-action".into(),
                description: String::new(),
                input: JsonObject::new(),
                name: "child".into(),
                node_id: "subagents/child".into(),
                subagent_name: "child".into(),
            }
        }
    }

    fn session() -> HarnessSession {
        HarnessSession {
            root_session_id: Some("root-session".into()),
            session_id: "parent-session".into(),
            ..Default::default()
        }
    }

    fn local_plan<'a>(
        action: &'a RuntimeAgentDispatchRequest,
        parent: &'a SubagentParentContext,
        session: &'a HarnessSession,
        source: &'a SubagentInputSource,
        runtimes: &'a RecordingRuntimes,
    ) -> StartLocalSubagentPlan<'a> {
        StartLocalSubagentPlan {
            build: BuildSubagentRunInput {
                action,
                auth: None,
                capabilities: None,
                channel_metadata: None,
                inherited_conversation: None,
                allowance: crate::test_support::authorized_grant(
                    session,
                    parent,
                    action,
                    &runtimes.runtime.candidate_session_id,
                ),
                initiator_auth: None,
                graph: None,
                sandbox_session_id: Some("parent-session".into()),
                self_agent: true,
                parent,
                activity_observer: None,
                session,
                source,
                task_id: None,
                adapter: subagent_adapter(),
            },
            current_session: session.clone(),
            runtimes,
        }
    }

    fn remote_plan<'a>(
        action: &'a RuntimeAgentDispatchRequest,
        registry: &'a RuntimeSubagentRegistry,
        parent: &'a SubagentParentContext,
        session: &'a HarnessSession,
        http: &'a FakeRemoteHttp,
    ) -> StartRemoteSubagent<'a> {
        StartRemoteSubagent {
            action,
            auth: None,
            registry,
            callback_base_url: Some("https://parent.example"),
            current_session: session.clone(),
            dynamic_remote_agent: None,
            dynamic_credentials: None,
            initiator_auth: None,
            parent,
            activity_observer: None,
            task_activity_observer: None,
            session,
            task_id: None,
            http,
        }
    }

    #[tokio::test]
    async fn passes_one_parent_context_to_the_local_child_with_the_exact_caller_span() {
        let target = SubagentStartTarget::Local {
            action: action(false),
            dynamic_subagent_agent_config: None,
            source: SubagentInputSource::Runtime {
                output_schema: None,
            },
        };
        let parent = parent();
        assert_eq!(parent, expected_parent());
        let session = session();
        let source = SubagentInputSource::Runtime {
            output_schema: None,
        };
        let runtimes = RecordingRuntimes::new("child-session", None);
        let registry = RuntimeSubagentRegistry::default();
        let http = FakeRemoteHttp::constant(500, "");
        let remote_called = Cell::new(false);

        start_subagent(
            &target,
            |action| local_plan(action, &parent, &session, &source, &runtimes),
            |action| {
                remote_called.set(true);
                remote_plan(action, &registry, &parent, &session, &http)
            },
        )
        .await;

        assert!(!remote_called.get(), "the remote path must not run");
        let created = runtimes.created();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].conversation_id.as_deref(), Some("root-session"));
        assert_eq!(created[0].parent, expected_parent().lineage);
        assert_eq!(created[0].parent_trace_context, Some(caller()));
        assert_eq!(
            serde_json::to_value(&created[0].adapter.state)
                .ok()
                .and_then(|state| state.get("parentContinuationToken").cloned()),
            Some(json!("parent-token"))
        );
    }

    #[tokio::test]
    async fn passes_one_parent_context_to_the_remote_child_with_the_exact_caller_span() {
        let target = SubagentStartTarget::Remote {
            action: action(true),
            dynamic_remote_agent: None,
        };
        let parent = parent();
        let session = session();
        let source = SubagentInputSource::Runtime {
            output_schema: None,
        };
        let registry = RuntimeSubagentRegistry::default();
        let http = FakeRemoteHttp::constant(500, "");
        let runtimes = RecordingRuntimes::new("child-session", None);
        let seen: RefCell<Option<SubagentParentContext>> = RefCell::default();
        let local_called = Cell::new(false);

        start_subagent(
            &target,
            |action| {
                local_called.set(true);
                local_plan(action, &parent, &session, &source, &runtimes)
            },
            |action| {
                let plan = remote_plan(action, &registry, &parent, &session, &http);
                *seen.borrow_mut() = Some(plan.parent.clone());
                plan
            },
        )
        .await;

        assert!(!local_called.get(), "the local path must not run");
        assert!(runtimes.created().is_empty());
        assert_eq!(seen.into_inner(), Some(expected_parent()));
    }
}
