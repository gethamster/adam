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
