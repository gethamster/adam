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
    let child_runtime =
        runtimes.child_runtime(Some(node_id), dynamic_subagent_agent_config.clone());
    let built = build_subagent_run_input(build);

    match child_runtime.create_session(built.run_input).await {
        Ok(handle) => {
            let address = if source.is_runtime() {
                AgentAddress::SelfAgent {
                    session_id: handle.session_id,
                    continuation_token: built.child_continuation_token,
                }
            } else {
                AgentAddress::Local {
                    session_id: handle.session_id,
                    continuation_token: built.child_continuation_token,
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
