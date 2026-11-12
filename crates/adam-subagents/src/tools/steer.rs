//! Steering an already-claimed background agent (`execution/tools/subagent/steer.ts`).

use std::sync::Arc;

use adam_channel::runtime::Runtime;
use adam_context::ContextReaderExt;
use adam_context::SharedContext;
use adam_context::keys::{AUTH_KEY, DurableDynamicSubagentSelectionValue};
use adam_harness::handles::store::AgentHandle;
use adam_harness::types::HarnessSession;
use adam_protocol::JsonObject;
use adam_runtime::lifecycles::dynamic_subagent_lifecycle::get_dynamic_subagent_selection;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;

use crate::handle_dispatch::{
    AgentReplyTarget, DispatchOutcome, DispatchToClaimedAgentAddress,
    dispatch_to_claimed_agent_address,
};
use crate::http::RemoteHttp;
use crate::remote_dispatch::DynamicRemoteAgentCredentials;
use crate::tools::invoke_preparation::{
    resolve_agent_invocation_action, steering_invocation_input,
};

/// Steers a claimed background agent: the callee keeps the original turn's reply target.
#[allow(clippy::too_many_arguments)]
pub async fn steer_background_agent(
    ctx: &SharedContext,
    handle: &AgentHandle,
    call_id: &str,
    input: &JsonObject,
    session: &HarnessSession,
    local_runtime: Arc<dyn Runtime>,
    http: &dyn RemoteHttp,
    dynamic_credentials: Option<&DynamicRemoteAgentCredentials>,
) -> Result<(), String> {
    let identity = handle.identity();
    // Everything the dispatch needs is read out of the context synchronously: the guard must not
    // be held across the dispatch await.
    let (action, dynamic_remote_agent, auth, bundle) = {
        let guard = ctx.lock();
        let action = resolve_agent_invocation_action(
            &guard,
            &steering_invocation_input(&identity.id, &identity.name, input),
            call_id,
        )?;
        let dynamic = get_dynamic_subagent_selection(&*guard, &identity.node_id);
        let dynamic_remote_agent = match &dynamic {
            Some(DurableDynamicSubagentSelectionValue::Remote { remote_agent, .. }) => {
                Some(remote_agent.clone())
            }
            _ => None,
        };
        let bundle = guard
            .get(&BUNDLE_KEY)
            .ok_or_else(|| "The compiled bundle is missing from the run context.".to_string())?
            .clone();
        let auth = guard.get(&AUTH_KEY).cloned().flatten();
        (action, dynamic_remote_agent, auth, bundle)
    };

    let outcome = dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
        local_allowance: None,
        activity_observer: None,
        action: &action,
        auth,
        registry: bundle.subagent_registry(),
        dynamic_remote_agent: dynamic_remote_agent.as_ref(),
        dynamic_credentials,
        current_session: session.clone(),
        handle,
        reply: AgentReplyTarget::Steer,
        local_runtime,
        http,
    })
    .await;
    match outcome {
        DispatchOutcome::Called { .. } => Ok(()),
        DispatchOutcome::Error { result, .. } => {
            Err(serde_json::to_string(&result.output).unwrap_or_default())
        }
    }
}
