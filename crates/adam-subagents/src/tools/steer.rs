//! Steering an already-claimed background agent (`execution/tools/subagent/steer.ts`).

use std::sync::Arc;

use adam_channel::runtime::Runtime;
use adam_context::ContextReaderExt;
use adam_context::SharedContext;
use adam_context::keys::AUTH_KEY;
use adam_harness::handles::store::AgentHandle;
use adam_harness::types::HarnessSession;
use adam_protocol::JsonObject;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;

use crate::handle_dispatch::{
    AgentReplyTarget, DispatchOutcome, DispatchToClaimedAgentAddress,
    dispatch_to_claimed_agent_address,
};
use crate::http::RemoteHttp;
use crate::tools::invoke_preparation::{
    resolve_retained_agent_invocation_action, steering_invocation_input,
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
    child_bindings: Option<&crate::ChildBindingLog>,
) -> Result<(), String> {
    let identity = handle.identity();
    // Everything the dispatch needs is read out of the context synchronously: the guard must not
    // be held across the dispatch await.
    let (action, auth, bundle) = {
        let guard = ctx.lock();
        let action = resolve_retained_agent_invocation_action(
            handle,
            &steering_invocation_input(&identity.id, &identity.name, input),
            call_id,
        )?;
        let bundle = guard
            .get(&BUNDLE_KEY)
            .ok_or_else(|| "The compiled bundle is missing from the run context.".to_string())?
            .clone();
        let auth = guard.get(&AUTH_KEY).cloned().flatten();
        (action, auth, bundle)
    };

    let emission = adam_context::emission_state::get_harness_emission_state(session.state.as_ref());
    let outcome = dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
        parent_position: (!emission.turn_id.is_empty()).then_some(
            adam_protocol::RequestCoordinates {
                sequence: emission.sequence,
                step_index: emission.step_index,
                turn_id: emission.turn_id,
            },
        ),
        activity_observer: None,
        action: &action,
        auth,
        registry: bundle.subagent_registry(),
        child_bindings,
        bundle: Some(bundle.as_ref()),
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
