//! Planning one workflow-owner agent invocation from durable inputs
//! (`execution/tools/subagent/invoke-preparation.ts`).

use adam_context::ContextReaderExt;
use adam_context::keys::{
    DurableDynamicSubagentSelectionValue, SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
    TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
};
use adam_context::{ContextContainer, ContextReader};
use adam_harness::handles::query::read_agent_handles;
use adam_harness::types::{HarnessSession, SessionStateMap};
use adam_protocol::{
    InternalAgentInput, JsonObject, JsonValue, RuntimeAgentDispatchRequest, SubagentDispatchFailure,
};
use adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID;
use adam_runtime::lifecycles::dynamic_subagent_lifecycle::get_dynamic_subagent_selection;
use adam_runtime::runtime_context_keys::CompiledBundle;
use adam_runtime::types::ResolvedRuntimeDelegationNode;
use adam_tools::{AGENT_TOOL_DESCRIPTION, AGENT_TOOL_NAME};

use crate::handle_dispatch::create_agent_error_result;
use crate::invocation::normalize_requested_output_schema;
use crate::tool::{SubagentInputSource, read_dispatch_action};
use crate::tools::start::SubagentStartTarget;

/// Error codes the dispatch-action failure helpers mint (`execution/dispatch-action-failures.ts`).
pub const SUBAGENT_UNAVAILABLE: &str = "SUBAGENT_UNAVAILABLE";
pub const RECURSIVE_AGENT_ROOT_ONLY: &str = "RECURSIVE_AGENT_ROOT_ONLY";

/// One planned owner agent dispatch.
#[derive(Clone, Debug, PartialEq)]
pub enum OwnerAgentDispatchPlanEntry {
    /// Continue an existing agent addressed by `agent_id`.
    Resume {
        action: RuntimeAgentDispatchRequest,
        agent_id: String,
    },
    /// Refuse the call without touching the handle store.
    Reject { result: SubagentDispatchFailure },
    /// Start a fresh child.
    Start { target: SubagentStartTarget },
}

impl OwnerAgentDispatchPlanEntry {
    /// The dispatch runs a local child, on the parent's allowance.
    pub fn is_local(&self) -> bool {
        match self {
            Self::Resume { action, .. } => {
                !matches!(action, RuntimeAgentDispatchRequest::RemoteAgentCall { .. })
            }
            Self::Reject { .. } => false,
            Self::Start { target } => target.is_local(),
        }
    }
}

/// Plans one agent dispatch: continue a known agent, refuse, or start fresh.
pub fn plan_agent_dispatch(
    action: &RuntimeAgentDispatchRequest,
    bundle: &CompiledBundle,
    ctx: &ContextContainer,
    known_agent_ids: Option<&[String]>,
    session: &HarnessSession,
) -> OwnerAgentDispatchPlanEntry {
    let known: Vec<String> = match known_agent_ids {
        Some(ids) => ids.to_vec(),
        None => read_agent_handles(session.state.as_ref())
            .into_iter()
            .map(|handle| handle.identity().id.clone())
            .collect(),
    };
    let (call_id, _node_id, _, action_input) = read_dispatch_action(action);
    let agent_id = action_input
        .get("agentId")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.trim().is_empty());

    if let Some(agent_id) = agent_id {
        if known.iter().any(|id| id == agent_id) {
            return OwnerAgentDispatchPlanEntry::Resume {
                action: action.clone(),
                agent_id: agent_id.to_string(),
            };
        }
        tracing::warn!(
            agent_id = %agent_id,
            call_id = %call_id,
            "unknown agentId on subagent call; starting a new agent"
        );
    }
    classify_fresh_start(action, bundle, ctx, session)
}

fn classify_fresh_start(
    action: &RuntimeAgentDispatchRequest,
    bundle: &CompiledBundle,
    ctx: &ContextContainer,
    session: &HarnessSession,
) -> OwnerAgentDispatchPlanEntry {
    let (call_id, node_id, subagent_name, _) = read_dispatch_action(action);
    let registry = bundle.subagent_registry();
    let is_dynamic_subagent = registry.dynamic_node_ids.contains(node_id);
    let dynamic_selection = is_dynamic_subagent
        .then(|| get_dynamic_subagent_selection(ctx, node_id))
        .flatten();
    let is_remote = matches!(action, RuntimeAgentDispatchRequest::RemoteAgentCall { .. });

    // The selection must still be the family the action addresses; a resolver that swapped a
    // local subagent for a remote one (or dropped it) blocks the call.
    let selection_mismatch = matches!(
        (&dynamic_selection, is_remote),
        (None, _)
            | (
                Some(DurableDynamicSubagentSelectionValue::Subagent { .. }),
                true
            )
            | (
                Some(DurableDynamicSubagentSelectionValue::Remote { .. }),
                false
            )
    );
    if is_dynamic_subagent && selection_mismatch {
        tracing::warn!(
            call_id = %call_id,
            node_id = %node_id,
            subagent_name = %subagent_name,
            "dynamic subagent call blocked after availability changed"
        );
        return OwnerAgentDispatchPlanEntry::Reject {
            result: create_unavailable_dynamic_subagent_result(action),
        };
    }

    if is_recursive_agent_action(action, registry) && session.root_session_id.is_some() {
        tracing::warn!(
            call_id = %call_id,
            node_id = %node_id,
            root_session_id = ?session.root_session_id,
            subagent_name = %subagent_name,
            "recursive agent call blocked outside the root session"
        );
        return OwnerAgentDispatchPlanEntry::Reject {
            result: create_recursive_agent_root_only_result(action),
        };
    }

    if is_remote {
        return OwnerAgentDispatchPlanEntry::Start {
            target: SubagentStartTarget::Remote {
                action: action.clone(),
                dynamic_remote_agent: match &dynamic_selection {
                    Some(DurableDynamicSubagentSelectionValue::Remote { remote_agent, .. }) => {
                        Some(remote_agent.clone())
                    }
                    _ => None,
                },
            },
        };
    }

    let dynamic_agent_config = match &dynamic_selection {
        Some(DurableDynamicSubagentSelectionValue::Subagent { agent_config, .. }) => {
            Some(agent_config.clone())
        }
        _ => None,
    };
    let registered = registry.subagents_by_node_id.get(node_id);
    let description = dynamic_agent_config
        .as_ref()
        .map(|config| config.description.clone())
        .or_else(|| match registered.map(|r| &r.definition) {
            Some(ResolvedRuntimeDelegationNode::Subagent(node)) => node.description.clone(),
            _ => None,
        });
    let source = match description {
        None => SubagentInputSource::Runtime {
            output_schema: bundle.node.turn_agent().output_schema.clone(),
        },
        Some(description) => SubagentInputSource::Local {
            description,
            output_schema: dynamic_agent_config
                .as_ref()
                .and_then(|config| config.output_schema.clone())
                .or_else(|| {
                    bundle
                        .graph
                        .nodes_by_node_id
                        .get(node_id)
                        .and_then(|node| node.turn_agent().output_schema.clone())
                }),
        },
    };
    OwnerAgentDispatchPlanEntry::Start {
        target: SubagentStartTarget::Local {
            action: action.clone(),
            dynamic_subagent_agent_config: dynamic_agent_config,
            source,
        },
    }
}

/// Whether one planned start shares the dispatching parent's sandbox (`ownerPlanSharesSandbox`).
pub fn owner_plan_shares_sandbox(
    bundle: &CompiledBundle,
    plan: &[OwnerAgentDispatchPlanEntry],
) -> bool {
    plan.iter().any(|entry| {
        let OwnerAgentDispatchPlanEntry::Start {
            target: SubagentStartTarget::Local { action, .. },
        } = entry
        else {
            return false;
        };
        let (_, node_id, subagent_name, _) = read_dispatch_action(action);
        let is_self_delegation = subagent_name == AGENT_TOOL_NAME
            && !bundle
                .subagent_registry()
                .subagents_by_node_id
                .contains_key(node_id);
        is_self_delegation
            || bundle
                .graph
                .nodes_by_node_id
                .get(node_id)
                .is_some_and(|node| {
                    node.sandbox_registry
                        .read()
                        .sandbox
                        .definition
                        .inherits_parent
                })
    })
}

fn is_recursive_agent_action(
    action: &RuntimeAgentDispatchRequest,
    registry: &adam_runtime::subagent_registry::RuntimeSubagentRegistry,
) -> bool {
    match action {
        RuntimeAgentDispatchRequest::SubagentCall {
            node_id,
            subagent_name,
            ..
        } => {
            subagent_name == AGENT_TOOL_NAME && !registry.subagents_by_node_id.contains_key(node_id)
        }
        _ => false,
    }
}

/// `createUnavailableDynamicSubagentResult`.
pub fn create_unavailable_dynamic_subagent_result(
    action: &RuntimeAgentDispatchRequest,
) -> SubagentDispatchFailure {
    let (_, _, subagent_name, _) = read_dispatch_action(action);
    create_agent_error_result(
        action,
        SUBAGENT_UNAVAILABLE,
        &format!("Subagent \"{subagent_name}\" is not available in the current session context."),
    )
}

/// `createRecursiveAgentRootOnlyResult`.
pub fn create_recursive_agent_root_only_result(
    action: &RuntimeAgentDispatchRequest,
) -> SubagentDispatchFailure {
    create_agent_error_result(
        action,
        RECURSIVE_AGENT_ROOT_ONLY,
        "The built-in \"agent\" tool is only available to the root session.",
    )
}

/// Resolves the agent dispatch action one `agent()` invocation names
/// (`resolveAgentInvocationAction`).
pub fn resolve_agent_invocation_action(
    ctx: &ContextContainer,
    invocation: &InternalAgentInput,
    invocation_id: &str,
) -> Result<RuntimeAgentDispatchRequest, String> {
    let bundle = ctx
        .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
        .ok_or_else(|| "The compiled bundle is missing from the run context.".to_string())?
        .clone();
    let registered = bundle
        .subagent_registry()
        .subagents_by_name
        .get(&invocation.target);

    let dynamic_selection = if registered.is_none() {
        effective_dynamic_selections(ctx)
            .into_iter()
            .find(|selection| {
                prepared_name(selection).as_deref() == Some(invocation.target.as_str())
            })
    } else {
        None
    };

    let (name, node_id, description, is_remote) = if let Some(registered) = registered {
        (
            registered.definition.name().to_string(),
            registered.definition.node_id().to_string(),
            registered
                .definition
                .description()
                .unwrap_or("")
                .to_string(),
            registered.definition.is_remote(),
        )
    } else if let Some(selection) = &dynamic_selection {
        let prepared = prepared_object(selection);
        (
            prepared_name(selection).unwrap_or_default(),
            prepared
                .get("nodeId")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            prepared
                .get("description")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            matches!(
                selection,
                DurableDynamicSubagentSelectionValue::Remote { .. }
            ),
        )
    } else if invocation.target == AGENT_TOOL_NAME && bundle.node_id.is_none() {
        (
            AGENT_TOOL_NAME.to_string(),
            ROOT_RUNTIME_AGENT_NODE_ID.to_string(),
            AGENT_TOOL_DESCRIPTION.to_string(),
            false,
        )
    } else {
        return Err(format!(
            "Agent target \"{}\" is not available to this agent.",
            invocation.target
        ));
    };

    action_for_invocation(
        name,
        node_id,
        description,
        is_remote,
        invocation,
        invocation_id,
    )
}

/// Retained handles select continuation identity independently of current dynamic availability.
pub(crate) fn resolve_retained_agent_invocation_action(
    handle: &adam_harness::handles::store::AgentHandle,
    invocation: &InternalAgentInput,
    invocation_id: &str,
) -> Result<RuntimeAgentDispatchRequest, String> {
    let identity = handle.identity();
    let address = handle
        .address()
        .ok_or("The retained agent has no confirmed child address.")?;
    if invocation.agent_id.as_deref() != Some(&identity.id) || invocation.target != identity.name {
        return Err("The requested agent does not match its retained handle.".into());
    }
    action_for_invocation(
        identity.name.clone(),
        identity.node_id.clone(),
        String::new(),
        address.is_remote(),
        invocation,
        invocation_id,
    )
}

fn action_for_invocation(
    name: String,
    node_id: String,
    description: String,
    is_remote: bool,
    invocation: &InternalAgentInput,
    invocation_id: &str,
) -> Result<RuntimeAgentDispatchRequest, String> {
    crate::session_model_override::validate_model_override_input(invocation)?;
    if is_remote && invocation.model.is_some() {
        return Err(format!(
            "ctx.agent(\"{}\", {{ model }}) cannot override a remote agent's model. Configure the model on the receiving agent.",
            invocation.target
        ));
    }
    let mut action_input = JsonObject::new();
    if let Some(model) = &invocation.model {
        action_input.insert("model".into(), model.clone());
    }
    if let Some(agent_id) = &invocation.agent_id {
        action_input.insert("agentId".into(), JsonValue::String(agent_id.clone()));
    }
    action_input.insert(
        "message".into(),
        serde_json::to_value(&invocation.message).unwrap_or(JsonValue::Null),
    );
    if let Some(output_schema) = &invocation.output_schema {
        action_input.insert(
            "outputSchema".into(),
            JsonValue::Object(output_schema.clone()),
        );
    }

    Ok(if is_remote {
        RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id: invocation_id.to_string(),
            description,
            input: action_input,
            name: name.clone(),
            node_id,
            remote_agent_name: name,
        }
    } else {
        RuntimeAgentDispatchRequest::SubagentCall {
            call_id: invocation_id.to_string(),
            description,
            input: action_input,
            name: name.clone(),
            node_id,
            subagent_name: name,
        }
    })
}

/// The input the `steer` path builds for an already-claimed handle.
pub fn steering_invocation_input(
    agent_id: &str,
    name: &str,
    input: &JsonObject,
) -> InternalAgentInput {
    InternalAgentInput {
        model: None,
        agent_id: Some(agent_id.to_string()),
        message: adam_protocol::UserContent::Text(match input.get("message") {
            Some(JsonValue::String(message)) => message.clone(),
            _ => String::new(),
        }),
        output_schema: normalize_requested_output_schema(input.get("outputSchema")),
        target: name.to_string(),
    }
}

fn effective_dynamic_selections(
    ctx: &dyn ContextReader,
) -> Vec<DurableDynamicSubagentSelectionValue> {
    let mut effective = ctx
        .get(&SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY)
        .cloned()
        .unwrap_or_default();
    if let Some(turn) = ctx.get(&TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY) {
        for (node_id, selection) in turn {
            effective.insert(node_id.clone(), selection.clone());
        }
    }
    effective.into_values().flatten().collect()
}

fn prepared_object(selection: &DurableDynamicSubagentSelectionValue) -> JsonObject {
    let prepared = match selection {
        DurableDynamicSubagentSelectionValue::Subagent { prepared, .. }
        | DurableDynamicSubagentSelectionValue::Remote { prepared, .. } => prepared,
    };
    prepared.as_object().cloned().unwrap_or_default()
}

fn prepared_name(selection: &DurableDynamicSubagentSelectionValue) -> Option<String> {
    prepared_object(selection)
        .get("name")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

/// Known agent ids currently recorded on one session state map.
pub fn known_agent_ids(state: Option<&SessionStateMap>) -> Vec<String> {
    read_agent_handles(state)
        .into_iter()
        .map(|handle| handle.identity().id.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/invoke-preparation.test.ts`.

    use super::*;
    use crate::test_support::bundle_with;
    use adam_runtime::subagent_registry::{RuntimeRegisteredSubagent, RuntimeSubagentRegistry};
    use adam_runtime::types::ResolvedRuntimeSubagentNode;
    use serde_json::json;

    #[tokio::test]
    async fn authored_model_choices_are_local_and_bound_at_creation() {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_name.insert(
            "remote".into(),
            RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(
                    adam_runtime::types::ResolvedRuntimeRemoteAgentNode {
                        remote_protocol:
                            adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                        name: "remote".into(),
                        node_id: "subagents/remote".into(),
                        description: "Remote".into(),
                        auth: None,
                        forward_principal: false,
                        headers: None,
                        output_schema: None,
                        path: "/eve/v1/sessions".into(),
                        tool: None,
                        url: "https://remote.example".into(),
                        source: adam_definitions::source_ref::ModuleSourceRef::new(
                            "remote",
                            "subagents/remote.rs",
                        ),
                    },
                ),
                prepared: None,
            },
        );
        let bundle = bundle_with(None, None, registry).await;
        let mut ctx = ContextContainer::new();
        ctx.set(&adam_runtime::runtime_context_keys::BUNDLE_KEY, bundle);
        let mut input = InternalAgentInput {
            model: Some(json!({"model":"custom/model","modelContextWindowTokens":32768})),
            agent_id: None,
            message: adam_protocol::UserContent::text("work"),
            output_schema: None,
            target: "agent".into(),
        };
        let action = resolve_agent_invocation_action(&ctx, &input, "call-1").unwrap();
        assert_eq!(
            read_dispatch_action(&action).3["model"],
            input.model.clone().unwrap()
        );
        input.target = "remote".into();
        assert!(
            resolve_agent_invocation_action(&ctx, &input, "call-1")
                .unwrap_err()
                .contains("cannot override a remote agent")
        );
        input.target = "agent".into();
        input.agent_id = Some("existing".into());
        assert!(
            resolve_agent_invocation_action(&ctx, &input, "call-1")
                .unwrap_err()
                .contains("bound when a local agent session starts")
        );
        input.model = None;
        assert!(resolve_agent_invocation_action(&ctx, &input, "call-1").is_ok());
    }

    fn local_action() -> RuntimeAgentDispatchRequest {
        let mut input = JsonObject::new();
        input.insert("message".into(), json!("Find it"));
        RuntimeAgentDispatchRequest::SubagentCall {
            call_id: "call-1".into(),
            description: "Research".into(),
            input,
            name: "research".into(),
            node_id: "subagents/research".into(),
            subagent_name: "research".into(),
        }
    }

    fn session(root_session_id: Option<&str>) -> HarnessSession {
        HarnessSession {
            continuation_token: "parent-token".into(),
            root_session_id: root_session_id.map(str::to_string),
            session_id: "parent".into(),
            ..Default::default()
        }
    }

    fn reject_code(plan: &OwnerAgentDispatchPlanEntry) -> Option<&str> {
        match plan {
            OwnerAgentDispatchPlanEntry::Reject { result } => {
                result.output.get("code").and_then(JsonValue::as_str)
            }
            _ => None,
        }
    }

    #[tokio::test]
    async fn rejects_recursive_self_agent_starts_outside_the_root_session() {
        let bundle = bundle_with(None, None, RuntimeSubagentRegistry::default()).await;
        let action = RuntimeAgentDispatchRequest::SubagentCall {
            call_id: "call-1".into(),
            description: "Research".into(),
            input: JsonObject::new(),
            name: "agent".into(),
            node_id: ROOT_RUNTIME_AGENT_NODE_ID.into(),
            subagent_name: "agent".into(),
        };
        let plan = plan_agent_dispatch(
            &action,
            &bundle,
            &ContextContainer::new(),
            None,
            &session(Some("root")),
        );
        assert_eq!(
            reject_code(&plan),
            Some("RECURSIVE_AGENT_ROOT_ONLY"),
            "{plan:?}"
        );
    }

    #[tokio::test]
    async fn rejects_a_dynamic_target_omitted_from_the_current_selection() {
        let mut registry = RuntimeSubagentRegistry::default();
        registry
            .dynamic_node_ids
            .insert("subagents/research".into());
        let bundle = bundle_with(None, None, registry).await;
        let plan = plan_agent_dispatch(
            &local_action(),
            &bundle,
            &ContextContainer::new(),
            None,
            &session(None),
        );
        assert_eq!(reject_code(&plan), Some("SUBAGENT_UNAVAILABLE"), "{plan:?}");
    }

    #[tokio::test]
    async fn falls_back_to_a_fresh_start_for_an_unknown_agent_id() {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "subagents/research".into(),
            RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Subagent(ResolvedRuntimeSubagentNode {
                    name: "research".into(),
                    node_id: "subagents/research".into(),
                    description: Some("Research".into()),
                    dynamic: None,
                    tool: None,
                    source: adam_definitions::source_ref::ModuleSourceRef::new(
                        "src",
                        "agent/subagents/research",
                    ),
                }),
                prepared: None,
            },
        );
        let bundle = bundle_with(None, None, registry).await;
        let mut action = local_action();
        if let RuntimeAgentDispatchRequest::SubagentCall { input, .. } = &mut action {
            input.insert("agentId".into(), json!("unknown"));
        }
        let plan = plan_agent_dispatch(
            &action,
            &bundle,
            &ContextContainer::new(),
            Some(&[]),
            &session(None),
        );
        match plan {
            OwnerAgentDispatchPlanEntry::Start {
                target:
                    SubagentStartTarget::Local {
                        action: planned, ..
                    },
            } => assert_eq!(planned, action),
            other => panic!("expected a fresh local start, got {other:?}"),
        }
    }
}
