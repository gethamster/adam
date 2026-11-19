//! One compiled eligibility decision shared by standalone description and invocation.
use crate::{
    BoxError, compiled_agent_cache::CompiledRuntimeAgentBundle, graph::ResolvedRuntimeAgentNode,
    types::ResolvedToolDefinition,
};
use adam_channel::invoke_tool::{AuthoredToolDescription, AuthoredToolRouteOwner};
use adam_compiler::source_graph::AgentSourceOwner;
use std::sync::Arc;

pub fn route_node(
    bundle: &CompiledRuntimeAgentBundle,
    owner: &AuthoredToolRouteOwner,
) -> Result<Arc<ResolvedRuntimeAgentNode>, BoxError> {
    let mut nodes = bundle
        .graph
        .nodes_by_node_id
        .values()
        .filter(|node| node.channels.iter().any(|route| owner.matches(route)));
    let node = nodes
        .next()
        .cloned()
        .ok_or("The standalone tool route is not owned by the current compiled source.")?;
    if nodes.next().is_some() {
        return Err("The standalone tool route has ambiguous compiled ownership.".into());
    }
    Ok(node)
}

pub fn is_invocable(tool: &ResolvedToolDefinition) -> bool {
    let compiled = &tool.compiled;
    !matches!(tool.owner, AgentSourceOwner::Framework { .. })
        && compiled.has_execute
        && compiled.execution.is_none()
        && compiled
            .behavior
            .as_ref()
            .and_then(|behavior| behavior.handling.as_ref())
            .is_none()
        && compiled.source_id == tool.source.source_id
        && compiled.name == tool.name
        && tool.definition.as_ref().is_some_and(|definition| {
            matches!(
                definition.execution,
                adam_definitions::tool::ToolExecution::Inline(_)
            )
        })
}

pub fn describe(node: &ResolvedRuntimeAgentNode) -> Vec<AuthoredToolDescription> {
    let mut tools = node
        .tool_registry
        .tools_by_name
        .values()
        .filter(|tool| is_invocable(&tool.definition))
        .map(|registered| {
            let tool = &registered.definition;
            AuthoredToolDescription {
                name: tool.name.clone(),
                description: tool.description.clone(),
                input_schema: tool.compiled.input_schema.clone().unwrap_or_default(),
                output_schema: tool.compiled.output_schema.clone(),
                requires_approval: tool.compiled.requires_approval,
            }
        })
        .collect::<Vec<_>>();
    tools.sort_by(|a, b| a.name.cmp(&b.name));
    tools
}
