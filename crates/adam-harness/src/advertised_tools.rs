//! Which tools the model sees (`harness/advertised-tools.ts`).

use adam_definitions::tool::ToolAvailabilityCondition;

use crate::execute_tool::HarnessToolDefinition;
use crate::types::{HarnessSession, HarnessToolMap};

fn should_hide_tool(definition: &HarnessToolDefinition, session: &HarnessSession) -> bool {
    let delegated = session.root_session_id.is_some();
    if definition.root_only == Some(true)
        || definition.available_in_subagents == Some(false)
        || definition
            .availability()
            .contains(&ToolAvailabilityCondition::RootSession)
    {
        return delegated;
    }
    if definition
        .availability()
        .contains(&ToolAvailabilityCondition::DelegatedTaskChild)
    {
        return session.task_id.is_none();
    }
    false
}

/// Filters a tool map to the tools advertised in `session`.
pub fn get_advertised_tools(session: &HarnessSession, tools: &HarnessToolMap) -> HarnessToolMap {
    tools
        .iter()
        .filter(|(_, tool)| !should_hide_tool(tool, session))
        .map(|(name, tool)| (name.clone(), tool.clone()))
        .collect()
}

/// Filters an ordered definition list to the tools advertised in `session`.
pub fn get_advertised_tool_definitions(
    session: &HarnessSession,
    tools: &[HarnessToolDefinition],
) -> Vec<HarnessToolDefinition> {
    tools
        .iter()
        .filter(|tool| !should_hide_tool(tool, session))
        .cloned()
        .collect()
}
