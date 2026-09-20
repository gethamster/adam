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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execute_tool::PreparedToolBehavior;
    use serde_json::json;

    fn create_tool(name: &str) -> HarnessToolDefinition {
        HarnessToolDefinition::new(
            name,
            format!("{name} description"),
            json!({ "type": "object" }).as_object().cloned().unwrap(),
        )
    }

    fn create_subagent_tool(name: &str) -> HarnessToolDefinition {
        HarnessToolDefinition {
            workflow_id: Some("workflow//./agent/subagents/researcher//execute".into()),
            ..create_tool(name)
        }
    }

    fn create_built_in_agent_tool() -> HarnessToolDefinition {
        HarnessToolDefinition {
            root_only: Some(true),
            ..create_subagent_tool("agent")
        }
    }

    fn create_available_tool(
        name: &str,
        availability: Vec<ToolAvailabilityCondition>,
    ) -> HarnessToolDefinition {
        HarnessToolDefinition {
            behavior: Some(PreparedToolBehavior {
                availability,
                handling: None,
                presentation: None,
            }),
            ..create_tool(name)
        }
    }

    fn tool_map(tools: Vec<HarnessToolDefinition>) -> HarnessToolMap {
        tools
            .into_iter()
            .map(|tool| (tool.name.clone(), tool))
            .collect()
    }

    fn root_session() -> HarnessSession {
        HarnessSession::default()
    }

    fn delegated_session() -> HarnessSession {
        HarnessSession {
            root_session_id: Some("root-session".into()),
            ..Default::default()
        }
    }

    fn advertised_names(session: &HarnessSession, tools: &HarnessToolMap) -> Vec<String> {
        get_advertised_tools(session, tools).into_keys().collect()
    }

    #[test]
    fn keeps_the_built_in_agent_tool_in_the_root_session() {
        let tools = tool_map(vec![create_tool("add"), create_built_in_agent_tool()]);
        assert_eq!(advertised_names(&root_session(), &tools), ["add", "agent"]);
    }

    #[test]
    fn keeps_declared_subagent_tools_in_delegated_sessions() {
        let tools = tool_map(vec![create_tool("add"), create_subagent_tool("delegate")]);
        assert_eq!(
            advertised_names(&delegated_session(), &tools),
            ["add", "delegate"]
        );
    }

    #[test]
    fn removes_the_built_in_agent_tool_from_delegated_sessions() {
        let tools = tool_map(vec![create_tool("add"), create_built_in_agent_tool()]);
        assert_eq!(advertised_names(&delegated_session(), &tools), ["add"]);
    }

    #[test]
    fn keeps_a_declared_subagent_named_agent_in_delegated_sessions() {
        let tools = tool_map(vec![create_tool("add"), create_subagent_tool("agent")]);
        assert_eq!(
            advertised_names(&delegated_session(), &tools),
            ["add", "agent"]
        );
    }

    #[test]
    fn removes_built_in_agent_tool_definitions_from_delegated_sessions() {
        let advertised = get_advertised_tool_definitions(
            &delegated_session(),
            &[
                create_tool("add"),
                create_subagent_tool("delegate"),
                create_built_in_agent_tool(),
            ],
        );
        assert_eq!(
            advertised
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["add", "delegate"]
        );
    }

    #[test]
    fn hides_tools_marked_unavailable_in_subagents_from_delegated_sessions() {
        let tools = tool_map(vec![HarnessToolDefinition {
            available_in_subagents: Some(false),
            ..create_tool("root_only")
        }]);
        assert_eq!(advertised_names(&root_session(), &tools), ["root_only"]);
        assert!(advertised_names(&delegated_session(), &tools).is_empty());
    }

    #[test]
    fn keeps_root_session_tools_in_the_root_session() {
        let tools = tool_map(vec![
            create_tool("add"),
            create_available_tool("root_only", vec![ToolAvailabilityCondition::RootSession]),
            create_available_tool(
                "child_only",
                vec![ToolAvailabilityCondition::DelegatedTaskChild],
            ),
        ]);
        assert_eq!(
            advertised_names(&root_session(), &tools),
            ["add", "root_only"]
        );
    }

    #[test]
    fn exposes_delegated_task_child_tools_from_persisted_session_ownership() {
        let tools = tool_map(vec![
            create_tool("add"),
            create_available_tool("root_only", vec![ToolAvailabilityCondition::RootSession]),
            create_available_tool(
                "child_only",
                vec![ToolAvailabilityCondition::DelegatedTaskChild],
            ),
        ]);
        let session = HarnessSession {
            root_session_id: Some("root-session".into()),
            task_id: Some("task-1".into()),
            ..Default::default()
        };
        assert_eq!(advertised_names(&session, &tools), ["add", "child_only"]);
    }

    #[test]
    fn removes_delegated_task_child_tools_from_sessions_without_task_ownership() {
        let tools = tool_map(vec![
            create_tool("add"),
            create_available_tool(
                "child_only",
                vec![ToolAvailabilityCondition::DelegatedTaskChild],
            ),
        ]);
        for session in [root_session(), delegated_session()] {
            assert_eq!(advertised_names(&session, &tools), ["add"]);
        }
    }
}
