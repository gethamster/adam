//! Applies the authored agent policy after resolving static or replayed tool entries.

use std::sync::Arc;

use adam_definitions::approval::{
    ApprovalContext, ApprovalPolicy, ApprovalTarget, approval_evaluation, with_agent_approval,
};
use adam_protocol::JsonValue;

use crate::execute_tool::{HarnessToolDefinition, PreparedToolHandling};
use crate::types::HarnessToolMap;

fn projected_policy(policy: &ApprovalPolicy, target: Option<ApprovalTarget>) -> ApprovalPolicy {
    let Some(ApprovalTarget::ConnectionTool) = target else {
        return policy.clone();
    };
    let policy = policy.clone();
    Arc::new(move |mut context: ApprovalContext| {
        if let Some(input) = context.tool_input.as_ref().and_then(JsonValue::as_object)
            && let (Some(connection), Some(tool)) = (
                input.get("connection").and_then(JsonValue::as_str),
                input.get("tool").and_then(JsonValue::as_str),
            )
        {
            let namespace =
                serde_json::to_string(&[connection, tool]).expect("string pair serializes");
            context.tool_name = format!("{connection}__{tool}");
            context.tool_input = Some(
                input
                    .get("input")
                    .cloned()
                    .unwrap_or_else(|| JsonValue::Object(Default::default())),
            );
            context.evaluation =
                approval_evaluation(&context).map(|evaluation| evaluation.scoped(namespace));
        }
        policy(context)
    })
}

/// Preserves explicit framework actions and human interactions; governs every executable entry.
pub fn with_agent_approval_on_tool(
    mut tool: HarnessToolDefinition,
    agent: Option<&ApprovalPolicy>,
) -> HarnessToolDefinition {
    if tool.framework_action.is_some()
        || tool.runtime_action.is_some()
        || matches!(
            tool.behavior
                .as_ref()
                .and_then(|behavior| behavior.handling.as_ref()),
            Some(PreparedToolHandling::RequestInput { .. })
        )
    {
        return tool;
    }
    let agent = agent.map(|agent| projected_policy(agent, tool.approval_target));
    tool.approval = with_agent_approval(agent.as_ref(), tool.approval.as_ref());
    tool
}

/// Returns governed copies, leaving the reusable authored definitions untouched.
pub fn with_agent_approval_on_tools(
    tools: HarnessToolMap,
    agent: Option<&ApprovalPolicy>,
) -> HarnessToolMap {
    tools
        .into_iter()
        .map(|(name, tool)| (name, with_agent_approval_on_tool(tool, agent)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execute_tool::{
        FrameworkAction, HarnessRuntimeActionDefinition, PreparedToolBehavior,
    };
    use adam_definitions::approval::Approval;
    use adam_definitions::tool::RequestInputKind;

    #[test]
    fn exempts_only_explicit_framework_and_interaction_actions() {
        let root = Approval::always().request_policy().clone();
        let plain = HarnessToolDefinition::new("tool", "Execute", Default::default());
        assert!(
            with_agent_approval_on_tool(plain.clone(), Some(&root))
                .approval
                .is_some()
        );
        let mut framework = plain.clone();
        framework.framework_action = Some(FrameworkAction::LoadSkill);
        assert!(
            with_agent_approval_on_tool(framework, Some(&root))
                .approval
                .is_none()
        );
        let mut control = plain.clone();
        control.runtime_action = Some(HarnessRuntimeActionDefinition::TaskControl);
        assert!(
            with_agent_approval_on_tool(control, Some(&root))
                .approval
                .is_none()
        );
        let mut question = plain;
        question.behavior = Some(PreparedToolBehavior {
            handling: Some(PreparedToolHandling::RequestInput {
                request: RequestInputKind::Question,
            }),
            ..Default::default()
        });
        assert!(
            with_agent_approval_on_tool(question, Some(&root))
                .approval
                .is_none()
        );
    }
}
