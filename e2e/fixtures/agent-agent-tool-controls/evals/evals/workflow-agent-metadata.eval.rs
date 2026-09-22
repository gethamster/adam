//! Port of `workflow-agent-metadata.eval.ts`: the root's programmatic mock model
//! (`agent/agent.rs`) calls the `inspect-agents` workflow tool and replies with its JSON output,
//! which must list the root copy and both hidden specialists with their descriptions.

use adam_evals::EvalAssertions;
use adam_evals::r#match::{SubagentCallMatchOptions, ToolCallMatchOptions};

#[adam::eval(description: "ctx.agents exposes the root copy and hidden declared specialists.")]
async fn workflow_agent_metadata(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("E2E_INSPECT_WORKFLOW_AGENTS").await?;

    turn.expect_ok()?;
    turn.message_includes("Coordinate specialist work and delegate focused subtasks.");
    turn.message_includes("Investigate, analyze, and explain questions without changing systems.");
    turn.message_includes("Execute operational changes to systems and deployments.");
    let parsed: adam::JsonValue =
        adam::serde_json::from_str(turn.message.as_deref().unwrap_or("{}"))
            .unwrap_or(adam::JsonValue::Null);
    let mut keys: Vec<adam::JsonValue> = parsed
        .as_object()
        .map(|object| {
            object
                .keys()
                .map(|key| adam::JsonValue::String(key.clone()))
                .collect()
        })
        .unwrap_or_default();
    keys.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    t.require(
        adam::JsonValue::Array(keys),
        adam_evals::expect::equals(adam::serde_json::json!(["agent", "operator", "researcher"])),
    )
    .await?;
    turn.called_tool("inspect-agents", ToolCallMatchOptions::default().count(1));
    for name in ["agent", "operator", "researcher"] {
        turn.called_subagent(
            name,
            SubagentCallMatchOptions {
                count: Some(0.into()),
                ..Default::default()
            },
        );
    }
    t.succeeded();
    t.no_failed_actions();
    Ok(())
}
