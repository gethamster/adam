use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "third" (eve's `z.literal("third")`).
    pub check: String,
}

/// Ask the warehouse specialist for the third inventory item and wait for its result.
#[adam::workflow_tool(output_schema = false)]
pub async fn warehouse_lookup(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    // Blocking delegation keeps the outer task open until the nested lookup finishes.
    let message = format!(
        "Alice is preparing an inventory checklist for Bob's warehouse handoff. Your entry is \
         check={}. Please use the inventory lookup tool (probe) for this entry and share the \
         item it returns.",
        input.check
    );
    let output = ctx
        .agent(
            "warehouse-worker",
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text(message),
                output_schema: None,
            },
        )
        .await?;
    Ok(output)
}
