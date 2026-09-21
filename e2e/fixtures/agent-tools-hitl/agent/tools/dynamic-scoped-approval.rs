use std::collections::BTreeMap;
use std::sync::Arc;

use adam::{
    Approval, ApprovalContext, ApprovalStatus, DynamicResolveContext, DynamicToolResult,
    JsonValue, ToolContext, ToolDefinition, ToolOutcome,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
struct Input {
    scope: String,
}

#[derive(Debug, Serialize)]
struct Output {
    scope: String,
}

fn schema() -> adam::JsonObject {
    adam::serde_json::json!({
        "type": "object",
        "properties": { "scope": { "type": "string" } },
        "required": ["scope"],
        "additionalProperties": false,
    })
    .as_object()
    .cloned()
    .expect("object literal")
}

fn approval_key(input: &str) -> String {
    format!("dynamic_scoped_approval:{input}")
}

/// Echoes a scope after approving that scope. Approval is keyed by the input's `scope`, so a
/// grant for one scope does not authorize another.
fn approval() -> Approval {
    Approval::Policy(Arc::new(|ctx: ApprovalContext| {
        let scope = ctx
            .tool_input
            .as_ref()
            .and_then(|input| input.get("scope"))
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let key = approval_key(&scope);
        Box::pin(async move {
            Ok(if ctx.approved_tools.contains(&key) {
                ApprovalStatus::NotApplicable
            } else {
                ApprovalStatus::UserApproval
            })
        })
    }))
}

fn tool() -> Arc<ToolDefinition> {
    let mut definition = ToolDefinition::new(
        "Echoes a scope after approving that scope. Only call when explicitly asked for \
         dynamic_scoped_approval.",
        schema(),
        Arc::new(|input: JsonValue, _ctx: Arc<dyn ToolContext>| {
            Box::pin(async move {
                let input: Input = serde_json::from_value(input)
                    .map_err(|error| adam::ToolError::message(error.to_string()))?;
                let output = Output { scope: input.scope };
                Ok(ToolOutcome::from(
                    serde_json::to_value(output).unwrap_or(JsonValue::Null),
                ))
            })
        }),
    );
    definition.approval = Some(approval());
    definition.approval_key = Some(Arc::new(|input: &JsonValue| {
        let scope = input
            .get("scope")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        approval_key(scope)
    }));
    Arc::new(definition)
}

adam::dynamic!(tools {
    "session.started": |_event, _ctx: DynamicResolveContext| async move {
        let mut out = BTreeMap::new();
        out.insert("dynamic_scoped_approval".to_string(), tool());
        Ok::<_, anyhow::Error>(DynamicToolResult::Map(out))
    },
});
