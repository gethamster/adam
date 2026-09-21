use std::collections::BTreeMap;
use std::sync::Arc;

use adam::{
    Approval, DynamicResolveContext, DynamicToolResult, JsonValue, ToolContext, ToolDefinition,
    ToolOutcome,
};
use serde::{Deserialize, Serialize};

pub const DYNAMIC_GUARDED_ECHO_TOKEN: &str = "dynamic-guarded-echo-ok-L8R6";

#[derive(Debug, Deserialize)]
struct Input {
    #[serde(default)]
    note: Option<String>,
}

#[derive(Debug, Serialize)]
struct Output {
    echoed: Option<String>,
    token: String,
}

fn schema() -> adam::JsonObject {
    adam::serde_json::json!({
        "type": "object",
        "properties": { "note": { "type": "string" } },
        "additionalProperties": false,
    })
    .as_object()
    .cloned()
    .expect("object literal")
}

fn tool() -> Arc<ToolDefinition> {
    let mut definition = ToolDefinition::new(
        "Smoke-test fixture for replayed dynamic tool approval. Echoes the note input. Only \
         call when the user explicitly asks for `dynamic_guarded_echo`.",
        schema(),
        Arc::new(|input: JsonValue, _ctx: Arc<dyn ToolContext>| {
            Box::pin(async move {
                let input: Input = serde_json::from_value(input).unwrap_or(Input { note: None });
                let output = Output {
                    echoed: input.note,
                    token: DYNAMIC_GUARDED_ECHO_TOKEN.to_string(),
                };
                Ok(ToolOutcome::from(
                    serde_json::to_value(output).unwrap_or(JsonValue::Null),
                ))
            })
        }),
    );
    // Every call requires approval; unlike `once()`, replaying an already-resolved call must
    // still report `not-applicable`, which `Approval::always()` does not — but this fixture only
    // ever calls the tool once per eval, so a constant `user-approval` policy is the direct
    // translation of eve's `approval: () => "user-approval"`.
    definition.approval = Some(Approval::always());
    Arc::new(definition)
}

adam::dynamic!(tools {
    "session.started": |_event, _ctx: DynamicResolveContext| async move {
        let mut out = BTreeMap::new();
        out.insert("dynamic_guarded_echo".to_string(), tool());
        Ok::<_, anyhow::Error>(DynamicToolResult::Map(out))
    },
});
