//! `evals/dynamic-connection.eval.ts`: a session-scoped dynamic OpenAPI connection
//! (`agent/connections/dynamic-catalog.rs`) participates in `connection_search`.
//!
//! Not tagged `real-model` in eve, but its own `test` body only runs under the deterministic
//! mock model (its fixture API endpoint, `https://catalog.example.com`, is non-routable) —
//! ported as the same runtime guard rather than a static `real-model` tag, matching eve.

use std::sync::Arc;

use adam_evals::{EvalAssertions, ToolCallMatchOptions, ValueMatcher};
use adam_protocol::JsonValue;

#[adam::eval(
    description: "A session-scoped dynamic OpenAPI connection participates in connection_search."
)]
async fn dynamic_connection(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    if std::env::var("ADAM_E2E_MODEL").is_ok_and(|value| !value.trim().is_empty() && value != "mock") {
        return Err(t.skip(
            "Requires the deterministic mock model; the fixture API endpoint is non-routable.",
        ));
    }

    let turn = t.send_text("DYNAMIC_CONNECTION_E2E").await?;

    t.succeeded();
    t.tool_order(["connection_search"]);
    t.called_tool(
        "connection_search",
        ToolCallMatchOptions::default()
            .count(1)
            .output(ValueMatcher::Predicate(Arc::new(has_dynamic_status_tool))),
    );
    t.message_includes("DYNAMIC_CONNECTION_FOUND");
    turn.expect_ok()?;
    Ok(())
}

fn has_dynamic_status_tool(value: Option<&JsonValue>) -> bool {
    let Some(JsonValue::Array(entries)) = value else {
        return false;
    };
    entries.iter().any(|entry| {
        let JsonValue::Object(entry) = entry else {
            return false;
        };
        entry.get("connection").and_then(JsonValue::as_str) == Some("dynamic-catalog")
            && entry.get("qualifiedName").and_then(JsonValue::as_str)
                == Some("dynamic-catalog__getStatus")
    })
}
