use adam_evals::EvalAssertions;
// Static tools smoke: authored modules and dependencies can use dynamic imports. adam's version
// of the tool (agent/tools/read-dynamic-dependency.rs) approximates eve's runtime dynamic
// `import()` calls (no Rust equivalent) by inlining the same two marker constants, so the
// observable behavior this eval checks is unchanged.
use std::sync::Arc;

use adam_evals::{ToolCallMatchOptions, ValueMatcher};
use adam_protocol::JsonValue;

fn matches_markers(value: Option<&JsonValue>) -> bool {
    let Some(JsonValue::Object(map)) = value else { return false };
    map.get("authoredMarker").and_then(JsonValue::as_str) == Some("authored-dynamic-import-loaded")
        && map.get("dependencyMarker").and_then(JsonValue::as_str) == Some("dynamic-dependency-loaded")
}

#[adam::eval(
    description: "Static tools smoke: authored modules and dependencies can use dynamic imports."
)]
async fn dynamic_dependency_import(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call the `read-dynamic-dependency` tool. Reply with its marker exactly as returned.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "read-dynamic-dependency",
        ToolCallMatchOptions::default().output(ValueMatcher::Predicate(Arc::new(matches_markers))),
    );
    Ok(())
}
