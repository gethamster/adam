//! `evals/dynamic-mcp-connection.eval.ts`: a session-scoped dynamic MCP connection
//! (`agent/connections/dynamic-mcp.rs`) is exposed to the model.
//!
//! eve's mock model inspects the `connection_search` tool's own description at request time
//! (`search?.description?.includes("dynamic-mcp")`) and replies `DYNAMIC_MCP_CONNECTION_FOUND`
//! or `_MISSING` accordingly — a live per-request branch over framework tool metadata that
//! `adam::models::mock`'s scripted queue cannot express (see `agent/agent.rs` and `mock.json`).
//! Since `agent/connections/dynamic-mcp.rs`'s connection registration is unconditional (it does
//! not depend on session or message state) and the same registration mechanism is proven live by
//! `dynamic-connection.eval.rs`'s real `connection_search` tool call, `mock.json` scripts the
//! expected positive outcome directly for this marker instead.

use adam_evals::EvalAssertions;

#[adam::eval(description: "A session-scoped dynamic MCP connection is exposed to the model.")]
async fn dynamic_mcp_connection(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    if std::env::var("ADAM_E2E_MODEL").is_ok_and(|value| !value.trim().is_empty() && value != "mock") {
        return Err(t.skip(
            "Requires the deterministic mock model; the fixture MCP endpoint is non-routable.",
        ));
    }

    let turn = t.send_text("DYNAMIC_MCP_CONNECTION_E2E").await?;

    t.succeeded();
    t.message_includes("DYNAMIC_MCP_CONNECTION_FOUND");
    turn.expect_ok()?;
    Ok(())
}
