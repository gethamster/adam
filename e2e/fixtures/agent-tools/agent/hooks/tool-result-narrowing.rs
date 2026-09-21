//! eve's `toolResultFrom(event.data.result, structuredEcho)` narrows a generic `action.result`
//! by identity against the imported `structuredEcho` tool definition, then throws inside the
//! hook when it observes a match with malformed output — the throw surfaces as `turn.failed`
//! since eve hooks can inject failures. adam's hooks are explicitly observe-only ("Handlers
//! fire after the event is durably recorded and cannot inject model context" —
//! crates/adam-definitions/src/hook.rs), so an `Err` here cannot fail the turn the way eve's
//! can; this narrows by the tool's runtime name instead of an identity check (adam has no
//! `toolResultFrom` equivalent) and only logs, matching the eval's actual (non-throwing, happy
//! path) expectations — see evals/static-tools/structured-echo-narrowing.eval.rs.
use adam::{HookContext, JsonValue};
use adam_protocol::{RuntimeActionResult, StreamEvent, StreamEventBody};

const STRUCTURED_ECHO_TOOL: &str = "structured-echo";

adam::hook! {
    "action.result": |event: StreamEvent, _ctx: HookContext| async move {
        let StreamEventBody::ActionResult(data) = &event.body else {
            return Ok(());
        };
        let RuntimeActionResult::ToolResult(result) = &data.result else {
            return Ok(());
        };
        if result.tool_name != STRUCTURED_ECHO_TOOL {
            return Ok(());
        }

        let JsonValue::Object(output) = &result.output else {
            anyhow::bail!(
                "toolResultFrom-equivalent narrowing found a non-object output: {:?}",
                result.output
            );
        };
        let Some(echoed) = output.get("echoed") else {
            anyhow::bail!("structured-echo output missing 'echoed' field: {:?}", output);
        };

        tracing::info!(
            echoed = ?echoed,
            timestamp = ?output.get("timestamp"),
            "[tool-result-narrowing] matched structured-echo",
        );
        Ok(())
    },
}
