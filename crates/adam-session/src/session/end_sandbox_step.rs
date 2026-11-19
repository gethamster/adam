//! Terminal cleanup is appended after existing notifications to preserve positional replay.
use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};
use adam_definitions::sandbox::SandboxTerminalReason;
use adam_protocol::{JsonObject, JsonValue};
use adam_workflow::{StepError, WorkflowCtx};

pub(crate) async fn end_sandbox_step(
    ctx: &WorkflowCtx,
    context: &JsonObject,
    state: Option<&DurableSessionState>,
    reason: SandboxTerminalReason,
    cursor: Option<&mut super::state_cursor::SessionStateCursor>,
) -> SessionResult<()> {
    let Some(state) = state.filter(|state| state.session().sandbox_state.is_some()) else {
        return Ok(());
    };
    let input =
        serde_json::json!({"serializedContext":context,"sessionState":state,"reason":reason});
    let cleaned = ctx
        .step("endSessionSandbox", input.clone(), |_, value| async move {
            let (context, state, reason) = decode(&value).await?;
            let Some((backend, target)) =
                crate::sandbox_provider::terminal_cleanup_provider(&context, &state, reason)
                    .map_err(|_| {
                        StepError::failed("Terminal sandbox provider resolution failed.")
                    })?
            else {
                return Ok(serde_json::json!({"skipped":true}));
            };
            let candidate = adam_sandbox::active_handles::active_sandbox_handle(
                &target.state.backend_name,
                &target.state.session_key,
            );
            let candidate = match candidate {
                Some(handle) if handle.matches_terminal_state(&target.state) => Some(handle),
                Some(_) => None,
                None => None,
            };
            let receipt = backend
                .cleanup_terminal(target.clone())
                .await
                .map_err(|_| StepError::failed("Terminal sandbox cleanup remains unresolved."))?;
            if let Some(handle) = candidate {
                adam_sandbox::active_handles::untrack_active_sandbox_handle(
                    &target.state.backend_name,
                    &target.state.session_key,
                    &handle,
                );
            }
            let mut cleared = state;
            cleared.snapshot.session.sandbox_state = None;
            Ok(serde_json::json!({"receipt":receipt,"sessionState":cleared}))
        })
        .await?;
    if cleaned.get("skipped").and_then(JsonValue::as_bool) == Some(true) {
        return Ok(());
    }
    let receipt = cleaned.get("receipt").cloned().ok_or_else(|| {
        SessionError::message("Terminal sandbox completion receipt is unavailable.")
    })?;
    let cleared: DurableSessionState =
        serde_json::from_value(cleaned.get("sessionState").cloned().ok_or_else(|| {
            SessionError::message("Terminal sandbox cleared checkpoint is unavailable.")
        })?)?;
    // Consume the successful cleanup result through the existing journaled checkpoint pattern.
    // The original target stays in `input` until the separate provider-proof retirement ACK.
    let saved = ctx
        .step(
            "checkpointTerminalSessionSandbox",
            serde_json::json!({"sessionState":cleared}),
            |_, value| async move { Ok(value) },
        )
        .await?;
    let cleared: DurableSessionState =
        serde_json::from_value(saved.get("sessionState").cloned().ok_or_else(|| {
            SessionError::message("Terminal sandbox checkpoint acknowledgement is unavailable.")
        })?)?;
    if let Some(cursor) = cursor {
        cursor.apply_terminal_sandbox_checkpoint(cleared)?;
    }
    // This operation is created only after the cleanup step's successful journal delivery.
    ctx.step(
        "acknowledgeSessionSandboxCleanup",
        serde_json::json!({"target":input,"receipt":receipt}),
        |_, value| async move {
            let target = value
                .get("target")
                .ok_or_else(|| StepError::fatal("Missing terminal cleanup target."))?;
            let (context, state, reason) = decode(target).await?;
            let Some((backend, input)) =
                crate::sandbox_provider::terminal_cleanup_provider(&context, &state, reason)
                    .map_err(|_| {
                        StepError::failed("Terminal sandbox ACK provider resolution failed.")
                    })?
            else {
                return Err(StepError::fatal(
                    "Terminal sandbox ACK lost its owning provider.",
                ));
            };
            let receipt = value
                .get("receipt")
                .cloned()
                .ok_or_else(|| StepError::fatal("Missing terminal cleanup receipt."))?;
            backend
                .acknowledge_terminal_cleanup(input, receipt)
                .await
                .map_err(|_| {
                    StepError::failed("Terminal sandbox cleanup ACK remains unresolved.")
                })?;
            Ok(JsonValue::Null)
        },
    )
    .await?;
    Ok(())
}

async fn decode(
    value: &JsonValue,
) -> Result<
    (
        adam_context::SharedContext,
        DurableSessionState,
        SandboxTerminalReason,
    ),
    StepError,
> {
    let context: JsonObject = serde_json::from_value(
        value
            .get("serializedContext")
            .cloned()
            .ok_or_else(|| StepError::fatal("Missing terminal sandbox context."))?,
    )
    .map_err(|_| StepError::fatal("Invalid terminal sandbox context."))?;
    let context = adam_context::share(
        adam_context::deserialize_context(context)
            .await
            .map_err(|_| StepError::failed("Terminal sandbox context recovery failed."))?,
    );
    let state = serde_json::from_value(
        value
            .get("sessionState")
            .cloned()
            .ok_or_else(|| StepError::fatal("Missing terminal sandbox state."))?,
    )
    .map_err(|_| StepError::fatal("Invalid terminal sandbox state."))?;
    let reason = serde_json::from_value(
        value
            .get("reason")
            .cloned()
            .ok_or_else(|| StepError::fatal("Missing terminal sandbox reason."))?,
    )
    .map_err(|_| StepError::fatal("Invalid terminal sandbox reason."))?;
    Ok((context, state, reason))
}
