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
    let Some(state) = state else {
        return Ok(());
    };
    // A reconnect checkpoint names a resource; only its actual native session owner may
    // initiate terminal lookup or deletion. Check all retained identities before any step.
    if state.session_id != ctx.run_id()
        || state.session().session_id != state.session_id
        || context
            .get(adam_context::keys::SESSION_ID_KEY.name())
            .and_then(JsonValue::as_str)
            != Some(state.session_id.as_str())
    {
        return Err(SessionError::UnsupportedCheckpoint);
    }
    let mut target_state = state.clone();
    if target_state.session().sandbox_state.is_none() {
        if !context.contains_key(adam_runtime::runtime_context_keys::BUNDLE_KEY.name()) {
            return Ok(());
        }
        let decoded = adam_context::share(
            adam_context::deserialize_context(context.clone())
                .await
                .map_err(|_| SessionError::message("Terminal sandbox context recovery failed."))?,
        );
        if !crate::sandbox_provider::terminal_lookup::supported(&decoded, state)
            .map_err(|_| SessionError::message("Terminal sandbox lookup has no owning provider."))?
        {
            return Ok(());
        }
        // Persist the read-only resolution before any cleanup effect. A replay after ACK
        // must not resolve the now-absent name again or target a replacement container.
        let resolved = ctx.step(
            "resolveTerminalSessionSandbox",
            serde_json::json!({"serializedContext":context,"sessionState":state,"reason":reason}),
            |_, value| async move {
                let (context, state, _) = decode(&value).await?;
                let found = crate::sandbox_provider::terminal_lookup::lookup_terminal_session_state(&context, &state)
                    .await.map_err(|_| StepError::failed("Terminal sandbox lookup remains unresolved."))?;
                serde_json::to_value(found).map_err(|_| StepError::fatal("Invalid terminal sandbox lookup result."))
            },
        ).await?;
        let Some(found) = serde_json::from_value(resolved)? else {
            return Ok(());
        };
        // This is a cleanup target, not a session checkpoint or authority to create compute.
        target_state.snapshot.session.sandbox_state = Some(found);
    }
    let input = serde_json::json!({"serializedContext":context,"sessionState":target_state,"reason":reason});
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
