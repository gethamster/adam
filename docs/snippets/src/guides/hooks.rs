//! Snippets for `docs/guides/hooks.md`.

use adam::HookContext;
use adam::prelude::*;
use adam_protocol::{RuntimeActionResult, StreamEventBody};

/// `agent/hooks/audit.rs`: the minimal one-handler hook, copied verbatim from
/// `examples/weather-agent/agent/hooks/audit.rs`. The slug is the path-relative basename
/// (`agent/hooks/audit.rs` becomes `"audit"`; `agent/hooks/auth/load_profile.rs` would become
/// `"auth/load_profile"`).
pub mod audit {
    adam::hook! {
        "turn.completed": |_event, _ctx| async move { Ok::<(), anyhow::Error>(()) },
    }
}

/// Several typed subscribers on one file, and reading event data: logs when a session starts and
/// how long the finished assistant message was.
pub mod session_and_message_log {
    use super::*;

    adam::hook! {
        "session.started": |_event, ctx: HookContext| async move {
            tracing::info!(session_id = %ctx.session.session().id, "session started");
            Ok::<(), anyhow::Error>(())
        },
        "message.completed": |event: adam_protocol::StreamEvent, _ctx| async move {
            let length = match event.body {
                StreamEventBody::MessageCompleted(data) => {
                    data.message.map(|message| message.len()).unwrap_or(0)
                }
                _ => 0,
            };
            tracing::info!(length, "model finished");
            Ok::<(), anyhow::Error>(())
        },
    }
}

/// `ctx.session` is `Arc<dyn SessionContext>` (the same trait a tool's `ctx` implements — see
/// [Session context](./session-context)), so a hook can reach the current sandbox and release its
/// backing compute at an application-defined boundary.
pub mod stop_sandbox_after_turn {
    use super::*;

    adam::hook! {
        "turn.completed": |_event, ctx: HookContext| async move {
            let sandbox = ctx
                .session
                .get_sandbox()
                .await
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            sandbox.stop().await.map_err(|error| anyhow::anyhow!("{error}"))?;
            Ok::<(), anyhow::Error>(())
        },
    }
}

/// Narrowing an `action.result` event to one tool's typed output. adam has no `toolResultFrom`
/// helper yet (eve keys it off the imported tool definition's identity); match on
/// `RuntimeActionResult::ToolResult` and compare `tool_name` against the string
/// `#[adam::tool]` derives from the file path instead.
pub mod narrow_tool_result {
    use super::*;

    const GET_WEATHER_TOOL_NAME: &str = "get-weather";

    adam::hook! {
        "action.result": |event: adam_protocol::StreamEvent, _ctx| async move {
            if let StreamEventBody::ActionResult(data) = event.body
                && let RuntimeActionResult::ToolResult(result) = data.result
                && result.tool_name == GET_WEATHER_TOOL_NAME
                && result.is_error != Some(true)
            {
                tracing::info!(output = %result.output, "weather tool result");
            }
            Ok::<(), anyhow::Error>(())
        },
    }
}

/// Persisting every event to an application database, keyed on `meta.id` (a stable, sortable
/// identifier for the life of the persisted event — safe to key on for idempotent re-ingestion,
/// but not a retry guard for the hook itself: an interrupted turn re-emits its events as *new*
/// events with new ids, and this hook runs again for each one).
pub mod persist_events {
    use super::*;

    adam::hook! {
        "*": |event: adam_protocol::StreamEvent, ctx: HookContext| async move {
            let event_id = event.id().unwrap_or_default().to_string();
            let session_id = ctx.session.session().id.clone();
            let event_type = event.event_type();
            // A real implementation would insert (event_id, session_id, event_type, ..) with
            // `on conflict (event_id) do nothing`.
            tracing::debug!(event_id, session_id, event_type, "persisting event");
            Ok::<(), anyhow::Error>(())
        },
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn each_hook_builds_a_hook_export() {
        for build in [
            super::audit::__adam_default,
            super::session_and_message_log::__adam_default,
            super::stop_sandbox_after_turn::__adam_default,
            super::narrow_tool_result::__adam_default,
            super::persist_events::__adam_default,
        ] {
            let Export::Hook(hook) = build() else {
                panic!("expected a hook export");
            };
            assert!(!hook.events.is_empty());
        }
    }
}
