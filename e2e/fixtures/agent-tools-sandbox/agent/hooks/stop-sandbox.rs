//! `agent/hooks/stop-sandbox.ts`: when the assistant's completed message includes a known token,
//! writes a marker file into the live sandbox and stops its compute. The next turn reopens the
//! same durable sandbox (`evals/sandbox/hook-stop.eval.rs`).
use adam_protocol::message::StreamEventBody;

const STOP_SANDBOX_TOKEN: &str = "sandbox-stop-hook-ready-R7V";
const STOP_SANDBOX_MARKER_PATH: &str = "/workspace/stopped-by-hook.txt";

adam::hook! {
    "message.completed": on_message_completed
}

async fn on_message_completed(
    event: adam_protocol::message::StreamEvent,
    ctx: adam::HookContext,
) -> Result<(), anyhow::Error> {
    let StreamEventBody::MessageCompleted(data) = &event.body else {
        return Ok(());
    };
    let Some(message) = &data.message else {
        return Ok(());
    };
    if !message.contains(STOP_SANDBOX_TOKEN) {
        return Ok(());
    }
    let sandbox = ctx
        .session
        .get_sandbox()
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    sandbox
        .write_text_file(STOP_SANDBOX_MARKER_PATH, STOP_SANDBOX_TOKEN.to_string())
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    sandbox
        .stop()
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    Ok(())
}
