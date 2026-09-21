use adam::prelude::*;

const FALLBACK_TIMEOUT_SECS: u64 = 90;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

/// Waits until the current turn is cancelled. Only call when the user explicitly asks you to
/// wait for cancellation.
#[adam::tool(approval = "never")]
pub async fn wait_for_cancellation(
    _input: Input,
    ctx: &dyn ToolContext,
) -> Result<String, anyhow::Error> {
    tokio::select! {
        () = ctx.abort().cancelled() => Err(anyhow::anyhow!("wait-for-cancellation: cancelled")),
        () = tokio::time::sleep(std::time::Duration::from_secs(FALLBACK_TIMEOUT_SECS)) => {
            Ok("wait-for-cancellation: fallback timeout reached without cancellation".to_string())
        }
    }
}
