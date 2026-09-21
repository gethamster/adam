use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

/// Complete a brief operation before processing Alice's next update. Call only when explicitly
/// requested.
#[adam::tool(approval = "never")]
pub async fn wait_for_boundary(
    _input: Input,
    ctx: &dyn ToolContext,
) -> Result<String, anyhow::Error> {
    tokio::select! {
        () = ctx.abort().cancelled() => Err(anyhow::anyhow!("wait-for-boundary: cancelled")),
        () = tokio::time::sleep(std::time::Duration::from_secs(2)) => {
            Ok("The operation completed; process any new update now.".to_string())
        }
    }
}
