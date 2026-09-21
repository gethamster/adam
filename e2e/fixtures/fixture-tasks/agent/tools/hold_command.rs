use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    /// Always 45 (eve's `z.literal(45)`).
    pub duration_seconds: u64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub held: String,
}

/// Test-only foreground child-process hold (`agent/tools/hold_command.ts`).
#[adam::tool]
pub async fn hold_command(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    anyhow::ensure!(input.duration_seconds == 45, "hold_command only accepts 45 seconds");
    eprintln!(
        "[tui-hang-lab] command started; sleeping {}s",
        input.duration_seconds
    );
    tokio::process::Command::new("sleep")
        .arg(input.duration_seconds.to_string())
        .status()
        .await?;
    eprintln!("[tui-hang-lab] command completed");
    Ok(Output {
        held: format!("{}s", input.duration_seconds),
    })
}
