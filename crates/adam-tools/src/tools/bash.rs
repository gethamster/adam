//! The `bash` tool (`tools/provided/bash.ts`, `execution/sandbox/bash.ts`).

use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxCommandResult, SandboxRunOptions, SandboxSession};
use adam_definitions::tool::{ToolDefinition, ToolError, ToolLabel, ToolOutcome};
use serde::{Deserialize, Serialize};

use crate::schema::{boolean, described, number, required, schema_object, strict_object, string};
use crate::tool_label::tool_label;
use crate::truncate_output::truncate_tail;
use crate::{is_dev_environment, parse_input, to_output};

const MAX_LOG_COMMAND_LENGTH: usize = 240;

/// Typed input accepted by [`execute_bash_on_sandbox`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BashInput {
    pub command: String,
}

/// Structured result returned from [`execute_bash_on_sandbox`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BashResult {
    pub exit_code: i32,
    pub stderr: String,
    pub stdout: String,
    /// True when stdout or stderr was shortened to fit within output limits.
    pub truncated: bool,
}

/// Input schema for the provided `bash` tool.
pub fn bash_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[required(
        "command",
        described(string(), "The shell command to execute."),
    )]))
}

/// Output schema for the provided `bash` tool.
pub fn bash_output_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required("exitCode", number()),
        required("stderr", string()),
        required("stdout", string()),
        required("truncated", boolean()),
    ]))
}

pub const BASH_DESCRIPTION: &str = "Execute a shell command in the shared workspace environment.";

/// Executes one shell command inside the agent's sandbox. Both stdout and stderr are
/// tail-truncated so the end of the output stays within the shared limits.
pub async fn execute_bash_on_sandbox(
    sandbox: &dyn SandboxSession,
    input: &BashInput,
) -> Result<BashResult, BoxError> {
    let raw = run_with_development_progress(sandbox, &input.command).await?;
    let stdout_result = truncate_tail(&raw.stdout);
    let stderr_result = truncate_tail(&raw.stderr);
    let truncated = stdout_result.truncated || stderr_result.truncated;
    let mut stdout = stdout_result.output;
    if stdout_result.truncated {
        stdout = format!(
            "[stdout truncated: showing last {} of {} lines]\n{stdout}",
            stdout_result.output_lines, stdout_result.total_lines
        );
    }
    let mut stderr = stderr_result.output;
    if stderr_result.truncated {
        stderr = format!(
            "[stderr truncated: showing last {} of {} lines]\n{stderr}",
            stderr_result.output_lines, stderr_result.total_lines
        );
    }
    Ok(BashResult {
        exit_code: raw.exit_code,
        stderr,
        stdout,
        truncated,
    })
}

async fn run_with_development_progress(
    sandbox: &dyn SandboxSession,
    command: &str,
) -> Result<SandboxCommandResult, BoxError> {
    let dev = is_dev_environment();
    if dev {
        tracing::info!("eve: starting sandbox command: {}", format_command(command));
    }
    let run = sandbox.run(SandboxRunOptions::shell(command));
    if !dev {
        return run.await;
    }
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
    interval.tick().await;
    let mut elapsed = 0u64;
    tokio::pin!(run);
    loop {
        tokio::select! {
            result = &mut run => {
                match &result {
                    Ok(result) => tracing::info!(
                        "eve: sandbox command finished (exit {}): {}",
                        result.exit_code,
                        format_command(command)
                    ),
                    Err(_) => tracing::info!("eve: sandbox command failed: {}", format_command(command)),
                }
                return result;
            }
            _ = interval.tick() => {
                elapsed += 5;
                tracing::info!(
                    "eve: waiting for sandbox command ({elapsed}s elapsed): {}",
                    format_command(command)
                );
            }
        }
    }
}

fn format_command(command: &str) -> String {
    let single_line = command.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.chars().count() <= MAX_LOG_COMMAND_LENGTH {
        return single_line;
    }
    let truncated: String = single_line
        .chars()
        .take(MAX_LOG_COMMAND_LENGTH - 1)
        .collect();
    format!("{truncated}…")
}

/// The framework `bash` tool definition.
pub fn bash() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        BASH_DESCRIPTION,
        bash_input_schema(),
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: BashInput = parse_input(input)?;
                let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let result = execute_bash_on_sandbox(&*sandbox, &input)
                    .await
                    .map_err(ToolError::Other)?;
                Ok(ToolOutcome::Value(to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(bash_output_schema());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| tool_label("Run", input.get("command")))),
        ..Default::default()
    });
    definition
}
