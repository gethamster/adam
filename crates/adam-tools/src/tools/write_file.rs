//! The `write_file` tool (`tools/provided/write-file.ts`, `execution/sandbox/write-file.ts`).

use std::sync::Arc;

use adam_definitions::sandbox::{SandboxReadTextFileOptions, SandboxSession};
use adam_definitions::tool::{ToolDefinition, ToolError, ToolLabel, ToolOutcome};
use serde::{Deserialize, Serialize};

use crate::file_state::{
    build_read_file_target_key, create_read_file_stamp, get_read_file_stamp, normalize_model_path,
    set_read_file_stamp,
};
use crate::require_sandbox::resolve_absolute_file_path;
use crate::schema::{boolean, described, required, schema_object, strict_object, string};
use crate::tool_label::tool_label;
use crate::{parse_input, to_output};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriteFileInput {
    pub content: String,
    pub file_path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteFileResult {
    pub existed: bool,
    pub path: String,
}

pub fn write_file_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required(
            "content",
            described(string(), "Complete replacement file contents."),
        ),
        required(
            "filePath",
            described(
                string(),
                "The absolute path to the file to write. A leading $HOME is supported.",
            ),
        ),
    ]))
}

pub fn write_file_output_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required("existed", boolean()),
        required("path", string()),
    ]))
}

pub const WRITE_FILE_DESCRIPTION: &str = "Writes a file to the local filesystem.\n\nUsage:\n- This tool will overwrite the existing file if there is one at the provided path.\n- If this is an existing file, you MUST use the read_file tool first to read the file's contents. This tool will fail if you did not read the file first.\n- ALWAYS prefer editing existing files in the codebase. NEVER write new files unless explicitly required.\n- NEVER proactively create documentation files (*.md) or README files. Only create documentation files if explicitly requested by the User.\n- Only use emojis if the user explicitly requests it. Avoid writing emojis to files unless asked.";

/// Writes one text file with read-before-write enforcement and stale-read detection.
pub async fn execute_write_file_on_sandbox(
    sandbox: &dyn SandboxSession,
    input: &WriteFileInput,
) -> Result<WriteFileResult, ToolError> {
    let file_path = &input.file_path;
    let resolved_path = resolve_absolute_file_path(sandbox, file_path).await?;
    let normalized_path = normalize_model_path(&resolved_path);
    let target_key = build_read_file_target_key(&normalized_path);
    let current_content = sandbox
        .read_text_file(SandboxReadTextFileOptions {
            path: resolved_path.clone(),
            ..Default::default()
        })
        .await
        .map_err(ToolError::Other)?;
    let Some(current_content) = current_content else {
        sandbox
            .write_text_file(&resolved_path, input.content.clone())
            .await
            .map_err(ToolError::Other)?;
        let fresh = create_read_file_stamp(&input.content, &normalized_path);
        set_read_file_stamp(&target_key, fresh)
            .map_err(|error| ToolError::message(error.to_string()))?;
        return Ok(WriteFileResult {
            existed: false,
            path: normalized_path,
        });
    };
    let stored = get_read_file_stamp(&target_key)
        .map_err(|error| ToolError::message(error.to_string()))?
        .ok_or_else(|| {
            ToolError::message(format!(
                "You must read file {file_path} before overwriting it. Use the read_file tool first."
            ))
        })?;
    let current = create_read_file_stamp(&current_content, &normalized_path);
    if current.content_hash != stored.content_hash || current.byte_length != stored.byte_length {
        return Err(ToolError::message(format!(
            "File {file_path} has been modified since it was last read. Please read the file again before modifying it."
        )));
    }
    sandbox
        .write_text_file(&resolved_path, input.content.clone())
        .await
        .map_err(ToolError::Other)?;
    let fresh = create_read_file_stamp(&input.content, &normalized_path);
    set_read_file_stamp(&target_key, fresh)
        .map_err(|error| ToolError::message(error.to_string()))?;
    Ok(WriteFileResult {
        existed: true,
        path: normalized_path,
    })
}

/// The framework `write_file` tool definition.
pub fn write_file() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        WRITE_FILE_DESCRIPTION,
        write_file_input_schema(),
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: WriteFileInput = parse_input(input)?;
                let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let result = execute_write_file_on_sandbox(&*sandbox, &input).await?;
                Ok(ToolOutcome::Value(to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(write_file_output_schema());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| tool_label("Write", input.get("filePath")))),
        ..Default::default()
    });
    definition
}
