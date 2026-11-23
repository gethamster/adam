//! The `read_file` tool (`tools/provided/read-file.ts`, `execution/sandbox/read-file.ts`).

use std::sync::Arc;

use adam_context::ContextReaderExt;
use adam_definitions::sandbox::SandboxSession;
use adam_definitions::tool::{
    ToolDefinition, ToolError, ToolLabel, ToolModelOutput, ToolModelOutputPart, ToolOutcome,
};
use adam_protocol::attachments::media_metadata::{
    MediaMetadata, detect_image_media_type, has_pdf_header, read_media_metadata,
};
use serde::{Deserialize, Serialize};

use crate::file_state::{
    build_read_file_target_key, create_read_file_stamp, normalize_model_path, set_read_file_stamp,
};
use crate::require_sandbox::resolve_absolute_file_path;
use crate::schema::{
    boolean, described, integer_min, optional, required, schema_object, strict_object, string,
};
use crate::tool_label::tool_label;
use crate::truncate_output::{MAX_OUTPUT_BYTES, cap_line_length};
use crate::{parse_input, to_output};

const DEFAULT_OFFSET: u64 = 1;
const DEFAULT_LIMIT: u64 = 2000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadFileInput {
    pub file_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadFileResult {
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<MediaMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<u64>,
    pub path: String,
    pub total_lines: u64,
    pub truncated: bool,
}

pub fn read_file_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required(
            "filePath",
            described(
                string(),
                "The absolute path to the file to read. A leading $HOME is supported.",
            ),
        ),
        optional(
            "limit",
            described(
                integer_min(1),
                "Maximum number of lines to return. Defaults to 2000.",
            ),
        ),
        optional(
            "offset",
            described(
                integer_min(1),
                "1-based line number to start from. Defaults to 1.",
            ),
        ),
    ]))
}

pub fn read_file_output_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required("content", string()),
        optional(
            "file",
            strict_object(&[
                required("mediaType", string()),
                required("size", integer_min(0)),
                optional("width", integer_min(1)),
                optional("height", integer_min(1)),
                optional("pages", integer_min(1)),
            ]),
        ),
        optional("nextOffset", integer_min(1)),
        required("path", string()),
        required("totalLines", integer_min(0)),
        required("truncated", boolean()),
    ]))
}

pub const READ_FILE_DESCRIPTION: &str = "Read a file from the local filesystem. If the path does not exist, an error is returned.\n\nUsage:\n- The filePath parameter should be an absolute path or begin with $HOME/.\n- PNG, JPEG, GIF, and WebP images up to 3 MiB and 8000 pixels per side, and PDFs up to 20 MiB, are shown as files.\n- By default, text reads return up to 2000 lines from the start of the file.\n- The offset parameter is the line number to start from (1-indexed).\n- To read later sections, call this tool again with a larger offset.\n- Contents are returned with each line prefixed by its line number as `<line>: <content>`. For example, if a file has contents \"foo\\n\", you will receive \"1: foo\\n\".\n- Any line longer than 2000 characters is truncated.\n- Call this tool in parallel when you know there are multiple files you want to read.\n- Avoid tiny repeated slices (30 line chunks). If you need more context, read a larger window.";

/// Reads one text file from the sandbox, applies output shaping and persists a full-file stamp
/// into durable read-file state for stale-write detection.
pub async fn execute_read_file_on_sandbox(
    sandbox: &dyn SandboxSession,
    input: &ReadFileInput,
) -> Result<ReadFileResult, ToolError> {
    let file_path = &input.file_path;
    let resolved_path = resolve_absolute_file_path(sandbox, file_path).await?;
    let normalized_path = normalize_model_path(&resolved_path);
    let effective_offset = input.offset.unwrap_or(DEFAULT_OFFSET);
    let effective_limit = input.limit.unwrap_or(DEFAULT_LIMIT);
    if effective_offset < 1 {
        return Err(ToolError::message(format!(
            "offset must be >= 1. Received: {effective_offset}."
        )));
    }
    let bytes = sandbox.read_binary_file(&resolved_path).await.map_err(ToolError::Other)?
        .ok_or_else(|| ToolError::message(format!("File not found: {normalized_path}. Verify the path exists and is accessible in the sandbox.")))?;
    if has_pdf_header(&bytes) {
        return media_read_result(&bytes, normalized_path, "application/pdf");
    }
    let raw_content = match std::str::from_utf8(&bytes) {
        Ok(text) if !text.contains('\0') => text,
        _ => {
            if let Some(media_type) = detect_image_media_type(&bytes) {
                return media_read_result(&bytes, normalized_path, media_type);
            }
            let reason = if bytes.contains(&0) {
                "contains NUL bytes and appears to be a binary file"
            } else {
                "appears to be a binary file"
            };
            return Err(ToolError::message(format!(
                "File \"{normalized_path}\" {reason}. read_file supports text, PNG, JPEG, GIF, WebP, and PDF files."
            )));
        }
    };
    let all_lines: Vec<&str> = raw_content.split('\n').collect();
    let total_lines = crate::truncate_output::count_logical_lines(&all_lines) as u64;
    if total_lines == 0 {
        if effective_offset > 1 {
            return Err(ToolError::message(format!(
                "offset {effective_offset} is past the end of the file (0 lines). Use the default offset to read an empty file."
            )));
        }
    } else if effective_offset > total_lines {
        return Err(ToolError::message(format!(
            "offset {effective_offset} is past the end of the file ({total_lines} lines)."
        )));
    }
    let stamp = create_read_file_stamp(raw_content, &normalized_path);
    let target_key = build_read_file_target_key(&normalized_path);
    set_read_file_stamp(&target_key, stamp)
        .map_err(|error| ToolError::message(error.to_string()))?;
    if total_lines == 0 {
        return Ok(ReadFileResult {
            content: String::new(),
            file: None,
            next_offset: None,
            path: normalized_path,
            total_lines: 0,
            truncated: false,
        });
    }
    let start_index = (effective_offset - 1) as usize;
    let end_index = std::cmp::min(start_index as u64 + effective_limit, total_lines) as usize;
    let selected = &all_lines[start_index..end_index];
    let mut output_lines: Vec<String> = Vec::new();
    let mut output_bytes = 0usize;
    let mut truncated_by_bytes = false;
    for (index, line) in selected.iter().enumerate() {
        let line_number = effective_offset + index as u64;
        let numbered = format!("{line_number}: {}", cap_line_length(line));
        let line_bytes = numbered.len() + 1;
        if output_bytes + line_bytes > MAX_OUTPUT_BYTES && !output_lines.is_empty() {
            truncated_by_bytes = true;
            break;
        }
        output_lines.push(numbered);
        output_bytes += line_bytes;
    }
    let lines_returned = output_lines.len() as u64;
    let last_line_returned = effective_offset + lines_returned - 1;
    let is_truncated = last_line_returned < total_lines || truncated_by_bytes;
    Ok(ReadFileResult {
        content: output_lines.join("\n"),
        file: None,
        next_offset: is_truncated.then_some(last_line_returned + 1),
        path: normalized_path,
        total_lines,
        truncated: is_truncated,
    })
}

/// The framework `read_file` tool definition.
fn media_read_result(
    bytes: &[u8],
    path: String,
    media_type: &str,
) -> Result<ReadFileResult, ToolError> {
    let metadata = read_media_metadata(bytes, media_type);
    let pdf = media_type == "application/pdf";
    if !metadata.can_inline() {
        return Err(ToolError::message(if pdf {
            format!(
                "PDF \"{path}\" is {} bytes; read_file shows PDFs up to 20 MiB. Split it or extract its text in the sandbox first.",
                bytes.len()
            )
        } else {
            format!(
                "Image \"{path}\" is {} bytes; read_file shows images up to 3 MiB and 8000 pixels per side. Resize or crop it in the sandbox first.",
                bytes.len()
            )
        }));
    }
    let pages = metadata
        .pages
        .map(|pages| format!(", {pages} {}", if pages == 1 { "page" } else { "pages" }))
        .unwrap_or_default();
    Ok(ReadFileResult {
        content: format!(
            "{} {path} ({media_type}, {} bytes{pages}).",
            if pdf { "PDF" } else { "Image" },
            bytes.len()
        ),
        file: Some(metadata),
        path,
        next_offset: None,
        total_lines: 0,
        truncated: false,
    })
}

async fn read_file_model_output(output: serde_json::Value) -> Result<ToolModelOutput, ToolError> {
    use base64::Engine;
    let result: ReadFileResult = serde_json::from_value(output.clone())
        .map_err(|error| ToolError::message(error.to_string()))?;
    let Some(expected) = &result.file else {
        return Ok(ToolModelOutput::json(output));
    };
    let access = adam_context::current_context().and_then(|context| {
        context
            .lock()
            .get(&adam_context::keys::SANDBOX_KEY)
            .cloned()
    });
    let sandbox = match access {
        Some(access) => access.get().await.ok().flatten(),
        None => None,
    };
    let bytes = match sandbox {
        Some(sandbox) => sandbox.read_binary_file(&result.path).await.ok().flatten(),
        None => None,
    };
    let Some(bytes) = bytes else {
        return Ok(ToolModelOutput::text(format!(
            "{} The file could not be loaded.",
            result.content
        )));
    };
    let media_type = if has_pdf_header(&bytes) {
        Some("application/pdf")
    } else {
        detect_image_media_type(&bytes)
    };
    let current = media_type.map(|media_type| read_media_metadata(&bytes, media_type));
    if current.as_ref() != Some(expected) || !current.is_some_and(|metadata| metadata.can_inline())
    {
        return Ok(ToolModelOutput::text(format!(
            "{} The file changed after it was read; read it again.",
            result.content
        )));
    }
    Ok(ToolModelOutput::content(vec![
        ToolModelOutputPart::text(result.content),
        ToolModelOutputPart::file(
            base64::engine::general_purpose::STANDARD.encode(bytes),
            expected.media_type.clone(),
            Some(
                result
                    .path
                    .rsplit(['/', '\\'])
                    .next()
                    .unwrap_or(&result.path)
                    .into(),
            ),
        ),
    ]))
}

pub fn read_file() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        READ_FILE_DESCRIPTION,
        read_file_input_schema(),
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: ReadFileInput = parse_input(input)?;
                let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let result = execute_read_file_on_sandbox(&*sandbox, &input).await?;
                Ok(ToolOutcome::Value(to_output(&result)?))
            })
        }),
    );
    definition.to_model_output = Some(Arc::new(|output| Box::pin(read_file_model_output(output))));
    definition.output_schema = Some(read_file_output_schema());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| tool_label("Read", input.get("filePath")))),
        ..Default::default()
    });
    definition
}
