//! The `glob` tool (`tools/provided/glob.ts`, `execution/sandbox/glob-tool.ts`).

use std::sync::Arc;

use adam_definitions::sandbox::{SandboxRunOptions, SandboxSession};
use adam_definitions::tool::{ToolDefinition, ToolError, ToolLabel, ToolOutcome};
use serde::{Deserialize, Serialize};

use crate::file_state::normalize_model_path;
use crate::require_sandbox::resolve_absolute_file_path;
use crate::ripgrep_probe::ripgrep_is_available;
use crate::schema::{
    boolean, described, integer, integer_range, optional, required, schema_object, strict_object,
    string,
};
use crate::shell_quote::shell_quote;
use crate::tool_label::tool_label;
use crate::truncate_output::MAX_OUTPUT_BYTES;
use crate::{parse_input, to_output};

const DEFAULT_GLOB_LIMIT: u64 = 100;
const MAX_GLOB_LIMIT: u64 = 1000;
const DEFAULT_PATH: &str = "/workspace";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub pattern: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobResult {
    pub content: String,
    pub count: u64,
    pub path: String,
    pub truncated: bool,
}

pub fn glob_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        optional(
            "limit",
            described(
                integer_range(1, 1000),
                "Maximum number of results to return. Defaults to 100.",
            ),
        ),
        optional(
            "path",
            described(
                string(),
                "The directory to search in. Defaults to /workspace. Must be an absolute path or begin with $HOME/. Omit to use the default.",
            ),
        ),
        required(
            "pattern",
            described(
                string(),
                "The glob pattern to match files against (e.g. \"**/*.ts\", \"src/**/*.js\").",
            ),
        ),
    ]))
}

pub fn glob_output_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required("content", string()),
        required("count", integer()),
        required("path", string()),
        required("truncated", boolean()),
    ]))
}

pub const GLOB_DESCRIPTION: &str = "Fast file pattern matching tool that works with any codebase size.\n\nUsage:\n- Supports glob patterns like \"**/*.js\" or \"src/**/*.ts\".\n- Returns matching file paths.\n- Call this tool in parallel when you know there are multiple patterns to search for.";

/// Searches for files matching a glob pattern inside the sandbox.
pub async fn execute_glob_on_sandbox(
    sandbox: &dyn SandboxSession,
    input: &GlobInput,
) -> Result<GlobResult, ToolError> {
    let effective_path = input.path.as_deref().unwrap_or(DEFAULT_PATH);
    let resolved_path = resolve_absolute_file_path(sandbox, effective_path).await?;
    let normalized_path = normalize_model_path(&resolved_path);
    let effective_limit = input
        .limit
        .unwrap_or(DEFAULT_GLOB_LIMIT)
        .clamp(1, MAX_GLOB_LIMIT) as usize;
    let search_path = crate::workspace_path::command_path(sandbox, &normalized_path).await;
    let command = if ripgrep_is_available(sandbox).await {
        build_ripgrep_command(&search_path, &input.pattern)
    } else {
        build_posix_find_command(&search_path, &input.pattern)
    };
    let result = sandbox
        .run(SandboxRunOptions::shell(&command))
        .await
        .map_err(ToolError::Other)?;
    if (result.exit_code != 0 && result.exit_code != 1)
        || (result.exit_code == 1 && !result.stderr.trim().is_empty())
    {
        return Err(execution_error(&command, result.exit_code, &result.stderr));
    }
    let stdout = crate::workspace_path::to_logical(&result.stdout, &search_path, &normalized_path);
    let raw_lines: Vec<&str> = stdout.split('\n').filter(|line| !line.is_empty()).collect();
    let truncated_by_count = raw_lines.len() > effective_limit;
    let bounded = if truncated_by_count {
        &raw_lines[..effective_limit]
    } else {
        &raw_lines[..]
    };
    let mut paths: Vec<String> = Vec::new();
    let mut output_bytes = 0usize;
    let mut truncated_by_bytes = false;
    for line in bounded {
        let normalized = normalize_model_path(line);
        let line_bytes = normalized.len() + 1;
        if output_bytes + line_bytes > MAX_OUTPUT_BYTES && !paths.is_empty() {
            truncated_by_bytes = true;
            break;
        }
        paths.push(normalized);
        output_bytes += line_bytes;
    }
    if paths.is_empty() {
        return Ok(GlobResult {
            content: "No files found".into(),
            count: 0,
            path: normalized_path,
            truncated: false,
        });
    }
    let truncated = truncated_by_count || truncated_by_bytes;
    let count = paths.len() as u64;
    let mut lines = paths;
    if truncated {
        lines.push(String::new());
        lines.push(format!(
            "(Results truncated: showing first {count} results out of more. Use a more specific path or pattern to narrow results.)"
        ));
    }
    Ok(GlobResult {
        content: lines.join("\n"),
        count,
        path: normalized_path,
        truncated,
    })
}

fn build_ripgrep_command(normalized_path: &str, pattern: &str) -> String {
    [
        "rg --files --hidden".to_string(),
        "--glob '!.git/*'".to_string(),
        format!("--glob {}", shell_quote(pattern)),
        shell_quote(normalized_path),
    ]
    .join(" ")
}

fn build_posix_find_command(normalized_path: &str, pattern: &str) -> String {
    let translated = translate_glob_to_find_pattern(pattern);
    let match_expression = if translated.contains('/') {
        format!("-path {}", shell_quote(&format!("*/{translated}")))
    } else {
        format!("-name {}", shell_quote(&translated))
    };
    [
        format!("find {}", shell_quote(normalized_path)),
        "-type f".to_string(),
        "-not -path '*/.git/*'".to_string(),
        match_expression,
    ]
    .join(" ")
}

fn translate_glob_to_find_pattern(pattern: &str) -> String {
    let mut translated = pattern.replace("**", "*");
    while let Some(rest) = translated.strip_prefix("*/") {
        translated = rest.to_string();
    }
    translated
}

fn execution_error(command: &str, exit_code: i32, stderr: &str) -> ToolError {
    let trimmed = stderr.trim();
    let detail = if trimmed.is_empty() {
        "no stderr output"
    } else {
        trimmed
    };
    ToolError::message(format!(
        "glob failed (exit {exit_code}): {detail}\nCommand: {command}"
    ))
}

/// The framework `glob` tool definition.
pub fn glob() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        GLOB_DESCRIPTION,
        glob_input_schema(),
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: GlobInput = parse_input(input)?;
                let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let result = execute_glob_on_sandbox(&*sandbox, &input).await?;
                Ok(ToolOutcome::Value(to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(glob_output_schema());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| tool_label("Find", input.get("pattern")))),
        ..Default::default()
    });
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_commands() {
        assert_eq!(
            build_ripgrep_command("/workspace", "**/*.ts"),
            "rg --files --hidden --glob '!.git/*' --glob '**/*.ts' '/workspace'"
        );
        assert_eq!(
            build_posix_find_command("/workspace", "**/*.ts"),
            "find '/workspace' -type f -not -path '*/.git/*' -name '*.ts'"
        );
        assert_eq!(
            build_posix_find_command("/w", "src/**/*.js"),
            "find '/w' -type f -not -path '*/.git/*' -path '*/src/*/*.js'"
        );
    }
}
