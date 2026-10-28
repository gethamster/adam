//! The `grep` tool (`tools/provided/grep.ts`, `execution/sandbox/grep-tool.ts`).

use std::sync::{Arc, LazyLock};

use adam_definitions::sandbox::{SandboxRunOptions, SandboxSession};

mod capture;
#[cfg(test)]
mod capture_tests;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolLabel, ToolOutcome};
use capture::{CapturedSearch, MAX_DIAGNOSTIC_BYTES, bounded_utf8, capture_search};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::file_state::normalize_model_path;
use crate::require_sandbox::resolve_absolute_file_path;
use crate::ripgrep_probe::ripgrep_is_available;
use crate::schema::{
    boolean, described, integer, integer_min, integer_range, optional, required, schema_object,
    strict_object, string,
};
use crate::shell_quote::shell_quote;
use crate::tool_label::tool_label;
use crate::truncate_output::{MAX_OUTPUT_BYTES, cap_line_length};
use crate::{parse_input, to_output};

const DEFAULT_GREP_LIMIT: u64 = 100;
const MAX_GREP_LIMIT: u64 = 1000;
const DEFAULT_PATH: &str = "/workspace";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrepInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glob: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ignore_case: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub literal: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub pattern: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrepResult {
    pub content: String,
    pub match_count: u64,
    pub path: String,
    pub truncated: bool,
}

pub fn grep_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        optional(
            "context",
            described(
                integer_min(0),
                "Number of surrounding context lines to include before and after each match. Defaults to 0.",
            ),
        ),
        optional(
            "glob",
            described(
                string(),
                "Filter files by glob pattern (e.g. \"*.ts\", \"*.{ts,tsx}\").",
            ),
        ),
        optional(
            "ignoreCase",
            described(
                boolean(),
                "Perform case-insensitive search. Defaults to false.",
            ),
        ),
        optional(
            "limit",
            described(
                integer_range(1, 1000),
                "Maximum number of result lines across all files. Defaults to 100.",
            ),
        ),
        optional(
            "literal",
            described(
                boolean(),
                "Treat the pattern as a literal string instead of a regular expression. Defaults to false.",
            ),
        ),
        optional(
            "path",
            described(
                string(),
                "The directory or file to search in. Defaults to /workspace. Must be an absolute path or begin with $HOME/. Omit to use the default.",
            ),
        ),
        required(
            "pattern",
            described(
                string(),
                "The regex pattern to search for in file contents (e.g. \"log.*Error\", \"function\\s+\\w+\").",
            ),
        ),
    ]))
}

pub fn grep_output_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required("content", string()),
        required("matchCount", integer()),
        required("path", string()),
        required("truncated", boolean()),
    ]))
}

pub const GREP_DESCRIPTION: &str = "Fast content search tool that works with any codebase size.\n\nUsage:\n- Searches file contents using regular expressions.\n- Supports full regex syntax (e.g. \"log.*Error\", \"function\\s+\\w+\").\n- Filter files by pattern with the glob parameter (e.g. \"*.js\", \"*.{ts,tsx}\").\n- Returns matching lines with file paths and line numbers.\n- Call this tool in parallel when you have multiple independent searches.\n- Any line longer than 2000 characters is truncated.";

struct CommandInput<'a> {
    context_lines: u64,
    effective_limit: u64,
    glob: Option<&'a str>,
    ignore_case: bool,
    literal: bool,
    normalized_path: &'a str,
    pattern: &'a str,
}

/// Searches file contents for a pattern inside the sandbox.
pub async fn execute_grep_on_sandbox(
    sandbox: &dyn SandboxSession,
    input: &GrepInput,
) -> Result<GrepResult, ToolError> {
    let effective_path = input.path.as_deref().unwrap_or(DEFAULT_PATH);
    let resolved_path = resolve_absolute_file_path(sandbox, effective_path).await?;
    let normalized_path = normalize_model_path(&resolved_path);
    let effective_limit = input
        .limit
        .unwrap_or(DEFAULT_GREP_LIMIT)
        .clamp(1, MAX_GREP_LIMIT);
    let search_path = crate::workspace_path::command_path(sandbox, &normalized_path).await;
    let command_input = CommandInput {
        context_lines: input.context.unwrap_or(0),
        effective_limit,
        glob: input.glob.as_deref(),
        ignore_case: input.ignore_case.unwrap_or(false),
        literal: input.literal.unwrap_or(false),
        normalized_path: &search_path,
        pattern: &input.pattern,
    };
    let native = sandbox
        .run(SandboxRunOptions::shell(
            "command -v __adam_bounded_grep >/dev/null 2>&1",
        ))
        .await
        .map(|result| result.exit_code == 0)
        .unwrap_or(false);
    let (command, result) = if native {
        let request = GrepInput {
            path: Some(search_path.clone()),
            limit: Some(effective_limit),
            ..input.clone()
        };
        let command = format!(
            "__adam_bounded_grep {}",
            shell_quote(
                &serde_json::to_string(&request)
                    .map_err(|error| ToolError::message(error.to_string()))?
            )
        );
        let raw = sandbox
            .run(SandboxRunOptions::shell(&command))
            .await
            .map_err(ToolError::Other)?;
        let fenced = raw.exit_code == 141; // Private, bounded builtin's explicit producer-fence status.
        (
            command,
            CapturedSearch {
                exit_code: raw.exit_code,
                stdout: bounded_utf8(raw.stdout.as_bytes(), MAX_OUTPUT_BYTES),
                stderr: bounded_utf8(raw.stderr.as_bytes(), MAX_DIAGNOSTIC_BYTES),
                fenced,
            },
        )
    } else {
        let ripgrep = ripgrep_is_available(sandbox).await;
        let options = command_options(&command_input, ripgrep);
        let command = display_command(&options);
        let process = sandbox.spawn(options).await.map_err(ToolError::Other)?;
        let result = capture_search(process, effective_limit)
            .await
            .map_err(ToolError::Other)?;
        (command, result)
    };
    let has_matches = !result.stdout.trim().is_empty();
    let has_diagnostics = !result.stderr.trim().is_empty();
    let accepted = match result.exit_code {
        0 | 1 => has_matches || !has_diagnostics,
        2 => has_matches && has_diagnostics,
        -1 | 137 | 141 | 143 => result.fenced,
        _ => false,
    };
    if !accepted {
        return Err(execution_error(&command, result.exit_code, &result.stderr));
    }
    if !has_matches {
        return Ok(GrepResult {
            content: "No matches found".into(),
            match_count: 0,
            path: normalized_path,
            truncated: false,
        });
    }
    let stdout = crate::workspace_path::to_logical(&result.stdout, &search_path, &normalized_path);
    let mut output = process_output(effective_limit, normalized_path, &stdout);
    if result.fenced && !output.truncated {
        output.truncated = true;
        output.content.push_str(
            "\n\n[Output truncated at the producer budget. Use a more specific path or pattern.]",
        );
    }
    if has_diagnostics {
        output.content.push('\n');
        output.content.push_str(result.stderr.trim());
    }
    Ok(output)
}

// Remote backends receive typed argv; this never evaluates model text as shell code.
fn command_options(input: &CommandInput<'_>, ripgrep: bool) -> SandboxRunOptions {
    let mut args: Vec<String> = if ripgrep {
        [
            "--line-number",
            "--with-filename",
            "--color=never",
            "--hidden",
            "--glob",
            "!.git/*",
        ]
        .map(str::to_owned)
        .to_vec()
    } else {
        [
            "-r",
            "-n",
            "-H",
            "--exclude-dir=.git",
            "--binary-files=without-match",
        ]
        .map(str::to_owned)
        .to_vec()
    };
    if input.ignore_case {
        args.push(if ripgrep { "--ignore-case" } else { "-i" }.into());
    }
    if input.literal {
        args.push(if ripgrep { "--fixed-strings" } else { "-F" }.into());
    } else if !ripgrep {
        args.push("-E".into());
    }
    if let Some(glob) = input.glob {
        if ripgrep {
            args.extend(["--glob".into(), glob.into()]);
        } else {
            args.push(format!("--include={glob}"));
        }
    }
    if input.context_lines > 0 {
        args.extend([
            if ripgrep { "--context" } else { "-C" }.into(),
            input.context_lines.to_string(),
        ]);
    }
    args.extend([
        if ripgrep { "--max-count" } else { "-m" }.into(),
        input.effective_limit.to_string(),
    ]);
    if ripgrep {
        args.push("--".into());
    } else {
        args.push("-e".into());
    }
    args.extend([input.pattern.into(), input.normalized_path.into()]);
    SandboxRunOptions {
        cmd: if ripgrep { "rg" } else { "grep" }.into(),
        args,
        ..Default::default()
    }
}

fn display_command(options: &SandboxRunOptions) -> String {
    std::iter::once(options.cmd.clone())
        .chain(options.args.iter().map(|arg| {
            if (arg.starts_with('-') || arg.chars().all(|c| c.is_ascii_digit()))
                && !arg.contains([' ', '\'', '\n'])
            {
                arg.clone()
            } else {
                shell_quote(arg)
            }
        }))
        .collect::<Vec<_>>()
        .join(" ")
}

static MATCH_LINE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^.+:\d+:").expect("regex"));

fn process_output(effective_limit: u64, normalized_path: String, stdout: &str) -> GrepResult {
    let raw_lines: Vec<&str> = stdout.split('\n').collect();
    let mut output_lines: Vec<String> = Vec::new();
    let mut output_bytes = 0usize;
    let mut match_count = 0u64;
    let mut truncated_by_bytes = false;
    for (index, raw_line) in raw_lines.iter().enumerate() {
        if raw_line.is_empty() && index == raw_lines.len() - 1 {
            continue;
        }
        if *raw_line != "--" && !raw_line.is_empty() && MATCH_LINE.is_match(raw_line) {
            match_count += 1;
        }
        let line = cap_line_length(raw_line);
        let line_bytes = line.len() + 1;
        if output_bytes + line_bytes > MAX_OUTPUT_BYTES && !output_lines.is_empty() {
            truncated_by_bytes = true;
            break;
        }
        output_lines.push(line);
        output_bytes += line_bytes;
    }
    let truncated = truncated_by_bytes || match_count >= effective_limit;
    let mut content = output_lines.join("\n");
    if truncated {
        let mut notices = Vec::new();
        if match_count >= effective_limit {
            notices.push(format!(
                "Match limit reached ({effective_limit}). Use a larger limit or more specific pattern."
            ));
        }
        if truncated_by_bytes {
            notices.push(
                "Output truncated due to size. Use a more specific path or pattern.".to_string(),
            );
        }
        content.push_str(&format!("\n\n[{}]", notices.join(" ")));
    }
    GrepResult {
        content,
        match_count,
        path: normalized_path,
        truncated,
    }
}

fn execution_error(command: &str, exit_code: i32, stderr: &str) -> ToolError {
    let trimmed = stderr.trim();
    let detail = if trimmed.is_empty() {
        "no stderr output"
    } else {
        trimmed
    };
    ToolError::message(format!(
        "grep failed (exit {exit_code}): {detail}\nCommand: {command}"
    ))
}

/// The framework `grep` tool definition.
pub fn grep() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        GREP_DESCRIPTION,
        grep_input_schema(),
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: GrepInput = parse_input(input)?;
                let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let result = execute_grep_on_sandbox(&*sandbox, &input).await?;
                Ok(ToolOutcome::Value(to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(grep_output_schema());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| tool_label("Search", input.get("pattern")))),
        ..Default::default()
    });
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_commands() {
        let input = CommandInput {
            context_lines: 2,
            effective_limit: 50,
            glob: Some("*.ts"),
            ignore_case: true,
            literal: false,
            normalized_path: "/workspace",
            pattern: "log.*Error",
        };
        assert_eq!(
            display_command(&command_options(&input, true)),
            "rg --line-number --with-filename --color=never --hidden --glob '!.git/*' --ignore-case --glob '*.ts' --context 2 --max-count 50 -- 'log.*Error' '/workspace'"
        );
        assert_eq!(
            display_command(&command_options(&input, false)),
            "grep -r -n -H --exclude-dir=.git --binary-files=without-match -i -E --include=*.ts -C 2 -m 50 -e 'log.*Error' '/workspace'"
        );
    }

    #[test]
    fn counts_matches_and_limits() {
        let stdout = "a.ts:1:foo\n--\nb.ts:2:foo\nb.ts-3-context\n";
        let result = process_output(2, "/w".into(), stdout);
        assert_eq!(result.match_count, 2);
        assert!(result.truncated);
        assert!(result.content.contains("Match limit reached (2)"));
    }
}
