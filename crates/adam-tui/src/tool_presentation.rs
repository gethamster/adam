//! Port of eve's `cli/dev/tui/tool-presentation.ts`.
//!
//! Turns a tool call's name and input into renderer-ready copy — title, subtitle, a past-tense
//! `doneTitle`, optional aggregation metadata, and (for writes) persistent rail detail — without
//! owning the call's lifecycle. [`present_tool`] handles a call whose input has fully arrived;
//! [`present_preparing_tool`] handles the placeholder shown while the model is still streaming
//! it.
//!
//! Depends on `crate::line_diff` (eve's `line-diff.ts`, owned elsewhere in this workspace) for
//! the write tool's diffed detail rows: [`crate::line_diff::diff_write_detail`] taking
//! `(previous: Option<&str>, content: &str, existed: Option<bool>) -> Vec<ToolDetailLine>`, with
//! `ToolDetailLine { text, kind: Option<ToolDetailLineKind> }` and
//! `ToolDetailLineKind::{Added, Removed, Gap}` mirroring eve's `"added" | "removed" | "gap"`.

use adam_protocol::json::JsonValue;

use crate::line_diff::{self, ToolDetailLine, ToolDetailLineKind};
use crate::terminal_text::strip_terminal_controls;
use crate::tool_format::{self, DEFAULT_MAX_LENGTH};

/// Renderer-ready copy derived from a tool call without owning its lifecycle (eve's
/// `ToolPresentation`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolPresentation {
    /// The call's headline while running or on non-success settlement.
    pub title: String,
    /// Compact secondary text — summarized call args, or empty when the title says it all.
    pub subtitle: String,
    /// How to render this call's result once it arrives.
    pub summarize_result: ResultSummarizer,
    /// Aggregation metadata for coalescing equivalent calls into one row.
    pub group: Option<ToolGroupPresentation>,
    /// Past-tense title used once the call settles successfully.
    pub done_title: Option<String>,
    /// Salient body lines shown behind the `│` rail under the header.
    pub detail: Option<Vec<ToolDetailLine>>,
    /// When true, `detail` stays visible after the call settles (writes).
    pub keep_detail_when_done: bool,
}

/// How a [`ToolPresentation`] renders its call's result (eve's `summarizeResult: (output:
/// unknown) => string | undefined`, which every call site sets to one of exactly two behaviors).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultSummarizer {
    /// `summarizeResult: summarizeToolResult` — the generic one-line output summary.
    Generic,
    /// `summarizeResult: () => undefined` — the salient argument already told the story, so the
    /// result never renders.
    Hidden,
}

impl ResultSummarizer {
    /// Applies this summarizer to a call's output.
    #[must_use]
    pub fn summarize(self, output: Option<&JsonValue>) -> Option<String> {
        match self {
            Self::Generic => Some(tool_format::summarize_tool_result(
                output,
                DEFAULT_MAX_LENGTH,
            )),
            Self::Hidden => None,
        }
    }
}

/// Renderer-owned knowledge a presentation may fold in (eve's `ToolPresentationContext`): what a
/// write replaced (from the session's file-content cache) and whether the file existed (from the
/// call's result, once it arrives).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolPresentationContext {
    /// The file's content before this write, when the renderer's cache has it.
    pub previous_content: Option<String>,
    /// Whether the file existed before this write, once the call's result says so.
    pub existed: Option<bool>,
    /// True when the tool dispatches a named subagent (each subagent exposes a tool bearing its
    /// own name). The presentation reads as a delegation — `Delegate stock-price` — instead of a
    /// generic tool call.
    pub is_subagent: bool,
}

/// Copy needed to aggregate equivalent calls without merging their state (eve's
/// `ToolGroupPresentation`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolGroupPresentation {
    /// Present-tense activity verb (`"Fetch"`).
    pub verb: String,
    /// Past-tense activity verb (`"Fetched"`).
    pub past_verb: String,
    /// Singular item noun (`"URL"`).
    pub singular_noun: String,
    /// Plural item noun (`"URLs"`).
    pub plural_noun: String,
    /// This call's salient argument, rendered verbatim in an aggregated row.
    pub item: String,
}

/// A write tool call's full-replacement payload (eve's inline return type of
/// `readWriteFileInput`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteFileInput {
    /// The file path being written.
    pub path: String,
    /// The file's full new content.
    pub content: String,
}

/// Semantic activity copy for one builtin tool with a single telling argument (eve's
/// `BuiltinToolCopy`).
struct BuiltinToolCopy {
    verb: &'static str,
    past_verb: &'static str,
    arg_key: &'static str,
    /// Tool-specific extraction for provider-managed input shapes the plain `arg_key` lookup
    /// can't reach (alternate key names, nested objects). Runs after `arg_key` misses.
    extract_item: Option<fn(Option<&JsonValue>) -> Option<String>>,
    singular_noun: &'static str,
    plural_noun: &'static str,
}

/// Copy shared by the full presenters and their preparing placeholders.
const WRITE_FILE_VERB: &str = "Write";
const DELEGATE_VERB: &str = "Delegate";
const FINAL_OUTPUT_TITLE: &str = "Return final output";

/// Builtin tools whose calls read as one verb plus one argument (eve's `BUILTIN_TOOL_COPY`).
/// Runs group by tool name; equal copy across two tools only merges their entries in a completed
/// section's counted summary, which reads fine.
const BUILTIN_TOOL_COPY: &[(&str, BuiltinToolCopy)] = &[
    (
        "agent",
        BuiltinToolCopy {
            verb: "Delegate",
            past_verb: "Delegated",
            arg_key: "message",
            extract_item: None,
            singular_noun: "task",
            plural_noun: "tasks",
        },
    ),
    (
        "ask_question",
        BuiltinToolCopy {
            verb: "Ask",
            past_verb: "Asked",
            arg_key: "prompt",
            extract_item: None,
            singular_noun: "question",
            plural_noun: "questions",
        },
    ),
    (
        "bash",
        BuiltinToolCopy {
            verb: "Run",
            past_verb: "Ran",
            arg_key: "command",
            extract_item: None,
            singular_noun: "command",
            plural_noun: "commands",
        },
    ),
    (
        "connection_search",
        BuiltinToolCopy {
            verb: "Discover",
            past_verb: "Discovered",
            arg_key: "keywords",
            extract_item: None,
            singular_noun: "tool search",
            plural_noun: "tool searches",
        },
    ),
    (
        "glob",
        BuiltinToolCopy {
            verb: "Glob",
            past_verb: "Globbed",
            arg_key: "pattern",
            extract_item: None,
            singular_noun: "pattern",
            plural_noun: "patterns",
        },
    ),
    (
        "grep",
        BuiltinToolCopy {
            verb: "Grep",
            past_verb: "Grepped",
            arg_key: "pattern",
            extract_item: None,
            singular_noun: "pattern",
            plural_noun: "patterns",
        },
    ),
    (
        "load_skill",
        BuiltinToolCopy {
            verb: "Load",
            past_verb: "Loaded",
            arg_key: "skill",
            extract_item: None,
            singular_noun: "skill",
            plural_noun: "skills",
        },
    ),
    (
        "read_file",
        BuiltinToolCopy {
            verb: "Read",
            past_verb: "Read",
            arg_key: "filePath",
            extract_item: None,
            singular_noun: "file",
            plural_noun: "files",
        },
    ),
    (
        "task_cancel",
        BuiltinToolCopy {
            verb: "Cancel",
            past_verb: "Cancelled",
            arg_key: "taskIds",
            extract_item: Some(task_ids_arg),
            singular_noun: "task",
            plural_noun: "tasks",
        },
    ),
    (
        "web_fetch",
        BuiltinToolCopy {
            verb: "Fetch",
            past_verb: "Fetched",
            arg_key: "url",
            extract_item: None,
            singular_noun: "URL",
            plural_noun: "URLs",
        },
    ),
    (
        "web_search",
        BuiltinToolCopy {
            verb: "Search",
            past_verb: "Searched",
            arg_key: "query",
            // Provider-managed variants disagree on the argument shape: some send an
            // `objective`/`search_query` pair instead of Anthropic's `query`, and OpenAI nests
            // it under `action`.
            extract_item: Some(web_search_extract_item),
            singular_noun: "query",
            plural_noun: "queries",
        },
    ),
];

fn builtin_tool_copy(base_name: &str) -> Option<&'static BuiltinToolCopy> {
    BUILTIN_TOOL_COPY
        .iter()
        .find(|(name, _)| *name == base_name)
        .map(|(_, copy)| copy)
}

/// A write is never aggregated: each written file keeps its own block, and the written content
/// stays visible after the call settles — the change itself is the story, unlike other builtin
/// outputs. Lines arrive uncapped; the block renderer windows them so a large generated file
/// cannot flood the transcript. eve's `presentWriteFileTool`.
fn present_write_file_tool(
    tool_name: &str,
    input: Option<&JsonValue>,
    context: Option<&ToolPresentationContext>,
) -> ToolPresentation {
    let Some(write) = read_write_file_input(tool_name, input) else {
        return ToolPresentation {
            title: tool_name.to_string(),
            subtitle: tool_format::summarize_tool_args(input, DEFAULT_MAX_LENGTH),
            summarize_result: ResultSummarizer::Generic,
            group: None,
            done_title: None,
            detail: None,
            keep_detail_when_done: false,
        };
    };

    // Diff on raw content; model-controlled text loses its terminal controls only at the
    // display boundary so the comparison stays exact.
    let previous = context.and_then(|context| context.previous_content.as_deref());
    let existed = context.and_then(|context| context.existed);
    let detail: Vec<ToolDetailLine> =
        line_diff::diff_write_detail(previous, &write.content, existed)
            .into_iter()
            .map(|line| {
                if line.kind == Some(ToolDetailLineKind::Gap) {
                    line
                } else {
                    ToolDetailLine {
                        text: strip_terminal_controls(&line.text),
                        kind: line.kind,
                    }
                }
            })
            .collect();

    let path_label = salient_line(&write.path).unwrap_or_else(|| write.path.clone());
    ToolPresentation {
        title: format!("{WRITE_FILE_VERB} {path_label}"),
        done_title: Some(format!("Wrote {path_label}")),
        subtitle: String::new(),
        summarize_result: ResultSummarizer::Hidden,
        group: None,
        detail: Some(detail),
        keep_detail_when_done: true,
    }
}

/// Extracts a write tool call's full-replacement payload. Exported so the renderer can feed its
/// file-content cache from the same contract the presentation reads. eve's
/// `readWriteFileInput`.
#[must_use]
pub fn read_write_file_input(tool_name: &str, input: Option<&JsonValue>) -> Option<WriteFileInput> {
    if tool_base_name(tool_name) != "write_file" {
        return None;
    }
    let object = input?.as_object()?;
    let path = object.get("filePath")?.as_str()?;
    if path.trim().is_empty() {
        return None;
    }
    let content = object.get("content")?.as_str()?;
    Some(WriteFileInput {
        path: path.to_string(),
        content: content.to_string(),
    })
}

/// Turns known tool contracts into concise activity copy. Unknown or malformed calls keep the
/// generic formatter, so presentation can never break execution. eve's `presentTool`.
#[must_use]
pub fn present_tool(
    tool_name: &str,
    input: Option<&JsonValue>,
    context: Option<&ToolPresentationContext>,
) -> ToolPresentation {
    let base_name = tool_base_name(tool_name);
    if base_name == "todo" {
        return present_todo_tool(input);
    }
    if base_name == "write_file" {
        return present_write_file_tool(tool_name, input, context);
    }
    if context.is_some_and(|context| context.is_subagent) {
        // Named subagent dispatch: the tool name is the delegation target; the message rides
        // as the quiet subtitle. The block is transient — the nested subagent section replaces
        // it once the child registers.
        return ToolPresentation {
            title: format!("{DELEGATE_VERB} {base_name}"),
            done_title: Some(format!("Delegated {base_name}")),
            subtitle: salient_arg(input, "message").unwrap_or_default(),
            summarize_result: ResultSummarizer::Hidden,
            group: None,
            detail: None,
            keep_detail_when_done: false,
        };
    }
    if base_name == "final_output" {
        // Task-mode terminal signal (subagent streams): its input is the structured result
        // itself, kept behind the expanded `--tools full` view.
        return ToolPresentation {
            title: FINAL_OUTPUT_TITLE.to_string(),
            subtitle: String::new(),
            summarize_result: ResultSummarizer::Hidden,
            group: None,
            done_title: None,
            detail: None,
            keep_detail_when_done: false,
        };
    }

    if let Some(copy) = builtin_tool_copy(base_name) {
        let item = salient_arg(input, copy.arg_key)
            .or_else(|| copy.extract_item.and_then(|extract| extract(input)));
        if let Some(item) = item {
            return ToolPresentation {
                title: format!("{} {item}", copy.verb),
                done_title: Some(format!("{} {item}", copy.past_verb)),
                subtitle: String::new(),
                // The salient argument is the story; builtin outputs (page content, file
                // bodies, stdout) stay behind the expanded `--tools full` view.
                summarize_result: ResultSummarizer::Hidden,
                group: Some(ToolGroupPresentation {
                    verb: copy.verb.to_string(),
                    past_verb: copy.past_verb.to_string(),
                    singular_noun: copy.singular_noun.to_string(),
                    plural_noun: copy.plural_noun.to_string(),
                    item,
                }),
                detail: None,
                keep_detail_when_done: false,
            };
        }
    }

    ToolPresentation {
        title: tool_name.to_string(),
        subtitle: tool_format::summarize_tool_args(input, DEFAULT_MAX_LENGTH),
        summarize_result: ResultSummarizer::Generic,
        group: None,
        done_title: None,
        detail: None,
        keep_detail_when_done: false,
    }
}

/// Placeholder copy for a call whose input is still streaming from the model
/// (`action.preparing`). Known tools lead with their activity verb so the row already reads as
/// intent (`Fetch …`); unknown tools keep their name with a quiet hint. The full presentation
/// replaces this once the input arrives. eve's `presentPreparingTool`.
#[must_use]
pub fn present_preparing_tool(
    tool_name: &str,
    context: Option<&ToolPresentationContext>,
) -> ToolPresentation {
    let base_name = tool_base_name(tool_name);
    if base_name == "final_output" {
        return ToolPresentation {
            title: FINAL_OUTPUT_TITLE.to_string(),
            subtitle: String::new(),
            summarize_result: ResultSummarizer::Hidden,
            group: None,
            done_title: None,
            detail: None,
            keep_detail_when_done: false,
        };
    }
    if context.is_some_and(|context| context.is_subagent) {
        // A named subagent's tool carries the delegation target in its name — showable before
        // the message finishes streaming.
        return ToolPresentation {
            title: format!("{DELEGATE_VERB} {base_name} …"),
            subtitle: String::new(),
            summarize_result: ResultSummarizer::Hidden,
            group: None,
            done_title: None,
            detail: None,
            keep_detail_when_done: false,
        };
    }
    let verb = if base_name == "write_file" {
        Some(WRITE_FILE_VERB)
    } else {
        builtin_tool_copy(base_name).map(|copy| copy.verb)
    };
    match verb {
        Some(verb) => ToolPresentation {
            title: format!("{verb} …"),
            subtitle: String::new(),
            summarize_result: ResultSummarizer::Hidden,
            group: None,
            done_title: None,
            detail: None,
            keep_detail_when_done: false,
        },
        None => ToolPresentation {
            title: tool_name.to_string(),
            subtitle: "preparing…".to_string(),
            summarize_result: ResultSummarizer::Hidden,
            group: None,
            done_title: None,
            detail: None,
            keep_detail_when_done: false,
        },
    }
}

/// Tools whose whole story renders through a dedicated surface — the pinned todo panel, the
/// question overlay — instead of a transcript tool block. Both the preparing announcement and
/// the full call must agree on this set, or a panel-routed tool ghosts as a preparing block.
/// eve's `isPanelRoutedTool`.
#[must_use]
pub fn is_panel_routed_tool(tool_name: &str) -> bool {
    let base_name = tool_base_name(tool_name);
    base_name == "todo" || base_name == "ask_question"
}

/// The tool's short name with any connection/server namespace stripped. eve's `toolBaseName`.
#[must_use]
pub fn tool_base_name(tool_name: &str) -> &str {
    tool_name
        .rsplit(['.', ':', '/'])
        .next()
        .unwrap_or(tool_name)
}

/// `todo` writes the whole list (or reads it when `todos` is omitted), so its call reads as list
/// maintenance, not as one salient argument. The list body stays behind the expanded `--tools
/// full` view, like other builtin outputs. eve's `presentTodoTool`.
fn present_todo_tool(input: Option<&JsonValue>) -> ToolPresentation {
    let todos = input
        .and_then(JsonValue::as_object)
        .and_then(|object| object.get("todos"))
        .and_then(JsonValue::as_array);
    match todos {
        Some(todos) => {
            let count = todos.len();
            let noun = if count == 1 { "task" } else { "tasks" };
            ToolPresentation {
                title: "Update todo list".to_string(),
                subtitle: format!("{count} {noun}"),
                summarize_result: ResultSummarizer::Hidden,
                group: None,
                done_title: None,
                detail: None,
                keep_detail_when_done: false,
            }
        }
        None => ToolPresentation {
            title: "Read todo list".to_string(),
            subtitle: String::new(),
            summarize_result: ResultSummarizer::Hidden,
            group: None,
            done_title: None,
            detail: None,
            keep_detail_when_done: false,
        },
    }
}

/// OpenAI's provider-managed web search nests its argument under `action` (`search` carries
/// `query`/`queries`, `openPage` a `url`, `findInPage` a `pattern`); Anthropic's sends a
/// top-level `query`, which the plain `arg_key` lookup already covers. eve's
/// `webSearchActionArg`, folded together with the `objective`/`search_query` fallbacks eve
/// applies inline at the `web_search` table entry.
fn web_search_extract_item(input: Option<&JsonValue>) -> Option<String> {
    salient_arg(input, "objective")
        .or_else(|| salient_arg(input, "search_query"))
        .or_else(|| salient_arg(input, "searchQuery"))
        .or_else(|| web_search_action_arg(input))
}

fn web_search_action_arg(input: Option<&JsonValue>) -> Option<String> {
    let action = input?.as_object()?.get("action")?.as_object()?;
    if let Some(queries) = action.get("queries").and_then(JsonValue::as_array) {
        let items: Vec<String> = queries
            .iter()
            .filter_map(JsonValue::as_str)
            .filter_map(salient_line)
            .collect();
        let joined = items.join(", ");
        if !joined.is_empty() {
            return Some(joined);
        }
    }
    for key in ["query", "url", "pattern"] {
        if let Some(value) = action.get(key).and_then(JsonValue::as_str)
            && let Some(line) = salient_line(value)
        {
            return Some(line);
        }
    }
    None
}

/// Joins a `taskIds: string[]` argument into one salient line. eve's `taskIdsArg`.
fn task_ids_arg(input: Option<&JsonValue>) -> Option<String> {
    let array = input?.as_object()?.get("taskIds")?.as_array()?;
    let ids: Vec<&str> = array.iter().filter_map(JsonValue::as_str).collect();
    if ids.is_empty() {
        return None;
    }
    salient_line(&ids.join(", "))
}

/// The one argument worth rendering, reduced to a single safe line. `group.item` renders
/// verbatim in aggregated rows, so a model-controlled value must lose its terminal controls
/// here, not at the render call sites. eve's `salientArg`.
fn salient_arg(input: Option<&JsonValue>, key: &str) -> Option<String> {
    let value = input?.as_object()?.get(key)?.as_str()?;
    salient_line(value)
}

/// Reduces a model-controlled string to its first non-empty, control-free line. eve's
/// `salientLine`.
fn salient_line(value: &str) -> Option<String> {
    let stripped = strip_terminal_controls(value).replace("\r\n", "\n");
    stripped
        .split('\n')
        .find(|candidate| !candidate.trim().is_empty())
        .map(|line| line.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn preparing_leads_with_the_activity_verb_while_the_input_still_streams() {
        assert_eq!(present_preparing_tool("web_fetch", None).title, "Fetch …");
        assert_eq!(present_preparing_tool("bash", None).title, "Run …");
        assert_eq!(present_preparing_tool("write_file", None).title, "Write …");
        assert_eq!(
            present_preparing_tool("eve.web_search", None).title,
            "Search …"
        );
        assert_eq!(
            present_preparing_tool("final_output", None).title,
            "Return final output"
        );
    }

    #[test]
    fn preparing_keeps_unknown_tools_on_their_name_with_a_quiet_hint() {
        let presentation = present_preparing_tool("linear__list_issues", None);
        assert_eq!(presentation.title, "linear__list_issues");
        assert_eq!(presentation.subtitle, "preparing…");
    }

    #[test]
    fn renders_web_fetch_as_a_semantic_url_activity() {
        let input = json!({
            "format": "markdown",
            "url": "https://github.com/vercel/eve/issues/648",
        });
        let presentation = present_tool("web_fetch", Some(&input), None);

        assert_eq!(
            presentation.title,
            "Fetch https://github.com/vercel/eve/issues/648"
        );
        assert_eq!(presentation.subtitle, "");
        assert_eq!(
            presentation
                .summarize_result
                .summarize(Some(&json!({ "content": "large page" }))),
            None
        );
        assert_eq!(
            presentation.done_title.as_deref(),
            Some("Fetched https://github.com/vercel/eve/issues/648")
        );
        assert_eq!(
            presentation.group,
            Some(ToolGroupPresentation {
                verb: "Fetch".to_string(),
                past_verb: "Fetched".to_string(),
                singular_noun: "URL".to_string(),
                plural_noun: "URLs".to_string(),
                item: "https://github.com/vercel/eve/issues/648".to_string(),
            })
        );
    }

    #[test]
    fn recognizes_namespaced_web_fetch_tools() {
        let input = json!({ "url": "https://example.com" });
        assert_eq!(
            present_tool("eve.web_fetch", Some(&input), None).title,
            "Fetch https://example.com"
        );
    }

    #[test]
    fn neutralizes_terminal_controls_in_a_model_controlled_url() {
        let input = json!({ "url": "https://example.com/\u{1b}[2J\u{07}path" });
        let presentation = present_tool("web_fetch", Some(&input), None);

        assert_eq!(presentation.title, "Fetch https://example.com/[2Jpath");
        assert_eq!(
            presentation.group.as_ref().map(|group| group.item.as_str()),
            Some("https://example.com/[2Jpath")
        );
        assert!(!presentation.group.as_ref().unwrap().item.contains('\u{1b}'));
        assert!(!presentation.group.as_ref().unwrap().item.contains('\u{07}'));
    }

    #[test]
    fn maps_every_single_argument_builtin_through_the_shared_copy_table() {
        assert_eq!(
            present_tool("bash", Some(&json!({ "command": "pnpm test" })), None).title,
            "Run pnpm test"
        );
        assert_eq!(
            present_tool("glob", Some(&json!({ "pattern": "**/*.ts" })), None).title,
            "Glob **/*.ts"
        );
        assert_eq!(
            present_tool("grep", Some(&json!({ "pattern": "useEve" })), None).title,
            "Grep useEve"
        );
        assert_eq!(
            present_tool("load_skill", Some(&json!({ "skill": "commit" })), None).title,
            "Load commit"
        );
        let read = present_tool(
            "read_file",
            Some(&json!({ "filePath": "/workspace/agent.ts" })),
            None,
        );
        assert_eq!(read.title, "Read /workspace/agent.ts");
        let group = read.group.expect("read_file groups");
        assert_eq!(group.verb, "Read");
        assert_eq!(group.singular_noun, "file");
        assert_eq!(group.plural_noun, "files");
        assert_eq!(
            present_tool(
                "write_file",
                Some(&json!({ "content": "x", "filePath": "/workspace/a.ts" })),
                None
            )
            .title,
            "Write /workspace/a.ts"
        );
    }

    #[test]
    fn keeps_a_write_un_aggregated_with_its_content_as_persistent_rail_detail() {
        let input = json!({
            "filePath": "/workspace/a.ts",
            "content": "const a = 1;\nconst b = 2;",
        });
        let presentation = present_tool("write_file", Some(&input), None);

        assert_eq!(presentation.title, "Write /workspace/a.ts");
        assert_eq!(
            presentation.done_title.as_deref(),
            Some("Wrote /workspace/a.ts")
        );
        assert_eq!(presentation.group, None);
        assert_eq!(
            presentation.detail,
            Some(vec![
                ToolDetailLine {
                    text: "const a = 1;".to_string(),
                    kind: None
                },
                ToolDetailLine {
                    text: "const b = 2;".to_string(),
                    kind: None
                },
            ])
        );
        assert!(presentation.keep_detail_when_done);
    }

    #[test]
    fn diffs_a_write_against_the_prior_content_the_renderer_provides() {
        let created_input = json!({ "filePath": "/workspace/a.txt", "content": "knicks\n" });
        let created_context = ToolPresentationContext {
            previous_content: None,
            existed: Some(false),
            is_subagent: false,
        };
        let created = present_tool("write_file", Some(&created_input), Some(&created_context));
        assert_eq!(
            created.detail,
            Some(vec![ToolDetailLine {
                text: "knicks".to_string(),
                kind: Some(ToolDetailLineKind::Added),
            }])
        );

        let overwritten_input =
            json!({ "filePath": "/workspace/a.txt", "content": "knicks\nnets\n" });
        let overwritten_context = ToolPresentationContext {
            previous_content: Some("knicks\n".to_string()),
            existed: None,
            is_subagent: false,
        };
        let overwritten = present_tool(
            "write_file",
            Some(&overwritten_input),
            Some(&overwritten_context),
        );
        assert_eq!(
            overwritten.detail,
            Some(vec![
                ToolDetailLine {
                    text: "knicks".to_string(),
                    kind: None
                },
                ToolDetailLine {
                    text: "nets".to_string(),
                    kind: Some(ToolDetailLineKind::Added),
                },
            ])
        );
    }

    #[test]
    fn collapses_a_multiline_salient_argument_to_its_first_non_empty_line() {
        let input = json!({ "command": "\n  pnpm build\npnpm test" });
        let presentation = present_tool("bash", Some(&input), None);

        assert_eq!(presentation.title, "Run pnpm build");
        assert_eq!(
            presentation.group.map(|group| group.item),
            Some("pnpm build".to_string())
        );
    }

    #[test]
    fn renders_web_search_across_both_provider_input_shapes() {
        // Anthropic's provider-managed tool sends a top-level query.
        let anthropic = present_tool(
            "web_search",
            Some(&json!({ "query": "eve framework" })),
            None,
        );
        assert_eq!(anthropic.title, "Search eve framework");
        let group = anthropic.group.expect("web_search groups");
        assert_eq!(group.verb, "Search");
        assert_eq!(group.singular_noun, "query");
        assert_eq!(group.plural_noun, "queries");

        // Provider-managed variants send an objective/search_query pair.
        let objective_input = json!({
            "objective": "Find confirmed public events",
            "search_query": "public events 2026",
        });
        assert_eq!(
            present_tool("web_search", Some(&objective_input), None).title,
            "Search Find confirmed public events"
        );
        let search_query_only = json!({ "search_query": "public events 2026" });
        assert_eq!(
            present_tool("web_search", Some(&search_query_only), None).title,
            "Search public events 2026"
        );

        // OpenAI nests the argument under `action`.
        let action_search = json!({ "action": { "type": "search", "queries": ["smoke"] } });
        assert_eq!(
            present_tool("web_search", Some(&action_search), None).title,
            "Search smoke"
        );
        let action_multi = json!({ "action": { "queries": ["alpha", "beta"] } });
        assert_eq!(
            present_tool("web_search", Some(&action_multi), None).title,
            "Search alpha, beta"
        );
        let action_open_page =
            json!({ "action": { "type": "openPage", "url": "https://example.com" } });
        assert_eq!(
            present_tool("web_search", Some(&action_open_page), None).title,
            "Search https://example.com"
        );
        let action_find_in_page =
            json!({ "action": { "type": "findInPage", "pattern": "pricing" } });
        assert_eq!(
            present_tool("web_search", Some(&action_find_in_page), None).title,
            "Search pricing"
        );
    }

    #[test]
    fn renders_todo_maintenance_without_dumping_the_list() {
        let input = json!({
            "todos": [
                { "content": "a", "status": "completed", "priority": "high" },
                { "content": "b", "status": "in_progress", "priority": "low" },
            ],
        });
        let update = present_tool("todo", Some(&input), None);
        assert_eq!(update.title, "Update todo list");
        assert_eq!(update.subtitle, "2 tasks");
        assert_eq!(
            update
                .summarize_result
                .summarize(Some(&json!({ "counts": { "total": 2 } }))),
            None
        );

        assert_eq!(
            present_tool("todo", Some(&json!({})), None).title,
            "Read todo list"
        );
        assert_eq!(present_tool("todo", None, None).title, "Read todo list");
    }

    #[test]
    fn renders_the_remaining_structured_builtins_semantically() {
        assert_eq!(
            present_tool(
                "ask_question",
                Some(&json!({ "prompt": "Which environment?" })),
                None
            )
            .title,
            "Ask Which environment?"
        );
        assert_eq!(
            present_tool(
                "agent",
                Some(&json!({ "message": "Audit the auth flow.\nDetails…" })),
                None
            )
            .title,
            "Delegate Audit the auth flow."
        );
        assert_eq!(
            present_tool(
                "connection_search",
                Some(&json!({ "keywords": "linear issues" })),
                None
            )
            .title,
            "Discover linear issues"
        );
        assert_eq!(
            present_tool("final_output", Some(&json!({ "anything": true })), None).title,
            "Return final output"
        );
    }

    #[test]
    fn covers_the_builtin_presentation_table_with_semantic_copy() {
        let representative_inputs: &[(&str, JsonValue)] = &[
            ("agent", json!({ "message": "audit the auth flow" })),
            ("ask_question", json!({ "prompt": "Which environment?" })),
            ("bash", json!({ "command": "ls" })),
            ("glob", json!({ "pattern": "**/*.ts" })),
            ("grep", json!({ "pattern": "useEve" })),
            ("load_skill", json!({ "skill": "commit" })),
            ("read_file", json!({ "filePath": "/workspace/a.ts" })),
            ("task_cancel", json!({ "taskIds": ["task_abc"] })),
            ("todo", json!({ "todos": [] })),
            ("web_fetch", json!({ "url": "https://example.com" })),
            ("web_search", json!({ "query": "eve framework" })),
            (
                "write_file",
                json!({ "filePath": "/workspace/a.ts", "content": "x" }),
            ),
        ];

        for (name, input) in representative_inputs {
            let title = present_tool(name, Some(input), None).title;
            assert_ne!(title, *name, "{name}");
        }
    }

    #[test]
    fn falls_back_to_the_generic_formatter_for_malformed_input() {
        let input = json!({ "format": "markdown" });
        let presentation = present_tool("web_fetch", Some(&input), None);

        assert_eq!(presentation.title, "web_fetch");
        assert!(presentation.subtitle.contains("format=\"markdown\""));
    }

    #[test]
    fn does_not_retain_semantic_copy_for_the_removed_task_sleep_tool() {
        let input = json!({ "seconds": 30 });
        assert_eq!(
            present_tool("task_sleep", Some(&input), None).title,
            "task_sleep"
        );
    }

    #[test]
    fn does_not_retain_semantic_copy_for_the_removed_task_update_tool() {
        let input = json!({ "message": "Checking the next region." });
        let presentation = present_tool("task_update", Some(&input), None);
        assert_eq!(presentation.title, "task_update");
        assert!(
            presentation
                .subtitle
                .contains("message=\"Checking the next region.\"")
        );
        assert_eq!(presentation.group, None);
        assert_eq!(presentation.done_title, None);

        let preparing = present_preparing_tool("task_update", None);
        assert_eq!(preparing.title, "task_update");
        assert_eq!(preparing.subtitle, "preparing…");
    }

    #[test]
    fn presents_a_named_subagent_dispatch_as_a_delegation() {
        let context = ToolPresentationContext {
            previous_content: None,
            existed: None,
            is_subagent: true,
        };
        let input = json!({ "message": "Look up GOOG.\nDetails…" });
        let parsed = present_tool("stock-price", Some(&input), Some(&context));
        assert_eq!(parsed.title, "Delegate stock-price");
        assert_eq!(parsed.done_title.as_deref(), Some("Delegated stock-price"));
        assert_eq!(parsed.subtitle, "Look up GOOG.");

        // The tool's name carries the target, so it shows before args parse.
        assert_eq!(
            present_preparing_tool("stock-price", Some(&context)).title,
            "Delegate stock-price …"
        );
        // Without roster knowledge the generic formatter keeps its shape.
        assert_eq!(
            present_tool("stock-price", Some(&json!({ "message": "x" })), None).title,
            "stock-price"
        );
    }

    #[test]
    fn keeps_unknown_tools_on_the_generic_formatter() {
        let input = json!({ "teamId": "T1" });
        let presentation = present_tool("linear__list_issues", Some(&input), None);

        assert_eq!(presentation.title, "linear__list_issues");
        assert!(presentation.subtitle.contains("teamId=\"T1\""));
        assert_eq!(presentation.group, None);
    }
}
