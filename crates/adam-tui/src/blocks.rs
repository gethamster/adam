//! Port of eve's `cli/dev/tui/blocks.ts`.
//!
//! The transcript block model and its renderer. A [`Block`] is one logical unit of the
//! conversation — a user message, a streamed assistant reply, a reasoning trace, a tool call, a
//! nested subagent step, a log line, and so on. [`render_block_lines`] turns a block into the
//! exact terminal rows it occupies: a colored gutter glyph, brand-aligned indentation, nesting
//! rules for subagents, and word-wrapped content — with no boxes anywhere. Every returned row is
//! already styled and fits within the given width, so the live region can place rows verbatim.
//!
//! Tool and subagent-tool rendering (eve's `renderTool`, from `tool-rows.ts`) and the display
//! grouping that coalesces raw execution blocks into [`DisplayBlock`]s (eve's
//! `groupToolBlocksForDisplay`, from `tool-block-groups.ts`) are owned by
//! [`crate::tool_rows`] / [`crate::tool_block_groups`], written concurrently elsewhere in this
//! crate. This module calls them by the names eve calls (`tool_rows::render_tool`,
//! `tool_block_groups::group_tool_blocks_for_display`); the subagent-section test below exercises
//! that seam directly.

use std::sync::LazyLock;

use ratatui::style::Style;
use ratatui::text::{Line, Span};
use regex::Regex;

use crate::line_diff::ToolDetailLine;
use crate::prompt_commands::is_prompt_control_command;
use crate::rail::{TOOL_COLUMN_LEAD, elision_text};
use crate::terminal_text::{slice_visible, visible_length, wrap_visible_line};
use crate::theme::Theme;
use crate::tool_presentation::ToolGroupPresentation;

/// The fixed block id a live command echo carries while pending (eve tracks it by object
/// identity, `#pendingCommandEcho`; adam looks it up by id instead). Only one echo is ever
/// pending at a time, so a fixed id is enough; it stays on the [`Block`] once settled too, which
/// is how [`render_block_lines`] tells a `begin_command_echo`/`finish_command` invocation apart
/// from one [`crate::terminal_renderer::TerminalRenderer::render_command_invocation`] committed
/// synchronously in one shot.
pub(crate) const COMMAND_ECHO_BLOCK_ID: &str = "command-echo";

/// A tool, connection, or synthetic command's lifecycle status (eve's `ToolStatus`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolStatus {
    /// In flight.
    Running,
    /// Finished successfully.
    Done,
    /// Finished with an error.
    Error,
    /// Denied by the user or a policy.
    Denied,
    /// Awaiting approval.
    Approval,
}

/// Which kind of transcript unit a [`Block`] is (eve's `BlockKind`).
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockKind {
    /// A user message.
    ///
    /// Also the variant `Block::default()` starts from. No kind is more "default" than another;
    /// `Block::default()` exists only so test fixtures can use struct-update syntax, and every
    /// fixture sets `kind` explicitly.
    #[default]
    User,
    /// A streamed assistant reply.
    Assistant,
    /// A reasoning / "thinking" trace.
    Reasoning,
    /// A tool call.
    Tool,
    /// An error.
    Error,
    /// A one-line dim notice.
    Notice,
    /// An attention line (e.g. a setup-issue summary).
    Warning,
    /// A command's outcome, hung under its invocation.
    Result,
    /// One persistent setup-flow progress line.
    Flow,
    /// A slash command invocation under the user gutter.
    Command,
    /// An interactive question awaiting an answer.
    Question,
    /// A subagent section's header.
    Subagent,
    /// A subagent's own assistant/reasoning output, nested under its header.
    SubagentStep,
    /// A tool call made from inside a subagent.
    SubagentTool,
    /// Closes a subagent section's rail.
    SubagentClose,
    /// An MCP connection authorization challenge.
    ConnectionAuth,
    /// A sandbox lifecycle line.
    Sandbox,
    /// A captured stdout/stderr write.
    Log,
    /// The end-of-turn stats coda.
    TurnStats,
    /// A session boundary marker.
    SessionBoundary,
    /// The pinned todo panel.
    TodoList,
    /// The startup agent card.
    AgentHeader,
}

/// User blocks only: which queue a steered message came through (eve's `promptOrigin`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromptOrigin {
    /// Interjected mid-turn.
    Steer,
    /// Queued behind the current turn.
    Queue,
}

/// Captured-log visibility used for concise-vs-raw diagnostic replay (eve's `logVisibility`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogVisibility {
    /// Only stderr lines are visible.
    StderrOnly,
    /// Every captured line is visible.
    AllOnly,
}

/// One renderable transcript unit (eve's `Block`). Fields are interpreted per `kind`; unset
/// fields are simply omitted from the rendered output.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Block {
    /// Which kind of unit this is.
    pub kind: BlockKind,
    /// Stable id for in-place updates while the block is live.
    pub id: Option<String>,
    /// Nesting depth: 0 = top level, 1 = inside a subagent, etc.
    pub depth: Option<u32>,
    /// Whether the block is still streaming / mutating (drives the activity pulse).
    pub live: Option<bool>,
    /// Primary label — tool name, subagent name, log source, error title.
    pub title: Option<String>,
    /// Past-tense tool label swapped in once the call settles successfully.
    pub done_title: Option<String>,
    /// Compact secondary text — summarized tool args.
    pub subtitle: Option<String>,
    /// Main multi-line content (markdown for prose, plain for logs).
    pub body: Option<String>,
    /// User blocks only: steered messages use a yellow gutter.
    pub prompt_origin: Option<PromptOrigin>,
    /// Reasoning trace shown above `body` (subagent steps).
    pub reasoning: Option<String>,
    /// One-line summarized result shown after a tool resolves.
    pub result: Option<String>,
    /// Errors only: multi-line diagnostic dump (stack trace, cause chain) rendered dim beneath
    /// the headline, capped to a handful of lines.
    pub detail: Option<String>,
    /// Structured remediation shown between an error's body and its detail.
    pub hint: Option<String>,
    /// Tool, connection, or synthetic command lifecycle status.
    pub status: Option<ToolStatus>,
    /// When true, treat `body` as pre-styled and only wrap + indent it.
    pub preformatted: Option<bool>,
    /// Reasoning only: collapse the trace to a single "thinking" line.
    pub collapsed: Option<bool>,
    /// When true, expand tool input/output instead of summarizing.
    pub expanded: Option<bool>,
    /// Captured-log visibility used for concise-vs-raw diagnostic replay.
    pub log_visibility: Option<LogVisibility>,
    /// Raw tool input for the expanded view.
    pub tool_input: Option<serde_json::Value>,
    /// Raw tool output for the expanded view.
    pub tool_output: Option<serde_json::Value>,
    /// Original execution name, kept separate from a semantic display title.
    pub tool_name: Option<String>,
    /// Optional aggregation metadata; execution state remains on this call's block.
    pub tool_group: Option<ToolGroupPresentation>,
    /// Salient body lines rendered behind the `│` rail under the tool header.
    pub detail_lines: Option<Vec<ToolDetailLine>>,
    /// When true, `detail_lines` stay visible after the call settles (writes).
    pub keep_detail_when_done: Option<bool>,
    /// Links a subagent section's header and children so calls can coalesce.
    pub subagent_call_id: Option<String>,
    /// Monotonic activity stamp, bumped on every push and in-place update. Recency windows key
    /// on it so a parallel-announced call that just settled counts as newer than a later-
    /// announced one still idle.
    pub update_seq: Option<u64>,
}

/// What the renderers actually draw: an execution [`Block`] plus the synthesized presentation
/// the display grouping may attach (eve's `DisplayBlock extends Block`). Only the grouping layer
/// creates the three extra fields, so an execution block can never smuggle display state — the
/// type boundary enforces what used to be a comment.
///
/// eve expresses this as TypeScript structural inheritance (every `Block` field flattened onto
/// `DisplayBlock`, plus its own); Rust has no such inheritance, so every `Block` field is
/// duplicated here field-for-field. [`From<Block>`] builds the common case — a block with no
/// display-grouping presentation attached.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DisplayBlock {
    /// Which kind of unit this is.
    pub kind: BlockKind,
    /// Stable id for in-place updates while the block is live.
    pub id: Option<String>,
    /// Nesting depth: 0 = top level, 1 = inside a subagent, etc.
    pub depth: Option<u32>,
    /// Whether the block is still streaming / mutating (drives the activity pulse).
    pub live: Option<bool>,
    /// Primary label — tool name, subagent name, log source, error title.
    pub title: Option<String>,
    /// Past-tense tool label swapped in once the call settles successfully.
    pub done_title: Option<String>,
    /// Compact secondary text — summarized tool args.
    pub subtitle: Option<String>,
    /// Main multi-line content (markdown for prose, plain for logs).
    pub body: Option<String>,
    /// User blocks only: steered messages use a yellow gutter.
    pub prompt_origin: Option<PromptOrigin>,
    /// Reasoning trace shown above `body` (subagent steps).
    pub reasoning: Option<String>,
    /// One-line summarized result shown after a tool resolves.
    pub result: Option<String>,
    /// Errors only: multi-line diagnostic dump (stack trace, cause chain) rendered dim beneath
    /// the headline, capped to a handful of lines.
    pub detail: Option<String>,
    /// Structured remediation shown between an error's body and its detail.
    pub hint: Option<String>,
    /// Tool, connection, or synthetic command lifecycle status.
    pub status: Option<ToolStatus>,
    /// When true, treat `body` as pre-styled and only wrap + indent it.
    pub preformatted: Option<bool>,
    /// Reasoning only: collapse the trace to a single "thinking" line.
    pub collapsed: Option<bool>,
    /// When true, expand tool input/output instead of summarizing.
    pub expanded: Option<bool>,
    /// Captured-log visibility used for concise-vs-raw diagnostic replay.
    pub log_visibility: Option<LogVisibility>,
    /// Raw tool input for the expanded view.
    pub tool_input: Option<serde_json::Value>,
    /// Raw tool output for the expanded view.
    pub tool_output: Option<serde_json::Value>,
    /// Original execution name, kept separate from a semantic display title.
    pub tool_name: Option<String>,
    /// Optional aggregation metadata; execution state remains on this call's block.
    pub tool_group: Option<ToolGroupPresentation>,
    /// Salient body lines rendered behind the `│` rail under the tool header.
    pub detail_lines: Option<Vec<ToolDetailLine>>,
    /// When true, `detail_lines` stay visible after the call settles (writes).
    pub keep_detail_when_done: Option<bool>,
    /// Links a subagent section's header and children so calls can coalesce.
    pub subagent_call_id: Option<String>,
    /// Monotonic activity stamp, bumped on every push and in-place update. Recency windows key
    /// on it so a parallel-announced call that just settled counts as newer than a later-
    /// announced one still idle.
    pub update_seq: Option<u64>,
    /// Items listed when equivalent tool calls are coalesced into one row.
    pub tool_group_items: Option<Vec<ToolGroupItem>>,
    /// Stand-in for this many earlier sibling rows elided from a capped subagent run; renders as
    /// a single dim `… (N more)` line.
    pub elided: Option<usize>,
    /// This block is the last of its section, so its final row swaps the nesting rule for the
    /// closing `└` — the rail ends on the newest child instead of a bare corner row.
    pub closes_rail: Option<bool>,
}

/// An execution block with no display-grouping presentation attached — the common case for a
/// block that was never coalesced.
impl From<Block> for DisplayBlock {
    fn from(block: Block) -> Self {
        Self {
            kind: block.kind,
            id: block.id,
            depth: block.depth,
            live: block.live,
            title: block.title,
            done_title: block.done_title,
            subtitle: block.subtitle,
            body: block.body,
            prompt_origin: block.prompt_origin,
            reasoning: block.reasoning,
            result: block.result,
            detail: block.detail,
            hint: block.hint,
            status: block.status,
            preformatted: block.preformatted,
            collapsed: block.collapsed,
            expanded: block.expanded,
            log_visibility: block.log_visibility,
            tool_input: block.tool_input,
            tool_output: block.tool_output,
            tool_name: block.tool_name,
            tool_group: block.tool_group,
            detail_lines: block.detail_lines,
            keep_detail_when_done: block.keep_detail_when_done,
            subagent_call_id: block.subagent_call_id,
            update_seq: block.update_seq,
            tool_group_items: None,
            elided: None,
            closes_rail: None,
        }
    }
}

/// One coalesced call's row beneath an aggregated tool header (eve's `ToolGroupItem`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolGroupItem {
    /// The row's text.
    pub text: String,
    /// Per-call failure summary, present when a failed batch is aggregated.
    pub result: Option<String>,
}

/// The block rendered immediately above the one being rendered (eve's inline `previous` shape).
#[derive(Clone, Copy, Debug)]
pub struct PreviousBlock<'a> {
    /// Its kind.
    pub kind: BlockKind,
    /// Its title, if any.
    pub title: Option<&'a str>,
}

/// Context threaded through block rendering (eve's `RenderBlockContext`).
#[derive(Clone, Copy, Debug)]
pub struct RenderBlockContext<'a> {
    /// Current shared square-pulse frame for live activity blocks.
    pub activity_pulse: &'a str,
    /// Whether prose responses are parsed and styled as Markdown. Defaults to `true` when
    /// unset, matching eve's `context.renderMarkdown ?? true`.
    pub render_markdown: Option<bool>,
    /// Kind and title of the block rendered immediately above this one. Lets a sandbox block
    /// detect that it continues a run (label suppressed, lines hang under the previous block's
    /// label) without any mutable run state — each captured write stays its own immediately-
    /// committed block.
    pub previous: Option<PreviousBlock<'a>>,
    /// Whether an embedded setup flow is currently active (eve's `context.setupFlowOpen`): a
    /// live command echo's gutter holds a static square instead of pulsing on its own, since the
    /// flow's own pulse is already animating the screen.
    pub setup_flow_open: bool,
    /// Whether a transient drawer (`/help`, `/info`) is currently open (eve's
    /// `context.transientPanelOpen`): a live command echo's gutter previews the settled `│`
    /// marker instead of pulsing, since the command that opened the drawer is effectively done
    /// deciding what it will echo.
    pub transient_panel_open: bool,
}

/// Diagnostic dumps below an error headline are capped to this many physical lines — enough for
/// the error class plus the top of the stack, without a deep cause chain flooding the
/// transcript (eve's `ERROR_DETAIL_MAX_LINES`).
const ERROR_DETAIL_MAX_LINES: usize = 12;

/// eve's `renderBlockLines`: renders a block to its terminal rows. Each row is fully styled and
/// clipped to `width` visible columns.
#[must_use]
pub fn render_block_lines(
    block: &DisplayBlock,
    width: usize,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    let depth = block.depth.unwrap_or(0);
    let prefix = nesting_prefix(depth, theme);
    let avail = width.saturating_sub(segment_width(&prefix)).max(8);
    let rows = render_body(block, avail, theme, context);
    // The section's last row carries the closing corner in place of its rule.
    if block.closes_rail.unwrap_or(false) && depth > 0 {
        let corner = closing_prefix(depth, theme);
        let last_index = rows.len().saturating_sub(1);
        return rows
            .into_iter()
            .enumerate()
            .map(|(index, row)| {
                let lead = if index == last_index {
                    &corner
                } else {
                    &prefix
                };
                prepend(lead, row)
            })
            .collect();
    }
    rows.into_iter().map(|row| prepend(&prefix, row)).collect()
}

/// The gutter prefix for nested rows: the section's two-cell tool-column indent, then a dim
/// vertical rule per nesting level to contain a subagent's output beneath its header — the `※`
/// mark alone carries the section's orange (eve's `nestingPrefix`).
fn nesting_prefix(depth: u32, theme: &Theme) -> Vec<Span<'static>> {
    if depth == 0 {
        return Vec::new();
    }
    let mut spans = vec![Span::raw(TOOL_COLUMN_LEAD)];
    for _ in 0..depth {
        spans.push(theme.dim(theme.glyph.rule));
        spans.push(Span::raw(" "));
    }
    spans
}

/// The nesting prefix with its innermost rule swapped for the closing `└` (eve's
/// `closingPrefix`).
fn closing_prefix(depth: u32, theme: &Theme) -> Vec<Span<'static>> {
    let mut spans = vec![Span::raw(TOOL_COLUMN_LEAD)];
    for _ in 0..depth.saturating_sub(1) {
        spans.push(theme.dim(theme.glyph.rule));
        spans.push(Span::raw(" "));
    }
    spans.push(theme.dim(theme.glyph.corner));
    spans.push(Span::raw(" "));
    spans
}

/// eve's `renderBody`.
fn render_body(
    block: &DisplayBlock,
    width: usize,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    // The subagent stand-in row, indented one cell so it aligns with the tool marks beside it;
    // other kinds (a coalesced log run) render their elided count inside their own section.
    if let Some(elided) = block.elided
        && block.kind == BlockKind::SubagentStep
    {
        return vec![Line::from(vec![
            Span::raw(" "),
            elision_text(elided, theme),
        ])];
    }
    match block.kind {
        BlockKind::User => render_user(block, width, theme),
        BlockKind::Assistant | BlockKind::SubagentStep => {
            render_prose(block, width, theme, context)
        }
        BlockKind::Reasoning => render_reasoning(block, width, theme),
        BlockKind::Tool | BlockKind::SubagentTool => {
            crate::tool_rows::render_tool(block, width, theme, context)
        }
        BlockKind::Error => render_error(block, width, theme),
        BlockKind::Notice => render_notice(block, width, theme),
        BlockKind::Warning => render_warning(block, width, theme),
        BlockKind::Result => render_result(block, width, theme),
        BlockKind::Flow => render_flow(block, width, theme),
        BlockKind::Command => render_command(block, theme, context),
        BlockKind::Question | BlockKind::ConnectionAuth => render_preformatted(block, width, theme),
        BlockKind::Sandbox => render_sandbox(block, width, theme, context),
        BlockKind::Log => render_log(block, width, theme),
        BlockKind::Subagent => render_subagent_header(block, width, theme, context),
        BlockKind::SubagentClose => {
            // Closes the section's rail. A completed section's corner carries the collapsed
            // activity footnote instead of railed children.
            let corner = vec![Span::raw(TOOL_COLUMN_LEAD), theme.dim(theme.glyph.corner)];
            if let Some(body) = block.body.as_deref()
                && !body.is_empty()
            {
                let mut spans = corner;
                spans.push(Span::raw(" "));
                spans.push(theme.dim(body.to_string()));
                let line = Line::from(spans);
                return vec![crate::terminal_text::clip_visible(&line, width.max(1))];
            }
            vec![Line::from(corner)]
        }
        BlockKind::TurnStats => render_turn_stats(block, width, theme),
        BlockKind::SessionBoundary | BlockKind::TodoList | BlockKind::AgentHeader => {
            // Rows arrive fully styled and width-fit from their builders; `body` stores the
            // pre-rendered rows joined by "\n".
            block
                .body
                .as_deref()
                .unwrap_or("")
                .split('\n')
                .map(|line| Line::from(line.to_string()))
                .collect()
        }
    }
}

fn render_user(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let bar = match block.prompt_origin {
        Some(PromptOrigin::Steer) => theme.yellow(theme.glyph.user),
        _ => Span::raw(theme.glyph.user),
    };
    wrap(block.body.as_deref().unwrap_or(""), width.saturating_sub(2))
        .into_iter()
        .map(|line| {
            let text: String = line
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect();
            Line::from(vec![bar.clone(), Span::raw(" "), theme.bold(text)])
        })
        .collect()
}

fn render_prose(
    block: &DisplayBlock,
    width: usize,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    let is_subagent = block.kind == BlockKind::SubagentStep;
    // A collapsed child message is one activity row in its section — the parent's own `▲` reply
    // carries the conclusion. `--subagents full` restores the verbatim prose.
    if is_subagent && block.collapsed.unwrap_or(false) {
        let line = first_non_empty_line(block.body.as_deref())
            .or_else(|| first_non_empty_line(block.reasoning.as_deref()));
        let Some(line) = line else {
            return Vec::new();
        };
        let sliced = slice_visible(&Line::from(line), 0, width.max(1));
        return vec![Line::from(theme.dim(sliced.to_string()))];
    }

    let mut rows: Vec<Line<'static>> = Vec::new();
    // The brand anchors every top-level response; Markdown styles the content following it,
    // rather than replacing the response gutter.
    let markdown = context.render_markdown.unwrap_or(true);
    let glyph: Vec<Span<'static>> = if is_subagent {
        Vec::new()
    } else {
        vec![theme.bold(theme.glyph.brand), Span::raw(" ")]
    };
    let indent = if is_subagent { "" } else { "  " };

    if let Some(reasoning) = block.reasoning.as_deref()
        && !reasoning.trim().is_empty()
    {
        rows.extend(render_reasoning_lines(reasoning, width, theme, None));
    }

    let body = block.body.as_deref().unwrap_or("").trim();
    if body.is_empty() && rows.is_empty() {
        let mut spans = glyph;
        spans.push(theme.dim(format!("thinking{}", theme.glyph.ellipsis)));
        return vec![Line::from(spans)];
    }

    if !body.is_empty() {
        let content_width = width.saturating_sub(visible_length(indent)).max(1);
        let rendered_lines: Vec<Line<'static>> = if markdown {
            crate::markdown::render_markdown(body, Some(content_width), theme)
        } else {
            body.split('\n')
                .map(|line| Line::from(line.to_string()))
                .collect()
        };
        let wrapped: Vec<Line<'static>> = rendered_lines
            .iter()
            .flat_map(|line| wrap_visible_line(line, content_width))
            .collect();
        for (index, line) in wrapped.into_iter().enumerate() {
            if index == 0 && !is_subagent && rows.is_empty() {
                let mut spans = glyph.clone();
                spans.extend(line.spans);
                rows.push(Line::from(spans));
            } else {
                let mut spans = vec![Span::raw(indent)];
                spans.extend(line.spans);
                rows.push(Line::from(spans));
            }
        }
    }

    if rows.is_empty() {
        vec![Line::from(glyph)]
    } else {
        rows
    }
}

fn render_reasoning(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    if block.collapsed.unwrap_or(false) {
        // A persisted thought labels itself (`Thought for 12s`); a still-live collapse keeps the
        // generic marker.
        let title = block
            .title
            .clone()
            .unwrap_or_else(|| "thinking".to_string());
        return vec![Line::from(vec![
            theme.gray(theme.glyph.reasoning),
            Span::raw(" "),
            theme.dim(title),
        ])];
    }
    render_reasoning_lines(
        block.body.as_deref().unwrap_or(""),
        width,
        theme,
        Some(theme.glyph.reasoning),
    )
}

fn render_reasoning_lines(
    text: &str,
    width: usize,
    theme: &Theme,
    glyph: Option<&'static str>,
) -> Vec<Line<'static>> {
    let pad = if glyph.is_some() { 2 } else { 0 };
    let lines = wrap(text.trim(), width.saturating_sub(pad));
    if lines.is_empty() {
        return Vec::new();
    }
    let style = combine(theme.colors.dim, theme.colors.italic);
    lines
        .into_iter()
        .enumerate()
        .map(|(index, line)| {
            let mut spans = Vec::new();
            if let Some(glyph) = glyph {
                if index == 0 {
                    spans.push(theme.gray(glyph));
                    spans.push(Span::raw(" "));
                } else {
                    spans.push(Span::raw("  "));
                }
            }
            for span in line.spans {
                spans.push(Span::styled(span.content.to_string(), style));
            }
            Line::from(spans)
        })
        .collect()
}

fn render_error(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let icon_style = combine(theme.colors.red, theme.colors.bold);
    let title = block.title.clone().unwrap_or_else(|| "Error".to_string());
    let mut rows = vec![Line::from(vec![
        Span::styled(theme.glyph.error.to_string(), icon_style),
        Span::raw(" "),
        Span::styled(title, icon_style),
    ])];
    for line in wrap(block.body.as_deref().unwrap_or(""), width.saturating_sub(2)) {
        let mut spans = vec![Span::raw("  ")];
        spans.extend(colorize_error_line(&line.to_string(), theme));
        rows.push(Line::from(spans));
    }
    if let Some(hint) = block.hint.as_deref()
        && !hint.trim().is_empty()
    {
        // Remediation renders distinct from the failure description: calm color, arrow lead-in,
        // so "what to do" is scannable under "what broke".
        for (index, line) in wrap(hint, width.saturating_sub(4)).into_iter().enumerate() {
            let lead = if index == 0 {
                format!("{} ", theme.glyph.arrow)
            } else {
                "  ".to_string()
            };
            rows.push(Line::from(vec![
                Span::raw("  "),
                theme.cyan(format!("{lead}{}", line)),
            ]));
        }
    }
    rows.extend(render_error_detail(block.detail.as_deref(), width, theme));
    rows
}

/// Renders an error's diagnostic dump (stack trace / cause chain) dim beneath the headline.
/// Lines are clipped, not wrapped: stack frames are long and repetitive, and a hard clip keeps
/// one frame per row so the trace stays scannable (eve's `renderErrorDetail`).
fn render_error_detail(detail: Option<&str>, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let Some(detail) = detail else {
        return Vec::new();
    };
    if detail.trim().is_empty() {
        return Vec::new();
    }
    let lines: Vec<&str> = detail.split('\n').collect();
    let visible_count = lines.len().min(ERROR_DETAIL_MAX_LINES);
    let mut rows: Vec<Line<'static>> = lines[..visible_count]
        .iter()
        .map(|line| {
            let truncated = truncate_plain(line, width.saturating_sub(2).max(1));
            Line::from(vec![Span::raw("  "), theme.dim(truncated)])
        })
        .collect();
    let hidden = lines.len() - visible_count;
    if hidden > 0 {
        let plural = if hidden == 1 { "" } else { "s" };
        rows.push(Line::from(vec![
            Span::raw("  "),
            theme.dim(format!(
                "{} +{hidden} more line{plural}",
                theme.glyph.ellipsis
            )),
        ]));
    }
    rows
}

/// Matches eve's `URL_PATTERN` (`/(https?:\/\/\S+)/u`).
static URL_PATTERN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"https?://\S+").unwrap());

/// Renders an error line in red, but draws any URLs in the cyan link color (eve's
/// `colorizeError`).
fn colorize_error_line(line: &str, theme: &Theme) -> Vec<Span<'static>> {
    if !URL_PATTERN.is_match(line) {
        return vec![theme.red(line.to_string())];
    }
    let mut spans = Vec::new();
    let mut last = 0;
    for found in URL_PATTERN.find_iter(line) {
        if found.start() > last {
            spans.push(theme.red(line[last..found.start()].to_string()));
        }
        spans.push(theme.cyan(line[found.start()..found.end()].to_string()));
        last = found.end();
    }
    if last < line.len() {
        spans.push(theme.red(line[last..].to_string()));
    }
    spans
}

fn render_notice(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let marker = theme.dim(theme.glyph.dot);
    let lines = wrap(block.body.as_deref().unwrap_or(""), width.saturating_sub(2));
    if lines.is_empty() {
        return vec![Line::from(marker)];
    }
    lines
        .into_iter()
        .map(|line| {
            Line::from(vec![
                marker.clone(),
                Span::raw(" "),
                theme.dim(line.to_string()),
            ])
        })
        .collect()
}

/// The setup attention line (`⚠ 1 setup issue: … · /model`): yellow glyph, body at full
/// intensity, slash commands painted blue so the fix reads as actionable — clearly a system
/// surface, not chat content (eve's `renderAttentionRows`).
///
/// Exported so the live footer can render the same line as a clearable element (it disappears
/// once the issue is resolved), not just committed scrollback.
#[must_use]
pub fn render_attention_rows(body: &str, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let marker = theme.yellow(theme.glyph.warning);
    wrap(body, width.saturating_sub(2))
        .into_iter()
        .enumerate()
        .map(|(index, line)| {
            let lead = if index == 0 {
                marker.clone()
            } else {
                Span::raw(" ")
            };
            let mut spans = vec![lead, Span::raw(" ")];
            spans.extend(paint_commands(&line.to_string(), theme));
            Line::from(spans)
        })
        .collect()
}

fn render_warning(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    render_attention_rows(block.body.as_deref().unwrap_or(""), width, theme)
}

/// Matches eve's slash-command token pattern (`/\/[a-z:-]+/g`).
static COMMAND_PATTERN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"/[a-z:-]+").unwrap());

fn paint_commands(line: &str, theme: &Theme) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let mut last = 0;
    for found in COMMAND_PATTERN.find_iter(line) {
        if found.start() > last {
            spans.push(Span::raw(line[last..found.start()].to_string()));
        }
        let token = &line[found.start()..found.end()];
        if is_prompt_control_command(token) {
            spans.push(theme.blue(token.to_string()));
        } else {
            spans.push(Span::raw(token.to_string()));
        }
        last = found.end();
    }
    if last < line.len() {
        spans.push(Span::raw(line[last..].to_string()));
    }
    if spans.is_empty() {
        spans.push(Span::raw(String::new()));
    }
    spans
}

/// A slash command invocation under the user gutter (eve's `renderCommand`). The `❯` glyph
/// remains exclusive to live input because the TUI tests use `❯` to detect a ready prompt.
///
/// Two invocation lifecycles share this row. [`crate::terminal_renderer::TerminalRenderer::
/// render_command_invocation`] pushes the block already `status: Done, live: false` in one shot,
/// for a command dispatched synchronously with no async "running" phase to show live — that form
/// always renders the plain bar, its error glyph, and the invocation text.
/// [`crate::terminal_renderer::TerminalRenderer::begin_command_echo`]/`finish_command` instead
/// leave the block `live: true` until the command's own outcome settles it: while live, the
/// gutter pulses (eve's `context.activityPulse`) or, with an embedded setup flow already
/// animating the screen, holds a static square instead; once settled, `status: Done` marks a dim
/// `*`, and a `result` (the settled outcome's summary) replaces the echoed text, dimmed, in place
/// of it.
fn render_command(
    block: &DisplayBlock,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    if block.live == Some(true) {
        let gutter = if context.transient_panel_open {
            theme.plain_span(theme.glyph.user)
        } else if context.setup_flow_open {
            theme.dim(theme.glyph.square)
        } else {
            theme.dim(context.activity_pulse)
        };
        return vec![Line::from(vec![
            gutter,
            Span::raw(" "),
            Span::raw(block.body.clone().unwrap_or_default()),
        ])];
    }
    // Only a block that was ever live through `begin_command_echo` carries this id; a command
    // dispatched synchronously through `render_command_invocation` never does, even though it too
    // settles with `status: Done` on success, so it falls through to the plain bar below instead.
    if block.id.as_deref() == Some(COMMAND_ECHO_BLOCK_ID) && block.status == Some(ToolStatus::Done)
    {
        let marker = theme.dim("*");
        let text = match &block.result {
            Some(result) => theme.dim(result.clone()),
            None => Span::raw(block.body.clone().unwrap_or_default()),
        };
        return vec![Line::from(vec![marker, Span::raw(" "), text])];
    }
    let mut spans = vec![theme.cyan(theme.glyph.user), Span::raw(" ")];
    if block.status == Some(ToolStatus::Error) {
        spans.push(theme.red(theme.glyph.error));
        spans.push(Span::raw(" "));
    }
    spans.push(theme.blue(block.body.clone().unwrap_or_default()));
    vec![Line::from(spans)]
}

fn render_flow(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    // eve's `renderFlow` no longer reads the line's tone: every committed flow line carries the
    // same dim "*" marker, whatever tone it was recorded with (the tone still selects the
    // marker/color while the setup panel itself is open; see `setup_panel.rs`'s `tone_glyph`).
    let marker = theme.dim("*");
    wrap(block.body.as_deref().unwrap_or(""), width.saturating_sub(2))
        .into_iter()
        .enumerate()
        .map(|(index, line)| {
            let lead = if index == 0 {
                marker.clone()
            } else {
                Span::raw(" ")
            };
            Line::from(vec![lead, Span::raw(" "), Span::raw(line.to_string())])
        })
        .collect()
}

/// One command's outcome, hung under its invocation with the elbow connector, indented so the
/// body nests under the echoed command's text rather than its `│` marker (eve's `renderResult`).
fn render_result(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let lines = wrap(block.body.as_deref().unwrap_or(""), width.saturating_sub(7));
    if block.status == Some(ToolStatus::Done) {
        let elbow = theme.dim(theme.glyph.elbow);
        let success = theme.green(theme.glyph.success);
        let rule = theme.dim(theme.glyph.rule);
        let corner = theme.dim(theme.glyph.corner);
        if lines.is_empty() {
            return vec![Line::from(vec![
                Span::raw("   "),
                elbow,
                Span::raw("  "),
                success,
            ])];
        }
        let last_index = lines.len() - 1;
        return lines
            .into_iter()
            .enumerate()
            .map(|(index, line)| {
                if index == 0 {
                    let mut spans = vec![
                        Span::raw("   "),
                        elbow.clone(),
                        Span::raw("  "),
                        success.clone(),
                        Span::raw(" "),
                    ];
                    spans.extend(line.spans);
                    Line::from(spans)
                } else {
                    let marker = if index == last_index {
                        corner.clone()
                    } else {
                        rule.clone()
                    };
                    let mut spans = vec![Span::raw("      "), marker, Span::raw(" ")];
                    spans.extend(line.spans);
                    Line::from(spans)
                }
            })
            .collect();
    }

    let marker = theme.dim(theme.glyph.elbow);
    if lines.is_empty() {
        return vec![Line::from(vec![Span::raw("   "), marker])];
    }
    lines
        .into_iter()
        .enumerate()
        .map(|(index, line)| {
            // eve's `renderResult` dims the whole line uniformly and never inspects it for
            // per-item outcome markers (unlike `renderFlow`'s tone lines), so a mixed
            // install-summary result stays monochrome even under a colored theme.
            let painted = theme.dim(line.to_string());
            if index == 0 {
                Line::from(vec![
                    Span::raw("   "),
                    marker.clone(),
                    Span::raw("  "),
                    painted,
                ])
            } else {
                Line::from(vec![Span::raw("      "), painted])
            }
        })
        .collect()
}

fn render_preformatted(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let glyph = if block.kind == BlockKind::ConnectionAuth {
        theme.yellow(theme.glyph.connection)
    } else {
        Span::styled(
            theme.glyph.question.to_string(),
            combine(theme.colors.yellow, theme.colors.bold),
        )
    };
    // A question's `⎿` answer row hangs one cell past the prompt text so the elbow reads as
    // nested under it.
    let body_indent = if block.kind == BlockKind::Question {
        "   "
    } else {
        "  "
    };
    // The title is agent-authored prose (a question prompt, a connection name) and can exceed
    // the width; an overflowing row soft-wraps in the terminal and breaks the live region's
    // one-row-one-line accounting, leaking a duplicate of the row into scrollback on every
    // repaint.
    let title_lines = wrap(
        block.title.as_deref().unwrap_or(""),
        width.saturating_sub(2),
    );
    let mut rows: Vec<Line<'static>> = if title_lines.is_empty() {
        vec![Line::from(vec![glyph.clone(), Span::raw(" ")])]
    } else {
        title_lines
            .into_iter()
            .enumerate()
            .map(|(index, line)| {
                if index == 0 {
                    let mut spans = vec![glyph.clone(), Span::raw(" ")];
                    spans.push(theme.bold(line.to_string()));
                    Line::from(spans)
                } else {
                    Line::from(vec![Span::raw("  "), theme.bold(line.to_string())])
                }
            })
            .collect()
    };
    for raw in block.body.as_deref().unwrap_or("").split('\n') {
        let content_width = width.saturating_sub(body_indent.len()).max(1);
        for line in wrap_visible_line(&Line::from(raw.to_string()), content_width) {
            let mut spans = vec![Span::raw(body_indent)];
            spans.extend(line.spans);
            rows.push(Line::from(spans));
        }
    }
    rows
}

fn render_sandbox(
    block: &DisplayBlock,
    width: usize,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    let rule = theme.cyan(theme.glyph.rule);
    let label_text = format!("sandbox {} ", theme.glyph.dot);
    let label_width = visible_length(&label_text);
    let label_indent = " ".repeat(label_width);
    let continues_run = matches!(
        context.previous,
        Some(previous) if previous.kind == BlockKind::Sandbox
    );
    let logical = block.body.as_deref().unwrap_or("").split('\n');

    let mut rows: Vec<Line<'static>> = Vec::new();
    let content_width = width.saturating_sub(2).saturating_sub(label_width).max(1);
    for raw in logical {
        for line in wrap_visible_line(&Line::from(raw.to_string()), content_width) {
            let prefix = if rows.is_empty() && !continues_run {
                theme.dim(label_text.clone())
            } else {
                Span::raw(label_indent.clone())
            };
            let spans = vec![
                rule.clone(),
                Span::raw(" "),
                prefix,
                theme.gray(line.to_string()),
            ];
            rows.push(Line::from(spans));
        }
    }
    if rows.is_empty() {
        vec![Line::from(rule)]
    } else {
        rows
    }
}

/// Renders captured server output: a `○ stderr` (or `○ stdout`) header with body lines —
/// wrapped continuations included — behind a `│` rail. The rail stays open (no closing corner):
/// a process stream is continuous, and the next write may extend it. A lone write shows its full
/// body; a coalesced run (contiguous writes merged by the display grouping) arrives pre-windowed
/// to its newest lines with the older count on `elided`, rendered as an `… (N more)` row under
/// the header. Whether a source renders at all is the renderer's `LogDisplayMode` filter — this
/// function only ever sees visible blocks (eve's `renderLog`).
fn render_log(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let is_err = block.title.as_deref() == Some("stderr");
    let base_color = if is_err {
        theme.colors.red
    } else {
        theme.colors.gray
    };
    let color_and_dim = combine(base_color, theme.colors.dim);
    let rule = theme.dim(theme.glyph.rule);
    let source = if is_err { "stderr" } else { "stdout" };

    let mut rows = vec![Line::from(vec![
        theme.dim(theme.glyph.reasoning),
        Span::raw(" "),
        theme.dim(source),
    ])];
    if let Some(elided) = block.elided
        && elided > 0
    {
        rows.push(Line::from(vec![
            rule.clone(),
            Span::raw(" "),
            elision_text(elided, theme),
        ]));
    }
    let content_width = width.saturating_sub(2).max(1);
    for raw in block.body.as_deref().unwrap_or("").split('\n') {
        for line in wrap_visible_line(&Line::from(raw.to_string()), content_width) {
            rows.push(Line::from(vec![
                rule.clone(),
                Span::raw(" "),
                Span::styled(line.to_string(), color_and_dim),
            ]));
        }
    }
    rows
}

/// The end-of-turn coda: `└ Done in 3min 24s ── ↑ 32.4K ↓ 682`, dim, closing the turn under the
/// assistant's final prose. The corner is the settled form of the live
/// `▪ Working… <duration> ── <flow>` turn bar; the body arrives fully composed from the
/// renderer's shared stats builder (eve's `renderTurnStats`).
fn render_turn_stats(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let line = format!(
        "{} {}",
        theme.glyph.corner,
        block.body.as_deref().unwrap_or("")
    );
    vec![Line::from(theme.dim(truncate_plain(&line, width.max(1))))]
}

fn render_subagent_header(
    block: &DisplayBlock,
    width: usize,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    // `subagent(<name>)`; the generic self-delegation tool (literally named `agent`) reads as
    // `subagent(self)`. Only the `※` mark carries orange — lead, rails, and name stay quiet
    // around it.
    let is_self = block.title.is_none() || block.title.as_deref() == Some("agent");
    let raw_name = if is_self {
        "self".to_string()
    } else {
        block.title.clone().unwrap_or_default()
    };
    let name = truncate_plain(&raw_name, width.saturating_sub(16).max(8));
    // The ordinal rides inside the parens (`subagent(self:4)`) in every state. Completion
    // reports on the closing corner (`└ Done…`); the header only settles its mark: an
    // in-progress section pulses the `※` on the shared activity beat — by intensity (orange ↔
    // dim), so the glyph keeps anchoring the section — and a done one holds green.
    let is_ordinal = block
        .subtitle
        .as_deref()
        .is_some_and(|subtitle| subtitle.starts_with('#'));
    let ordinal = if is_ordinal {
        format!(":{}", &block.subtitle.as_deref().unwrap_or("")[1..])
    } else {
        String::new()
    };
    let mark = if block.status == Some(ToolStatus::Done) {
        theme.green(theme.glyph.subagent)
    } else if !context.activity_pulse.trim().is_empty() {
        theme.orange(theme.glyph.subagent)
    } else {
        theme.dim(theme.glyph.subagent)
    };
    let mut spans = vec![
        Span::raw(TOOL_COLUMN_LEAD),
        mark,
        Span::raw(format!(" subagent({name}{ordinal})")),
    ];
    if !is_ordinal
        && let Some(subtitle) = block.subtitle.as_deref()
        && !subtitle.is_empty()
    {
        spans.push(Span::raw(" "));
        spans.push(theme.dim(subtitle.to_string()));
    }
    vec![Line::from(spans)]
}

/// eve's `firstNonEmptyLine`.
fn first_non_empty_line(text: Option<&str>) -> Option<String> {
    let text = text?;
    split_lines(text)
        .into_iter()
        .find(|line| !line.trim().is_empty())
        .map(|line| line.trim().to_string())
}

/// Splits on `\r?\n` without treating a lone `\r` as a break, matching JavaScript's
/// `text.split(/\r?\n/u)`.
fn split_lines(text: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut start = 0;
    let bytes = text.as_bytes();
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b'\n' {
            let mut end = index;
            if end > start && bytes[end - 1] == b'\r' {
                end -= 1;
            }
            lines.push(&text[start..end]);
            start = index + 1;
        }
    }
    lines.push(&text[start..]);
    lines
}

/// eve's `wrap`.
fn wrap(text: &str, width: usize) -> Vec<Line<'static>> {
    if text.trim().is_empty() {
        return Vec::new();
    }
    text.split('\n')
        .flat_map(|line| wrap_visible_line(&Line::from(line.to_string()), width.max(1)))
        .collect()
}

/// eve's `truncatePlain`.
fn truncate_plain(text: &str, max_width: usize) -> String {
    if visible_length(text) <= max_width {
        return text.to_string();
    }
    slice_visible(&Line::from(text.to_string()), 0, max_width).to_string()
}

/// The sum of [`visible_length`] over `spans`.
fn segment_width(spans: &[Span<'static>]) -> usize {
    spans
        .iter()
        .map(|span| visible_length(span.content.as_ref()))
        .sum()
}

/// Prepends `lead` to `row`, keeping `row`'s own line style.
fn prepend(lead: &[Span<'static>], row: Line<'static>) -> Line<'static> {
    let mut spans = lead.to_vec();
    spans.extend(row.spans);
    Line::from(spans).style(row.style)
}

/// Merges two independent style facets (e.g. a color and a modifier-only style) into one flat
/// [`Style`] — the structural equivalent of eve's nested `c.a(c.b(text))` string composition.
fn combine(base: Style, modifier_source: Style) -> Style {
    base.add_modifier(modifier_source.add_modifier)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn theme() -> Theme {
        crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    fn colored_theme() -> Theme {
        Theme::new()
    }

    fn ascii_theme() -> Theme {
        crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: false,
            unicode: false,
        })
    }

    fn ctx() -> RenderBlockContext<'static> {
        RenderBlockContext {
            activity_pulse: "▪",
            render_markdown: None,
            previous: None,
            setup_flow_open: false,
            transient_panel_open: false,
        }
    }

    fn block(kind: BlockKind, configure: impl FnOnce(&mut DisplayBlock)) -> DisplayBlock {
        let mut display = DisplayBlock {
            kind,
            ..DisplayBlock::default()
        };
        configure(&mut display);
        display
    }

    fn render_at(
        display: &DisplayBlock,
        width: usize,
        theme: &Theme,
        context: &RenderBlockContext<'_>,
    ) -> Vec<String> {
        render_block_lines(display, width, theme, context)
            .iter()
            .map(std::string::ToString::to_string)
            .collect()
    }

    fn render(display: &DisplayBlock) -> Vec<String> {
        render_at(display, 60, &theme(), &ctx())
    }

    fn render_w(display: &DisplayBlock, width: usize) -> Vec<String> {
        render_at(display, width, &theme(), &ctx())
    }

    #[test]
    fn renders_a_user_message_behind_a_left_bar() {
        let b = block(BlockKind::User, |b| b.body = Some("hello there".into()));
        assert_eq!(render(&b), vec!["│ hello there"]);
    }

    #[test]
    fn marks_rendered_assistant_markdown_with_the_brand_triangle() {
        let b = block(BlockKind::Assistant, |b| b.body = Some("all done".into()));
        assert_eq!(render(&b), vec!["▲ all done"]);
    }

    #[test]
    fn keeps_an_inline_image_on_the_preceding_prose_row() {
        let theme = theme();
        let body = "Visit [eve](https://github.com/vercel-labs/eve) or view this image: \
            ![eve logo](https://eve.dev/logo.png)."
            .to_string();
        let b = block(BlockKind::Assistant, |b| b.body = Some(body.clone()));

        let lines = render_at(&b, 80, &theme, &ctx());
        assert_eq!(lines.len(), 1);
        assert_eq!(
            lines[0],
            "▲ Visit eve or view this image:\u{a0}▧\u{a0}eve\u{a0}logo."
        );

        let wrapped = render_at(&b, 35, &theme, &ctx());
        assert_eq!(
            wrapped,
            vec![
                "▲ Visit eve or view this",
                "  image:\u{a0}▧\u{a0}eve\u{a0}logo."
            ]
        );
    }

    #[test]
    fn preserves_prose_markdown_when_markdown_rendering_is_disabled() {
        let b = block(BlockKind::Assistant, |b| {
            b.body = Some("**bold**\n\n- item".into());
        });
        let context = RenderBlockContext {
            activity_pulse: "▪",
            render_markdown: Some(false),
            previous: None,
            setup_flow_open: false,
            transient_panel_open: false,
        };
        let lines = render_at(&b, 60, &theme(), &context);
        assert_eq!(lines, vec!["▲ **bold**", "  ", "  - item"]);
    }

    // eve's `swaps in the past-tense title once the call settles`, `bolds only the leading verb
    // of a tool header`, `shows the shared square pulse while a tool runs`, `renders a coalesced
    // tool presentation as a railed item region`, `caps a coalesced batch's item list behind an
    // elision line`, `renders a coalesced failed batch as an aligned per-item summary table`,
    // `keeps a write's railed content visible after the call settles`, `renders a write diff
    // with marker-aligned added and removed rows`, and `drops non-write detail once the call
    // settles` all exercise `renderTool` (eve's `tool-rows.ts`), which this crate ports as
    // `crate::tool_rows::render_tool` — ported and tested by that module's own test suite, not
    // this one. `nests subagent tools under the orange rule` is ported just below instead: it
    // exercises this module's own `nesting_prefix`/`render_block_lines`, not `render_tool` itself.

    #[test]
    fn renders_the_end_of_turn_stats_as_a_dim_cornered_coda() {
        let b = block(BlockKind::TurnStats, |b| {
            b.body = Some("Done in 3min 24s ── ↑ 32.4K ↓ 682".into());
        });
        assert_eq!(render(&b), vec!["└ Done in 3min 24s ── ↑ 32.4K ↓ 682"]);
    }

    #[test]
    fn renders_a_counted_subagent_header_for_coalesced_parallel_calls() {
        let b = block(BlockKind::Subagent, |b| {
            b.title = Some("echo-marker".into());
            b.subtitle = Some("3 calls".into());
            b.live = Some(false);
        });
        assert_eq!(render(&b), vec!["  ※ subagent(echo-marker) 3 calls"]);
    }

    #[test]
    fn folds_the_ordinal_into_a_completed_header_without_a_done_suffix() {
        let b = block(BlockKind::Subagent, |b| {
            b.title = Some("agent".into());
            b.subtitle = Some("#4".into());
            b.status = Some(ToolStatus::Done);
            b.live = Some(false);
        });
        assert_eq!(render(&b), vec!["  ※ subagent(self:4)"]);
    }

    #[test]
    fn renders_steered_and_queued_messages_without_extra_arrow_rows() {
        let steered = block(BlockKind::User, |b| {
            b.body = Some("need to be\n\nsuper accurate".into());
            b.prompt_origin = Some(PromptOrigin::Steer);
        });
        assert_eq!(
            render(&steered),
            vec!["│ need to be", "│ ", "│ super accurate"]
        );

        let queued = block(BlockKind::User, |b| {
            b.body = Some("later then".into());
            b.prompt_origin = Some(PromptOrigin::Queue);
        });
        assert_eq!(render(&queued), vec!["│ later then"]);

        let plain = block(BlockKind::User, |b| b.body = Some("hello".into()));
        assert_eq!(render(&plain), vec!["│ hello"]);
    }

    #[test]
    fn colors_the_steered_message_gutter_yellow() {
        let theme = colored_theme();
        let b = block(BlockKind::User, |b| {
            b.body = Some("go".into());
            b.prompt_origin = Some(PromptOrigin::Steer);
        });
        let lines = render_block_lines(&b, 80, &theme, &ctx());
        let bar = &lines[0].spans[0];
        assert_eq!(bar.content.as_ref(), "│");
        assert_eq!(bar.style, theme.colors.yellow);
    }

    /// eve's "bolds a sent user message behind an uncolored gutter": an ordinary (non-steered)
    /// message keeps its bar plain while the text itself carries the bold style.
    #[test]
    fn bolds_a_sent_user_message_behind_an_uncolored_gutter() {
        let theme = colored_theme();
        let b = block(BlockKind::User, |b| b.body = Some("hello".into()));
        let lines = render_block_lines(&b, 80, &theme, &ctx());
        assert_eq!(lines[0].spans[0].content.as_ref(), "│");
        assert_eq!(lines[0].spans[0].style, Style::default());
        assert_eq!(lines[0].spans[2].content.as_ref(), "hello");
        assert_eq!(lines[0].spans[2].style, theme.colors.bold);
    }

    #[test]
    fn pulses_the_in_progress_subagent_mark_by_intensity_with_a_quiet_label() {
        let theme = colored_theme();
        let running = block(BlockKind::Subagent, |b| {
            b.title = Some("echo-marker".into());
            b.live = Some(true);
        });
        let on_beat = render_block_lines(
            &running,
            80,
            &theme,
            &RenderBlockContext {
                activity_pulse: "▪",
                render_markdown: None,
                previous: None,
                setup_flow_open: false,
                transient_panel_open: false,
            },
        );
        let off_beat = render_block_lines(
            &running,
            80,
            &theme,
            &RenderBlockContext {
                activity_pulse: " ",
                render_markdown: None,
                previous: None,
                setup_flow_open: false,
                transient_panel_open: false,
            },
        );

        let mark_style = |lines: &[Line<'static>]| lines[0].spans[1].style;
        assert_eq!(mark_style(&on_beat), theme.colors.orange);
        assert_eq!(mark_style(&off_beat), theme.colors.dim);
        assert_eq!(off_beat[0].to_string(), "  ※ subagent(echo-marker)");
        assert!(
            on_beat[0]
                .spans
                .iter()
                .all(|span| span.style != theme.colors.bold)
        );
    }

    #[test]
    fn collapses_a_child_message_to_its_first_line_inside_the_section() {
        let b = block(BlockKind::SubagentStep, |b| {
            b.depth = Some(1);
            b.collapsed = Some(true);
            b.body = Some("The trade-off is abstraction.\n\nMore detail…".into());
            b.live = Some(false);
        });
        assert_eq!(render(&b), vec!["  │ The trade-off is abstraction."]);

        let full = block(BlockKind::SubagentStep, |b| {
            b.depth = Some(1);
            b.body = Some("First paragraph.\n\nSecond paragraph.".into());
            b.live = Some(false);
        });
        assert!(render(&full).len() > 1);
    }

    #[test]
    fn renders_an_elided_stand_in_row_inside_the_subagent_gutter() {
        let b = block(BlockKind::SubagentStep, |b| {
            b.depth = Some(1);
            b.live = Some(false);
        });
        let mut display = b;
        display.elided = Some(6);
        assert_eq!(render(&display), vec!["  │  … (6 more)"]);
    }

    /// eve's "nests subagent tools under the orange rule": a nested tool call's rows carry the
    /// section's dim vertical rule ahead of the tool's own gutter, prepended by
    /// [`render_block_lines`]'s `nesting_prefix` rather than `tool_rows::render_tool` itself.
    #[test]
    fn nests_subagent_tools_under_the_orange_rule() {
        let b = block(BlockKind::SubagentTool, |b| {
            b.depth = Some(1);
            b.title = Some("fetch".into());
            b.status = Some(ToolStatus::Done);
            b.result = Some("ok".into());
        });
        let lines = render(&b);
        assert!(lines[0].starts_with("  │  ▪ fetch"));
    }

    #[test]
    fn collapses_reasoning_to_a_single_line_when_requested() {
        let b = block(BlockKind::Reasoning, |b| {
            b.body = Some("long trace".into());
            b.collapsed = Some(true);
        });
        assert_eq!(render(&b), vec!["○ thinking"]);
    }

    #[test]
    fn never_exceeds_the_available_width() {
        let long = "lorem ipsum ".repeat(40).trim().to_string();
        let b = block(BlockKind::Assistant, |b| b.body = Some(long));
        for line in render_w(&b, 40) {
            assert!(visible_length(&line) <= 40);
        }
    }

    #[test]
    fn wraps_a_long_question_prompt_instead_of_overflowing_the_row() {
        let prompt = "Which repository or repositories should the tool check? \
            Please provide them in the format owner/repo.";
        let b = block(BlockKind::Question, |b| {
            b.title = Some(prompt.to_string());
            b.body = Some("  (type your answer)".into());
        });
        let lines = render_w(&b, 40);
        assert!(lines.len() > 2);
        assert_eq!(lines[0], "? Which repository or repositories");
        assert_eq!(lines[1], "  should the tool check? Please provide");
        for line in &lines {
            assert!(visible_length(line) <= 40);
        }
    }

    #[test]
    fn hangs_a_questions_answer_under_the_elbow_with_the_shared_indent() {
        let b = block(BlockKind::Question, |b| {
            b.title = Some("Choose access".into());
            b.body = Some("⎿  AI Gateway".into());
        });
        assert_eq!(render(&b), vec!["? Choose access", "   ⎿  AI Gateway"]);
    }

    #[test]
    fn renders_a_dim_notice_line() {
        let b = block(BlockKind::Notice, |b| {
            b.body = Some("Started a new session.".into())
        });
        assert_eq!(render(&b), vec!["· Started a new session."]);
    }

    #[test]
    fn renders_a_multi_line_log_write_as_one_closed_section() {
        let b = block(BlockKind::Log, |b| {
            b.title = Some("stderr".into());
            b.body = Some(
                "turn completed {\n  sessionId: 'x',\n  turnId: 't',\n  sequence: 0\n}".into(),
            );
        });
        assert_eq!(
            render(&b),
            vec![
                "○ stderr",
                "│ turn completed {",
                "│   sessionId: 'x',",
                "│   turnId: 't',",
                "│   sequence: 0",
                "│ }",
            ]
        );
    }

    #[test]
    fn renders_a_coalesced_runs_elided_count_under_the_section_header() {
        let mut b = block(BlockKind::Log, |b| {
            b.title = Some("stderr".into());
            b.body = Some("newest line".into());
        });
        b.elided = Some(52);
        assert_eq!(
            render(&b),
            vec!["○ stderr", "│ … (52 more)", "│ newest line"]
        );
    }

    #[test]
    fn renders_a_one_line_log_under_its_source_header() {
        let b = block(BlockKind::Log, |b| {
            b.title = Some("stdout".into());
            b.body = Some("weather lookup { city: 'SF' }".into());
        });
        assert_eq!(
            render(&b),
            vec!["○ stdout", "│ weather lookup { city: 'SF' }"]
        );
    }

    #[test]
    fn renders_sandbox_lifecycle_lines_as_first_class_progress() {
        let b = block(BlockKind::Sandbox, |b| {
            b.body = Some("built sandbox template \"root\" on backend \"microsandbox\".".into());
        });
        assert_eq!(
            render_w(&b, 100),
            vec!["│ sandbox · built sandbox template \"root\" on backend \"microsandbox\"."]
        );
    }

    #[test]
    fn suppresses_the_label_when_sandbox_progress_continues() {
        // `.len()` would count UTF-8 bytes (2 for `·`); eve's `"sandbox · ".length` counts UTF-16
        // code units (1 for `·`, since it's in the BMP) — i.e. visible columns, matching
        // `visibleLength`/[`visible_length`], which is what the production code keys off.
        let indent = " ".repeat(visible_length("sandbox · "));
        let b = block(BlockKind::Sandbox, |b| {
            b.body = Some("sandbox template \"root\" (microsandbox): apt-get update".into());
        });
        let context = RenderBlockContext {
            activity_pulse: "▪",
            render_markdown: None,
            previous: Some(PreviousBlock {
                kind: BlockKind::Sandbox,
                title: None,
            }),
            setup_flow_open: false,
            transient_panel_open: false,
        };
        let lines = render_at(&b, 80, &theme(), &context);
        assert_eq!(
            lines,
            vec![format!(
                "│ {indent}sandbox template \"root\" (microsandbox): apt-get update"
            )]
        );
    }

    #[test]
    fn renders_a_log_section_identically_regardless_of_what_precedes_it() {
        let b = block(BlockKind::Log, |b| {
            b.title = Some("stderr".into());
            b.body = Some("boom".into());
        });
        let context = RenderBlockContext {
            activity_pulse: "▪",
            render_markdown: None,
            previous: Some(PreviousBlock {
                kind: BlockKind::Log,
                title: Some("stderr"),
            }),
            setup_flow_open: false,
            transient_panel_open: false,
        };
        let lines = render_at(&b, 60, &theme(), &context);
        assert_eq!(lines, vec!["○ stderr", "│ boom"]);
    }

    #[test]
    fn renders_an_errors_diagnostic_detail_beneath_the_headline() {
        let b = block(BlockKind::Error, |b| {
            b.title = Some("Error".into());
            b.body = Some("TypeError: Cannot read properties of undefined".into());
            b.detail = Some(
                "TypeError: Cannot read properties of undefined (reading 'temperature')\n    at getWeather (agent/tools.ts:12:5)"
                    .into(),
            );
        });
        let lines = render_w(&b, 100);
        assert_eq!(lines[0], "⨯ Error");
        assert_eq!(lines[1], "  TypeError: Cannot read properties of undefined");
        assert_eq!(
            lines[2],
            "  TypeError: Cannot read properties of undefined (reading 'temperature')"
        );
        assert_eq!(lines[3], "      at getWeather (agent/tools.ts:12:5)");
    }

    #[test]
    fn caps_long_error_detail_dumps_and_clips_stack_frames_to_one_row_each() {
        let frames: Vec<String> = (0..20)
            .map(|i| format!("    at frame{i} (file.ts:{i}:1)"))
            .collect();
        let detail = std::iter::once("Error: boom".to_string())
            .chain(frames)
            .collect::<Vec<_>>()
            .join("\n");
        let b = block(BlockKind::Error, |b| {
            b.title = Some("Error".into());
            b.body = Some("boom".into());
            b.detail = Some(detail);
        });
        let lines = render(&b);
        // Headline + body + 12 detail rows + the "+N more" marker.
        assert_eq!(lines.len(), 2 + 12 + 1);
        assert_eq!(lines.last().unwrap(), "  … +9 more lines");
        for line in &lines {
            assert!(visible_length(line) <= 60);
        }
    }

    #[test]
    fn draws_docs_urls_in_the_cyan_link_color() {
        let theme = colored_theme();
        let b = block(BlockKind::Error, |b| {
            b.title = Some("Error".into());
            b.body = Some(
                "HookConflictError: token in use\n╰› docs: https://workflow-sdk.dev/err/hook-conflict"
                    .into(),
            );
        });
        let lines = render_block_lines(&b, 80, &theme, &ctx());
        let docs_row = lines
            .iter()
            .find(|line| line.to_string().contains("workflow-sdk.dev"))
            .expect("a row containing the docs URL");
        assert!(
            docs_row
                .spans
                .iter()
                .any(|span| span.style == theme.colors.cyan)
        );
        assert!(
            docs_row
                .spans
                .iter()
                .any(|span| span.style == theme.colors.red)
        );
    }

    /// eve's "keeps per-item status markers monochrome in a mixed command result": a settled
    /// command result (`kind: "result"`) dims its whole body uniformly and never recolors an
    /// embedded ✓/⨯ marker, unlike a live tool group's item rows.
    #[test]
    fn keeps_per_item_status_markers_monochrome_in_a_mixed_command_result() {
        let theme = colored_theme();
        let b = block(BlockKind::Result, |b| {
            b.body = Some(
                "2 additions: 1 added, 1 failed\n\n  ✓ Web Chat\n    Installed.\n\n  ⨯ Slack\n    Installation failed."
                    .into(),
            );
        });
        let lines = render_block_lines(&b, 80, &theme, &ctx());
        assert!(
            lines[0]
                .to_string()
                .contains("2 additions: 1 added, 1 failed")
        );
        assert!(!lines.iter().any(|line| {
            line.spans.iter().any(|span| {
                (span.style == theme.colors.green || span.style == theme.colors.red)
                    && (span.content.as_ref() == "✓" || span.content.as_ref() == "⨯")
            })
        }));
    }

    /// eve's "uses ASCII status markers when Unicode is unavailable": `renderResult` never
    /// inspects body text for marker glyphs, so a caller-embedded ✓/⨯/– passes through unchanged
    /// even under an ASCII theme.
    #[test]
    fn uses_ascii_status_markers_when_unicode_is_unavailable() {
        let theme = ascii_theme();
        let b = block(BlockKind::Result, |b| {
            b.body = Some(
                "3 additions: 1 added, 1 failed, 1 cancelled\n\n  ✓ Web Chat\n\n  ⨯ Slack\n\n  – Notion"
                    .into(),
            );
        });
        let lines = render_block_lines(&b, 80, &theme, &ctx());
        let joined: String = lines
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("✓ Web Chat"));
        assert!(joined.contains("⨯ Slack"));
        assert!(joined.contains("– Notion"));
    }
}

#[cfg(test)]
mod subagent_section_tests {
    use super::*;

    #[test]
    fn renders_a_settled_section_mru_down_with_grouped_errors_and_a_closing_corner() {
        let theme = crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let call = "call-3";

        let tool = |title: &str, tool_name: &str, over: Box<dyn FnOnce(&mut Block)>| -> Block {
            let mut b = Block {
                kind: BlockKind::SubagentTool,
                subagent_call_id: Some(call.to_string()),
                depth: Some(1),
                live: Some(false),
                status: Some(ToolStatus::Done),
                title: Some(title.to_string()),
                tool_name: Some(tool_name.to_string()),
                ..Block::default()
            };
            over(&mut b);
            b
        };

        let search = |n: usize| -> Block {
            tool(
                &format!("Search q{n}"),
                "web_search",
                Box::new(move |b| {
                    b.tool_group = Some(ToolGroupPresentation {
                        verb: "Search".to_string(),
                        past_verb: "Searched".to_string(),
                        singular_noun: "query".to_string(),
                        plural_noun: "queries".to_string(),
                        item: format!("q{n}"),
                    });
                }),
            )
        };

        let fetch_tool = |n: usize, over: Box<dyn FnOnce(&mut Block)>| -> Block {
            tool(
                &format!("Fetch url{n}"),
                "fetch_url",
                Box::new(move |b| {
                    b.tool_group = Some(ToolGroupPresentation {
                        verb: "Fetch".to_string(),
                        past_verb: "Fetched".to_string(),
                        singular_noun: "URL".to_string(),
                        plural_noun: "URLs".to_string(),
                        item: format!("url{n}"),
                    });
                    over(b);
                }),
            )
        };

        let mut blocks: Vec<Block> = vec![Block {
            kind: BlockKind::Subagent,
            subagent_call_id: Some(call.to_string()),
            title: Some("agent".to_string()),
            subtitle: Some("#3".to_string()),
            live: Some(true),
            ..Block::default()
        }];
        blocks.extend((0..10).map(search));
        blocks.push(fetch_tool(1, Box::new(|_| {})));
        blocks.push(fetch_tool(2, Box::new(|_| {})));
        blocks.push(fetch_tool(3, Box::new(|_| {})));
        blocks.push(fetch_tool(
            99,
            Box::new(|b: &mut Block| {
                b.status = Some(ToolStatus::Error);
                b.result = Some("Response too large (exceeds 5 MB limit).".to_string());
            }),
        ));
        blocks.push(tool(
            "Update todo list",
            "todo",
            Box::new(|b| b.subtitle = Some("3 tasks".to_string())),
        ));
        blocks.push(Block {
            kind: BlockKind::SubagentStep,
            subagent_call_id: Some(call.to_string()),
            depth: Some(1),
            body: Some("# Vercel eve competitive capability comparison".to_string()),
            collapsed: Some(true),
            live: Some(false),
            ..Block::default()
        });

        // The renderer stamps every block it pushes; mirror that here so the MRU window has real
        // recency to rank on.
        for (index, block) in blocks.iter_mut().enumerate() {
            block.update_seq = Some((index + 1) as u64);
        }

        let rows: Vec<String> = crate::tool_block_groups::group_tool_blocks_for_display(
            &blocks,
            crate::tool_block_groups::GroupToolBlocksOptions::default(),
        )
        .into_iter()
        .flat_map(|group| {
            render_block_lines(
                &group.display,
                78,
                &theme,
                &RenderBlockContext {
                    activity_pulse: "▪",
                    render_markdown: None,
                    previous: None,
                    setup_flow_open: false,
                    transient_panel_open: false,
                },
            )
        })
        .map(|line| line.to_string())
        .collect();

        // A live section shows only its most recently active row; everything earlier waits
        // behind the elision (the completed footnote carries the full counted story).
        assert_eq!(
            rows,
            vec![
                "  ※ subagent(self:3)",
                "  │  … (15 more)",
                "  └ # Vercel eve competitive capability comparison",
            ]
        );
    }
}
