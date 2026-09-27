//! Port of eve's `cli/dev/tui/traces/trace-conversation.ts`.
//!
//! Conversation view for the `/traces` viewer: the same trace, re-told as a flow of user
//! messages, assistant replies, and tool calls instead of a latency waterfall. Activation and
//! action spans provide the user and tool cards directly; model response spans provide assistant
//! cards.
//!
//! ## Helpers ported in from outside `cli/dev/tui/traces/`
//!
//! eve's `buildConversationItems` leans on span-classification helpers from
//! `tracing/local-trace-reader.ts` (`compareLocalTraceSpans`, `isAgentTurnSpan`) and
//! `tracing/agent-span-contract.ts` (`agentTurnIdentity`, `isAgentActivationSpan`), and its
//! duration string from `cli/format-elapsed.ts`. None of those files are in this crate — the
//! only trace-domain type this crate owns is [`crate::trace_store::LocalTraceSpan`] — so this
//! module ports the small pieces it needs as private helpers, used only here.
//!
//! ## `unknown` attributes narrow to `&str`
//!
//! As in `trace_content`, eve's `stringAttribute`/`numberAttribute` narrow `span.attributes[key]:
//! unknown` by JS `typeof`. adam's [`crate::trace_store::LocalTraceSpan::attributes`] is already
//! `BTreeMap<String, String>`, so `string_attribute` is a lookup and `number_attribute` parses
//! the stored text as a number — the two reproduce eve's dispatch for every value that survived
//! the canonicalizing boundary (numbers and booleans stringify to text that reparses cleanly).
//!
//! ## eve-only case
//!
//! "keeps the band behind the metrics when a styled title clips mid-row" (in
//! `renderConversationItem`'s describe block) has no adam equivalent: it asserts eve's raw-ANSI
//! renderer re-opens a background SGR sequence after an embedded reset mid-title, but the private
//! `card_row` helper's per-[`Span`] [`Style`] (see its doc comment) means a row here never carries
//! a stray embedded reset for the bug to reopen after.

use std::cmp::Ordering;
use std::collections::HashMap;

use ratatui::style::Style;
use ratatui::text::{Line, Span};
use serde_json::Value;

use crate::stream_format::format_compact_token_count;
use crate::terminal_text::{clip_visible, line_width, strip_terminal_controls};
use crate::theme::Theme;
use crate::trace_store::{LocalTrace, LocalTraceSpan};

use super::trace_content::{format_payload_content, wrap_plain_text};
use super::trace_surfaces::TraceViewerSurfaces;

/// Max rendered lines for one collapsed card payload (args, result, or text).
const CARD_PAYLOAD_LINES: usize = 3;

/// One card in the conversation flow (eve's `ConversationItem`).
#[derive(Clone, Debug, PartialEq)]
pub struct ConversationItem {
    /// The card's kind, which selects its layout.
    pub kind: ConversationItemKind,
    /// Detail-drawer source for this item.
    pub span: LocalTraceSpan,
    /// Tool name for tool items.
    pub name: Option<String>,
    /// Message text for system/user/assistant items.
    pub text: Option<String>,
    /// Model reasoning for assistant items (shown dim above the reply).
    pub reasoning: Option<String>,
    /// Tool names from the model's tool-call decision (shown when no text).
    pub tool_call_names: Option<Vec<String>>,
    /// Raw JSON for tool input / output.
    pub args: Option<String>,
    /// Raw JSON tool output.
    pub result: Option<String>,
    /// Assistant card metadata: the requested model.
    pub model: Option<String>,
    /// Assistant card metadata: input token usage.
    pub input_tokens: Option<u64>,
    /// Assistant card metadata: output token usage.
    pub output_tokens: Option<u64>,
    /// Gateway-reported inference cost in USD (from the ancestor step span).
    pub cost_usd: Option<f64>,
    /// Set when the item's turn was delegated by another turn (a subagent).
    pub subagent: Option<ConversationSubagent>,
    /// The card's wall time.
    pub duration_ms: f64,
    /// Whether the underlying span failed.
    pub error: bool,
}

impl ConversationItem {
    fn new(kind: ConversationItemKind, span: LocalTraceSpan) -> Self {
        Self {
            kind,
            span,
            name: None,
            text: None,
            reasoning: None,
            tool_call_names: None,
            args: None,
            result: None,
            model: None,
            input_tokens: None,
            output_tokens: None,
            cost_usd: None,
            subagent: None,
            duration_ms: 0.0,
            error: false,
        }
    }
}

/// A conversation card's kind (eve's `ConversationItem["kind"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConversationItemKind {
    /// The system prompt, shown once at the top when the trace recorded one.
    System,
    /// A message delivered to the agent.
    User,
    /// A model response.
    Assistant,
    /// A tool call and its result.
    Tool,
}

/// Dispatch lineage available on a subagent activation or its caller (eve's
/// `ConversationSubagent`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConversationSubagent {
    /// Subagent name, when the turn arrived through the subagent adapter.
    pub name: Option<String>,
    /// Turn id of the dispatching parent turn.
    pub parent_turn_id: Option<String>,
    /// Tool call id of the dispatch, when recorded.
    pub parent_call_id: Option<String>,
}

/// Builds the conversation flow from eve's activation, model, and action spans.
///
/// eve's `buildConversationItems`.
#[must_use]
pub fn build_conversation_items(trace: &LocalTrace) -> Vec<ConversationItem> {
    let by_id: HashMap<&str, &LocalTraceSpan> = trace
        .spans
        .iter()
        .map(|span| (span.span_id.as_str(), span))
        .collect();

    let mut subagents: HashMap<String, ConversationSubagent> = HashMap::new();
    for span in &trace.spans {
        if !is_agent_turn_span(span) {
            continue;
        }
        if let Some(turn_id) = agent_turn_identity(span)
            && let Some(subagent) = turn_subagent(span, &by_id)
        {
            subagents.insert(turn_id, subagent);
        }
    }

    let mut entries: Vec<(ConversationItem, u64)> = Vec::new();

    let mut for_system_search: Vec<&LocalTraceSpan> = trace.spans.iter().collect();
    for_system_search.sort_by(|left, right| compare_local_trace_spans(left, right));
    let first_system_span = for_system_search
        .into_iter()
        .find(|span| is_model_span(span) && string_attribute(span, "ai.prompt.system").is_some());
    if let Some(span) = first_system_span {
        let system_text = string_attribute(span, "ai.prompt.system").unwrap_or_default();
        if !system_text.is_empty() {
            let mut item = ConversationItem::new(ConversationItemKind::System, span.clone());
            item.subagent = subagent_for(span, &subagents, &by_id);
            item.text = Some(system_text.to_string());
            entries.push((item, 0));
        }
    }

    for span in &trace.spans {
        let subagent = subagent_for(span, &subagents, &by_id);
        if let Some(delivery_input) = string_attribute(span, "agent.channel.delivery.input") {
            let Some(text) = delivery_text(delivery_input) else {
                continue;
            };
            let mut item = ConversationItem::new(ConversationItemKind::User, span.clone());
            item.subagent = subagent;
            item.text = Some(text);
            entries.push((item, span.start_time_ns));
            continue;
        }
        if is_model_span(span) {
            let text = string_attribute(span, "ai.response.text").map(str::to_string);
            let reasoning = string_attribute(span, "ai.response.reasoning").map(str::to_string);
            let has_usage = number_attribute(span, "agent.usage.input_tokens").is_some()
                || number_attribute(span, "agent.usage.output_tokens").is_some();
            let has_tool_calls = span.attributes.contains_key("ai.response.tool_calls");
            let is_empty = text.as_deref().is_none_or(|t| t.trim().is_empty())
                && reasoning.as_deref().is_none_or(|t| t.trim().is_empty())
                && !has_usage
                && !has_tool_calls
                && span.status_code != 2;
            if is_empty {
                continue;
            }
            let mut item = ConversationItem::new(ConversationItemKind::Assistant, span.clone());
            item.cost_usd = step_cost_usd(span, &by_id);
            item.duration_ms = span_duration_ms(span);
            item.error = span.status_code == 2;
            item.input_tokens = number_attribute(span, "agent.usage.input_tokens")
                .map(|value| value.round() as u64);
            item.model = string_attribute(span, "gen_ai.request.model").map(str::to_string);
            item.output_tokens = number_attribute(span, "agent.usage.output_tokens")
                .map(|value| value.round() as u64);
            item.reasoning = reasoning;
            item.subagent = subagent.clone();
            item.text = text;
            item.tool_call_names = has_tool_calls
                .then(|| parse_tool_call_names(string_attribute(span, "ai.response.tool_calls")))
                .flatten();
            entries.push((item, span.start_time_ns));
            // Provider-executed tools (e.g. web_search) run inside the model call, so their
            // results only exist on this response span.
            for result in
                parse_provider_tool_results(string_attribute(span, "ai.response.tool_results"))
            {
                let mut tool_item = ConversationItem::new(ConversationItemKind::Tool, span.clone());
                tool_item.args = result.args;
                tool_item.error = result.error;
                tool_item.name = Some(strip_terminal_controls(&result.name));
                tool_item.result = result.result;
                tool_item.subagent = subagent.clone();
                entries.push((tool_item, span.start_time_ns));
            }
            continue;
        }
        if span.name == "agent.action"
            || string_attribute(span, "gen_ai.operation.name") == Some("invoke_workflow")
        {
            let name = string_attribute(span, "agent.action.name")
                .or_else(|| string_attribute(span, "gen_ai.workflow.name"))
                .unwrap_or("action");
            let mut item = ConversationItem::new(ConversationItemKind::Tool, span.clone());
            item.args = string_attribute(span, "gen_ai.tool.call.arguments").map(str::to_string);
            item.duration_ms = span_duration_ms(span);
            item.error = span.status_code == 2;
            item.name = Some(strip_terminal_controls(name));
            item.result = unwrap_json_string(string_attribute(span, "gen_ai.tool.call.result"));
            item.subagent = subagent;
            entries.push((item, span.start_time_ns));
        }
    }

    entries.sort_by_key(|(_, order)| *order);
    entries.into_iter().map(|(item, _)| item).collect()
}

fn subagent_for(
    span: &LocalTraceSpan,
    subagents: &HashMap<String, ConversationSubagent>,
    by_id: &HashMap<&str, &LocalTraceSpan>,
) -> Option<ConversationSubagent> {
    let mut current = Some(span);
    while let Some(candidate) = current {
        if let Some(turn_id) = agent_turn_identity(candidate) {
            return subagents.get(&turn_id).cloned();
        }
        current = candidate
            .parent_span_id
            .as_deref()
            .and_then(|id| by_id.get(id).copied());
    }
    None
}

fn turn_subagent(
    turn: &LocalTraceSpan,
    by_id: &HashMap<&str, &LocalTraceSpan>,
) -> Option<ConversationSubagent> {
    if let Some(subagent_name) = string_attribute(turn, "agent.subagent.name") {
        return Some(ConversationSubagent {
            name: Some(strip_terminal_controls(subagent_name)),
            parent_turn_id: None,
            parent_call_id: None,
        });
    }
    let parent = turn
        .parent_span_id
        .as_deref()
        .and_then(|id| by_id.get(id).copied())?;
    if parent.name != "agent.action" {
        return None;
    }
    let kind = string_attribute(parent, "agent.action.kind");
    if kind != Some("subagent-call") && kind != Some("remote-agent-call") {
        return None;
    }
    let parent_turn_id = string_attribute(parent, "agent.turn.id")?;
    Some(ConversationSubagent {
        name: string_attribute(parent, "agent.action.name").map(strip_terminal_controls),
        parent_call_id: string_attribute(parent, "agent.action.call_id").map(str::to_string),
        parent_turn_id: Some(parent_turn_id.to_string()),
    })
}

/// Renders one conversation card, width-clipped: a title row (bold kind plus dim metadata,
/// metrics right-aligned) over body rows. With `surfaces` (derived from the terminal's
/// background via the OSC 11 probe) the card draws as two elevated bands; without them it falls
/// back to a gutter rail — the same vocabulary the dev transcript uses. Both layouts occupy
/// identical rows and columns, so scroll/click math and drag-copy column mapping never depend on
/// whether the probe was answered. Collapsed cards cap their payloads; expanded ones render them
/// in full.
///
/// eve's `renderConversationItem`.
#[must_use]
pub fn render_conversation_item(
    item: &ConversationItem,
    width: usize,
    theme: &Theme,
    selected: bool,
    expanded: bool,
    surfaces: Option<&TraceViewerSurfaces>,
) -> Vec<Line<'static>> {
    let inner = width.saturating_sub(8).max(8);
    let expandable = conversation_item_expandable(item, width);
    // Surfaces are only derived for color themes, but guard anyway so a no-color render can
    // never emit their raw truecolor styles.
    let active = if theme.color { surfaces } else { None };
    // Titles read as primary text: the theme's bright white on an unknown background, or the
    // surface-matched primary (white on dark, black on light) once the terminal has answered the
    // background probe.
    let primary = active.map_or(theme.colors.white, TraceViewerSurfaces::primary_style);
    let primary_bold = primary.patch(theme.colors.bold);

    let mut left_title: Vec<Span<'static>> = Vec::new();
    let mut right_title = Line::default();
    let mut body: Vec<Line<'static>> = Vec::new();

    match item.kind {
        ConversationItemKind::Tool => {
            let name = item.name.clone().unwrap_or_else(|| "tool".to_string());
            left_title.extend(fold_marker(expanded, expandable, theme));
            left_title.push(Span::styled(name, primary_bold));
            right_title = if item.duration_ms > 0.0 {
                Line::from(vec![theme.dim(format_elapsed(item.duration_ms))])
            } else {
                Line::default()
            };
            let args_lines = item
                .args
                .as_deref()
                .map_or_else(Vec::new, |args| format_payload_content(args, inner));
            let result_lines = item
                .result
                .as_deref()
                .map_or_else(Vec::new, |result| format_payload_content(result, inner));
            let capped_args = if expanded {
                args_lines
            } else {
                cap_lines(&args_lines, inner)
            };
            let capped_result = if expanded {
                result_lines
            } else {
                cap_lines(&result_lines, inner)
            };
            if !capped_args.is_empty() {
                body.push(Line::default());
                body.push(Line::from(vec![theme.dim("Input:")]));
                body.push(Line::default());
                body.extend(capped_args);
            }
            if !capped_result.is_empty() {
                body.push(Line::default());
                body.push(Line::from(vec![theme.dim("Output:")]));
                body.push(Line::default());
                body.extend(capped_result);
            }
        }
        ConversationItemKind::System => {
            left_title.extend(fold_marker(expanded, expandable, theme));
            left_title.push(Span::styled("system", primary_bold));
            let tokens = estimate_tokens(item.text.as_deref().unwrap_or(""));
            right_title = Line::from(vec![
                theme.dim(format!("~{} tokens", format_compact_token_count(tokens))),
            ]);
            let uncapped = wrap_plain_text(item.text.as_deref().unwrap_or(""), inner);
            body.extend(if expanded {
                uncapped
            } else {
                cap_lines(&uncapped, inner)
            });
        }
        ConversationItemKind::Assistant => {
            left_title.extend(fold_marker(expanded, expandable, theme));
            left_title.push(Span::styled("assistant", primary_bold));
            if let Some(model) = &item.model {
                left_title.push(theme.dim(format!(" · {}", strip_terminal_controls(model))));
            }
            right_title = assistant_metrics(item, theme);
            let reasoning_uncapped = match item.reasoning.as_deref() {
                Some(reasoning) if !reasoning.trim().is_empty() => {
                    wrap_plain_text(reasoning, inner)
                }
                _ => Vec::new(),
            };
            let text_uncapped = match item.text.as_deref() {
                Some(text) if !text.trim().is_empty() => wrap_plain_text(text, inner),
                _ => Vec::new(),
            };
            let reasoning_lines = dim_lines(
                if expanded {
                    reasoning_uncapped
                } else {
                    cap_lines(&reasoning_uncapped, inner)
                },
                theme,
            );
            let text_lines = if expanded {
                text_uncapped
            } else {
                cap_lines(&text_uncapped, inner)
            };
            // Reasoning renders as its own headed section so it never reads as part of the
            // reply, with a blank line separating it from what follows.
            if !reasoning_lines.is_empty() {
                body.push(Line::from(vec![theme.dim("Thought:")]));
                body.push(Line::default());
                body.extend(reasoning_lines.clone());
                if !text_lines.is_empty() {
                    body.push(Line::default());
                }
            }
            body.extend(text_lines);
            // Tool-call-only response (no text): show the decision as the body.
            let text_is_empty = item
                .text
                .as_deref()
                .is_none_or(|text| text.trim().is_empty());
            if let Some(names) = &item.tool_call_names
                && text_is_empty
                && !names.is_empty()
            {
                if !reasoning_lines.is_empty() {
                    body.push(Line::default());
                }
                for name in names {
                    body.push(Line::from(vec![theme.dim(format!("→ {name}"))]));
                }
            }
        }
        ConversationItemKind::User => {
            // A subagent's "user" message is the synthesized delegated prompt, not something the
            // user typed — label it as the task it is.
            let label = if item.subagent.is_some() {
                "task"
            } else {
                "user"
            };
            left_title.extend(fold_marker(expanded, expandable, theme));
            left_title.push(Span::styled(label, primary_bold));
            let text_uncapped = match item.text.as_deref() {
                Some(text) if !text.trim().is_empty() => wrap_plain_text(text, inner),
                _ => Vec::new(),
            };
            body.extend(if expanded {
                text_uncapped
            } else {
                cap_lines(&text_uncapped, inner)
            });
        }
    }

    // Delegated work is called out on every card of the subagent's turn so it never reads as the
    // main conversation.
    if let Some(subagent) = &item.subagent {
        let label = subagent
            .name
            .as_deref()
            .map_or_else(|| "subagent".to_string(), |name| format!("subagent:{name}"));
        left_title.push(theme.dim(format!(" · {label}")));
    }
    // Failures carry the transcript's error vocabulary: a red mark beside the title, echoed by a
    // red rail down the card's left edge.
    if item.error {
        left_title.push(Span::raw(" "));
        left_title.push(theme.red(theme.glyph.error));
    }
    // A truncated card advertises its affordance: ellipsis on its own line, a gap, then the
    // click hint (which flips once open).
    if !expanded && expandable {
        body.push(Line::from(vec![Span::raw("…")]));
        body.push(Line::default());
        body.push(Line::from(vec![theme.dim("Click to expand")]));
    } else if expanded && expandable {
        body.push(Line::default());
        body.push(Line::from(vec![theme.dim("Click to collapse")]));
    }

    // The header is a band with vertical padding on both sides of the title, so the card's
    // identity dominates its content; the body gets a padding row at both ends.
    let header_surface = active.map(|s| if item.error { s.error_header } else { s.header });
    let body_surface = active.map(|s| if item.error { s.error_body } else { s.body });
    let rail = rail_cell(theme, selected, item.error, active);
    let left_title_line = Line::from(left_title);

    let mut rows: Vec<Line<'static>> = vec![
        card_row(&Line::default(), width, rail.clone(), header_surface),
        card_split_row(
            &left_title_line,
            &right_title,
            width,
            rail.clone(),
            header_surface,
        ),
        card_row(&Line::default(), width, rail.clone(), header_surface),
        card_row(&Line::default(), width, rail.clone(), body_surface),
    ];
    for line in &body {
        rows.push(card_row(line, width, rail.clone(), body_surface));
    }
    rows.push(card_row(&Line::default(), width, rail, body_surface));
    rows
}

/// One card row: a rail cell, a two-space margin, the clipped content padded to `width - 8`
/// cells, and a four-cell trailing margin — every row lands at exactly `width` cells regardless
/// of whether `surface` is set. With a surface, the margin/content/padding cells (but not the
/// leading margin, rail, or the final two trailing cells) carry that background; ratatui's
/// per-[`Span`] [`Style`] makes eve's `SURFACE_CLOSE`-and-reopen dance around embedded resets
/// unnecessary — a span here simply never carries a stray reset to begin with.
///
/// eve's `cardRow`.
fn card_row(
    content: &Line<'static>,
    width: usize,
    rail: Span<'static>,
    surface: Option<Style>,
) -> Line<'static> {
    let inner_width = width.saturating_sub(8).max(1);
    let clipped = clip_visible(content, inner_width);
    let pad = inner_width.saturating_sub(line_width(&clipped));
    let mut spans: Vec<Span<'static>> = vec![Span::raw(" "), rail];
    match surface {
        None => {
            spans.push(Span::raw("  "));
            spans.extend(clipped.spans);
            if pad > 0 {
                spans.push(Span::raw(" ".repeat(pad)));
            }
            spans.push(Span::raw("    "));
        }
        Some(style) => {
            spans.push(Span::styled("  ", style));
            for span in clipped.spans {
                spans.push(Span::styled(span.content, style.patch(span.style)));
            }
            if pad > 0 {
                spans.push(Span::styled(" ".repeat(pad), style));
            }
            spans.push(Span::styled("  ", style));
            spans.push(Span::raw("  "));
        }
    }
    Line::from(spans)
}

/// The card's left-edge cell — constant for every row of one card: selection bar
/// (surface-matched primary so it stays visible on light backgrounds), error rail, dim rail, or
/// plain margin when a band already groups the card.
///
/// eve's `railCell`.
fn rail_cell(
    theme: &Theme,
    selected: bool,
    error: bool,
    surfaces: Option<&TraceViewerSurfaces>,
) -> Span<'static> {
    if selected {
        let bar = if theme.unicode {
            "▌"
        } else {
            theme.glyph.rule
        };
        return match surfaces {
            None => theme.white(bar),
            Some(surfaces) => surfaces.primary_text(bar),
        };
    }
    // Surfaced cards need no rail — the band groups them (error bands are red).
    if surfaces.is_some() {
        return Span::raw(" ");
    }
    if error {
        theme.red(theme.glyph.rule)
    } else {
        theme.dim(theme.glyph.rule)
    }
}

/// Like [`card_row`] but right-aligns `right` against the inner width so metrics (duration,
/// cost, tokens) line up across cards for quick scanning. The left side clips first when the two
/// don't fit together.
///
/// eve's `cardSplitRow`.
fn card_split_row(
    left: &Line<'static>,
    right: &Line<'static>,
    width: usize,
    rail: Span<'static>,
    surface: Option<Style>,
) -> Line<'static> {
    if line_width(right) == 0 {
        return card_row(left, width, rail, surface);
    }
    let inner = width.saturating_sub(8).max(1);
    let right_vis = line_width(right);
    let left_max = inner.saturating_sub(right_vis).saturating_sub(2).max(1);
    let left_clipped = clip_visible(left, left_max);
    let gap = inner
        .saturating_sub(line_width(&left_clipped))
        .saturating_sub(right_vis)
        .max(2);
    let mut spans = left_clipped.spans;
    spans.push(Span::raw(" ".repeat(gap)));
    spans.extend(right.spans.clone());
    card_row(&Line::from(spans), width, rail, surface)
}

/// Right-aligned metrics for an assistant card: duration, tokens, cost.
///
/// eve's `assistantMetrics`.
fn assistant_metrics(item: &ConversationItem, theme: &Theme) -> Line<'static> {
    let mut parts: Vec<String> = Vec::new();
    if item.duration_ms > 0.0 {
        parts.push(format_elapsed(item.duration_ms));
    }
    if let Some(input_tokens) = item.input_tokens {
        parts.push(format!(
            "{}{}",
            theme.glyph.arrow_up,
            format_compact_token_count(input_tokens)
        ));
    }
    if let Some(output_tokens) = item.output_tokens {
        parts.push(format!(
            "{}{}",
            theme.glyph.arrow_down,
            format_compact_token_count(output_tokens)
        ));
    }
    if let Some(cost_usd) = item.cost_usd {
        parts.push(format_cost(cost_usd));
    }
    if parts.is_empty() {
        return Line::default();
    }
    Line::from(vec![theme.dim(parts.join(" · "))])
}

/// Formats a USD cost with enough precision for typical AI inference prices.
///
/// eve's `formatCost`.
fn format_cost(usd: f64) -> String {
    if usd >= 0.01 {
        format!("${usd:.2}")
    } else {
        format!("${usd:.4}")
    }
}

/// Reads the gateway cost from the model span's ancestor step span.
///
/// eve's `stepCostUsd`.
fn step_cost_usd(
    model_span: &LocalTraceSpan,
    by_id: &HashMap<&str, &LocalTraceSpan>,
) -> Option<f64> {
    // The model span (ai.streamText.doStream) is nested under an ai.streamText outer-op span,
    // which in turn sits under agent.step. Walk up to find it.
    let mut span = model_span;
    while let Some(parent_id) = span.parent_span_id.as_deref() {
        span = by_id.get(parent_id).copied()?;
        if span.name == "agent.step" {
            return number_attribute(span, "gen_ai.usage.cost");
        }
    }
    None
}

/// Fold affordance: ▸ when content is hidden behind the cap, ▾ when open.
///
/// eve's `foldMarker`.
fn fold_marker(expanded: bool, expandable: bool, theme: &Theme) -> Vec<Span<'static>> {
    if expanded {
        return vec![theme.dim("▾"), Span::raw(" ")];
    }
    if expandable {
        return vec![theme.dim("▸"), Span::raw(" ")];
    }
    Vec::new()
}

/// Caps payload lines — the standalone `…` + click hint marks the cut.
///
/// eve's `capLines`.
fn cap_lines(lines: &[Line<'static>], width: usize) -> Vec<Line<'static>> {
    if lines.len() <= CARD_PAYLOAD_LINES {
        return lines.to_vec();
    }
    let mut capped: Vec<Line<'static>> = lines[..CARD_PAYLOAD_LINES - 1].to_vec();
    capped.push(clip_visible(&lines[CARD_PAYLOAD_LINES - 1], width.max(1)));
    capped
}

/// Restyles already-wrapped plain lines dim (assistant reasoning).
fn dim_lines(lines: Vec<Line<'static>>, theme: &Theme) -> Vec<Line<'static>> {
    lines
        .into_iter()
        .map(|line| {
            let text: String = line
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect();
            Line::from(vec![theme.dim(text)])
        })
        .collect()
}

/// Rendered height of one card — the conversation viewport scrolls by lines.
///
/// eve's `conversationItemLineCount`.
#[must_use]
pub fn conversation_item_line_count(
    item: &ConversationItem,
    width: usize,
    theme: &Theme,
    expanded: bool,
) -> usize {
    render_conversation_item(item, width, theme, false, expanded, None).len()
}

/// Whether a card has content hidden behind the collapsed cap at this width.
///
/// eve's `conversationItemExpandable`.
#[must_use]
pub fn conversation_item_expandable(item: &ConversationItem, width: usize) -> bool {
    let inner = width.saturating_sub(8).max(8);
    match item.kind {
        ConversationItemKind::Tool => {
            let args = item.args.as_deref().map_or(0, |args| {
                format_payload_content(args, inner.saturating_sub(2)).len()
            });
            let result = item.result.as_deref().map_or(0, |result| {
                format_payload_content(result, inner.saturating_sub(2)).len()
            });
            args > CARD_PAYLOAD_LINES || result > CARD_PAYLOAD_LINES
        }
        ConversationItemKind::System => {
            wrap_plain_text(item.text.as_deref().unwrap_or(""), inner).len() > CARD_PAYLOAD_LINES
        }
        ConversationItemKind::User => {
            let text = match item.text.as_deref() {
                Some(text) if !text.trim().is_empty() => wrap_plain_text(text, inner).len(),
                _ => 0,
            };
            text > CARD_PAYLOAD_LINES
        }
        ConversationItemKind::Assistant => {
            let reasoning = match item.reasoning.as_deref() {
                Some(reasoning) if !reasoning.trim().is_empty() => {
                    wrap_plain_text(reasoning, inner).len()
                }
                _ => 0,
            };
            let text = match item.text.as_deref() {
                Some(text) if !text.trim().is_empty() => wrap_plain_text(text, inner).len(),
                _ => 0,
            };
            reasoning > CARD_PAYLOAD_LINES || text > CARD_PAYLOAD_LINES
        }
    }
}

/// Rough chars-per-token estimate for text with no usage data (system prompts).
///
/// eve's `estimateTokens`.
fn estimate_tokens(text: &str) -> u64 {
    // eve measures `text.length` (UTF-16 code units); match it rather than a grapheme or byte
    // count so the estimate agrees for any input, not just ASCII.
    (text.encode_utf16().count() as f64 / 4.0).ceil() as u64
}

/// The channel delivery projection holds the original message without prompt history.
///
/// eve's `deliveryText`.
fn delivery_text(raw: &str) -> Option<String> {
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Object(object)) => object
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_string),
        // Interaction-only deliveries have no user-facing text to render.
        Ok(_) => None,
        // Content capture uses JSON, but keep an unexpected scalar readable.
        Err(_) => Some(raw.to_string()),
    }
}

/// Text tool results are stored JSON-encoded; unwrap them to plain text.
///
/// eve's `unwrapJsonString`.
fn unwrap_json_string(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::String(text)) => Some(text),
        _ => Some(raw.to_string()),
    }
}

/// eve's `isModelSpan`.
fn is_model_span(span: &LocalTraceSpan) -> bool {
    (span.name.starts_with("ai.") && span.name.contains("do"))
        || string_attribute(span, "gen_ai.operation.name") == Some("chat")
}

/// Extracts tool names from the `ai.response.tool_calls` JSON array.
///
/// eve's `parseToolCallNames`.
fn parse_tool_call_names(raw: Option<&str>) -> Option<Vec<String>> {
    let raw = raw?;
    let parsed: Value = serde_json::from_str(raw).ok()?;
    let array = parsed.as_array()?;
    Some(
        array
            .iter()
            .filter_map(|entry| {
                entry
                    .as_object()?
                    .get("toolName")?
                    .as_str()
                    .map(str::to_string)
            })
            .collect(),
    )
}

/// One provider-executed tool outcome, parsed from a model response's `ai.response.tool_results`
/// (eve's inline `ProviderToolResult`).
struct ProviderToolResult {
    args: Option<String>,
    error: bool,
    name: String,
    result: Option<String>,
}

/// Parses the `ai.response.tool_results` JSON array of provider-executed tool outcomes.
///
/// eve's `parseProviderToolResults`.
fn parse_provider_tool_results(raw: Option<&str>) -> Vec<ProviderToolResult> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    let Ok(parsed) = serde_json::from_str::<Value>(raw) else {
        return Vec::new();
    };
    let Some(array) = parsed.as_array() else {
        return Vec::new();
    };
    array
        .iter()
        .filter_map(Value::as_object)
        .map(|entry| {
            // Capture-side truncation may collapse input/output to capped text, so both
            // structured values and pre-flattened strings appear here.
            let failed = entry.contains_key("error");
            ProviderToolResult {
                args: as_text(entry.get("input")),
                error: failed,
                name: entry
                    .get("toolName")
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_string(),
                result: as_text(if failed {
                    entry.get("error")
                } else {
                    entry.get("output")
                }),
            }
        })
        .collect()
}

/// eve's inline `asText`: a missing key stays absent, but an explicit JSON `null` still
/// stringifies (`JSON.stringify(null) === "null"`, not `undefined`).
fn as_text(value: Option<&Value>) -> Option<String> {
    match value {
        None => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(other) => Some(other.to_string()),
    }
}

pub(super) fn string_attribute<'a>(span: &'a LocalTraceSpan, key: &str) -> Option<&'a str> {
    span.attributes.get(key).map(String::as_str)
}

fn number_attribute(span: &LocalTraceSpan, key: &str) -> Option<f64> {
    span.attributes
        .get(key)
        .and_then(|value| value.parse::<f64>().ok())
}

fn span_duration_ms(span: &LocalTraceSpan) -> f64 {
    let delta = i128::from(span.end_time_ns) - i128::from(span.start_time_ns);
    (delta as f64 / 1_000_000.0).max(0.0)
}

/// Formats elapsed milliseconds with the smallest useful unit breakdown (eve's `formatElapsed`,
/// `cli/format-elapsed.ts` — outside this crate's ported surface, so reproduced here as the one
/// private helper that needs it). Panics on a negative or non-finite input, mirroring eve's
/// `RangeError`.
pub(super) fn format_elapsed(milliseconds: f64) -> String {
    assert!(
        milliseconds.is_finite() && milliseconds >= 0.0,
        "elapsed time must be a finite, non-negative number, got {milliseconds}"
    );
    const SECOND_MS: f64 = 1_000.0;
    const MINUTE_MS: f64 = 60.0 * SECOND_MS;
    let rounded = milliseconds.round();
    if rounded < SECOND_MS {
        return format!("{rounded}ms");
    }
    if rounded < MINUTE_MS {
        let tenths = (rounded / 100.0).round() / 10.0;
        return format!("{tenths}s");
    }
    let total_seconds = (rounded / SECOND_MS).floor() as i64;
    let seconds = total_seconds % 60;
    let total_minutes = total_seconds / 60;
    let minutes = total_minutes % 60;
    let total_hours = total_minutes / 60;
    let hours = total_hours % 24;
    let days = total_hours / 24;
    if days > 0 {
        return format!("{days}d {hours}h {minutes}m {seconds}s");
    }
    if total_hours > 0 {
        return format!("{total_hours}h {minutes}m {seconds}s");
    }
    format!("{total_minutes}m {seconds}s")
}

/// Sorts spans into timeline order: start, then end, then a stable tiebreak (eve's
/// `compareLocalTraceSpans`, `tracing/local-trace-reader.ts`).
fn compare_local_trace_spans(left: &LocalTraceSpan, right: &LocalTraceSpan) -> Ordering {
    left.start_time_ns
        .cmp(&right.start_time_ns)
        .then_with(|| left.end_time_ns.cmp(&right.end_time_ns))
        .then_with(|| left.name.cmp(&right.name))
        .then_with(|| left.span_id.cmp(&right.span_id))
}

/// eve's `isAgentTurnSpan` / `isAgentActivationSpan` (`tracing/agent-span-contract.ts`).
pub(super) fn is_agent_turn_span(span: &LocalTraceSpan) -> bool {
    span.name == "agent.turn"
        || (string_attribute(span, "gen_ai.operation.name") == Some("invoke_agent")
            && string_attribute(span, "agent.invocation.role") != Some("caller")
            && string_attribute(span, "agent.turn.id").is_some())
}

/// eve's `agentTurnIdentity` (`tracing/agent-span-contract.ts`).
fn agent_turn_identity(span: &LocalTraceSpan) -> Option<String> {
    let conversation_id = string_attribute(span, "gen_ai.conversation.id").unwrap_or("");
    let turn_id = string_attribute(span, "agent.turn.id")?;
    Some(format!("{conversation_id}\0{turn_id}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::terminal_text::visible_length;
    use crate::theme::{CreateThemeOptions, create_theme};
    use crate::trace_store::LocalTraceSpanEvent;

    const BASE_NS: u64 = 1_700_000_000_000_000_000;

    fn span(
        span_id: &str,
        name: &str,
        start_ms: u64,
        end_ms: u64,
        parent_span_id: Option<&str>,
        attributes: &[(&str, &str)],
    ) -> LocalTraceSpan {
        span_status(
            span_id,
            name,
            start_ms,
            end_ms,
            parent_span_id,
            attributes,
            0,
        )
    }

    fn span_status(
        span_id: &str,
        name: &str,
        start_ms: u64,
        end_ms: u64,
        parent_span_id: Option<&str>,
        attributes: &[(&str, &str)],
        status_code: u8,
    ) -> LocalTraceSpan {
        LocalTraceSpan {
            attributes: attributes
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            end_time_ns: BASE_NS + end_ms * 1_000_000,
            events: Vec::<LocalTraceSpanEvent>::new(),
            kind: None,
            name: name.to_string(),
            parent_span_id: parent_span_id.map(str::to_string),
            scope: None,
            span_id: span_id.to_string(),
            start_time_ns: BASE_NS + start_ms * 1_000_000,
            status_code,
            status_message: None,
            trace_id: "t".repeat(32),
        }
    }

    fn trace(spans: Vec<LocalTraceSpan>) -> LocalTrace {
        let end_time_ns = spans.iter().map(|s| s.end_time_ns).max().unwrap_or(0);
        let start_time_ns = spans
            .iter()
            .map(|s| s.start_time_ns)
            .min()
            .unwrap_or(BASE_NS);
        LocalTrace {
            agent_name: None,
            end_time_ns,
            conversation_id: None,
            conversation_ids: Vec::new(),
            spans,
            start_time_ns,
            trace_id: "t".repeat(32),
        }
    }

    fn weather_turn() -> Vec<LocalTraceSpan> {
        let turn = span(
            &"a".repeat(16),
            "invoke_agent weather",
            0,
            0,
            None,
            &[
                (
                    "agent.channel.delivery.input",
                    r#"{"message":"weather in sf?"}"#,
                ),
                ("agent.turn.id", "turn_0"),
                ("gen_ai.operation.name", "invoke_agent"),
            ],
        );
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            5000,
            Some(&turn.span_id),
            &[],
        );
        let messages = serde_json::json!([
            { "role": "user", "parts": [{ "type": "text", "content": "weather in nyc?" }] },
            { "role": "assistant", "parts": [{ "type": "text", "content": "hi" }] },
            { "role": "user", "parts": [{ "type": "text", "content": "weather in sf?" }] },
        ])
        .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            2000,
            Some(&step.span_id),
            &[
                ("gen_ai.request.model", "claude-test"),
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", "Let me check."),
                ("agent.usage.input_tokens", "6200"),
                ("agent.usage.output_tokens", "50"),
            ],
        );
        let action = span(
            &"d".repeat(16),
            "agent.action",
            2100,
            2400,
            Some(&turn.span_id),
            &[
                ("agent.action.name", "get_weather"),
                ("gen_ai.tool.call.arguments", r#"{"city":"sf"}"#),
                ("gen_ai.tool.call.result", r#"{"temperatureF":72}"#),
            ],
        );
        vec![turn, step, model, action]
    }

    fn plain_theme() -> Theme {
        create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    fn colored_theme() -> Theme {
        create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        })
    }

    fn render_text(
        item: &ConversationItem,
        width: usize,
        theme: &Theme,
        selected: bool,
        expanded: bool,
    ) -> Vec<String> {
        render_conversation_item(item, width, theme, selected, expanded, None)
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect()
    }

    #[test]
    fn reads_the_user_message_from_activation_delivery_metadata() {
        let items = build_conversation_items(&trace(weather_turn()));
        assert_eq!(items[0].kind, ConversationItemKind::User);
        assert_eq!(items[0].text.as_deref(), Some("weather in sf?"));
        assert_eq!(items[0].span.name, "invoke_agent weather");
    }

    #[test]
    fn skips_metadata_only_activation_deliveries() {
        let items = build_conversation_items(&trace(vec![span(
            &"a".repeat(16),
            "invoke_agent weather",
            0,
            0,
            None,
            &[
                ("agent.channel.delivery.input", r#"{"context":["sidebar"]}"#),
                ("agent.turn.id", "turn_0"),
                ("gen_ai.operation.name", "invoke_agent"),
            ],
        )]));
        assert!(items.is_empty());
    }

    #[test]
    fn builds_assistant_and_tool_items_in_time_order() {
        let items = build_conversation_items(&trace(weather_turn()));
        assert_eq!(
            items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![
                ConversationItemKind::User,
                ConversationItemKind::Assistant,
                ConversationItemKind::Tool
            ]
        );
        assert_eq!(items[1].text.as_deref(), Some("Let me check."));
        assert_eq!(items[1].model.as_deref(), Some("claude-test"));
        assert_eq!(items[1].input_tokens, Some(6200));
        assert_eq!(items[2].name.as_deref(), Some("get_weather"));
        assert_eq!(items[2].args.as_deref(), Some(r#"{"city":"sf"}"#));
        assert_eq!(items[2].result.as_deref(), Some(r#"{"temperatureF":72}"#));
    }

    #[test]
    fn keeps_workflow_invocations_as_tool_cards_success_and_error() {
        for (error, result, status_code) in [
            (false, Some(r#"{"deployed":true}"#), 0u8),
            (true, None, 2u8),
        ] {
            let mut attrs = vec![
                ("agent.action.name", "deploy"),
                ("gen_ai.operation.name", "invoke_workflow"),
                ("gen_ai.tool.call.arguments", r#"{"service":"api"}"#),
                ("gen_ai.workflow.name", "deploy"),
            ];
            if let Some(result) = result {
                attrs.push(("gen_ai.tool.call.result", result));
            }
            let workflow = span_status(
                &"e".repeat(16),
                "invoke_workflow deploy",
                2500,
                3250,
                Some(&"b".repeat(16)),
                &attrs,
                status_code,
            );
            let mut spans = weather_turn();
            spans.push(workflow.clone());
            let items = build_conversation_items(&trace(spans));
            let item = items
                .iter()
                .find(|c| c.span.span_id == workflow.span_id)
                .unwrap();
            assert_eq!(item.args.as_deref(), Some(r#"{"service":"api"}"#));
            assert!((item.duration_ms - 750.0).abs() < f64::EPSILON);
            assert_eq!(item.error, error);
            assert_eq!(item.kind, ConversationItemKind::Tool);
            assert_eq!(item.name.as_deref(), Some("deploy"));
            assert_eq!(item.result, result.map(str::to_string));
        }
    }

    #[test]
    fn renders_provider_executed_tool_results_as_tool_cards_after_the_assistant() {
        let tool_results = serde_json::json!([
            { "input": { "query": "weather sf" }, "output": { "results": ["sunny"] }, "toolName": "web_search" },
            { "error": "quota exceeded", "input": { "query": "again" }, "toolName": "web_search" },
        ])
        .to_string();
        let spans: Vec<LocalTraceSpan> = weather_turn()
            .into_iter()
            .map(|mut s| {
                if s.name == "ai.streamText.doStream" {
                    s.attributes
                        .insert("ai.response.tool_results".to_string(), tool_results.clone());
                }
                s
            })
            .collect();
        let items = build_conversation_items(&trace(spans));
        assert_eq!(
            items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![
                ConversationItemKind::User,
                ConversationItemKind::Assistant,
                ConversationItemKind::Tool,
                ConversationItemKind::Tool,
                ConversationItemKind::Tool,
            ]
        );
        let search = &items[2];
        assert_eq!(search.name.as_deref(), Some("web_search"));
        assert_eq!(search.args.as_deref(), Some(r#"{"query":"weather sf"}"#));
        assert_eq!(search.result.as_deref(), Some(r#"{"results":["sunny"]}"#));
        assert!(!search.error);
        assert_eq!(search.duration_ms, 0.0);
        let failed = &items[3];
        assert!(failed.error);
        assert_eq!(failed.result.as_deref(), Some("quota exceeded"));
        assert_eq!(items[4].name.as_deref(), Some("get_weather"));
    }

    #[test]
    fn finds_turns_parented_to_a_session_span() {
        let session = span(&"0".repeat(16), "agent.session", 0, 0, None, &[]);
        let spans: Vec<LocalTraceSpan> = weather_turn()
            .into_iter()
            .map(|mut s| {
                if s.attributes
                    .get("gen_ai.operation.name")
                    .map(String::as_str)
                    == Some("invoke_agent")
                {
                    s.parent_span_id = Some(session.span_id.clone());
                }
                s
            })
            .collect();
        let mut all = vec![session];
        all.extend(spans);
        let items = build_conversation_items(&trace(all));
        assert_eq!(
            items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![
                ConversationItemKind::User,
                ConversationItemKind::Assistant,
                ConversationItemKind::Tool
            ]
        );
    }

    #[test]
    fn marks_turns_dispatched_by_another_turn_as_subagent_items() {
        let parent = weather_turn();
        let parent_action = span(
            &"e".repeat(16),
            "agent.action",
            5900,
            6000,
            Some(&parent[0].span_id),
            &[
                ("agent.action.call_id", "call-7"),
                ("agent.action.kind", "subagent-call"),
                ("agent.action.name", "echo-marker"),
                ("agent.turn.id", "turn_0"),
            ],
        );
        let child_turn = span(
            &"f".repeat(16),
            "invoke_agent echo-marker",
            6000,
            6000,
            Some(&parent_action.span_id),
            &[
                (
                    "agent.channel.delivery.input",
                    r#"{"message":"delegated task"}"#,
                ),
                ("agent.turn.id", "turn_child"),
                ("gen_ai.operation.name", "invoke_agent"),
            ],
        );
        let child_step = span(
            &"1".repeat(16),
            "agent.step",
            6010,
            8000,
            Some(&child_turn.span_id),
            &[],
        );
        let messages = serde_json::json!([{ "parts": [{ "content": "delegated task", "type": "text" }], "role": "user" }]).to_string();
        let child_model = span(
            &"2".repeat(16),
            "ai.streamText.doStream",
            6020,
            7000,
            Some(&child_step.span_id),
            &[
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", "delegated reply"),
            ],
        );
        let mut spans = parent;
        spans.extend([parent_action, child_turn, child_step, child_model]);
        let items = build_conversation_items(&trace(spans));
        let parent_items: Vec<_> = items.iter().filter(|i| i.subagent.is_none()).collect();
        let child_items: Vec<_> = items.iter().filter(|i| i.subagent.is_some()).collect();
        assert!(!parent_items.is_empty());
        assert_eq!(
            child_items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![ConversationItemKind::User, ConversationItemKind::Assistant]
        );
        assert_eq!(
            child_items[0].subagent,
            Some(ConversationSubagent {
                name: Some("echo-marker".to_string()),
                parent_call_id: Some("call-7".to_string()),
                parent_turn_id: Some("turn_0".to_string()),
            })
        );
    }

    #[test]
    fn labels_a_separately_rooted_child_without_requiring_the_caller_trace() {
        let spans: Vec<LocalTraceSpan> = weather_turn()
            .into_iter()
            .map(|mut s| {
                if s.attributes
                    .get("gen_ai.operation.name")
                    .map(String::as_str)
                    == Some("invoke_agent")
                {
                    s.attributes
                        .insert("agent.subagent.name".to_string(), "research".to_string());
                }
                s
            })
            .collect();
        let items = build_conversation_items(&trace(spans));
        assert!(!items.is_empty());
        assert!(
            items
                .iter()
                .all(|i| i.subagent.as_ref().and_then(|s| s.name.as_deref()) == Some("research"))
        );
    }

    #[test]
    fn interleaves_a_subagents_cards_between_the_parents_dispatch_and_reply() {
        let turn = span(
            &"a".repeat(16),
            "invoke_agent parent",
            0,
            0,
            None,
            &[
                (
                    "agent.channel.delivery.input",
                    r#"{"message":"run the subagent"}"#,
                ),
                ("agent.turn.id", "turn_0"),
                ("gen_ai.operation.name", "invoke_agent"),
            ],
        );
        let step1 = span(
            &"b".repeat(16),
            "agent.step",
            10,
            20,
            Some(&turn.span_id),
            &[],
        );
        let dispatch_messages =
            serde_json::json!([{ "parts": [{ "content": "run the subagent", "type": "text" }], "role": "user" }]).to_string();
        let dispatch = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            12,
            18,
            Some(&step1.span_id),
            &[
                ("gen_ai.input.messages", &dispatch_messages),
                ("ai.response.text", "Dispatching."),
            ],
        );
        let parent_action = span(
            &"e".repeat(16),
            "agent.action",
            20,
            30,
            Some(&step1.span_id),
            &[
                ("agent.action.call_id", "call-1"),
                ("agent.action.kind", "subagent-call"),
                ("agent.action.name", "echo-marker"),
                ("agent.turn.id", "turn_0"),
            ],
        );
        let child_turn = span(
            &"f".repeat(16),
            "invoke_agent echo-marker",
            30,
            30,
            Some(&parent_action.span_id),
            &[
                (
                    "agent.channel.delivery.input",
                    r#"{"message":"delegated task"}"#,
                ),
                ("agent.turn.id", "turn_child"),
                ("gen_ai.operation.name", "invoke_agent"),
            ],
        );
        let child_step = span(
            &"1".repeat(16),
            "agent.step",
            32,
            40,
            Some(&child_turn.span_id),
            &[],
        );
        let child_messages =
            serde_json::json!([{ "parts": [{ "content": "delegated task", "type": "text" }], "role": "user" }]).to_string();
        let child_model = span(
            &"2".repeat(16),
            "ai.streamText.doStream",
            34,
            38,
            Some(&child_step.span_id),
            &[
                ("gen_ai.input.messages", &child_messages),
                ("ai.response.text", "delegated reply"),
            ],
        );
        let step2 = span(
            &"3".repeat(16),
            "agent.step",
            50,
            60,
            Some(&turn.span_id),
            &[],
        );
        let reply = span(
            &"4".repeat(16),
            "ai.streamText.doStream",
            52,
            58,
            Some(&step2.span_id),
            &[("ai.response.text", "The subagent said: delegated reply")],
        );
        let items = build_conversation_items(&trace(vec![
            turn,
            step1,
            dispatch,
            parent_action,
            child_turn,
            child_step,
            child_model,
            step2,
            reply,
        ]));
        assert_eq!(
            items
                .iter()
                .map(|i| (i.kind, i.subagent.is_some()))
                .collect::<Vec<_>>(),
            vec![
                (ConversationItemKind::User, false),
                (ConversationItemKind::Assistant, false),
                (ConversationItemKind::Tool, false),
                (ConversationItemKind::User, true),
                (ConversationItemKind::Assistant, true),
                (ConversationItemKind::Assistant, false),
            ]
        );
    }

    #[test]
    fn does_not_infer_a_user_card_from_a_model_prompt() {
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            5000,
            Some(&turn.span_id),
            &[],
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            2000,
            Some(&step.span_id),
            &[("gen_ai.input.messages", &messages)],
        );
        let items = build_conversation_items(&trace(vec![turn, step, model]));
        assert!(items.is_empty());
    }

    #[test]
    fn keeps_model_spans_that_failed_with_an_error() {
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            5000,
            Some(&turn.span_id),
            &[],
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span_status(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            2000,
            Some(&step.span_id),
            &[("gen_ai.input.messages", &messages)],
            2,
        );
        let items = build_conversation_items(&trace(vec![turn, step, model]));
        assert_eq!(
            items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![ConversationItemKind::Assistant]
        );
        assert!(items[0].error);
    }

    #[test]
    fn keeps_model_spans_that_carry_only_token_usage() {
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            5000,
            Some(&turn.span_id),
            &[],
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            2000,
            Some(&step.span_id),
            &[
                ("gen_ai.input.messages", &messages),
                ("agent.usage.input_tokens", "100"),
                ("agent.usage.output_tokens", "10"),
            ],
        );
        let items = build_conversation_items(&trace(vec![turn, step, model]));
        assert_eq!(
            items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![ConversationItemKind::Assistant]
        );
        assert_eq!(items[0].input_tokens, Some(100));
    }

    #[test]
    fn flags_error_tool_calls() {
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            100,
            Some(&turn.span_id),
            &[],
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            50,
            Some(&step.span_id),
            &[
                ("gen_ai.input.messages", &messages),
                ("agent.usage.input_tokens", "10"),
            ],
        );
        let action = span_status(
            &"d".repeat(16),
            "agent.action",
            60,
            200,
            Some(&step.span_id),
            &[("agent.action.name", "explode")],
            2,
        );
        let items = build_conversation_items(&trace(vec![turn, step, model, action]));
        assert_eq!(
            items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![ConversationItemKind::Assistant, ConversationItemKind::Tool]
        );
        assert!(items[1].error);
    }

    #[test]
    fn renders_the_user_message_as_a_railed_card() {
        let theme = plain_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let user = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::User)
            .unwrap();
        let lines = render_text(user, 60, &theme, false, false);
        assert_eq!(lines[0].trim_end(), " │");
        assert_eq!(lines[1].trim_end(), " │  user");
        assert_eq!(lines[2].trim_end(), " │");
        assert_eq!(lines[3].trim_end(), " │");
        assert_eq!(lines[4].trim_end(), " │  weather in sf?");
        assert_eq!(lines[5].trim_end(), " │");
        assert_eq!(lines.len(), 6);
        for line in &lines {
            assert_eq!(visible_length(line), 60);
        }
    }

    #[test]
    fn renders_the_assistant_title_with_model_left_and_metrics_right_aligned() {
        let theme = plain_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let assistant = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Assistant)
            .unwrap();
        let lines = render_text(assistant, 80, &theme, false, false);
        assert!(lines[1].contains("assistant"));
        assert!(lines[1].contains("claude-test"));
        let trimmed = lines[1].trim_end();
        assert!(trimmed.contains("2s"));
        assert!(trimmed.ends_with("↓50"));
        // eve's `formatCompactTokenCount` uppercases both suffixes and trims a `.0`, so 6,200
        // reads `6.2K`. `crate::stream_format::format_compact_token_count` is that function.
        assert!(trimmed.contains("↑6.2K"));
    }

    #[test]
    fn badges_every_card_of_a_subagent_turn_with_the_dispatch_lineage() {
        let theme = plain_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let assistant = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Assistant)
            .unwrap()
            .clone();
        let mut named = assistant.clone();
        named.subagent = Some(ConversationSubagent {
            name: Some("echo-marker".to_string()),
            parent_call_id: Some("call-1".to_string()),
            parent_turn_id: Some("turn_0".to_string()),
        });
        let lines = render_text(&named, 80, &theme, false, false);
        assert!(lines[1].contains("subagent:echo-marker"));

        let mut anonymous = assistant;
        anonymous.subagent = Some(ConversationSubagent {
            name: None,
            parent_call_id: None,
            parent_turn_id: Some("turn_0".to_string()),
        });
        let anonymous_lines = render_text(&anonymous, 80, &theme, false, false);
        assert!(anonymous_lines[1].contains("subagent"));
        assert!(!anonymous_lines[1].contains("subagent:"));
    }

    #[test]
    fn labels_a_subagent_turns_user_card_as_its_task() {
        let theme = plain_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let user = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::User)
            .unwrap()
            .clone();
        let mut delegated = user;
        delegated.subagent = Some(ConversationSubagent {
            name: Some("echo-marker".to_string()),
            parent_call_id: None,
            parent_turn_id: Some("turn_0".to_string()),
        });
        let lines = render_text(&delegated, 80, &theme, false, false);
        assert!(lines[1].contains("task"));
        assert!(lines[1].contains("subagent:echo-marker"));
        assert!(!lines[1].split_whitespace().any(|word| word == "user"));
    }

    #[test]
    fn shows_gateway_cost_right_aligned_when_the_step_span_carries_it() {
        let theme = plain_theme();
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            5000,
            Some(&turn.span_id),
            &[("gen_ai.usage.cost", "0.0031")],
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            2000,
            Some(&step.span_id),
            &[
                ("gen_ai.request.model", "claude-test"),
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", "reply"),
                ("agent.usage.input_tokens", "100"),
            ],
        );
        let items = build_conversation_items(&trace(vec![turn, step, model]));
        let assistant = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Assistant)
            .unwrap();
        assert_eq!(assistant.cost_usd, Some(0.0031));
        let lines = render_text(assistant, 80, &theme, false, false);
        assert!(lines[1].trim_end().ends_with("$0.0031"));
    }

    #[test]
    fn renders_tool_calls_as_their_own_cards_with_args_and_result() {
        let theme = plain_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let tool = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Tool)
            .unwrap();
        let lines = render_text(tool, 60, &theme, false, false);
        assert!(lines[1].contains("get_weather"));
        assert!(lines[1].trim_end().ends_with("300ms"));
        assert!(lines.iter().any(|l| l.contains("Input:")));
        assert!(lines.iter().any(|l| l.contains("\"city\": \"sf\"")));
        assert!(lines.iter().any(|l| l.contains("Output:")));
        assert!(lines.iter().any(|l| l.contains("\"temperatureF\": 72")));
    }

    #[test]
    fn renders_the_system_prompt_as_a_card_with_estimated_tokens_and_a_preview() {
        let theme = plain_theme();
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            100,
            Some(&turn.span_id),
            &[],
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            50,
            Some(&step.span_id),
            &[
                ("ai.prompt.system", "You are a test assistant. Be brief."),
                ("gen_ai.input.messages", &messages),
            ],
        );
        let items = build_conversation_items(&trace(vec![turn, step, model]));
        assert_eq!(items[0].kind, ConversationItemKind::System);

        let collapsed = render_text(&items[0], 60, &theme, false, false);
        assert_eq!(collapsed.len(), 6);
        assert!(collapsed[1].contains("system"));
        assert!(collapsed[1].trim_end().ends_with("~9 tokens"));
        assert!(!collapsed[1].contains('▸'));
        assert!(collapsed[4].contains("You are a test assistant. Be brief."));

        let mut long = items[0].clone();
        long.text =
            Some("You are a test assistant.\n\nBe thorough, precise, and concise.\n".repeat(10));
        let truncated = render_text(&long, 60, &theme, false, false);
        assert!(truncated[1].contains("▸ system"));
        let expanded = render_text(&long, 60, &theme, false, true);
        assert!(expanded[1].contains("▾ system"));
        assert!(expanded.len() > truncated.len());
    }

    #[test]
    fn renders_assistant_reasoning_dim_above_the_reply() {
        let theme = plain_theme();
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            100,
            Some(&turn.span_id),
            &[],
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            50,
            Some(&step.span_id),
            &[
                ("gen_ai.input.messages", &messages),
                ("ai.response.reasoning", "let me think about this"),
                ("ai.response.text", "here is my answer"),
            ],
        );
        let items = build_conversation_items(&trace(vec![turn, step, model]));
        let assistant = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Assistant)
            .unwrap();
        assert_eq!(
            assistant.reasoning.as_deref(),
            Some("let me think about this")
        );
        let lines = render_text(assistant, 60, &theme, false, false);
        let header_index = lines.iter().position(|l| l.contains("Thought:")).unwrap();
        let reasoning_index = lines
            .iter()
            .position(|l| l.contains("let me think about this"))
            .unwrap();
        let answer_index = lines
            .iter()
            .position(|l| l.contains("here is my answer"))
            .unwrap();
        assert_eq!(lines[header_index + 1].trim(), "│");
        assert_eq!(reasoning_index, header_index + 2);
        assert_eq!(lines[reasoning_index + 1].trim(), "│");
        assert_eq!(answer_index, reasoning_index + 2);
    }

    #[test]
    fn keeps_reasoning_only_responses_as_assistant_cards() {
        let turn = span(&"a".repeat(16), "agent.turn", 0, 0, None, &[]);
        let step = span(
            &"b".repeat(16),
            "agent.step",
            10,
            100,
            Some(&turn.span_id),
            &[],
        );
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            50,
            Some(&step.span_id),
            &[("ai.response.reasoning", "only thinking, no reply text")],
        );
        let items = build_conversation_items(&trace(vec![turn, step, model]));
        assert_eq!(
            items.iter().map(|i| i.kind).collect::<Vec<_>>(),
            vec![ConversationItemKind::Assistant]
        );
    }

    #[test]
    fn caps_collapsed_payloads_and_renders_them_fully_when_expanded() {
        let theme = plain_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let tool = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Tool)
            .unwrap()
            .clone();
        let mut long = tool;
        long.result = Some("x".repeat(500));
        let collapsed = render_text(&long, 60, &theme, false, false);
        assert!(collapsed.iter().any(|l| l.trim() == "│  …"));
        assert!(collapsed.iter().any(|l| l.contains("Click to expand")));
        let expanded = render_text(&long, 60, &theme, false, true);
        assert!(expanded.len() > collapsed.len());
        assert!(expanded.iter().any(|l| l.contains("Click to collapse")));
    }

    #[test]
    fn marks_the_selected_card_with_a_bright_bar_and_rails_the_rest() {
        let themed = colored_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let assistant = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Assistant)
            .unwrap();
        let lines = render_conversation_item(assistant, 80, &themed, true, false, None);
        for line in &lines {
            let has_bright_bar = line.spans.iter().any(|s| {
                s.content.as_ref() == "▌" && s.style.fg == Some(ratatui::style::Color::White)
            });
            assert!(has_bright_bar);
            assert!(!line.spans.iter().any(|s| {
                s.style
                    .add_modifier
                    .contains(ratatui::style::Modifier::REVERSED)
            }));
        }
        let title_text: String = lines[1].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(title_text.contains("assistant"));
        let unselected = render_conversation_item(assistant, 80, &themed, false, false, None);
        assert!(
            !unselected[0]
                .spans
                .iter()
                .any(|s| s.content.as_ref() == "▌")
        );
        assert!(
            unselected[0]
                .spans
                .iter()
                .any(|s| s.content.as_ref().contains('│')
                    && s.style.add_modifier.contains(ratatui::style::Modifier::DIM))
        );
    }

    #[test]
    fn paints_error_cards_with_a_red_rail_and_a_red_error_mark() {
        let themed = colored_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let tool = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Tool)
            .unwrap()
            .clone();
        let mut failed = tool;
        failed.error = true;
        let lines = render_conversation_item(&failed, 60, &themed, false, false, None);
        for line in &lines {
            assert!(line.spans.iter().any(|s| s.content.as_ref().contains('│')
                && s.style.fg == Some(ratatui::style::Color::Red)));
        }
        assert!(
            lines[1]
                .spans
                .iter()
                .any(|s| s.content.as_ref() == themed.glyph.error
                    && s.style.fg == Some(ratatui::style::Color::Red))
        );
    }

    #[test]
    fn draws_elevated_bands_when_surfaces_are_provided_on_identical_geometry() {
        let themed = colored_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let assistant = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Assistant)
            .unwrap();
        let surfaces = super::super::trace_surfaces::derive_trace_viewer_surfaces(
            crate::terminal_background::RgbColor { r: 0, g: 0, b: 0 },
        );
        let banded =
            render_conversation_item(assistant, 60, &themed, false, false, Some(&surfaces));
        for line in &banded[..3] {
            assert!(
                line.spans
                    .iter()
                    .any(|s| s.style.bg == Some(ratatui::style::Color::Rgb(22, 22, 22)))
            );
        }
        for line in &banded[3..] {
            assert!(
                line.spans
                    .iter()
                    .any(|s| s.style.bg == Some(ratatui::style::Color::Rgb(36, 36, 36)))
            );
        }
        let title_text: String = banded[1].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(!title_text.contains('│'));
        let railed = render_conversation_item(assistant, 60, &themed, false, false, None);
        assert_eq!(banded.len(), railed.len());
        for (banded_line, railed_line) in banded.iter().zip(railed.iter()) {
            assert_eq!(line_width(banded_line), line_width(railed_line));
        }
        let selected =
            render_conversation_item(assistant, 60, &themed, true, false, Some(&surfaces));
        assert!(selected[0].spans.iter().any(|s| s.content.as_ref() == "▌"
            && s.style.fg == Some(ratatui::style::Color::Rgb(255, 255, 255))));
        let mut failed = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Tool)
            .unwrap()
            .clone();
        failed.error = true;
        let error_lines =
            render_conversation_item(&failed, 60, &themed, false, false, Some(&surfaces));
        assert!(
            error_lines[0]
                .spans
                .iter()
                .any(|s| s.style.bg == Some(ratatui::style::Color::Rgb(69, 32, 37)))
        );
        assert!(
            error_lines[3]
                .spans
                .iter()
                .any(|s| s.style.bg == Some(ratatui::style::Color::Rgb(58, 26, 31)))
        );
    }

    #[test]
    fn inverts_primary_text_on_light_backgrounds_so_titles_stay_legible() {
        let themed = colored_theme();
        let items = build_conversation_items(&trace(weather_turn()));
        let assistant = items
            .iter()
            .find(|i| i.kind == ConversationItemKind::Assistant)
            .unwrap();
        let light = super::super::trace_surfaces::derive_trace_viewer_surfaces(
            crate::terminal_background::RgbColor {
                r: 255,
                g: 255,
                b: 255,
            },
        );
        let lines = render_conversation_item(assistant, 80, &themed, true, false, Some(&light));
        let title_span = lines[1]
            .spans
            .iter()
            .find(|s| s.content.as_ref() == "assistant")
            .unwrap();
        assert_eq!(
            title_span.style.fg,
            Some(ratatui::style::Color::Rgb(0, 0, 0))
        );
        for line in &lines {
            assert!(line.spans.iter().any(|s| s.content.as_ref() == "▌"
                && s.style.fg == Some(ratatui::style::Color::Rgb(0, 0, 0))));
        }
        let dark = super::super::trace_surfaces::derive_trace_viewer_surfaces(
            crate::terminal_background::RgbColor { r: 0, g: 0, b: 0 },
        );
        let dark_lines = render_conversation_item(assistant, 80, &themed, true, false, Some(&dark));
        let dark_title = dark_lines[1]
            .spans
            .iter()
            .find(|s| s.content.as_ref() == "assistant")
            .unwrap();
        assert_eq!(
            dark_title.style.fg,
            Some(ratatui::style::Color::Rgb(255, 255, 255))
        );
    }

    #[test]
    fn never_emits_rows_wider_than_the_given_width() {
        let theme = plain_theme();
        for item in build_conversation_items(&trace(weather_turn())) {
            for line in render_conversation_item(&item, 40, &theme, false, false, None) {
                assert!(
                    visible_length(
                        &line
                            .spans
                            .iter()
                            .map(|s| s.content.as_ref())
                            .collect::<String>()
                    ) <= 40
                );
            }
        }
    }

    /// eve `cli/format-elapsed.test.ts`'s `it.each` table: "formats %dms as %s".
    #[test]
    fn formats_ms_as_s() {
        let cases: &[(f64, &str)] = &[
            (0.0, "0ms"),
            (467.0, "467ms"),
            (1_000.0, "1s"),
            (13_200.0, "13.2s"),
            (60_000.0, "1m 0s"),
            (62_000.0, "1m 2s"),
            (3_599_999.0, "59m 59s"),
            (3_600_000.0, "1h 0m 0s"),
            (3_662_000.0, "1h 1m 2s"),
            (86_399_999.0, "23h 59m 59s"),
            (86_400_000.0, "1d 0h 0m 0s"),
            (90_062_000.0, "1d 1h 1m 2s"),
        ];
        for &(milliseconds, expected) in cases {
            assert_eq!(format_elapsed(milliseconds), expected, "{milliseconds}ms");
        }
    }

    /// eve `cli/format-elapsed.test.ts`: "rejects invalid elapsed times" (eve throws
    /// `RangeError`; adam panics, since `format_elapsed` takes an internally-computed duration
    /// rather than external input).
    #[test]
    fn rejects_invalid_elapsed_times() {
        assert!(std::panic::catch_unwind(|| format_elapsed(-1.0)).is_err());
        assert!(std::panic::catch_unwind(|| format_elapsed(f64::NAN)).is_err());
    }

    #[test]
    fn estimate_tokens_rounds_up_quarter_char_counts() {
        assert_eq!(estimate_tokens("You are a test assistant. Be brief."), 9);
        assert_eq!(estimate_tokens(""), 0);
    }
}
