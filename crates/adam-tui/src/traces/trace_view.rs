//! Port of eve's `cli/dev/tui/traces/trace-view.ts`.
//!
//! Pure frame renderer for the `/traces` conversation viewer: state in, styled rows out. The
//! layout is a header (trace identity), a body (the conversation cards, plus the optional
//! details drawer on the right), and a footer (key hints + position/notice). Every row is
//! clipped to the terminal width.
//!
//! ## Column math over `Line`, not raw ANSI
//!
//! eve composes rows as ANSI strings and does its own column bookkeeping (`sliceVisible`,
//! `clipVisible`) to overlay a toast, splice the details drawer beside the cards, and paint a
//! drag-selection in reverse video, re-opening styles after any reset an embedded clip left mid
//! row. adam's [`Line`]/[`Span`] carry style structurally, so overlaying and highlighting are
//! plain column slices via [`crate::terminal_text::slice_visible`] with a [`Modifier`] patched
//! onto the covered spans — there is no reset to reopen.
//!
//! ## Helpers shared with `trace_conversation`
//!
//! eve's `describeLocalTraceSpan` (from `tracing/local-trace-reader.ts`, outside this crate) and
//! `formatElapsed`/`stringAttribute`/`isAgentTurnSpan` are reused here exactly as eve reuses them
//! across `trace-view.ts` and `trace-conversation.ts` — via `pub(super)` re-exports from
//! [`super::trace_conversation`] rather than a second copy.

use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};

use crate::terminal_text::{
    clip_visible, fit_visible, line_width, slice_visible, strip_terminal_controls, visible_length,
    wrap_visible_line,
};
use crate::theme::Theme;
use crate::trace_store::LocalTraceSpan;

use super::trace_content::format_attribute_content;
use super::trace_conversation::{
    format_elapsed, is_agent_turn_span, render_conversation_item, string_attribute,
};
use super::trace_surfaces::TraceViewerSurfaces;
use super::trace_viewer_state::{
    TRACE_VIEWER_HEADER_ROWS, TextSelectionRange, TextSelectionRegion, TraceViewerState,
    ordered_text_selection, selected_trace_viewer_span,
};

const HEADER_ROWS: usize = TRACE_VIEWER_HEADER_ROWS;
/// Footer: padding row, key hints, and the position/notice line.
const FOOTER_ROWS: usize = 3;
/// The body always keeps at least this many columns.
const BODY_MIN_WIDTH: usize = 20;
const PANEL_MIN_WIDTH: usize = 20;
const PANEL_MAX_WIDTH: usize = 64;

/// Payload attributes the conversation cards already show; the drawer skips them in
/// conversation mode so it stays metadata-focused.
const CONVERSATION_CONTENT_KEYS: &[&str] = &[
    "gen_ai.input.messages",
    "ai.prompt.system",
    "ai.response.reasoning",
    "ai.response.text",
    "ai.response.tool_calls",
    "ai.response.tool_results",
    "gen_ai.tool.call.arguments",
    "gen_ai.tool.call.result",
];

/// A rendered `/traces` frame (eve's `TraceViewerFrame`).
#[derive(Clone, Debug)]
pub struct TraceViewerFrame {
    /// The frame's rows, each clipped to `width`.
    pub rows: Vec<Line<'static>>,
    /// Detail rows the panel has for the selected span — fed back into key handling.
    pub panel_total_rows: usize,
    /// Body rows available to the conversation.
    pub timeline_viewport_rows: usize,
    /// Body rows available to the panel.
    pub panel_viewport_rows: usize,
    /// Column width the body renders at (expandability is width-dependent).
    pub content_width: usize,
}

/// Options for [`render_trace_viewer`] (eve's `RenderTraceViewerOptions`).
#[derive(Clone, Copy)]
pub struct RenderTraceViewerOptions<'a> {
    /// Terminal width.
    pub width: usize,
    /// Terminal height.
    pub height: usize,
    /// The active theme.
    pub theme: &'a Theme,
    /// The viewed trace received spans recently — the window extends to "now".
    pub active_window_end_ns: Option<u64>,
    /// Tracing is disabled (empty-state copy).
    pub tracing_disabled: bool,
    /// Transient confirmation shown in the header's top-right corner.
    pub toast: Option<&'a str>,
    /// Card surfaces derived from the terminal's background (OSC 11 probe). Absent when the
    /// terminal never answered — cards fall back to rails.
    pub surfaces: Option<&'a TraceViewerSurfaces>,
}

/// eve's `renderTraceViewer`.
#[must_use]
pub fn render_trace_viewer(
    state: &TraceViewerState,
    options: &RenderTraceViewerOptions<'_>,
) -> TraceViewerFrame {
    let theme = options.theme;
    let (muted_style, primary_style) = chrome_styles(theme, options.surfaces);
    let body_rows = options
        .height
        .saturating_sub(HEADER_ROWS + FOOTER_ROWS)
        .max(1);
    let panel_width = if state.panel_open {
        panel_width_for(options.width)
    } else {
        0
    };
    let timeline_width = {
        let base = if panel_width == 0 {
            options.width
        } else {
            options.width.saturating_sub(panel_width + 1)
        };
        base.max(20)
    };

    let detail_lines = panel_detail_lines(state, panel_width, theme, options.surfaces);
    let panel_viewport_rows = body_rows;

    let mut rows: Vec<Line<'static>> = Vec::new();
    rows.extend(render_header(state, options, muted_style, primary_style));
    if state.traces.is_empty() {
        rows.extend(render_empty_state(
            options,
            theme,
            body_rows,
            muted_style,
            primary_style,
        ));
    } else if state.trace.is_none() {
        rows.extend(center(
            body_rows,
            vec![Line::from(vec![Span::styled(
                "Loading trace…",
                muted_style,
            )])],
        ));
    } else {
        let body = render_conversation(state, options, timeline_width, body_rows);
        for index in 0..body_rows {
            let left = body.get(index).cloned().unwrap_or_default();
            if panel_width == 0 {
                rows.push(left);
                continue;
            }
            let mut panel_line = detail_lines
                .get(state.panel_scroll + index)
                .cloned()
                .unwrap_or_default();
            if let Some(selection) = &state.text_selection
                && selection.region == TextSelectionRegion::Panel
            {
                panel_line = highlight_selection(
                    &panel_line,
                    state.panel_scroll + index,
                    selection,
                    panel_width,
                );
            }
            rows.push(join_panels(
                &left,
                timeline_width,
                &panel_line,
                options.width,
            ));
        }
    }
    rows.extend(render_footer(state, options.width, theme, options.surfaces));
    if let Some(toast) = options.toast {
        overlay_toast(&mut rows, toast, options.width, theme, options.surfaces);
    }

    // Rows render on the terminal's own background — the alt-screen painter erases the screen
    // before each frame, so no canvas fill is needed and the viewer follows the user's palette
    // like the rest of the TUI.
    TraceViewerFrame {
        rows,
        panel_total_rows: detail_lines.len(),
        timeline_viewport_rows: body_rows,
        panel_viewport_rows,
        content_width: timeline_width,
    }
}

/// Text styles for the viewer's chrome (header, footer controls, drawer, empty states). Once the
/// terminal has answered the background probe, both styles anchor to the probed background —
/// truecolor white-on-dark / black-on-light primary and a truecolor grey muted — instead of
/// trusting how the terminal styles its default foreground. Without a reply they fall back to
/// the theme's plain emphasis — primary in particular falls back to *no* styling at all (the
/// terminal's own default foreground), unlike the cards' bright-white fallback.
///
/// eve's `chromeStyles`.
fn chrome_styles(theme: &Theme, surfaces: Option<&TraceViewerSurfaces>) -> (Style, Style) {
    let active = if theme.color { surfaces } else { None };
    let muted = active.map_or(theme.colors.dim, TraceViewerSurfaces::muted_style);
    let primary = active.map_or(Style::default(), TraceViewerSurfaces::primary_style);
    (muted, primary)
}

/// The toast floats over the frame's top-right corner as a small elevated card: a bright
/// half-block bar down its left edge, a padding row above and below the message, and one column
/// of margin on the right. When card surfaces are available (OSC 11 answered) the toast sits on
/// the body band; otherwise the bar alone carries it.
///
/// eve's `overlayToast`.
fn overlay_toast(
    rows: &mut [Line<'static>],
    message: &str,
    width: usize,
    theme: &Theme,
    surfaces: Option<&TraceViewerSurfaces>,
) {
    let text = strip_terminal_controls(message);
    let inner = format!("  {text}  ");
    let inner_width = visible_length(&inner);
    let bar = if theme.unicode {
        "▌"
    } else {
        theme.glyph.rule
    };
    let active = if theme.color { surfaces } else { None };
    let surface_style = active.map(|surfaces| surfaces.body);
    let primary_style = active.map_or(theme.colors.white, TraceViewerSurfaces::primary_style);
    let styled = |style: Style| -> Style { surface_style.map_or(style, |bg| bg.patch(style)) };

    let bar_span = Span::styled(bar, styled(primary_style));
    let pad_span = |count: usize| -> Span<'static> {
        surface_style.map_or_else(
            || Span::raw(" ".repeat(count)),
            |bg| Span::styled(" ".repeat(count), bg),
        )
    };
    let lines = [
        Line::from(vec![bar_span.clone(), pad_span(inner_width)]),
        Line::from(vec![
            bar_span.clone(),
            Span::styled(inner, styled(primary_style)),
        ]),
        Line::from(vec![bar_span, pad_span(inner_width)]),
    ];
    // Below the title row, so the trace identity stays readable.
    for (offset, line) in lines.into_iter().enumerate() {
        let index = HEADER_ROWS - 1 + offset;
        if index >= rows.len() {
            break;
        }
        rows[index] = overlay_right(&rows[index], &line, width, 1);
    }
}

/// Splices `segment` over the right end of `row`, keeping `margin` empty columns.
///
/// eve's `overlayRight`.
fn overlay_right(
    row: &Line<'static>,
    segment: &Line<'static>,
    width: usize,
    margin: usize,
) -> Line<'static> {
    let cut = width
        .saturating_sub(margin)
        .saturating_sub(line_width(segment));
    let row_width = line_width(row);
    let padded = if row_width < cut {
        let mut spans = row.spans.clone();
        spans.push(Span::raw(" ".repeat(cut - row_width)));
        Line::from(spans)
    } else {
        row.clone()
    };
    let mut spans = slice_visible(&padded, 0, cut).spans;
    spans.extend(segment.spans.clone());
    Line::from(spans)
}

/// Options for [`render_span_detail`] (eve's inline options object).
#[derive(Clone, Copy, Default)]
pub struct RenderSpanDetailOptions<'a> {
    /// Attribute keys to omit from the table.
    pub exclude_keys: Option<&'a [&'static str]>,
    /// Card surfaces to anchor chrome text to.
    pub surfaces: Option<&'a TraceViewerSurfaces>,
}

/// Renders the attributes panel body for one span (name, facts, attributes).
///
/// eve's `renderSpanDetail`.
#[must_use]
pub fn render_span_detail(
    span: &LocalTraceSpan,
    inner_width: usize,
    theme: &Theme,
    options: Option<&RenderSpanDetailOptions<'_>>,
) -> Vec<Line<'static>> {
    let surfaces = options.and_then(|options| options.surfaces);
    let (muted_style, primary_style) = chrome_styles(theme, surfaces);
    let mut lines: Vec<Line<'static>> = Vec::new();
    let name = strip_terminal_controls(&span.name);
    let name_line = Line::from(vec![Span::styled(
        name,
        primary_style.patch(theme.colors.bold),
    )]);
    lines.extend(wrap_visible_line(&name_line, inner_width));
    let summary: Vec<String> = describe_local_trace_span(span)
        .into_iter()
        .map(|detail| strip_terminal_controls(&detail))
        .collect();
    if !summary.is_empty() {
        lines.push(Line::from(vec![Span::styled(
            summary.join(", "),
            muted_style,
        )]));
    }
    lines.push(Line::default());

    let fact = |label: &str, value: Span<'static>| -> Line<'static> {
        Line::from(vec![
            Span::styled(format!("{label:<10}"), muted_style),
            value,
        ])
    };
    let error = span.status_code == 2;
    lines.push(fact(
        "status",
        if error {
            theme.red("ERROR")
        } else {
            theme.green("ok")
        },
    ));
    lines.push(fact(
        "duration",
        Span::raw(format_elapsed(duration_ms(
            span.start_time_ns,
            span.end_time_ns,
        ))),
    ));
    lines.push(fact("started", Span::raw(clock_time(span.start_time_ns))));
    lines.push(fact("span", Span::raw(span.span_id.clone())));
    if let Some(parent_span_id) = &span.parent_span_id {
        lines.push(fact("parent", Span::raw(parent_span_id.clone())));
    }
    if let Some(scope) = &span.scope {
        lines.push(fact("scope", Span::raw(strip_terminal_controls(scope))));
    }
    lines.push(Line::default());

    let exclude_keys = options.and_then(|options| options.exclude_keys);
    // BTreeMap already iterates keys in sorted order.
    let keys: Vec<&String> = span
        .attributes
        .keys()
        .filter(|key| !exclude_keys.is_some_and(|excluded| excluded.contains(&key.as_str())))
        .collect();
    if keys.is_empty() {
        lines.push(Line::from(vec![Span::styled("no attributes", muted_style)]));
    } else {
        lines.push(Line::from(vec![Span::styled(
            format!("attributes ({})", keys.len()),
            muted_style,
        )]));
        for key in keys {
            let value = span
                .attributes
                .get(key)
                .map(String::as_str)
                .unwrap_or_default();
            let block = format_attribute_content(
                key,
                value,
                |text| theme.dim(text),
                inner_width.saturating_sub(2),
            );
            let clean_key = strip_terminal_controls(key);
            if block.len() == 1 {
                // Scalars stay beside the key; multi-line content nests beneath it.
                let mut spans = vec![Span::styled(clean_key, muted_style), Span::raw(" ")];
                spans.extend(block[0].spans.clone());
                lines.extend(wrap_visible_line(&Line::from(spans), inner_width));
            } else {
                lines.push(Line::from(vec![Span::styled(clean_key, muted_style)]));
                for line in &block {
                    let mut spans = vec![Span::raw("  ")];
                    spans.extend(line.spans.clone());
                    lines.push(Line::from(spans));
                }
            }
        }
    }
    lines
        .iter()
        .map(|line| clip_visible(line, inner_width))
        .collect()
}

fn render_header(
    state: &TraceViewerState,
    options: &RenderTraceViewerOptions<'_>,
    muted_style: Style,
    primary_style: Style,
) -> Vec<Line<'static>> {
    let theme = options.theme;
    let mut segments: Vec<String> = Vec::new();
    if let Some(trace) = &state.trace {
        if let Some(agent_name) = &trace.agent_name {
            segments.push(strip_terminal_controls(agent_name));
        }
        if let Some(conversation_id) = &trace.conversation_id {
            segments.push(format!(
                "conversation {}",
                strip_terminal_controls(conversation_id)
            ));
        }
        let end = match options.active_window_end_ns {
            Some(active_end) if active_end > trace.end_time_ns => active_end,
            _ => trace.end_time_ns,
        };
        segments.push(clock_time(trace.start_time_ns));
        segments.push(format!(
            "{} span{}",
            trace.spans.len(),
            if trace.spans.len() == 1 { "" } else { "s" }
        ));
        segments.push(format_elapsed(duration_ms(trace.start_time_ns, end)));
    }
    let mut title_spans = vec![Span::styled(
        format!("{} traces", theme.glyph.brand),
        primary_style.patch(theme.colors.bold),
    )];
    if !segments.is_empty() {
        title_spans.push(Span::styled(
            format!(" · {}", segments.join(" · ")),
            muted_style,
        ));
    }
    let title = Line::from(title_spans);

    let position_line = if state.traces.is_empty() {
        Line::default()
    } else {
        Line::from(vec![Span::styled(
            format!("[{}/{}]", state.trace_index + 1, state.traces.len()),
            muted_style,
        )])
    };
    let live_line = if options.active_window_end_ns.is_some() {
        Line::from(vec![theme.green("● live")])
    } else {
        Line::default()
    };
    let mut right_parts: Vec<Line<'static>> = Vec::new();
    if !live_line.spans.is_empty() {
        right_parts.push(live_line);
    }
    if !position_line.spans.is_empty() {
        right_parts.push(position_line);
    }
    let right = join_with_space(right_parts);

    let clip_width = options
        .width
        .saturating_sub(line_width(&right))
        .saturating_sub(2);
    let mut left_spans = vec![Span::raw(" ")];
    left_spans.extend(clip_visible(&title, clip_width).spans);
    let left = Line::from(left_spans);

    let header = join_right(left, right, options.width);
    // Padding rows above and below keep the title off the terminal edge and separated from the
    // cards.
    vec![
        Line::default(),
        clip_visible(&header, options.width),
        Line::default(),
    ]
}

/// The conversation flow: user/assistant/tool cards in turn order.
fn render_conversation(
    state: &TraceViewerState,
    options: &RenderTraceViewerOptions<'_>,
    width: usize,
    body_rows: usize,
) -> Vec<Line<'static>> {
    let theme = options.theme;
    if state.conversation_items.is_empty() {
        let (muted_style, _) = chrome_styles(theme, options.surfaces);
        return vec![Line::from(vec![Span::styled(
            "  No conversation content in this trace; its export policy may have redacted it.",
            muted_style,
        )])];
    }
    // Render all cards, then apply the line-level scroll offset so expanded cards taller than
    // the viewport can be scrolled through to the end.
    let all_lines = conversation_lines(state, width, theme, options.surfaces);
    let start = state.scroll_row.min(all_lines.len());
    let end = (state.scroll_row + body_rows).min(all_lines.len());
    let visible: Vec<Line<'static>> = all_lines[start..end].to_vec();
    match &state.text_selection {
        Some(selection) if selection.region == TextSelectionRegion::Conversation => visible
            .into_iter()
            .enumerate()
            .map(|(index, line)| {
                highlight_selection(&line, state.scroll_row + index, selection, width)
            })
            .collect(),
        _ => visible,
    }
}

fn conversation_lines(
    state: &TraceViewerState,
    width: usize,
    theme: &Theme,
    surfaces: Option<&TraceViewerSurfaces>,
) -> Vec<Line<'static>> {
    let mut all_lines = Vec::new();
    for (index, item) in state.conversation_items.iter().enumerate() {
        all_lines.extend(render_conversation_item(
            item,
            width,
            theme,
            index == state.selected_row,
            state.expanded_items.contains(&index),
            surfaces,
        ));
        all_lines.push(Line::default());
    }
    all_lines
}

/// The drawer's display lines for the selected span: one row of top padding and one column of
/// side padding around the span detail. A panel that doesn't fit (very narrow terminal) isn't
/// modeled as open — otherwise key handling would scroll content nobody can see.
///
/// eve's `panelDetailLines`.
fn panel_detail_lines(
    state: &TraceViewerState,
    panel_width: usize,
    theme: &Theme,
    surfaces: Option<&TraceViewerSurfaces>,
) -> Vec<Line<'static>> {
    if !state.panel_open || panel_width == 0 {
        return Vec::new();
    }
    let Some(selected) = selected_trace_viewer_span(state) else {
        return Vec::new();
    };
    let options = RenderSpanDetailOptions {
        exclude_keys: Some(CONVERSATION_CONTENT_KEYS),
        surfaces,
    };
    let detail = render_span_detail(
        selected,
        panel_width.saturating_sub(3).max(16),
        theme,
        Some(&options),
    );
    let mut lines = vec![Line::default()];
    lines.extend(detail.into_iter().map(|line| {
        let mut spans = vec![Span::raw(" ")];
        spans.extend(line.spans);
        Line::from(spans)
    }));
    lines
}

/// Plain text covered by a drag selection over the conversation, extracted from the same
/// rendered lines the user saw.
///
/// eve's `conversationSelectionText`.
#[must_use]
pub fn conversation_selection_text(
    state: &TraceViewerState,
    width: usize,
    theme: &Theme,
    selection: &TextSelectionRange,
    surfaces: Option<&TraceViewerSurfaces>,
) -> String {
    selection_text(
        &conversation_lines(state, width, theme, surfaces),
        selection,
    )
}

/// Plain text covered by a drag selection over the details drawer, extracted from the same
/// detail lines the frame painted. `total_width` is the full terminal width — the drawer's width
/// derives from it exactly as rendering does, so columns map to the same cells the user
/// selected.
///
/// eve's `panelSelectionText`.
#[must_use]
pub fn panel_selection_text(
    state: &TraceViewerState,
    total_width: usize,
    theme: &Theme,
    selection: &TextSelectionRange,
) -> String {
    let panel_width = if state.panel_open {
        panel_width_for(total_width)
    } else {
        0
    };
    selection_text(
        &panel_detail_lines(state, panel_width, theme, None),
        selection,
    )
}

/// Slices the selected cells out of rendered lines: partial first/last lines honor the columns,
/// middle lines contribute in full, and each line loses its trailing padding.
///
/// eve's `selectionText`.
fn selection_text(lines: &[Line<'static>], selection: &TextSelectionRange) -> String {
    let (start, end) = ordered_text_selection(selection);
    let mut parts: Vec<String> = Vec::new();
    for line_index in start.line..=end.line {
        if line_index >= lines.len() {
            break;
        }
        let line = &lines[line_index];
        let from = if line_index == start.line {
            start.column
        } else {
            0
        };
        let width = if line_index == end.line {
            (end.column + 1).saturating_sub(from)
        } else {
            usize::MAX / 2
        };
        let sliced = slice_visible(line, from, width);
        let text: String = sliced
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect();
        parts.push(text.trim_end().to_string());
    }
    parts.join("\n")
}

/// Paints the selected cells of one visible row in reverse video.
///
/// eve's `highlightSelection`.
fn highlight_selection(
    row: &Line<'static>,
    line: usize,
    selection: &TextSelectionRange,
    width: usize,
) -> Line<'static> {
    let (start, end) = ordered_text_selection(selection);
    if line < start.line || line > end.line {
        return row.clone();
    }
    let from = if line == start.line { start.column } else { 0 };
    let to = if line == end.line {
        end.column + 1
    } else {
        width
    };
    if to <= from {
        return row.clone();
    }
    let row_width = line_width(row);
    let padded = if row_width < to {
        let mut spans = row.spans.clone();
        spans.push(Span::raw(" ".repeat(to - row_width)));
        Line::from(spans)
    } else {
        row.clone()
    };
    // Selection can extend past a row's painted cells; padding above shows the full extent the
    // copy will cover.
    let prefix = slice_visible(&padded, 0, from);
    let middle = slice_visible(&padded, from, to - from);
    if middle.spans.is_empty() {
        return row.clone();
    }
    let suffix = slice_visible(&padded, to, usize::MAX / 2);
    let mut spans = prefix.spans;
    for span in middle.spans {
        spans.push(Span::styled(
            span.content,
            span.style.add_modifier(Modifier::REVERSED),
        ));
    }
    spans.extend(suffix.spans);
    Line::from(spans)
}

fn render_footer(
    state: &TraceViewerState,
    width: usize,
    theme: &Theme,
    surfaces: Option<&TraceViewerSurfaces>,
) -> Vec<Line<'static>> {
    let (muted_style, _) = chrome_styles(theme, surfaces);
    let (up_down, left_right) = if theme.unicode {
        ("↑↓", "←→")
    } else {
        ("^/v", "</>")
    };
    let hints = if state.panel_focus {
        format!("{up_down} scroll · tab cards · esc back")
    } else {
        format!(
            "{up_down} select · {left_right} expand · enter attrs · tab focus · [ ] traces · q close"
        )
    };
    let item_count = state.conversation_items.len();
    let position_text = if item_count == 0 {
        None
    } else {
        Some(format!("item {}/{}", state.selected_row + 1, item_count))
    };
    let notice_span = state
        .notice
        .as_ref()
        .map(|notice| theme.yellow(notice.clone()));

    let mut status_spans: Vec<Span<'static>> = Vec::new();
    if let Some(notice) = notice_span {
        status_spans.push(notice);
    }
    if let Some(position) = position_text {
        if !status_spans.is_empty() {
            status_spans.push(Span::styled(" · ", muted_style));
        }
        status_spans.push(Span::styled(position, muted_style));
    }

    let hints_line = Line::from(vec![Span::raw(" "), Span::styled(hints, muted_style)]);
    let status_line = if status_spans.is_empty() {
        Line::default()
    } else {
        let mut spans = vec![Span::raw(" ")];
        spans.extend(status_spans);
        Line::from(spans)
    };
    // A padding row separates the cards from the hints.
    vec![
        Line::default(),
        clip_visible(&hints_line, width),
        clip_visible(&status_line, width),
    ]
}

fn render_empty_state(
    options: &RenderTraceViewerOptions<'_>,
    theme: &Theme,
    body_rows: usize,
    muted_style: Style,
    primary_style: Style,
) -> Vec<Line<'static>> {
    let (first, second) = if options.tracing_disabled {
        (
            "Tracing is disabled (EVE_TRACES=off).",
            "Re-enable it and spans stream in live.",
        )
    } else {
        (
            "No local traces yet.",
            "Chat with your agent — spans stream in live.",
        )
    };
    let first_line = Line::from(vec![Span::styled(
        first,
        primary_style.patch(theme.colors.bold),
    )]);
    let second_line = Line::from(vec![Span::styled(second, muted_style)]);
    center(body_rows, vec![first_line, second_line])
}

/// Fills a `body_rows`-tall body, centering `lines` as a block within it.
///
/// eve's `center`.
fn center(body_rows: usize, lines: Vec<Line<'static>>) -> Vec<Line<'static>> {
    let mut rows = vec![Line::default(); body_rows];
    let top = (body_rows / 2).saturating_sub(1);
    for (index, line) in lines.into_iter().enumerate() {
        if top + index < body_rows {
            rows[top + index] = line;
        }
    }
    rows
}

/// Joins one conversation row to its drawer row. The single separating column carries no
/// divider: the blank gap already separates the two.
///
/// eve's `joinPanels`.
fn join_panels(
    left: &Line<'static>,
    left_width: usize,
    right: &Line<'static>,
    width: usize,
) -> Line<'static> {
    let right_width = width.saturating_sub(left_width).saturating_sub(1);
    let mut spans = fit_visible(left, left_width).spans;
    spans.push(Span::raw(" "));
    spans.extend(clip_visible(right, right_width).spans);
    Line::from(spans)
}

/// eve's `joinRight`.
fn join_right(left: Line<'static>, right: Line<'static>, width: usize) -> Line<'static> {
    if right.spans.is_empty() {
        return left;
    }
    let gap = width
        .saturating_sub(line_width(&left))
        .saturating_sub(line_width(&right))
        .max(1);
    let mut spans = left.spans;
    spans.push(Span::raw(" ".repeat(gap)));
    spans.extend(right.spans);
    Line::from(spans)
}

fn join_with_space(parts: Vec<Line<'static>>) -> Line<'static> {
    let mut spans = Vec::new();
    for (index, part) in parts.into_iter().enumerate() {
        if index > 0 {
            spans.push(Span::raw(" "));
        }
        spans.extend(part.spans);
    }
    Line::from(spans)
}

fn panel_width_for(width: usize) -> usize {
    if width < BODY_MIN_WIDTH + PANEL_MIN_WIDTH + 2 {
        return 0;
    }
    let scaled = (width as f64 * 0.42).floor() as usize;
    scaled
        .clamp(PANEL_MIN_WIDTH, PANEL_MAX_WIDTH)
        .min(width - BODY_MIN_WIDTH - 1)
}

fn duration_ms(start: u64, end: u64) -> f64 {
    let delta = i128::from(end) - i128::from(start);
    (delta as f64 / 1_000_000.0).max(0.0)
}

/// Formats a nanosecond timestamp as a local wall-clock `HH:MM:SS.mmm`.
///
/// eve's `clockTime`.
fn clock_time(nanoseconds: u64) -> String {
    let millis = (nanoseconds / 1_000_000) as i64;
    let datetime = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(millis)
        .unwrap_or_default()
        .with_timezone(&chrono::Local);
    datetime.format("%H:%M:%S%.3f").to_string()
}

/// Extracts short human-facing details from a span's structural attributes (turn id, step
/// index/attempt, action kind/name, model id) for one-line span labels. Raw values — callers
/// sanitize for their output surface.
///
/// eve's `describeLocalTraceSpan` (`tracing/local-trace-reader.ts`, outside this crate — ported
/// here as the one private helper that needs it).
fn describe_local_trace_span(span: &LocalTraceSpan) -> Vec<String> {
    let mut details = Vec::new();
    let turn_id = string_attribute(span, "agent.turn.id");
    let step_index = string_attribute(span, "agent.step.index");
    let attempt = string_attribute(span, "agent.step.attempt");
    let action_kind = string_attribute(span, "agent.action.kind");
    let action_name = string_attribute(span, "agent.action.name");
    let model = string_attribute(span, "agent.model.id")
        .or_else(|| string_attribute(span, "gen_ai.request.model"));
    if is_agent_turn_span(span)
        && let Some(turn_id) = turn_id
    {
        details.push(turn_id.to_string());
    }
    if span.name == "agent.step"
        && let Some(step_index) = step_index
    {
        details.push(match attempt {
            Some(attempt) => format!("step {step_index}, attempt {attempt}"),
            None => format!("step {step_index}"),
        });
    }
    if span.name == "agent.action"
        && let Some(action_name) = action_name
    {
        details.push(format!(
            "{}: {action_name}",
            action_kind.unwrap_or("action")
        ));
    }
    if let Some(model) = model
        && span.name.contains("do")
    {
        details.push(format!("model {model}"));
    }
    details
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::{CreateThemeOptions, create_theme};
    use crate::trace_store::LocalTraceSpanEvent;
    use crate::trace_store::{LocalTrace, TraceStoreEntry};
    use crate::traces::trace_surfaces::derive_trace_viewer_surfaces;
    use crate::traces::trace_viewer_state::{
        TextSelectionPoint, apply_loaded_trace, apply_trace_list, create_trace_viewer_state,
    };
    use std::collections::BTreeMap;

    const BASE_NS: u64 = 1_700_000_000_000_000_000;

    fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn span_status(
        span_id: &str,
        name: &str,
        start_ms: u64,
        end_ms: u64,
        parent_span_id: Option<&str>,
        attributes: BTreeMap<String, String>,
        status_code: u8,
    ) -> LocalTraceSpan {
        LocalTraceSpan {
            attributes,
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

    fn span(
        span_id: &str,
        name: &str,
        start_ms: u64,
        end_ms: u64,
        parent_span_id: Option<&str>,
        attributes: BTreeMap<String, String>,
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

    fn conversation_spans() -> Vec<LocalTraceSpan> {
        let turn_id = "a".repeat(16);
        let turn = span(
            &turn_id,
            "agent.turn",
            0,
            0,
            None,
            attrs(&[("agent.turn.id", "turn_0")]),
        );
        let delivery = span(
            &"0".repeat(16),
            "agent.channel.delivery",
            0,
            0,
            None,
            attrs(&[
                ("agent.channel.delivery.input", r#"{"message":"hi"}"#),
                ("agent.turn.id", "turn_0"),
            ]),
        );
        let step_id = "b".repeat(16);
        let step = span(
            &step_id,
            "agent.step",
            10,
            5000,
            Some(&turn_id),
            BTreeMap::new(),
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            2000,
            Some(&step_id),
            attrs(&[
                ("gen_ai.request.model", "gpt-5"),
                ("agent.usage.input_tokens", "1234"),
                ("gen_ai.input.messages", &messages),
                ("ai.prompt.system", "You are a test assistant."),
                ("ai.response.text", "reply"),
            ]),
        );
        let action = span(
            &"d".repeat(16),
            "agent.action",
            2100,
            2400,
            Some(&turn_id),
            attrs(&[
                ("agent.action.name", "get_weather"),
                ("gen_ai.tool.call.arguments", r#"{"city":"sf"}"#),
            ]),
        );
        vec![turn, delivery, step, model, action]
    }

    fn viewer_state(spans: Vec<LocalTraceSpan>) -> TraceViewerState {
        let trace_id = "t".repeat(32);
        let end_time_ns = spans.iter().map(|s| s.end_time_ns).max().unwrap_or(0);
        let start_time_ns = spans.iter().map(|s| s.start_time_ns).min().unwrap_or(0);
        let trace = LocalTrace {
            agent_name: Some("weather".to_string()),
            end_time_ns,
            conversation_id: Some("session-123".to_string()),
            conversation_ids: vec!["session-123".to_string()],
            spans,
            start_time_ns,
            trace_id: trace_id.clone(),
        };
        let state = apply_trace_list(
            create_trace_viewer_state(),
            vec![TraceStoreEntry {
                trace_id,
                last_activity_ms: 0,
            }],
            None,
        );
        apply_loaded_trace(state, Some(trace))
    }

    fn line_text(line: &Line<'_>) -> String {
        line.spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect()
    }

    fn render(
        state: &TraceViewerState,
        theme: &Theme,
        width: usize,
        height: usize,
    ) -> TraceViewerFrame {
        render_trace_viewer(
            state,
            &RenderTraceViewerOptions {
                width,
                height,
                theme,
                active_window_end_ns: None,
                tracing_disabled: false,
                toast: None,
                surfaces: None,
            },
        )
    }

    fn clock_time_hms(nanoseconds: u64) -> String {
        clock_time(nanoseconds)[..8].to_string()
    }

    #[test]
    fn renders_the_header_with_identity_counts_and_position() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let frame = render(&state, &theme, 100, 30);
        let header = line_text(&frame.rows[1]);
        assert!(header.contains("traces"));
        assert!(header.contains("weather"));
        assert!(header.contains("conversation session-123"));
        assert!(header.contains(&clock_time_hms(BASE_NS)));
        assert!(header.contains("5 spans"));
        assert!(header.contains("[1/1]"));
    }

    #[test]
    fn renders_the_conversation_cards_selecting_the_first_card() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let frame = render(&state, &theme, 100, 30);
        let body: String = frame
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(body.contains("system"));
        assert!(body.contains("user"));
        assert!(body.contains("assistant"));
        assert!(body.contains("reply"));
        assert!(body.contains("get_weather"));
        let selected_rows = frame.rows.iter().filter(|row| {
            row.spans.iter().any(|span| {
                span.content.as_ref() == "▌" && span.style.fg == Some(ratatui::style::Color::White)
            })
        });
        assert!(selected_rows.count() > 0);
    }

    #[test]
    fn shows_the_copy_toast_as_a_floating_card_below_the_title() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let frame = render_trace_viewer(
            &state,
            &RenderTraceViewerOptions {
                width: 100,
                height: 30,
                theme: &theme,
                active_window_end_ns: None,
                tracing_disabled: false,
                toast: Some("Copied to clipboard"),
                surfaces: None,
            },
        );
        assert!(line_text(&frame.rows[3]).contains("▌  Copied to clipboard"));
        assert!(!line_text(&frame.rows[1]).contains("Copied"));
    }

    #[test]
    fn paints_an_active_drag_selection_in_reverse_video() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let mut state = viewer_state(conversation_spans());
        state.text_selection = Some(TextSelectionRange {
            anchor: TextSelectionPoint { line: 1, column: 2 },
            head: TextSelectionPoint {
                line: 2,
                column: 10,
            },
            dragging: true,
            region: TextSelectionRegion::Conversation,
        });
        let frame = render(&state, &theme, 100, 30);
        let highlighted = frame
            .rows
            .iter()
            .filter(|row| {
                row.spans
                    .iter()
                    .any(|span| span.style.add_modifier.contains(Modifier::REVERSED))
            })
            .count();
        assert_eq!(highlighted, 2);
    }

    #[test]
    fn extracts_the_dragged_text_from_the_rendered_conversation() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let selection = TextSelectionRange {
            anchor: TextSelectionPoint { line: 1, column: 0 },
            head: TextSelectionPoint {
                line: 1,
                column: 40,
            },
            dragging: true,
            region: TextSelectionRegion::Conversation,
        };
        let text = conversation_selection_text(&state, 100, &theme, &selection, None);
        assert!(text.contains("system"));
        let multi = conversation_selection_text(
            &state,
            100,
            &theme,
            &TextSelectionRange {
                anchor: TextSelectionPoint { line: 1, column: 0 },
                head: TextSelectionPoint {
                    line: 5,
                    column: 99,
                },
                dragging: true,
                region: TextSelectionRegion::Conversation,
            },
            None,
        );
        assert_eq!(multi.split('\n').count(), 5);
    }

    #[test]
    fn paints_a_drawer_drag_selection_on_the_panel_not_the_cards() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let mut state = viewer_state(conversation_spans());
        state.panel_open = true;
        state.text_selection = Some(TextSelectionRange {
            anchor: TextSelectionPoint { line: 1, column: 0 },
            head: TextSelectionPoint {
                line: 3,
                column: 10,
            },
            dragging: true,
            region: TextSelectionRegion::Panel,
        });
        let frame = render(&state, &theme, 100, 30);
        let highlighted: Vec<&Line<'static>> = frame
            .rows
            .iter()
            .filter(|row| {
                row.spans
                    .iter()
                    .any(|span| span.style.add_modifier.contains(Modifier::REVERSED))
            })
            .collect();
        assert_eq!(highlighted.len(), 3);
        for row in highlighted {
            let before_width: usize = row
                .spans
                .iter()
                .take_while(|span| !span.style.add_modifier.contains(Modifier::REVERSED))
                .map(|span| visible_length(span.content.as_ref()))
                .sum();
            assert!(before_width >= frame.content_width);
        }
    }

    #[test]
    fn extracts_the_dragged_text_from_the_details_drawer() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let mut state = viewer_state(conversation_spans());
        state.panel_open = true;
        let text = panel_selection_text(
            &state,
            100,
            &theme,
            &TextSelectionRange {
                anchor: TextSelectionPoint { line: 1, column: 0 },
                head: TextSelectionPoint {
                    line: 2,
                    column: 40,
                },
                dragging: true,
                region: TextSelectionRegion::Panel,
            },
        );
        assert!(text.contains("ai.streamText.doStream"));
        assert_eq!(text.split('\n').count(), 2);
    }

    #[test]
    fn marks_error_cards_and_shows_the_error_status_in_the_detail_panel() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let turn_id = "a".repeat(16);
        let turn = span(&turn_id, "agent.turn", 0, 0, None, BTreeMap::new());
        let step_id = "b".repeat(16);
        let step = span(
            &step_id,
            "agent.step",
            10,
            300,
            Some(&turn_id),
            BTreeMap::new(),
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"c".repeat(16),
            "ai.streamText.doStream",
            20,
            100,
            Some(&step_id),
            attrs(&[
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", "reply"),
                ("agent.usage.input_tokens", "10"),
            ]),
        );
        let delivery = span(
            &"0".repeat(16),
            "agent.channel.delivery",
            0,
            0,
            None,
            attrs(&[("agent.channel.delivery.input", r#"{"message":"hi"}"#)]),
        );
        let action = span_status(
            &"d".repeat(16),
            "agent.action",
            110,
            200,
            Some(&turn_id),
            attrs(&[("agent.action.name", "explode")]),
            2,
        );
        let mut state = viewer_state(vec![turn, delivery, step, model, action]);
        state.panel_open = true;
        state.selected_row = 2;
        let frame = render(&state, &theme, 100, 30);
        let body: String = frame
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(body.contains("explode"));
        assert!(frame.rows.iter().any(|row| {
            row.spans.iter().any(|span| {
                span.content.as_ref() == theme.glyph.error
                    && span.style.fg == Some(ratatui::style::Color::Red)
            })
        }));
    }

    #[test]
    fn opens_the_details_drawer_with_the_selected_cards_attributes() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let mut state = viewer_state(conversation_spans());
        state.panel_open = true;
        state.selected_row = 2;
        let frame = render(&state, &theme, 100, 30);
        let body: String = frame
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(body.contains("gen_ai.request.model gpt-5"));
        assert!(body.contains("agent.usage.input_tokens 1234"));
        assert!(frame.panel_total_rows > 3);
    }

    #[test]
    fn skips_payload_keys_in_the_drawer() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let mut state = viewer_state(conversation_spans());
        state.panel_open = true;
        state.selected_row = 2;
        let frame = render(&state, &theme, 100, 30);
        let body: String = frame
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!body.contains("gen_ai.input.messages"));
        assert!(!body.contains("ai.response.text value"));
        assert!(body.contains("agent.usage.input_tokens 1234"));
    }

    #[test]
    fn scrolls_the_drawer_by_slicing_detail_lines_with_panel_scroll() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let attributes: BTreeMap<String, String> = (0..30)
            .map(|index| (format!("key.{index}"), format!("value-{index}")))
            .collect();
        let turn_id = "a".repeat(16);
        let turn = span(&turn_id, "agent.turn", 0, 0, None, BTreeMap::new());
        let action = span(
            &"d".repeat(16),
            "agent.action",
            100,
            200,
            Some(&turn_id),
            attributes,
        );
        let mut state = viewer_state(vec![turn, action]);
        state.panel_open = true;
        state.selected_row = 0;
        state.panel_scroll = 15;
        let frame = render(&state, &theme, 100, 30);
        let body: String = frame
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(body.contains("key.15 value-15"));
        assert!(!body.contains("key.0 value-0"));
    }

    #[test]
    fn renders_the_empty_state_and_the_disabled_copy() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let empty = create_trace_viewer_state();
        let frame = render(&empty, &theme, 100, 30);
        let body: String = frame
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(body.contains("No local traces yet."));
        let disabled = render_trace_viewer(
            &empty,
            &RenderTraceViewerOptions {
                width: 100,
                height: 30,
                theme: &theme,
                active_window_end_ns: None,
                tracing_disabled: true,
                toast: None,
                surfaces: None,
            },
        );
        let disabled_body: String = disabled
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(disabled_body.contains("EVE_TRACES=off"));
    }

    #[test]
    fn shows_the_footer_hints_and_the_card_position() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let frame = render(&state, &theme, 100, 30);
        let footer: String = frame.rows[frame.rows.len() - 2..]
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(footer.contains("select"));
        assert!(footer.contains("expand"));
        assert!(footer.contains("q close"));
        assert!(footer.contains("item 1/"));
    }

    #[test]
    fn never_emits_rows_wider_than_the_terminal() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        for width in [40, 60, 80, 120] {
            let mut state = viewer_state(conversation_spans());
            state.panel_open = true;
            let frame = render(&state, &theme, width, 24);
            for row in &frame.rows {
                assert!(visible_length(&line_text(row)) <= width);
            }
        }
    }

    #[test]
    fn never_emits_a_raw_newline_inside_a_frame_row() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let turn_id = "a".repeat(16);
        let turn = span(&turn_id, "agent.turn", 0, 0, None, BTreeMap::new());
        let selected = span(
            &"f".repeat(16),
            "agent.action",
            100,
            200,
            Some(&turn_id),
            attrs(&[
                ("agent.action.name", "load_skill"),
                (
                    "gen_ai.tool.call.result",
                    "When the user asks about weather, call the tool.\n",
                ),
            ]),
        );
        let mut state = viewer_state(vec![turn, selected]);
        state.panel_open = true;
        let frame = render(&state, &theme, 100, 24);
        for row in &frame.rows {
            let text = line_text(row);
            assert!(!text.contains('\n'));
            assert!(!text.contains('\r'));
        }
        let body: String = frame
            .rows
            .iter()
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(body.contains("call the"));
    }

    #[test]
    fn reports_viewport_metrics_for_key_handling() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let frame = render(&state, &theme, 100, 30);
        assert_eq!(frame.timeline_viewport_rows, 24);
        assert_eq!(frame.panel_viewport_rows, 24);
        assert_eq!(frame.panel_total_rows, 0);
    }

    #[test]
    fn renders_on_the_terminals_own_background_no_truecolor_surfaces() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let frame = render(&state, &theme, 100, 30);
        for row in &frame.rows {
            assert!(!row.spans.iter().any(|span| span.style.bg.is_some()));
            assert!(visible_length(&line_text(row)) <= 100);
        }
        let plain_theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let plain = render(&state, &plain_theme, 100, 30);
        for row in &plain.rows {
            for span in &row.spans {
                assert_eq!(span.style, Style::default());
            }
        }
    }

    #[test]
    fn paints_card_bands_and_a_surfaced_toast_when_the_background_is_known() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let state = viewer_state(conversation_spans());
        let surfaces =
            derive_trace_viewer_surfaces(crate::terminal_background::RgbColor { r: 0, g: 0, b: 0 });
        let frame = render_trace_viewer(
            &state,
            &RenderTraceViewerOptions {
                width: 100,
                height: 30,
                theme: &theme,
                active_window_end_ns: None,
                tracing_disabled: false,
                toast: Some("Copied to clipboard"),
                surfaces: Some(&surfaces),
            },
        );
        assert!(frame.rows.iter().any(|row| {
            row.spans
                .iter()
                .any(|s| s.style.bg == Some(ratatui::style::Color::Rgb(22, 22, 22)))
        }));
        assert!(frame.rows.iter().any(|row| {
            row.spans
                .iter()
                .any(|s| s.style.bg == Some(ratatui::style::Color::Rgb(36, 36, 36)))
        }));
        assert!(
            frame.rows[3]
                .spans
                .iter()
                .any(|s| s.style.bg == Some(ratatui::style::Color::Rgb(36, 36, 36)))
        );
        assert!(line_text(&frame.rows[3]).contains("▌  Copied to clipboard"));
        for row in &frame.rows {
            assert!(visible_length(&line_text(row)) <= 100);
        }
        let light_surfaces = derive_trace_viewer_surfaces(crate::terminal_background::RgbColor {
            r: 255,
            g: 255,
            b: 255,
        });
        let light_frame = render_trace_viewer(
            &state,
            &RenderTraceViewerOptions {
                width: 100,
                height: 30,
                theme: &theme,
                active_window_end_ns: None,
                tracing_disabled: false,
                toast: Some("Copied to clipboard"),
                surfaces: Some(&light_surfaces),
            },
        );
        assert!(
            light_frame.rows[3]
                .spans
                .iter()
                .any(|s| s.content.as_ref() == "  Copied to clipboard  "
                    && s.style.fg == Some(ratatui::style::Color::Rgb(0, 0, 0)))
        );
    }

    #[test]
    fn anchors_the_chrome_to_the_probed_background() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let light = derive_trace_viewer_surfaces(crate::terminal_background::RgbColor {
            r: 255,
            g: 255,
            b: 255,
        });
        let mut state = viewer_state(conversation_spans());
        state.panel_open = true;
        state.selected_row = 2;
        let frame = render_trace_viewer(
            &state,
            &RenderTraceViewerOptions {
                width: 100,
                height: 30,
                theme: &theme,
                active_window_end_ns: None,
                tracing_disabled: false,
                toast: None,
                surfaces: Some(&light),
            },
        );
        assert!(
            frame.rows[1]
                .spans
                .iter()
                .any(|s| s.content.as_ref().contains("traces")
                    && s.style.fg == Some(ratatui::style::Color::Rgb(0, 0, 0)))
        );
        let footer = &frame.rows[frame.rows.len() - 2];
        assert!(
            footer
                .spans
                .iter()
                .any(|s| s.style.fg == Some(ratatui::style::Color::Rgb(115, 115, 115)))
        );
        assert!(line_text(footer).contains("q close"));
        assert!(frame.rows.iter().any(|row| {
            row.spans.iter().any(|s| {
                s.content.as_ref() == "ai.streamText.doStream"
                    && s.style.fg == Some(ratatui::style::Color::Rgb(0, 0, 0))
            })
        }));
        assert!(frame.rows.iter().any(|row| {
            row.spans.iter().any(|s| {
                s.content.as_ref() == "status    "
                    && s.style.fg == Some(ratatui::style::Color::Rgb(115, 115, 115))
            })
        }));
        let plain = render(&state, &theme, 100, 30);
        assert!(!plain.rows.iter().any(|row| {
            row.spans
                .iter()
                .any(|s| matches!(s.style.fg, Some(ratatui::style::Color::Rgb(..))))
        }));
    }

    #[test]
    fn renders_facts_and_a_sorted_attributes_table() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let detail = render_span_detail(
            &span(
                &"f".repeat(16),
                "agent.action",
                100,
                200,
                Some(&"b".repeat(16)),
                attrs(&[("z.key", "last"), ("a.key", "first")]),
            ),
            40,
            &theme,
            None,
        );
        let text: String = detail.iter().map(line_text).collect::<Vec<_>>().join("\n");
        assert!(text.contains("agent.action"));
        assert!(text.contains("status"));
        assert!(text.contains("ok"));
        assert!(text.contains("duration"));
        assert!(text.contains("parent"));
        assert!(text.find("a.key first").unwrap() < text.find("z.key last").unwrap());
    }

    #[test]
    fn wraps_long_values_to_the_panel_width() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let detail = render_span_detail(
            &span(
                &"f".repeat(16),
                "span",
                100,
                200,
                None,
                attrs(&[("long.value", &"x".repeat(200))]),
            ),
            30,
            &theme,
            None,
        );
        for line in &detail {
            assert!(visible_length(&line_text(line)) <= 30);
        }
        assert!(detail.len() > 8);
    }
}
