//! Port of eve's `cli/dev/tui/tool-rows.ts`.
//!
//! Renders a tool block's terminal rows: the indented header (status glyph, verb-bold title,
//! summarized args), the `│`-railed detail region — aggregated batch items or a write's diffed
//! content — closed by a `└` corner, and the settled result line. Split from `blocks.rs` so the
//! block model and its per-kind renderers stay separable concerns.
//!
//! eve returns `string[]` (rows of already-colored ANSI text); this module returns
//! `Vec<Line<'static>>`, one [`Line`] per visual row, built from styled [`Span`]s via
//! [`crate::theme::Theme`].
//!
//! Depends on `crate::blocks` (eve's `blocks.ts`) for [`DisplayBlock`], [`RenderBlockContext`],
//! [`ToolGroupItem`] and [`ToolStatus`], and on `crate::line_diff` for `ToolDetailLine` /
//! `ToolDetailLineKind`, both owned elsewhere in this workspace. `DisplayBlock` dereferences to
//! `Block`, so every field this module reads off a `&DisplayBlock` (`title`, `status`,
//! `subtitle`, `detail_lines`, `expanded`, `result`, …) is really a `Block` field reached through
//! `Deref`. Optional booleans (`expanded?: boolean`, `keepDetailWhenDone?: boolean`) stay
//! `Option<bool>` there, so a three-state `undefined`/`false`/`true` field compares the same way
//! eve does (`=== true`, `!== true`) instead of collapsing `undefined` and `false` together.
//!
//! `cli/dev/tui/blocks.test.ts`'s `renderTool`-exercising cases port below, end-to-end through
//! [`render_tool`], name-matched to their eve titles: "summarizes a completed tool with a result
//! line", "swaps in the past-tense title once the call settles", "bolds only the leading verb of
//! a tool header", "shows the shared square pulse while a tool runs", "renders a coalesced tool
//! presentation as a railed item region", "caps a coalesced batch's item list behind an elision
//! line", "renders a coalesced failed batch as an aligned per-item summary table", "keeps a
//! write's railed content visible after the call settles", "renders a write diff with
//! marker-aligned added and removed rows", and "drops non-write detail once the call settles".

use ratatui::text::{Line, Span};

use crate::blocks::{DisplayBlock, RenderBlockContext, ToolGroupItem, ToolStatus};
use crate::line_diff::{ToolDetailLine, ToolDetailLineKind};
use crate::rail::elision_text;
use crate::terminal_text::{clip_visible, visible_length, wrap_visible_line};
use crate::theme::Theme;
use crate::tool_format;

/// An aggregated tool row lists at most this many member items; the rest collapse into a single
/// `… (N more)` line above the closing corner. eve's `maxVisibleToolGroupItems`.
pub const MAX_VISIBLE_TOOL_GROUP_ITEMS: usize = 5;

/// A write's visible content is windowed to this many rail rows. eve's (private)
/// `maxVisibleToolDetailLines`.
const MAX_VISIBLE_TOOL_DETAIL_LINES: usize = 10;

/// Which themed color a settled call's icon/result line renders in (eve's inline `accent:
/// (text: string) => string`, captured here as a small enum instead of a boxed closure).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Accent {
    Gray,
    Red,
    Yellow,
}

impl Accent {
    fn apply(self, theme: &Theme, text: String) -> Span<'static> {
        match self {
            Self::Gray => theme.gray(text),
            Self::Red => theme.red(text),
            Self::Yellow => theme.yellow(text),
        }
    }
}

/// Renders a tool block's rows for the transcript. eve's `renderTool`.
#[must_use]
pub fn render_tool(
    block: &DisplayBlock,
    width: usize,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    // Top-level tool rows sit one extra level in so their marks start at the prose text column
    // (the character after the `│`/`▲` gutter). Nested subagent rows keep the tighter lead
    // inside their section's rail.
    if block.depth.unwrap_or(0) == 0 {
        // One cell here plus the row's own one-cell indent lands the mark at the shared tool
        // column.
        render_tool_rows(block, width.saturating_sub(1), theme, context)
            .into_iter()
            .map(indent_one_cell)
            .collect()
    } else {
        render_tool_rows(block, width, theme, context)
    }
}

fn indent_one_cell(line: Line<'static>) -> Line<'static> {
    let mut spans = Vec::with_capacity(line.spans.len() + 1);
    spans.push(Span::raw(" "));
    spans.extend(line.spans);
    Line::from(spans)
}

fn render_tool_rows(
    block: &DisplayBlock,
    width: usize,
    theme: &Theme,
    context: &RenderBlockContext<'_>,
) -> Vec<Line<'static>> {
    let status = block.status.unwrap_or(ToolStatus::Running);
    let (icon, accent) = tool_glyph(status, theme, context.activity_pulse);
    let name = if block.status == Some(ToolStatus::Done)
        && let Some(done_title) = &block.done_title
    {
        done_title.clone()
    } else {
        block.title.clone().unwrap_or_else(|| "tool".to_string())
    };

    // The header is indented one cell so its glyph shares a column with the `│`/`└` rail
    // beneath it.
    let header_width = (width as isize - 3).max(0) as usize;
    let name_plain = clip_plain(&name, header_width);
    let mut header_spans: Vec<Span<'static>> = vec![Span::raw(" "), icon, Span::raw(" ")];
    header_spans.extend(bold_leading_word(&name_plain, theme));

    let args_budget = header_width as isize - visible_length(&name_plain) as isize - 2;
    let args = block.subtitle.clone().unwrap_or_default();
    if !args.is_empty() && args_budget >= 6 {
        header_spans.push(Span::raw("  "));
        header_spans.push(theme.gray(tool_format::truncate(&args, args_budget as usize)));
    }

    let mut rows = vec![Line::from(header_spans)];

    // Detail region: `│`-railed rows closed by a `└` corner. Group items and write bodies share
    // the rail so every accumulating tool reads the same.
    let mut rail_rows: Vec<Line<'static>> = Vec::new();
    if let Some(items) = &block.tool_group_items {
        rail_rows.extend(tool_group_item_rows(items, width, theme));
    } else if block.expanded != Some(true) && show_tool_detail(block) {
        let lines = block.detail_lines.as_deref().unwrap_or(&[]);
        rail_rows.extend(detail_line_rows(lines, width, theme));
    }
    if !rail_rows.is_empty() {
        rows.extend(rail_rows);
        rows.push(Line::from(vec![
            Span::raw(" "),
            theme.dim(theme.glyph.corner.to_string()),
        ]));
    }

    if block.expanded == Some(true) {
        rows.extend(render_tool_expanded(block, width, theme));
    } else if block.status == Some(ToolStatus::Done)
        && block
            .result
            .as_deref()
            .is_some_and(|result| !result.is_empty())
    {
        let result = block.result.as_deref().unwrap_or_default();
        rows.push(result_line(theme.glyph.arrow, result, width, theme, accent));
    } else if block.status == Some(ToolStatus::Error) && block.result.is_some() {
        // The failure summary hangs on a corner aligned under the title text, reading as the
        // call's closing line rather than a returned value.
        rows.push(error_detail_line(
            block.result.as_deref().unwrap_or_default(),
            width,
            theme,
        ));
    } else if block.status == Some(ToolStatus::Denied) {
        rows.push(result_line(
            theme.glyph.arrow,
            "denied",
            width,
            theme,
            Accent::Yellow,
        ));
    }

    rows
}

/// Only the verb carries the header's weight: `Ran find /workspace …` reads as a bold action
/// with its argument dimmed behind it, not one long banner. eve's `boldLeadingWord`.
fn bold_leading_word(text: &str, theme: &Theme) -> Vec<Span<'static>> {
    match text.find(' ') {
        None => vec![theme.bold(text.to_string())],
        Some(split) => vec![
            theme.bold(text[..split].to_string()),
            theme.dim(text[split..].to_string()),
        ],
    }
}

/// Detail stays up while the call runs; after settling only writes keep it. eve's
/// `showToolDetail`.
fn show_tool_detail(block: &DisplayBlock) -> bool {
    let Some(lines) = block.detail_lines.as_ref() else {
        return false;
    };
    if lines.is_empty() {
        return false;
    }
    let status = block.status.unwrap_or(ToolStatus::Running);
    if matches!(status, ToolStatus::Running | ToolStatus::Approval) {
        return true;
    }
    block.keep_detail_when_done == Some(true)
}

fn rail_row(body: Vec<Span<'static>>, theme: &Theme) -> Line<'static> {
    let mut spans = vec![
        Span::raw(" "),
        theme.dim(theme.glyph.rule.to_string()),
        Span::raw(" "),
    ];
    spans.extend(body);
    Line::from(spans)
}

fn elision_row(hidden: usize, theme: &Theme) -> Line<'static> {
    rail_row(vec![elision_text(hidden, theme)], theme)
}

fn tool_group_item_rows(
    items: &[ToolGroupItem],
    width: usize,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let visible_count = items.len().min(MAX_VISIBLE_TOOL_GROUP_ITEMS);
    let visible = &items[..visible_count];
    let hidden = items.len() - visible_count;
    let mut rows = item_rows(visible, width, theme);
    if hidden > 0 {
        rows.push(elision_row(hidden, theme));
    }
    rows
}

fn detail_line_rows(lines: &[ToolDetailLine], width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let visible_count = lines.len().min(MAX_VISIBLE_TOOL_DETAIL_LINES);
    let visible = &lines[..visible_count];
    let hidden = lines.len() - visible_count;
    // A region with changes gets a marker column so `+`/`-` rows and their context stay
    // aligned; plain content keeps the tighter rail.
    let has_diff = visible.iter().any(|line| {
        matches!(
            line.kind,
            Some(ToolDetailLineKind::Added) | Some(ToolDetailLineKind::Removed)
        )
    });
    let budget = (width as isize - if has_diff { 5 } else { 4 }).max(1) as usize;

    // Content lines clip rather than wrap: file bodies read best one row per logical line, and
    // the window cap already bounds the region's height.
    let mut rows: Vec<Line<'static>> = visible
        .iter()
        .map(|line| match line.kind {
            Some(ToolDetailLineKind::Gap) => {
                rail_row(vec![theme.dim(theme.glyph.ellipsis.to_string())], theme)
            }
            Some(ToolDetailLineKind::Added) => {
                let text = clip_plain(&line.text, budget);
                Line::from(vec![
                    Span::raw(" "),
                    theme.dim(theme.glyph.rule.to_string()),
                    theme.green("+".to_string()),
                    Span::raw(" "),
                    theme.green(text),
                ])
            }
            Some(ToolDetailLineKind::Removed) => {
                let text = clip_plain(&line.text, budget);
                Line::from(vec![
                    Span::raw(" "),
                    theme.dim(theme.glyph.rule.to_string()),
                    theme.red("-".to_string()),
                    Span::raw(" "),
                    theme.red(text),
                ])
            }
            None => {
                let text = clip_plain(&line.text, budget);
                if has_diff {
                    Line::from(vec![
                        Span::raw(" "),
                        theme.dim(theme.glyph.rule.to_string()),
                        Span::raw("  "),
                        theme.gray(text),
                    ])
                } else {
                    rail_row(vec![theme.gray(text)], theme)
                }
            }
        })
        .collect();
    if hidden > 0 {
        rows.push(elision_row(hidden, theme));
    }
    rows
}

fn item_rows(items: &[ToolGroupItem], width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let budget = (width as isize - 4).max(1) as usize;
    let has_results = items.iter().any(|item| {
        item.result
            .as_deref()
            .is_some_and(|result| !result.is_empty())
    });
    if !has_results {
        return items
            .iter()
            .map(|item| {
                rail_row(
                    vec![theme.gray(tool_format::truncate(&item.text, budget))],
                    theme,
                )
            })
            .collect();
    }

    // Failure summaries align into one column so a mixed batch scans like a table; long items
    // yield to keep at least a short summary visible.
    let max_text_len = items
        .iter()
        .map(|item| visible_length(&item.text) as isize)
        .max()
        .unwrap_or(0);
    let text_column = max_text_len.min((budget as isize - 9).max(8)).max(0) as usize;
    let result_budget = (budget as isize - text_column as isize - 1).max(8) as usize;

    items
        .iter()
        .map(|item| {
            let text = tool_format::truncate(&item.text, text_column);
            match item.result.as_deref() {
                Some(result) if !result.is_empty() => {
                    let pad_len = text_column.saturating_sub(visible_length(&text));
                    let padded = format!("{text}{}", " ".repeat(pad_len));
                    rail_row(
                        vec![
                            theme.gray(padded),
                            Span::raw(" "),
                            theme.red(tool_format::truncate(result, result_budget)),
                        ],
                        theme,
                    )
                }
                _ => rail_row(vec![theme.gray(text)], theme),
            }
        })
        .collect()
}

fn render_tool_expanded(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let mut rows: Vec<Line<'static>> = Vec::new();
    let wrap_width = (width as isize - 4).max(1) as usize;

    let mut push = |label: &str,
                    value: Option<&adam_protocol::json::JsonValue>,
                    color: fn(&Theme, String) -> Span<'static>| {
        let Some(value) = value else {
            return;
        };
        rows.push(Line::from(vec![
            Span::raw("  "),
            theme.dim(label.to_string()),
        ]));
        let pretty = tool_format::format_value_pretty(value);
        for raw in pretty.split('\n') {
            let raw_line = Line::from(raw.to_string());
            for wrapped in wrap_visible_line(&raw_line, wrap_width) {
                let text = line_plain_text(&wrapped);
                rows.push(Line::from(vec![Span::raw("    "), color(theme, text)]));
            }
        }
    };

    push("input", block.tool_input.as_ref(), |theme, text| {
        theme.gray(text)
    });
    if block.status == Some(ToolStatus::Error) && block.result.is_some() {
        let result_value = block
            .result
            .clone()
            .map(adam_protocol::json::JsonValue::String);
        push("error", result_value.as_ref(), |theme, text| {
            theme.red(text)
        });
    } else {
        push("output", block.tool_output.as_ref(), |theme, text| {
            theme.gray(text)
        });
    }

    rows
}

fn result_line(
    marker: &str,
    text: &str,
    width: usize,
    theme: &Theme,
    accent: Accent,
) -> Line<'static> {
    let budget = (width as isize - 4).max(0) as usize;
    Line::from(vec![
        Span::raw("  "),
        theme.dim(marker.to_string()),
        Span::raw(" "),
        accent.apply(theme, tool_format::truncate(text, budget)),
    ])
}

fn error_detail_line(text: &str, width: usize, theme: &Theme) -> Line<'static> {
    let budget = (width as isize - 5).max(0) as usize;
    Line::from(vec![
        Span::raw("   "),
        theme.dim(theme.glyph.corner.to_string()),
        Span::raw(" "),
        theme.red(tool_format::truncate(text, budget)),
    ])
}

/// eve's `toolGlyph`. Takes the current activity-pulse glyph directly (rather than the whole
/// `RenderBlockContext`, which only the `running` branch needs) so this pure mapping is testable
/// without constructing the render context.
fn tool_glyph(status: ToolStatus, theme: &Theme, activity_pulse: &str) -> (Span<'static>, Accent) {
    match status {
        ToolStatus::Done => (theme.gray(theme.glyph.square.to_string()), Accent::Gray),
        ToolStatus::Error => (theme.red(theme.glyph.error.to_string()), Accent::Red),
        ToolStatus::Denied => (
            theme.yellow(theme.glyph.warning.to_string()),
            Accent::Yellow,
        ),
        ToolStatus::Approval => (
            theme.yellow(theme.glyph.question.to_string()),
            Accent::Yellow,
        ),
        ToolStatus::Running => (theme.yellow(activity_pulse.to_string()), Accent::Gray),
    }
}

/// Clips plain (unstyled) text to `width` visible columns, via the shared [`clip_visible`]
/// primitive rather than re-deriving grapheme-aware clipping.
fn clip_plain(text: &str, width: usize) -> String {
    line_plain_text(&clip_visible(&Line::from(text.to_string()), width))
}

fn line_plain_text(line: &Line<'_>) -> String {
    line.spans
        .iter()
        .map(|span| span.content.as_ref())
        .collect::<Vec<_>>()
        .concat()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blocks::{BlockKind, render_block_lines};
    use crate::theme::{CreateThemeOptions, create_theme};

    fn plain_theme() -> Theme {
        Theme::plain()
    }

    /// eve's default test theme: no ANSI color, but Unicode glyphs (`createTheme({ color: false,
    /// unicode: true })`) — distinct from [`plain_theme`], which is also ASCII.
    fn theme() -> Theme {
        create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    fn colored_theme() -> Theme {
        Theme::new()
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

    fn tool_block(configure: impl FnOnce(&mut DisplayBlock)) -> DisplayBlock {
        let mut block = DisplayBlock {
            kind: BlockKind::Tool,
            ..Default::default()
        };
        configure(&mut block);
        block
    }

    /// Renders through the top-level `render_block_lines` entry point (matching eve's `render`
    /// test helper), returning plain strings.
    fn render(block: &DisplayBlock, width: usize, theme: &Theme) -> Vec<String> {
        render_block_lines(block, width, theme, &ctx())
            .iter()
            .map(std::string::ToString::to_string)
            .collect()
    }

    #[test]
    fn bold_leading_word_splits_on_the_first_space() {
        let theme = plain_theme();
        let spans = bold_leading_word("Ran find /workspace --long", &theme);
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].content.as_ref(), "Ran");
        assert_eq!(spans[0].style, theme.colors.bold);
        assert_eq!(spans[1].content.as_ref(), " find /workspace --long");
        assert_eq!(spans[1].style, theme.colors.dim);
    }

    #[test]
    fn bold_leading_word_bolds_the_whole_text_without_a_space() {
        let theme = plain_theme();
        let spans = bold_leading_word("tool", &theme);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].content.as_ref(), "tool");
        assert_eq!(spans[0].style, theme.colors.bold);
    }

    #[test]
    fn clip_plain_truncates_to_the_visible_width() {
        assert_eq!(clip_plain("abcdefgh", 4), "abcd");
        assert_eq!(clip_plain("ab", 4), "ab");
    }

    #[test]
    fn tool_glyph_maps_every_status_to_its_icon_and_accent() {
        let theme = plain_theme();
        let (done_icon, done_accent) = tool_glyph(ToolStatus::Done, &theme, "*");
        assert_eq!(done_icon.content.as_ref(), theme.glyph.square);
        assert_eq!(done_accent, Accent::Gray);

        let (error_icon, error_accent) = tool_glyph(ToolStatus::Error, &theme, "*");
        assert_eq!(error_icon.content.as_ref(), theme.glyph.error);
        assert_eq!(error_accent, Accent::Red);

        let (denied_icon, denied_accent) = tool_glyph(ToolStatus::Denied, &theme, "*");
        assert_eq!(denied_icon.content.as_ref(), theme.glyph.warning);
        assert_eq!(denied_accent, Accent::Yellow);

        let (approval_icon, approval_accent) = tool_glyph(ToolStatus::Approval, &theme, "*");
        assert_eq!(approval_icon.content.as_ref(), theme.glyph.question);
        assert_eq!(approval_accent, Accent::Yellow);

        let (running_icon, running_accent) = tool_glyph(ToolStatus::Running, &theme, "*");
        assert_eq!(running_icon.content.as_ref(), "*");
        assert_eq!(running_accent, Accent::Gray);
    }

    #[test]
    fn item_rows_without_results_renders_a_single_gray_column() {
        let theme = plain_theme();
        let items = vec![
            ToolGroupItem {
                text: "a.ts".to_string(),
                result: None,
            },
            ToolGroupItem {
                text: "b.ts".to_string(),
                result: None,
            },
        ];
        let rows = item_rows(&items, 40, &theme);
        assert_eq!(rows.len(), 2);
        assert_eq!(line_plain_text(&rows[0]), " | a.ts");
        assert_eq!(line_plain_text(&rows[1]), " | b.ts");
    }

    #[test]
    fn item_rows_with_results_aligns_a_result_column() {
        let theme = plain_theme();
        let items = vec![
            ToolGroupItem {
                text: "a.ts".to_string(),
                result: Some("ok".to_string()),
            },
            ToolGroupItem {
                text: "bb.ts".to_string(),
                result: Some("permission denied".to_string()),
            },
        ];
        let rows = item_rows(&items, 40, &theme);
        assert_eq!(rows.len(), 2);
        // The shorter item's text is padded so both result columns line up.
        assert_eq!(line_plain_text(&rows[0]), " | a.ts  ok");
        assert_eq!(line_plain_text(&rows[1]), " | bb.ts permission denied");
    }

    #[test]
    fn tool_group_item_rows_elides_past_the_visible_cap() {
        let theme = plain_theme();
        let items: Vec<ToolGroupItem> = (0..8)
            .map(|index| ToolGroupItem {
                text: format!("item-{index}"),
                result: None,
            })
            .collect();
        let rows = tool_group_item_rows(&items, 40, &theme);
        assert_eq!(rows.len(), MAX_VISIBLE_TOOL_GROUP_ITEMS + 1);
        assert_eq!(
            line_plain_text(&rows[MAX_VISIBLE_TOOL_GROUP_ITEMS]),
            " | ... (3 more)"
        );
    }

    #[test]
    fn detail_line_rows_renders_plain_lines_without_a_marker_column() {
        let theme = plain_theme();
        let lines = vec![
            ToolDetailLine {
                text: "const a = 1;".to_string(),
                kind: None,
            },
            ToolDetailLine {
                text: "const b = 2;".to_string(),
                kind: None,
            },
        ];
        let rows = detail_line_rows(&lines, 40, &theme);
        assert_eq!(rows.len(), 2);
        assert_eq!(line_plain_text(&rows[0]), " | const a = 1;");
    }

    #[test]
    fn detail_line_rows_marks_added_and_removed_lines() {
        let theme = plain_theme();
        let lines = vec![
            ToolDetailLine {
                text: "old".to_string(),
                kind: Some(ToolDetailLineKind::Removed),
            },
            ToolDetailLine {
                text: "new".to_string(),
                kind: Some(ToolDetailLineKind::Added),
            },
            ToolDetailLine {
                text: String::new(),
                kind: Some(ToolDetailLineKind::Gap),
            },
        ];
        let rows = detail_line_rows(&lines, 40, &theme);
        // eve's `removed`/`added` rows keep the `│` rail glyph ahead of the `-`/`+` marker
        // (` ${rule}${marker} ${text}`), unlike a plain `railRow` — only the `gap` row (and
        // plain content, when the region has no diff) uses the bare `railRow` form.
        assert_eq!(line_plain_text(&rows[0]), " |- old");
        assert_eq!(line_plain_text(&rows[1]), " |+ new");
        assert_eq!(line_plain_text(&rows[2]), " | ...");
    }

    #[test]
    fn detail_line_rows_elides_past_the_visible_cap() {
        let theme = plain_theme();
        let lines: Vec<ToolDetailLine> = (0..12)
            .map(|index| ToolDetailLine {
                text: format!("line {index}"),
                kind: None,
            })
            .collect();
        let rows = detail_line_rows(&lines, 40, &theme);
        assert_eq!(rows.len(), MAX_VISIBLE_TOOL_DETAIL_LINES + 1);
        assert_eq!(
            line_plain_text(&rows[MAX_VISIBLE_TOOL_DETAIL_LINES]),
            " | ... (2 more)"
        );
    }

    #[test]
    fn result_line_dims_the_marker_and_accents_the_text() {
        let theme = plain_theme();
        let line = result_line("->", "73°F", 40, &theme, Accent::Gray);
        assert_eq!(line_plain_text(&line), "  -> 73°F");
    }

    #[test]
    fn error_detail_line_hangs_off_a_corner() {
        let theme = plain_theme();
        let line = error_detail_line("permission denied", 40, &theme);
        assert_eq!(line_plain_text(&line), "   ` permission denied");
    }

    /// eve's "summarizes a completed tool with a result line".
    #[test]
    fn summarizes_a_completed_tool_with_a_result_line() {
        let theme = theme();
        let block = tool_block(|b| {
            b.title = Some("get_weather".into());
            b.subtitle = Some("city=\"SF\"".into());
            b.status = Some(ToolStatus::Done);
            b.result = Some("73°F".into());
        });
        let lines = render(&block, 60, &theme);
        assert_eq!(lines[0], "  ▪ get_weather  city=\"SF\"");
        assert_eq!(lines[1], "   → 73°F");
    }

    /// eve's "bolds only the leading verb of a tool header", adapted to this crate's styled-span
    /// convention (see `keeps_per_item_status_markers_monochrome_in_a_mixed_command_result` in
    /// `blocks.rs`)
    /// instead of asserting literal ANSI escapes.
    #[test]
    fn bolds_only_the_leading_verb_of_a_tool_header() {
        let theme = colored_theme();
        let block = tool_block(|b| {
            b.title = Some("Ran find /workspace -maxdepth 3".into());
            b.status = Some(ToolStatus::Done);
        });
        let lines = render_block_lines(&block, 80, &theme, &ctx());
        let spans = &lines[0].spans;
        let verb = spans
            .iter()
            .find(|span| span.content.as_ref() == "Ran")
            .expect("bold verb span");
        assert_eq!(verb.style, theme.colors.bold);
        let argument = spans
            .iter()
            .find(|span| span.content.as_ref() == " find /workspace -maxdepth 3")
            .expect("dim argument span");
        assert_eq!(argument.style, theme.colors.dim);
    }

    /// eve's "shows the shared square pulse while a tool runs".
    #[test]
    fn shows_the_shared_square_pulse_while_a_tool_runs() {
        let theme = theme();
        let block = tool_block(|b| {
            b.title = Some("search".into());
            b.status = Some(ToolStatus::Running);
            b.live = Some(true);
        });
        let lines = render(&block, 60, &theme);
        assert_eq!(lines[0], "  ▪ search");
    }

    /// eve's "swaps in the past-tense title once the call settles".
    #[test]
    fn swaps_in_the_past_tense_title_once_the_call_settles() {
        let theme = theme();
        let running = tool_block(|b| {
            b.title = Some("Fetch https://one.example".into());
            b.done_title = Some("Fetched https://one.example".into());
            b.status = Some(ToolStatus::Running);
        });
        assert_eq!(
            render(&running, 60, &theme)[0],
            "  ▪ Fetch https://one.example"
        );

        let done = tool_block(|b| {
            b.title = Some("Fetch https://one.example".into());
            b.done_title = Some("Fetched https://one.example".into());
            b.status = Some(ToolStatus::Done);
        });
        assert_eq!(
            render(&done, 60, &theme),
            vec!["  ▪ Fetched https://one.example"]
        );
    }

    /// eve's "renders a coalesced tool presentation as a railed item region".
    #[test]
    fn renders_a_coalesced_tool_presentation_as_a_railed_item_region() {
        let theme = theme();
        let block = tool_block(|b| {
            b.title = Some("Fetch 2 URLs".into());
            b.status = Some(ToolStatus::Running);
            b.tool_group_items = Some(vec![
                ToolGroupItem {
                    text: "https://two.example".into(),
                    result: None,
                },
                ToolGroupItem {
                    text: "https://one.example".into(),
                    result: None,
                },
            ]);
        });
        assert_eq!(
            render(&block, 60, &theme),
            vec![
                "  ▪ Fetch 2 URLs",
                "  │ https://two.example",
                "  │ https://one.example",
                "  └",
            ]
        );
    }

    /// eve's "caps a coalesced batch's item list behind an elision line".
    #[test]
    fn caps_a_coalesced_batchs_item_list_behind_an_elision_line() {
        let theme = theme();
        let items: Vec<ToolGroupItem> = (1..=30)
            .map(|index| ToolGroupItem {
                text: format!("https://example.com/{index}"),
                result: None,
            })
            .collect();
        let block = tool_block(|b| {
            b.title = Some("Fetch 30 URLs".into());
            b.status = Some(ToolStatus::Running);
            b.tool_group_items = Some(items);
        });
        let lines = render(&block, 60, &theme);
        assert_eq!(lines.len(), 1 + MAX_VISIBLE_TOOL_GROUP_ITEMS + 2);
        assert_eq!(lines[1], "  │ https://example.com/1");
        assert_eq!(
            lines[MAX_VISIBLE_TOOL_GROUP_ITEMS],
            format!("  │ https://example.com/{MAX_VISIBLE_TOOL_GROUP_ITEMS}")
        );
        assert_eq!(lines[lines.len() - 2], "  │ … (25 more)");
        assert_eq!(lines[lines.len() - 1], "  └");
    }

    /// eve's "renders a coalesced failed batch as an aligned per-item summary table".
    #[test]
    fn renders_a_coalesced_failed_batch_as_an_aligned_per_item_summary_table() {
        let theme = theme();
        let block = tool_block(|b| {
            b.title = Some("Fetch 2 URLs".into());
            b.status = Some(ToolStatus::Error);
            b.tool_group_items = Some(vec![
                ToolGroupItem {
                    text: "https://one.example".into(),
                    result: Some("status 403".into()),
                },
                ToolGroupItem {
                    text: "https://two.example/nested".into(),
                    result: Some("status 429".into()),
                },
            ]);
        });
        assert_eq!(
            render(&block, 60, &theme),
            vec![
                "  ⨯ Fetch 2 URLs",
                "  │ https://one.example        status 403",
                "  │ https://two.example/nested status 429",
                "  └",
            ]
        );
    }

    /// eve's "keeps a write's railed content visible after the call settles".
    #[test]
    fn keeps_a_writes_railed_content_visible_after_the_call_settles() {
        let theme = theme();
        let block = tool_block(|b| {
            b.title = Some("Write ~/app/package.json".into());
            b.done_title = Some("Wrote ~/app/package.json".into());
            b.status = Some(ToolStatus::Done);
            b.detail_lines = Some(vec![
                ToolDetailLine {
                    text: "{".into(),
                    kind: None,
                },
                ToolDetailLine {
                    text: "  \"name\": \"app\"".into(),
                    kind: None,
                },
                ToolDetailLine {
                    text: "}".into(),
                    kind: None,
                },
            ]);
            b.keep_detail_when_done = Some(true);
        });
        assert_eq!(
            render(&block, 60, &theme),
            vec![
                "  ▪ Wrote ~/app/package.json",
                "  │ {",
                "  │   \"name\": \"app\"",
                "  │ }",
                "  └",
            ]
        );
    }

    /// eve's "renders a write diff with marker-aligned added and removed rows".
    #[test]
    fn renders_a_write_diff_with_marker_aligned_added_and_removed_rows() {
        let theme = theme();
        let block = tool_block(|b| {
            b.title = Some("Write ~/app/package.json".into());
            b.done_title = Some("Wrote ~/app/package.json".into());
            b.status = Some(ToolStatus::Done);
            b.detail_lines = Some(vec![
                ToolDetailLine {
                    text: "  \"dev\": \"eve dev\",".into(),
                    kind: None,
                },
                ToolDetailLine {
                    text: "  \"typecheck\": \"eve build && tsc\"".into(),
                    kind: Some(ToolDetailLineKind::Added),
                },
                ToolDetailLine {
                    text: "  \"zod\": \"^5.6.0\"".into(),
                    kind: Some(ToolDetailLineKind::Removed),
                },
                ToolDetailLine {
                    text: String::new(),
                    kind: Some(ToolDetailLineKind::Gap),
                },
                ToolDetailLine {
                    text: "  }".into(),
                    kind: None,
                },
            ]);
            b.keep_detail_when_done = Some(true);
        });
        assert_eq!(
            render(&block, 60, &theme),
            vec![
                "  ▪ Wrote ~/app/package.json",
                "  │    \"dev\": \"eve dev\",",
                "  │+   \"typecheck\": \"eve build && tsc\"",
                "  │-   \"zod\": \"^5.6.0\"",
                "  │ …",
                "  │    }",
                "  └",
            ]
        );
    }

    /// eve's "drops non-write detail once the call settles".
    #[test]
    fn drops_non_write_detail_once_the_call_settles() {
        let theme = theme();
        let block = tool_block(|b| {
            b.title = Some("Run pnpm test".into());
            b.done_title = Some("Ran pnpm test".into());
            b.status = Some(ToolStatus::Done);
            b.detail_lines = Some(vec![
                ToolDetailLine {
                    text: "line one".into(),
                    kind: None,
                },
                ToolDetailLine {
                    text: "line two".into(),
                    kind: None,
                },
            ]);
        });
        assert_eq!(render(&block, 60, &theme), vec!["  ▪ Ran pnpm test"]);
    }
}
