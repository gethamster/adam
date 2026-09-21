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

    fn plain_theme() -> Theme {
        Theme::plain()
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
}
